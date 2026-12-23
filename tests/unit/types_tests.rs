#[cfg(feature = "audit-core")]
use crate::AuditConfig;
use crate::{Headers, HttpResponse, Method, StatusCode};
use futures::StreamExt;
use std::str::FromStr;

fn response_of(body: impl Into<reqwest::Body>) -> HttpResponse {
    let http_resp = http::Response::builder()
        .status(200)
        .header("x-test", "value")
        .body(body.into())
        .expect("Failed to build mock response");
    HttpResponse::from_reqwest(reqwest::Response::from(http_resp), None)
}

#[tokio::test]
async fn test_http_response_methods() {
    let resp = response_of("{\"result\":\"ok\"}");
    assert_eq!(resp.status().as_u16(), 200);
    assert_eq!(
        resp.header("x-test").expect("Missing x-test header"),
        "value"
    );
    assert_eq!(
        resp.text().await.expect("Failed to get text"),
        "{\"result\":\"ok\"}"
    );

    // `text()` consumes the body, so each reader gets a new response.
    let json: serde_json::Value = response_of("{\"result\":\"ok\"}")
        .json()
        .await
        .expect("Failed to parse JSON");
    assert_eq!(json["result"], "ok");

    // Invalid UTF-8 is replaced, not an error.
    let text = response_of(&b"a\xffb"[..]).text().await;
    assert_eq!(text.expect("text"), "a\u{FFFD}b");

    let mut stream = response_of("data")
        .bytes_stream()
        .expect("Failed to get bytes stream");
    let bytes = stream
        .next()
        .await
        .expect("Stream ended unexpectedly")
        .expect("Stream error");
    assert_eq!(bytes, "data");
}

#[test]
fn test_method_from_str() -> Result<(), crate::APIClientError> {
    assert_eq!(Method::from_str("GET")?, Method::Get);
    assert_eq!(Method::from_str("post")?, Method::Post);
    assert_eq!(Method::from_str("  PUT  ")?, Method::Put);
    assert_eq!(Method::from_str("DELETE")?, Method::Delete);
    assert_eq!(Method::from_str("patch")?, Method::Patch);
    assert_eq!(Method::from_str("HEAD")?, Method::Head);
    assert!(Method::from_str("INVALID").is_err());
    // The error shows the input as given, not lower-cased.
    let err = Method::from_str("FeTcH").expect_err("unsupported");
    assert!(matches!(&err, crate::APIClientError::UnsupportedMethod(m) if m == "FeTcH"));
    Ok(())
}

#[test]
fn test_method_display() {
    assert_eq!(Method::Get.to_string(), "GET");
    assert_eq!(Method::Post.to_string(), "POST");
}

#[test]
fn test_status_code() {
    // (code, success, client error, server error)
    for (code, success, client, server) in [
        (200, true, false, false),
        (404, false, true, false),
        (500, false, false, true),
    ] {
        let sc = StatusCode(code);
        assert_eq!(sc.as_u16(), code);
        assert_eq!(
            (sc.is_success(), sc.is_client_error(), sc.is_server_error()),
            (success, client, server)
        );
    }
}

#[test]
fn test_headers_builder() {
    let headers = Headers::new()
        .insert("X-Test", "Value")
        .content_type("application/json")
        .authorization_bearer("token123");

    assert_eq!(headers.get("x-test"), Some("Value".to_string()));
    assert_eq!(
        headers.get("content-type"),
        Some("application/json".to_string())
    );
    assert_eq!(
        headers.get("authorization"),
        Some("Bearer token123".to_string())
    );
}

#[test]
fn test_authorization_bearer_is_sensitive() {
    let headers = Headers::new().authorization_bearer("token123");
    assert!(!format!("{headers:?}").contains("token123"));
    assert_eq!(
        headers.get("authorization"),
        Some("Bearer token123".to_string())
    );
    // A token that cannot be a header value sets nothing.
    assert_eq!(
        Headers::new()
            .authorization_bearer("a\nb")
            .get("authorization"),
        None
    );
}

#[cfg(feature = "audit-core")]
#[test]
fn test_audit_config() {
    let config = AuditConfig::new("test");
    assert_eq!(config.name, Some("test".to_string()));
    assert_eq!(config.path, std::env::var("API_CLIENT_AUDIT_PATH").ok());
    assert!(config.audit_response_body);

    let config = config.mute_response();
    assert!(!config.audit_response_body);

    let config = config.with_path("custom/root");
    assert_eq!(config.path, Some("custom/root".to_string()));

    let config = config.path("another/root");
    assert_eq!(config.path, Some("another/root".to_string()));

    let config = config.with_name("new-name");
    assert_eq!(config.name, Some("new-name".to_string()));

    let default_config = AuditConfig::default();
    assert_eq!(default_config.name, None);
    assert_eq!(
        default_config.path,
        std::env::var("API_CLIENT_AUDIT_PATH").ok()
    );
    assert!(default_config.audit_response_body);
}

#[tokio::test]
async fn a_redacted_request_error_has_no_url_query_and_keeps_its_causes() {
    // Nothing listens on port 1: the connection is refused.
    let err = reqwest::Client::new()
        .get("http://127.0.0.1:1/fhir/api/PractitionerRole/_search?practitioner.identifier.value=P12345")
        .send()
        .await
        .expect_err("port 1 refuses connections");
    let err = crate::APIClientError::from(err);
    assert!(err.to_string().contains("P12345"), "the premise: {err}");

    let text = err.redacted();

    assert!(!text.contains("P12345"), "{text}");
    assert!(!text.contains('?'), "{text}");
    assert!(
        text.starts_with(
            "HTTP request failed: error sending request for url \
             (http://127.0.0.1:1/fhir/api/PractitionerRole/_search)"
        ),
        "{text}"
    );
    // The causes below reqwest's error (the refused connection) are kept.
    assert!(
        text.len() > "HTTP request failed: error sending request for url ".len() + 60,
        "{text}"
    );
}

#[test]
fn a_redacted_error_without_a_url_is_its_text() {
    let err = crate::APIClientError::ConcurrencyClosed;
    assert_eq!(err.redacted(), "concurrency limiter closed");
}

/// A response in `pieces` whose head has `headers`. Its body does not know its
/// length, as the one of an audited response.
fn in_pieces(headers: &[(&str, &str)], pieces: &[&'static str]) -> HttpResponse {
    let pieces: Vec<_> = pieces.iter().map(|p| std::io::Result::Ok(*p)).collect();
    let body = reqwest::Body::wrap_stream(futures::stream::iter(pieces));
    let mut resp = http::Response::builder();
    for (name, value) in headers {
        resp = resp.header(*name, *value);
    }
    let resp = resp.body(body).expect("response");
    HttpResponse::from_reqwest(reqwest::Response::from(resp), None)
}

/// A server can declare a wrong length beside a transfer encoding, which wins;
/// older versions of `hyper` leave both headers in place.
#[tokio::test]
async fn a_wrong_content_length_loses_no_part_of_the_body() {
    let encoded = ("transfer-encoding", "chunked");
    for pieces in [
        &["hello", " world!"][..],
        &["abc", "hello"],
        &["hello", "hello"],
        &["", "hello", "", "x"],
        &["hello"],
        &[],
    ] {
        let want = pieces.concat();
        for length in ["0", "3", "5", "10", "500"] {
            let length = ("content-length", length);
            for headers in [&[length][..], &[length, encoded]] {
                let response = || in_pieces(headers, pieces);
                assert_eq!(
                    response().bytes().await.expect("bytes"),
                    want,
                    "{headers:?}"
                );
                assert_eq!(response().text().await.expect("text"), want, "{headers:?}");
            }
            let headers = [length, encoded];
            let read = in_pieces(&headers, pieces).bytes_limited(want.len()).await;
            assert_eq!(read.expect("within the limit"), want, "{headers:?}");
            if let Some(less) = want.len().checked_sub(1) {
                let read = in_pieces(&headers, pieces).bytes_limited(less).await;
                assert!(read.is_err(), "{headers:?} {pieces:?}");
            }
        }
    }
}
