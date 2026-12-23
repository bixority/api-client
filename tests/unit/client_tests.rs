use crate::APIClient;
#[cfg(feature = "audit-core")]
use crate::types::{AuditConfig, Headers, Method};
#[cfg(feature = "audit-core")]
use crate::unit_tests::support::recorder::{Recorder, client};
#[cfg(feature = "audit-core")]
use std::sync::Arc;

#[test]
fn test_build_url() -> Result<(), crate::APIClientError> {
    let client = APIClient::new("https://api.example.com".to_string())
        .timeout_secs(30)
        .max_concurrent(None)
        .build()?;

    // Test basic URL building
    let url = client.build_url("test", "")?;
    assert_eq!(url.as_str(), "https://api.example.com/test");

    // Test with leading/trailing slashes
    let url = client.build_url("/test/", "")?;
    assert_eq!(url.as_str(), "https://api.example.com/test/");

    // Test with query parameters
    let url = client.build_url("search", "key=value&foo=bar")?;
    assert_eq!(
        url.as_str(),
        "https://api.example.com/search?key=value&foo=bar"
    );

    // Parameters are appended to a query the URI has already
    let url = client.build_url("search?a=1", "key=value")?;
    assert_eq!(url.as_str(), "https://api.example.com/search?a=1&key=value");

    Ok(())
}

#[test]
fn a_client_builds_with_its_options_and_clears_its_cookies() -> Result<(), crate::APIClientError> {
    let client = APIClient::new("https://api.example.com".to_string()).build()?;
    assert_eq!(client.base_url(), "https://api.example.com");

    let client = APIClient::new("https://api.example.com".to_string())
        .timeout_secs(30)
        .max_concurrent(None)
        .pool_max_idle_per_host(5)
        .build()?;
    assert_eq!(client.base_url(), "https://api.example.com");

    // Nothing to clear, and it must not panic.
    client.clear_cookies();
    Ok(())
}

#[cfg(not(feature = "audit-core"))]
#[tokio::test]
async fn a_client_without_audit_sends_a_request() -> Result<(), crate::APIClientError> {
    use crate::types::{Headers, Method};
    use crate::unit_tests::support::{ok, serve};

    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(server.url.clone()).build()?;

    let response = client
        .request(
            "/resource",
            Method::Post,
            Headers::new(),
            Some(b"some body".to_vec()),
            None,
        )
        .await?;

    assert_eq!(response.status().as_u16(), 200);
    Ok(())
}

/// Whether `path` is `{prefix}{date}/unittest/resource/POST_{yymmdd}_{time}_{id}_{kind}.txt`.
#[cfg(feature = "audit-core")]
fn is_record_path(path: &str, prefix: &str, kind: &str) -> bool {
    let now = chrono::Utc::now();
    let head = format!(
        "{prefix}{}/unittest/resource/POST_{}_",
        now.format("%Y/%m/%d"),
        now.format("%y%m%d")
    );
    let Some(rest) = path
        .strip_prefix(&head)
        .and_then(|r| r.strip_suffix(&format!("_{kind}.txt")))
    else {
        return false;
    };
    let Some((time, id)) = rest.split_once('_') else {
        return false;
    };
    !time.is_empty()
        && time.bytes().all(|b| b.is_ascii_digit())
        && id.len() == 12
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The legacy `request` writes one request and one response record, under the
/// root path of the audit config when it has one.
#[cfg(feature = "audit-core")]
#[tokio::test]
async fn a_request_with_an_auditor_writes_a_record_pair_under_the_root()
-> Result<(), crate::APIClientError> {
    use crate::unit_tests::support::{ok, serve};

    for (root, prefix) in [(None, ""), (Some("custom/root"), "custom/root/")] {
        let server = serve(|_, _| ok("ok")).await;
        let rec = Arc::new(Recorder::default());
        let client = client(&server.url, &rec).build()?;

        let mut audit_config = AuditConfig::new("unittest");
        if let Some(root) = root {
            audit_config = audit_config.with_path(root);
        }
        // The response record is written once the body has been read.
        let response = client
            .request(
                "/resource",
                Method::Post,
                Headers::new(),
                Some(b"some body".to_vec()),
                None,
                Some(audit_config),
            )
            .await?;
        assert_eq!(response.bytes().await?, "ok");
        client.flush_audit().await;

        let requests = rec.stored("_request.txt");
        let responses = rec.stored("_response.txt");
        assert_eq!((requests.len(), responses.len(), rec.count()), (1, 1, 2));
        assert!(
            is_record_path(&requests[0].0, prefix, "request"),
            "{requests:?}"
        );
        assert!(
            is_record_path(&responses[0].0, prefix, "response"),
            "{responses:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn legacy_request_json_sends_json_or_says_why_not() -> Result<(), crate::APIClientError> {
    use crate::unit_tests::support::{ok, serve};
    use crate::{APIClientError, Headers, Method};
    use std::collections::HashMap;

    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    let call = async |json: &HashMap<(u8, u8), u8>| {
        client
            .request_json(
                "/j",
                Method::Post,
                Headers::new(),
                Some(json),
                None,
                #[cfg(feature = "audit-core")]
                None,
            )
            .await
    };
    call(&HashMap::new()).await?;
    let sent = server.request(0).to_ascii_lowercase();
    assert!(sent.contains("content-type: application/json\r\n") && sent.ends_with("{}"));

    // A map with a key that is not a string has no JSON form.
    let error = call(&HashMap::from([((1, 2), 3)])).await;
    assert!(matches!(error, Err(APIClientError::Json(_))));
    Ok(())
}
