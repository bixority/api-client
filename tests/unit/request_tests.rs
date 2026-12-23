use crate::unit_tests::support::{Reply, TestResult, ok, serve};
use crate::{APIClient, APIClientError, Headers, RetryPolicy};
use futures::StreamExt;
use std::time::{Duration, Instant};

#[tokio::test]
async fn query_pairs_are_appended_in_order_with_duplicates() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    let response = client
        .get("/p")
        .query([("a", "1"), ("b", "2")])
        .query(vec![("a".to_string(), "3 4".to_string())])
        .send()
        .await?;
    assert_eq!(response.status().as_u16(), 200);
    let line = server.request(0).lines().next().unwrap_or("").to_owned();
    assert_eq!(line, "GET /p?a=1&b=2&a=3+4 HTTP/1.1");
    Ok(())
}

#[tokio::test]
async fn query_pairs_follow_a_query_in_the_uri_and_are_encoded() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    client
        .get(String::from("/p?x=1"))
        .query([("k&=", "v w"), ("e", "")])
        .send()
        .await?;
    let line = server.request(0).lines().next().unwrap_or("").to_owned();
    assert_eq!(line, "GET /p?x=1&k%26%3D=v+w&e= HTTP/1.1");
    Ok(())
}

#[tokio::test]
async fn invalid_header_surfaces_at_send() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;

    let err = client.get("/").header("bad name", "v").send().await;
    assert!(matches!(err, Err(APIClientError::InvalidHeader(_))));

    let err = client.get("/").header("x-ok", "line\nbreak").send().await;
    assert!(matches!(err, Err(APIClientError::InvalidHeader(_))));

    assert_eq!(server.hits(), 0);
    Ok(())
}

/// A token read from a file with its line break must not be sent as a request
/// without credentials.
#[tokio::test]
async fn an_invalid_value_in_headers_surfaces_at_send() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    for headers in [
        Headers::new().authorization_bearer("secret\n"),
        Headers::new().insert("bad name", "v").insert("x-ok", "v"),
    ] {
        let result = client.get("/").headers(headers).send().await;
        let Err(APIClientError::InvalidHeader(message)) = result else {
            panic!("sent without the header: {}", server.request(0));
        };
        assert!(!message.contains("secret"), "{message}");
    }
    assert_eq!(server.hits(), 0);
    Ok(())
}

#[tokio::test]
async fn headers_are_merged_and_header_replaces() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    client
        .get("/")
        .header("x-one", "old")
        .headers(Headers::new().insert("x-two", "2"))
        .header("x-one", "new")
        .send()
        .await?;
    let req = server.request(0).to_ascii_lowercase();
    assert!(req.contains("x-one: new\r\n"));
    assert!(!req.contains("x-one: old"));
    assert!(req.contains("x-two: 2\r\n"));
    Ok(())
}

#[tokio::test]
async fn headers_set_first_are_kept_whole_and_a_later_header_replaces() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    client
        .get("/")
        .headers(
            Headers::new()
                .insert("x-one", "1")
                .authorization_bearer("tok"),
        )
        .header("x-one", "new")
        .send()
        .await?;
    let req = server.request(0).to_ascii_lowercase();
    assert!(req.contains("x-one: new\r\n"));
    assert!(!req.contains("x-one: 1"));
    assert!(req.contains("authorization: bearer tok\r\n"));
    Ok(())
}

#[tokio::test]
async fn json_sets_body_and_content_type() -> TestResult {
    #[derive(serde::Serialize)]
    struct Data {
        a: u32,
    }
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    client.post("/j").json(&Data { a: 1 }).send().await?;
    let req = server.request(0);
    assert!(req.starts_with("POST /j HTTP/1.1"));
    assert!(
        req.to_ascii_lowercase()
            .contains("content-type: application/json\r\n")
    );
    assert!(req.ends_with("{\"a\":1}"));
    Ok(())
}

#[tokio::test]
async fn json_keeps_a_content_type_set_before_or_after_it() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    let (name, value) = ("content-type", "application/fhir+json");
    client.post("/").header(name, value).json(&1).send().await?;
    client.post("/").json(&1).header(name, value).send().await?;
    for i in 0..2 {
        let request = server.request(i).to_ascii_lowercase();
        assert!(
            request.contains("content-type: application/fhir+json\r\n"),
            "{i}: {request}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn json_serialization_error_surfaces_at_send() -> TestResult {
    let client = APIClient::new("http://127.0.0.1:1").build()?;
    let mut map = std::collections::HashMap::new();
    map.insert((1, 2), 3);
    let err = client.post("/").json(&map).send().await;
    assert!(matches!(err, Err(APIClientError::Json(_))));
    Ok(())
}

#[tokio::test]
async fn body_is_sent() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    client.put("/b").body("raw body").send().await?;
    assert!(server.request(0).ends_with("raw body"));
    Ok(())
}

#[tokio::test]
async fn per_request_timeout_fires() -> TestResult {
    let server = serve(|_, _| Reply::Hang).await;
    let client = APIClient::new(&server.url)
        .retry(RetryPolicy::none())
        .build()?;
    let started = Instant::now();
    let err = client
        .get("/")
        .timeout(Duration::from_millis(200))
        .send()
        .await;
    assert!(matches!(&err, Err(APIClientError::Request(e)) if e.is_timeout()));
    // Far below the client's own 60 s, and far above what a busy machine adds.
    assert!(started.elapsed() < Duration::from_secs(30));
    Ok(())
}

#[tokio::test]
async fn no_timeout_waits_past_the_client_default() -> TestResult {
    let server = serve(|_, _| {
        Reply::After(
            Duration::from_millis(1500),
            super::support::response("200 OK", &[], "late"),
        )
    })
    .await;
    let client = APIClient::new(&server.url)
        .timeout_secs(1)
        .retry(RetryPolicy::none())
        .build()?;

    let err = client.get("/").send().await;
    assert!(matches!(&err, Err(e @ APIClientError::Request(_)) if e.is_timeout()));

    let response = client.get("/").no_timeout().send().await?;
    assert_eq!(response.text().await?, "late");
    Ok(())
}

#[tokio::test]
async fn queue_deadline_gives_queue_timeout() -> TestResult {
    let server = serve(|_, _| {
        Reply::After(
            Duration::from_millis(800),
            super::support::response("200 OK", &[], "slow"),
        )
    })
    .await;
    let client = APIClient::new(&server.url)
        .max_concurrent(Some(1))
        .queue_deadline(Duration::from_millis(100))
        .build()?;

    let first = {
        let client = client.clone();
        tokio::spawn(async move { client.get("/").send().await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = Instant::now();
    let err = client.get("/").send().await;
    assert!(matches!(err, Err(APIClientError::QueueTimeout)));
    assert!(started.elapsed() < Duration::from_millis(600));
    assert_eq!(server.hits(), 1);

    assert_eq!(first.await??.status().as_u16(), 200);
    Ok(())
}

/// Server answering every request at once with a 5-byte body.
async fn instant_server() -> super::support::Server {
    serve(|_, _| ok("hello")).await
}

#[tokio::test]
async fn any_concurrency_limit_builds_a_client_that_sends() -> TestResult {
    let server = instant_server().await;
    for limit in [0, 1, usize::MAX] {
        let client = APIClient::new(&server.url)
            .max_concurrent(Some(limit))
            .build()?;
        let sent = tokio::time::timeout(Duration::from_secs(5), client.get("/").send()).await?;
        assert_eq!(sent?.text().await?, "hello");
    }
    Ok(())
}

#[cfg(feature = "audit-core")]
#[test]
fn any_audit_write_limit_builds_a_client() -> TestResult {
    for limit in [0, usize::MAX] {
        APIClient::new("http://localhost")
            .audit_write_limit(Some(limit))
            .build()?;
    }
    Ok(())
}

#[tokio::test]
async fn permit_is_released_at_the_head_by_default() -> TestResult {
    let server = instant_server().await;
    let client = APIClient::new(&server.url)
        .max_concurrent(Some(1))
        .build()?;

    let first = client.get("/a").send().await?;
    // The first body is unread, yet the second request goes through.
    let second = client.get("/b").send().await?;
    assert_eq!(server.hits(), 2);
    assert_eq!(second.text().await?, "hello");
    assert_eq!(first.text().await?, "hello");
    Ok(())
}

#[tokio::test]
async fn held_permit_blocks_until_the_body_is_read() -> TestResult {
    let server = instant_server().await;
    let client = APIClient::new(&server.url)
        .max_concurrent(Some(1))
        .build()?;

    let first = client.get("/a").hold_permit_until_body_end().send().await?;
    let second = {
        let client = client.clone();
        tokio::spawn(async move { client.get("/b").send().await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        server.hits(),
        1,
        "second request started before the body ended"
    );

    assert_eq!(first.text().await?, "hello");
    assert_eq!(second.await??.text().await?, "hello");
    assert_eq!(server.hits(), 2);
    Ok(())
}

#[tokio::test]
async fn client_default_holds_the_permit_and_a_stream_releases_it_at_its_end() -> TestResult {
    let server = instant_server().await;
    let client = APIClient::new(&server.url)
        .max_concurrent(Some(1))
        .hold_permit_until_body_end(true)
        .build()?;

    let first = client.get("/a").send().await?;
    let second = {
        let client = client.clone();
        tokio::spawn(async move { client.get("/b").send().await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(server.hits(), 1);

    let mut stream = Box::pin(first.bytes_stream()?);
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        body.extend_from_slice(&chunk?);
    }
    assert_eq!(body, b"hello");
    second.await??;
    assert_eq!(server.hits(), 2);
    Ok(())
}

#[tokio::test]
async fn dropping_a_held_response_releases_the_permit() -> TestResult {
    let server = instant_server().await;
    let client = APIClient::new(&server.url)
        .max_concurrent(Some(1))
        .queue_deadline(Duration::from_secs(5))
        .build()?;

    let first = client.get("/a").hold_permit_until_body_end().send().await?;
    drop(first);
    client.get("/b").send().await?;
    assert_eq!(server.hits(), 2);
    Ok(())
}

#[tokio::test]
async fn response_headers_can_be_borrowed() -> TestResult {
    let server = serve(|_, _| {
        Reply::raw(super::support::response(
            "200 OK",
            &[("Content-Type", "application/pdf")],
            "pdf",
        ))
    })
    .await;
    let response = APIClient::new(&server.url).build()?.get("/").send().await?;

    assert_eq!(
        response.header_value("content-type"),
        Some(&http::HeaderValue::from_static("application/pdf"))
    );
    Ok(())
}

#[tokio::test]
async fn bounded_body_checks_declared_and_streamed_lengths() -> TestResult {
    let server = serve(|n, _| {
        if n == 0 || n == 3 {
            ok("12345")
        } else if n == 1 {
            ok("123456")
        } else {
            Reply::raw(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\n123\r\n3\r\n456\r\n0\r\n\r\n".to_vec(),
            )
        }
    })
    .await;
    let client = APIClient::new(&server.url).build()?;

    assert_eq!(
        client.get("/").send().await?.bytes_limited(5).await?,
        "12345"
    );
    for _ in 0..2 {
        let error = client
            .get("/")
            .send()
            .await?
            .bytes_limited(5)
            .await
            .expect_err("body exceeds limit");
        assert!(matches!(
            error,
            APIClientError::ResponseTooLarge { limit: 5 }
        ));
    }
    // Well within the limit, with a declared length and without.
    for want in ["12345", "123456"] {
        let response = client.get("/").send().await?;
        assert_eq!(response.bytes_limited(100).await?, want);
    }
    Ok(())
}

/// Answers with a head that declares `length` bytes, and `body`.
async fn declaring(length: u64, body: &'static [u8]) -> super::support::Server {
    serve(move |_, _| {
        let mut out = format!("HTTP/1.1 200 OK\r\nContent-Length: {length}\r\n\r\n").into_bytes();
        out.extend_from_slice(body);
        Reply::raw(out)
    })
    .await
}

#[tokio::test]
async fn text_replaces_bytes_that_are_not_utf8() -> TestResult {
    let server = declaring(3, b"a\xffb").await;
    let client = APIClient::new(&server.url).build()?;
    assert_eq!(client.get("/").send().await?.text().await?, "a\u{fffd}b");
    Ok(())
}

/// A declared length that cannot be allocated must not end the process.
#[tokio::test]
async fn an_absurd_declared_length_does_not_panic() -> TestResult {
    let server = declaring(1 << 63, b"abc").await;
    let client = APIClient::new(&server.url).build()?;
    let response = client.get("/").send().await?;
    let read = response.bytes_limited(usize::MAX);
    // The server keeps the connection open, so the body never ends.
    let waited = tokio::time::timeout(Duration::from_millis(200), read).await;
    assert!(waited.is_err());
    Ok(())
}

#[tokio::test]
async fn a_failed_body_read_names_the_url() -> TestResult {
    let server = serve(|_, _| {
        Reply::raw(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n".to_vec())
    })
    .await;
    let client = APIClient::new(&server.url).build()?;
    let error = client.get("/path").send().await?.bytes().await;
    let text = error.expect_err("a bad chunk").to_string();
    assert!(text.contains("/path"), "{text}");
    Ok(())
}

/// The declared length counts for an audited response too: it is refused
/// before the body is read.
#[cfg(feature = "audit-core")]
#[tokio::test]
async fn an_audited_response_over_the_limit_is_refused_at_once() -> TestResult {
    use super::support::recorder::{Recorder, client};
    let server = declaring(1000, b"").await;
    let client = client(&server.url, &std::sync::Arc::new(Recorder::default())).build()?;
    let audit = crate::AuditConfig::new("x");
    let response = client.get("/").audit(audit).send().await?;
    let read = tokio::time::timeout(Duration::from_secs(5), response.bytes_limited(10)).await?;
    assert!(matches!(
        read,
        Err(APIClientError::ResponseTooLarge { limit: 10 })
    ));
    Ok(())
}

#[test]
fn timeout_classification_covers_transport_io_and_queue_errors() {
    assert!(APIClientError::QueueTimeout.is_timeout());
    assert!(APIClientError::Io(std::io::Error::from(std::io::ErrorKind::TimedOut)).is_timeout());
    assert!(
        !APIClientError::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset)).is_timeout()
    );
}
