use super::*;
use crate::audit::{Auditor, RequestAudit};
use crate::types::HttpRequest;
use crate::unit_tests::support::raw::{raw_server, reply, send_pieces};
use crate::unit_tests::support::recorder::Handle;
use crate::unit_tests::support::{Reply, ok, response, serve};
use crate::{APIClientError, Method};
use futures::FutureExt;
use futures::future::BoxFuture;
use reqwest::header::HeaderMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[tokio::test]
async fn a_request_without_audit_config_touches_no_auditor() {
    let server = serve(|_, _| ok("hello")).await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec).built();

    let resp = client
        .post("/plain")
        .body("payload")
        .send()
        .await
        .expect("send");
    assert_eq!(resp.bytes().await.expect("bytes"), "hello");
    assert_eq!(rec.count(), 0);
}

/// The caller's response is built from the parts of the one that was read:
/// the real URL, the headers and the status stay.
#[tokio::test]
async fn an_audited_response_keeps_its_url_and_head() {
    let server = serve(|_, _| {
        Reply::raw(response(
            "201 Created",
            &[("x-token", "abc"), ("set-cookie", "a=b")],
            "hello",
        ))
    })
    .await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec).built();
    let url = client.build_url("/where", "q=1").expect("url");
    let req = HttpRequest {
        method: Method::Get,
        url: url.clone(),
        headers: HeaderMap::new(),
        body: None,
        timeout: None,
        hold_permit: false,
        audit: RequestAudit::new(
            AuditConfig::new("t"),
            "/where",
            Method::Get,
            &client.inner.transport.audit,
        )
        .map(Arc::new),
    };

    let sent = client.inner.transport.send(req).await.expect("send");

    assert_eq!(sent.resp.url(), &url);
    assert_eq!(sent.resp.status(), 201);
    assert_eq!(sent.resp.headers()["x-token"], "abc");
    assert_eq!(sent.resp.headers()["set-cookie"], "a=b");
    assert_eq!(sent.resp.bytes().await.expect("bytes"), "hello");
    client.flush_audit().await;
    let stored = rec.stored("_response.txt");
    assert_eq!(stored.len(), 1);
    let text = String::from_utf8_lossy(&rec.stored_raw("_response.txt")[0].1).into_owned();
    assert!(text.starts_with("HTTP/1.1 201 Created\n"), "{text}");
    assert!(text.contains("x-token: abc\n"), "{text}");
    assert!(
        !text.contains("a=b"),
        "cookie value must be redacted: {text}"
    );
    assert!(text.ends_with("\n\nhello"), "{text}");
}

#[tokio::test]
async fn a_cancelled_call_still_gets_its_request_record() {
    let server = serve(|_, _| Reply::Hang).await;
    let rec = Arc::new(Recorder {
        request_delay: Duration::from_millis(200),
        ..Recorder::default()
    });
    let client = client(&server.url, &rec).built();

    let call = client.get("/cancelled").audit(AuditConfig::new("t")).send();
    let outcome = tokio::time::timeout(Duration::from_millis(50), call).await;
    assert!(outcome.is_err(), "the call must still be waiting");

    let deadline = Instant::now() + Duration::from_secs(3);
    while rec.stored("_request.txt").is_empty() {
        assert!(Instant::now() < deadline, "the request record never came");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(rec.stored("_response.txt").len(), 0);
}

#[tokio::test]
async fn a_retried_get_stores_a_record_pair_per_attempt() {
    let server = serve(|n, _| {
        if n < 2 {
            Reply::raw(response("503 Service Unavailable", &[], ""))
        } else {
            ok("done")
        }
    })
    .await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec).built();

    let resp = audited_get(&client, "/flaky").await;
    assert_eq!(resp.bytes().await.expect("bytes"), "done");
    client.flush_audit().await;

    let requests = rec.stored("_request.txt");
    let responses = rec.stored("_response.txt");
    assert_eq!(requests.len(), 3);
    assert_eq!(responses.len(), 3);
    // Every attempt writes under the same key.
    assert!(requests.iter().all(|(p, _)| *p == requests[0].0));
    assert!(responses.iter().all(|(p, _)| *p == responses[0].0));
}

#[tokio::test]
async fn a_failed_call_still_gets_its_request_record() {
    let server = serve(|_, _| Reply::Hang).await;
    let rec = Arc::new(Recorder {
        request_delay: Duration::from_millis(100),
        ..Recorder::default()
    });
    let client = client(&server.url, &rec)
        .retry(crate::RetryPolicy::none())
        .built();

    let err = client
        .get("/hang")
        .timeout(Duration::from_millis(50))
        .audit(AuditConfig::new("t"))
        .send()
        .await;
    assert!(err.is_err());
    // The record is written by a task of its own.
    client.flush_audit().await;
    let request = rec.stored("_request.txt");
    assert_eq!(request.len(), 1);
    // A failed call gets an error record with the request's id, so the two can be matched.
    let error = rec.stored("_response_error.txt");
    assert_eq!(error.len(), 1);
    let text = String::from_utf8(error[0].1.clone()).expect("utf8");
    assert!(text.starts_with("HTTP request failed: "), "{text}");
    // The id is the token before the kind (`_request`, `_response`, `_response_error`).
    let id = |path: &str| {
        let stem = path.trim_end_matches(".txt");
        let kind = stem
            .rfind("_request")
            .or_else(|| stem.rfind("_response"))
            .expect("kind");
        stem[..kind].rsplit('_').next().map(str::to_owned)
    };
    assert_eq!(id(&request[0].0), id(&error[0].0));
}

/// Within one second only the request id tells the keys of equal calls apart.
#[tokio::test]
async fn equal_calls_get_keys_of_their_own() {
    let server = serve(|_, _| ok("hello")).await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec).built();
    for _ in 0..20 {
        call(&client, AuditConfig::new("t")).await;
    }
    settle(&client).await;
    let paths: std::collections::HashSet<String> =
        rec.stored("").into_iter().map(|(path, _)| path).collect();
    assert_eq!(paths.len(), 40);
}

#[tokio::test]
async fn a_call_audited_without_a_name_stores_nothing() {
    let server = serve(|_, _| ok("hello")).await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec).built();
    let call = client.get("/").audit(AuditConfig::default()).send();
    let body = call.await.expect("send").bytes().await.expect("bytes");
    assert_eq!(body, "hello");
    settle(&client).await;
    assert_eq!(rec.count(), 0);
}

/// The record of a response without a body does not wait for the caller to
/// read or drop it.
#[tokio::test]
async fn a_response_without_a_body_is_stored_while_it_is_held() {
    for (method, reply) in [
        (Method::Head, "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n"),
        (Method::Get, "HTTP/1.1 204 No Content\r\n\r\n"),
        (Method::Get, "HTTP/1.1 304 Not Modified\r\n\r\n"),
        (Method::Get, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"),
    ] {
        let server = serve(move |_, _| Reply::raw(reply)).await;
        let rec = Arc::new(Recorder::default());
        let client = client(&server.url, &rec).built();
        let call = client.req(method, "/").audit(AuditConfig::new("t")).send();
        let held = call.await.expect("send");
        settle(&client).await;
        assert_eq!(rec.text("_response.txt"), "", "{method:?} {reply}");
        drop(held);
    }
}

type Records = Vec<(String, Vec<u8>)>;

/// An auditor that implements only the required method.
#[derive(Clone, Default)]
struct Minimal(Arc<Mutex<Records>>);

impl Auditor for Minimal {
    fn write_audit_data(
        &self,
        path: &str,
        data: &[u8],
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        let record = (path.to_owned(), data.to_vec());
        self.0.lock().expect("lock").push(record);
        futures::future::ready(Ok(())).boxed()
    }
}

#[tokio::test]
async fn an_auditor_does_not_stream_by_default() {
    let server = serve(|_, _| ok("hello")).await;
    let auditor = Minimal::default();
    let client = crate::APIClient::new(&server.url)
        .with_auditor(Arc::new(auditor.clone()))
        .audit_body_limit(3)
        .built();
    let resp = audited_get(&client, "/").await;
    assert_eq!(resp.bytes().await.expect("bytes"), "hello");
    settle(&client).await;
    let paths: Vec<String> = auditor
        .0
        .lock()
        .expect("lock")
        .iter()
        .map(|r| r.0.clone())
        .collect();
    assert_eq!(paths.len(), 2, "{paths:?}");
    assert!(paths.iter().any(|p| p.ends_with("_response_partial.txt")));
}

/// The default `write_audit_stream` collects the pieces, and stores nothing for
/// a body that did not end normally.
#[tokio::test]
async fn the_default_stream_write_stores_the_whole_body_or_nothing() {
    use bytes::Bytes;

    let pieces = [Ok(Bytes::from("ab")), Ok(Bytes::from("cd"))];
    let broken = Err(std::io::Error::other("cut off"));
    let auditor = Minimal::default();
    let whole = futures::stream::iter(pieces).boxed();
    auditor.write_audit_stream("p", whole).await.expect("write");
    assert_eq!(
        *auditor.0.lock().expect("lock"),
        [("p".to_owned(), b"abcd".to_vec())]
    );
    let cut = futures::stream::iter([Ok(Bytes::from("ab")), broken]).boxed();
    assert!(auditor.write_audit_stream("q", cut).await.is_err());
    assert_eq!(auditor.0.lock().expect("lock").len(), 1);
}

#[tokio::test]
async fn a_single_piece_is_written_through_write_audit_data() {
    use bytes::Bytes;

    struct Probe {
        data: Mutex<Vec<Vec<u8>>>,
        owned: AtomicBool,
    }
    struct ProbeAuditor(Arc<Probe>);
    impl Auditor for ProbeAuditor {
        fn write_audit_data(
            &self,
            _path: &str,
            data: &[u8],
        ) -> BoxFuture<'static, Result<(), APIClientError>> {
            self.0.data.lock().expect("lock").push(data.to_vec());
            async { Ok(()) }.boxed()
        }

        fn write_audit_owned(
            &self,
            _path: &str,
            _data: Vec<u8>,
        ) -> BoxFuture<'static, Result<(), APIClientError>> {
            self.0.owned.store(true, Ordering::SeqCst);
            async { Ok(()) }.boxed()
        }
    }

    let probe = Arc::new(Probe {
        data: Mutex::new(Vec::new()),
        owned: AtomicBool::new(false),
    });
    let auditor = ProbeAuditor(probe.clone());
    auditor
        .write_audit_chunks("p", vec![Bytes::from_static(b"one piece")])
        .await
        .expect("write");
    assert_eq!(
        *probe.data.lock().expect("lock"),
        vec![b"one piece".to_vec()]
    );
    assert!(!probe.owned.load(Ordering::SeqCst));

    // Several pieces are joined and take the owned route.
    auditor
        .write_audit_chunks(
            "p",
            vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
        )
        .await
        .expect("write");
    assert!(probe.owned.load(Ordering::SeqCst));
}

#[test]
fn an_auditor_does_not_stream_bodies_unless_it_says_so() {
    let rec = Arc::new(Recorder::default());
    assert!(!Handle(rec).streams_bodies("s3://bucket/key"));
}

#[tokio::test]
async fn the_head_record_redacts_credentials_and_cookies() {
    let body = "x".repeat(100);
    let server = serve(move |_, _| {
        Reply::raw(response(
            "200 OK",
            &[
                ("Set-Cookie", "sid=cookie-secret; HttpOnly"),
                ("Set-Cookie", "other=second-secret"),
                ("Authorization", "Bearer token-secret"),
                ("X-Plain", "visible"),
            ],
            &body,
        ))
    })
    .await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec).audit_body_limit(10).built();
    call(&client, AuditConfig::new("t")).await;
    settle(&client).await;
    let record = rec.text("_response_partial.txt");
    assert!(!record.contains("secret"), "{record}");
    assert_eq!(
        record.matches("set-cookie: <redacted>\n").count(),
        2,
        "{record}"
    );
    assert!(record.contains("authorization: <redacted>\n"), "{record}");
    assert!(record.contains("x-plain: visible\n"), "{record}");
    assert!(record.contains("content-length: 100\n"), "{record}");
}

/// The replies that carry no body, however the head describes it.
#[tokio::test]
async fn a_response_without_a_body_gets_its_head_record_without_being_read() {
    let cases: [(&str, &str, &str); 4] = [
        (
            "HEAD",
            "/",
            "HTTP/1.1 200 OK\r\nContent-Length: 500\r\nConnection: close\r\n\r\n",
        ),
        (
            "GET",
            "/",
            "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n",
        ),
        (
            "GET",
            "/",
            "HTTP/1.1 304 Not Modified\r\nContent-Length: 500\r\nConnection: close\r\n\r\n",
        ),
        (
            "GET",
            "/",
            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ),
    ];
    for (method, path, head) in cases {
        let url = raw_server(move |s| async move { reply(s, head, b"").await }).await;
        let rec = Arc::new(Recorder::default());
        let client = client(&url, &rec).built();
        let builder = if method == "HEAD" {
            client.head(path)
        } else {
            client.get(path)
        };
        let resp = builder
            .audit(AuditConfig::new("t"))
            .send()
            .await
            .expect("send");
        // Held, never read.
        settle(&client).await;
        let stored = rec.stored_raw("_response.txt");
        assert_eq!(stored.len(), 1, "{head}");
        // The record is the status line and headers, then an empty body.
        let text = String::from_utf8_lossy(&stored[0].1).into_owned();
        let status_line = head.lines().next().expect("status line");
        assert!(text.starts_with(status_line), "{text}");
        assert!(text.ends_with("\n\n"), "{text}");
        assert_eq!(rec.stored("_response_partial.txt").len(), 0, "{head}");
        drop(resp);
    }
}

#[tokio::test]
async fn flush_audit_returns_at_once_with_nothing_in_flight() {
    let server = serve(|_, _| ok("x")).await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec).built();
    tokio::time::timeout(Duration::from_millis(100), client.flush_audit())
        .await
        .expect("flush waited");
}

#[tokio::test]
async fn without_an_auditor_the_body_passes_through() {
    let server = serve(|_, _| ok("plain")).await;
    let client = APIClient::new(&server.url).built();
    let (got, _) = call_bytes(&client, AuditConfig::new("t")).await;
    assert_eq!(got, b"plain");
    settle(&client).await;
}

#[tokio::test]
async fn a_muted_response_is_not_wrapped_and_is_not_stored() {
    let url = raw_server(|s| send_pieces(s, 10, 512, Duration::from_millis(1), true)).await;
    let rec = Arc::new(Recorder::default());
    let client = client(&url, &rec).audit_body_limit(100).built();
    let (got, _) = call(&client, AuditConfig::new("t").mute_response()).await;
    assert_eq!(got, 5120);
    settle(&client).await;
    assert_eq!(rec.stored("_request.txt").len(), 1);
    assert_eq!(rec.stored("_response.txt").len(), 0);
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
}

/// A client that audits into a store that takes 400 ms per record, against a
/// server that hangs up on every request.
async fn failing_client() -> (Arc<Recorder>, APIClient) {
    let url = raw_server(|s| async move { drop(s) }).await;
    let rec = Arc::new(Recorder {
        delay: Duration::from_millis(400),
        ..Recorder::default()
    });
    let client = client(&url, &rec).retry(crate::RetryPolicy::none()).built();
    (rec, client)
}

/// The record of a call that failed is written by a task of its own, like
/// every other: a slow store does not hold up the error.
#[tokio::test]
async fn a_failed_call_does_not_wait_for_its_error_record() {
    let (rec, client) = failing_client().await;
    let started = Instant::now();
    let sent = client.get("/x").audit(AuditConfig::new("t")).send().await;
    let took = started.elapsed();
    assert!(sent.is_err());
    assert!(
        took < Duration::from_millis(300),
        "the failed call waited {took:?} for the store"
    );
    settle(&client).await;
    assert_eq!(rec.stored("_response_error.txt").len(), 1);
}

#[tokio::test]
async fn the_error_record_of_a_call_that_is_given_up_is_not_lost() {
    let (rec, client) = failing_client().await;
    let call = client.get("/y").audit(AuditConfig::new("t")).send();
    // Long after the server hung up, long before the store has the record.
    let _ = tokio::time::timeout(Duration::from_millis(200), call).await;
    settle(&client).await;
    assert_eq!(rec.stored("_response_error.txt").len(), 1);
}

#[tokio::test]
async fn an_auditor_that_panics_on_the_error_record_does_not_panic_the_caller() {
    struct Panics;
    impl Auditor for Panics {
        fn write_audit_data(
            &self,
            path: &str,
            _data: &[u8],
        ) -> BoxFuture<'static, Result<(), APIClientError>> {
            assert!(
                !path.ends_with("_response_error.txt"),
                "the store is broken"
            );
            async { Ok(()) }.boxed()
        }
    }

    let url = raw_server(|s| async move { drop(s) }).await;
    let client = APIClient::new(&url)
        .with_auditor(Arc::new(Panics))
        .retry(crate::RetryPolicy::none())
        .built();
    let sent = client.get("/x").audit(AuditConfig::new("t")).send().await;
    assert!(matches!(sent, Err(APIClientError::Request(_))));
    settle(&client).await;
}

/// A `Cookie` header set by hand replaces the cookies of the store: the record
/// shows what was sent, and no cookie that was not.
#[tokio::test]
async fn the_request_record_has_only_the_cookies_that_were_sent() {
    let server =
        serve(|_, _| Reply::raw(response("200 OK", &[("Set-Cookie", "stored=1")], "ok"))).await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec).built();
    for cookie in [None, None, Some("byhand=2")] {
        let mut call = client.get("/x").audit(AuditConfig::new("t"));
        if let Some(cookie) = cookie {
            call = call.header("cookie", cookie);
        }
        call.send()
            .await
            .expect("send")
            .bytes()
            .await
            .expect("bytes");
        settle(&client).await;
    }
    let requests = rec.stored("_request.txt");
    for (i, (_, record)) in requests.iter().enumerate() {
        let record = String::from_utf8_lossy(record);
        for cookie in ["stored=1", "byhand=2"] {
            assert_eq!(
                record.contains(cookie),
                server.request(i).contains(cookie),
                "{cookie} in the record of request {i}: {record}"
            );
        }
    }
}

/// The attempts of a request share the key of its request record too: the one
/// of the last attempt stays, however slow the write of an earlier one is.
#[tokio::test]
async fn the_request_record_of_the_last_attempt_is_the_last_written() {
    struct FirstSlow(Mutex<Vec<String>>, AtomicBool);
    struct SlowHandle(Arc<FirstSlow>);
    impl Auditor for SlowHandle {
        fn write_audit_data(
            &self,
            path: &str,
            data: &[u8],
        ) -> BoxFuture<'static, Result<(), APIClientError>> {
            let store = self.0.clone();
            let request = path.ends_with("_request.txt");
            let record = String::from_utf8_lossy(data).into_owned();
            async move {
                if request {
                    if !store.1.swap(true, Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(400)).await;
                    }
                    store.0.lock().expect("lock").push(record);
                }
                Ok(())
            }
            .boxed()
        }
    }

    let server = serve(|n, _| {
        if n == 0 {
            let set = [("Set-Cookie", "attempt=1")];
            Reply::raw(response("503 Service Unavailable", &set, "no"))
        } else {
            ok("hello")
        }
    })
    .await;
    let store = Arc::new(FirstSlow(Mutex::default(), AtomicBool::new(false)));
    let retry = crate::RetryPolicy {
        base_delay: Duration::from_millis(1),
        ..crate::RetryPolicy::default()
    };
    let client = APIClient::new(&server.url)
        .with_auditor(Arc::new(SlowHandle(store.clone())))
        .retry(retry)
        .built();
    audited_get(&client, "/x")
        .await
        .bytes()
        .await
        .expect("bytes");
    settle(&client).await;
    let records = store.0.lock().expect("lock").clone();
    assert_eq!(records.len(), 2);
    assert!(records[1].contains("attempt=1"), "{records:?}");
}
