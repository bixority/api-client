use super::*;
#[cfg(feature = "gzip")]
use crate::unit_tests::support::raw::gzip_server;
use crate::unit_tests::support::raw::{BLOCK, raw_server, reply, send_pieces, stalled};
use crate::unit_tests::support::{ok, serve};
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// The caller reads `want` from `url`, and it is stored under `response`
/// whole by a plain write.
async fn stored_as_received(url: &str, limit: Option<u64>, want: &[u8]) {
    let rec = Arc::new(Recorder::default());
    let client = client(url, &rec)
        .audit_body_limit(limit.unwrap_or(4 * 1024 * 1024))
        .built();
    let (got, _) = call_bytes(&client, AuditConfig::new("t")).await;
    assert_eq!(got, want);
    settle(&client).await;
    assert_eq!(rec.stored("_response.txt").len(), 1);
    assert_eq!(rec.stored("_response.txt")[0].1, want);
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
}

#[tokio::test]
async fn a_body_up_to_the_limit_is_stored_as_received() {
    let server = serve(|_, _| ok("0123456789")).await;
    stored_as_received(&server.url, Some(10), b"0123456789").await;
}

/// A chunked body has no `Content-Length`, so an empty one goes through the
/// collector, not through the no-body path.
#[tokio::test]
async fn a_chunked_body_up_to_the_limit_is_stored_under_response() {
    let head = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
    for (body, want) in [
        (&b"5\r\nhello\r\n0\r\n\r\n"[..], &b"hello"[..]),
        (b"0\r\n\r\n", b""),
    ] {
        let url = raw_server(move |s| async move { reply(s, head, body).await }).await;
        stored_as_received(&url, None, want).await;
    }
}

#[cfg(feature = "gzip")]
#[tokio::test]
async fn a_decoded_gzip_body_is_stored_under_response() {
    let url = gzip_server(b"small and decoded").await;
    stored_as_received(&url, None, b"small and decoded").await;
}

#[tokio::test]
async fn a_known_length_body_over_the_limit_is_stored_whole_by_a_streaming_auditor() {
    let body: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    let served = body.clone();
    let url = raw_server(move |s| {
        let served = served.clone();
        async move {
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                served.len()
            );
            reply(s, &head, &served).await;
        }
    })
    .await;
    let rec = Arc::new(Recorder::kept());
    let client = client(&url, &rec).audit_body_limit(1000).built();
    let (got, _) = call_bytes(&client, AuditConfig::new("t")).await;
    assert_eq!(got, body);
    settle(&client).await;
    let streamed = rec.streamed();
    assert_eq!(streamed.len(), 1);
    assert!(streamed[0].0.ends_with("_response.txt"));
    assert!(streamed[0].1 == body, "stored bytes differ");
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
}

#[tokio::test]
async fn an_unknown_length_body_over_the_limit_is_stored_whole_by_a_streaming_auditor() {
    let url = raw_server(|s| send_pieces(s, 40, 1024, Duration::from_millis(1), true)).await;
    let rec = Arc::new(Recorder::kept());
    let client = client(&url, &rec).audit_body_limit(10_000).built();
    let (got, _) = call_bytes(&client, AuditConfig::new("t")).await;
    assert_eq!(got.len(), 40 * 1024);
    settle(&client).await;
    let streamed = rec.streamed();
    assert_eq!(streamed.len(), 1);
    assert!(streamed[0].1 == got, "stored bytes differ");
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
}

#[tokio::test]
async fn an_over_limit_body_is_not_stored_by_an_auditor_that_does_not_stream() {
    const TOTAL: usize = 2 * 1024 * 1024;
    let url = raw_server(|s| send_pieces(s, TOTAL / BLOCK, BLOCK, Duration::ZERO, false)).await;
    let rec = Arc::new(Recorder::default());
    let client = client(&url, &rec).audit_body_limit(64 * 1024).built();
    let (got, _) = call(&client, AuditConfig::new("t")).await;
    assert_eq!(got, TOTAL);
    settle(&client).await;

    assert_eq!(rec.stored("_response.txt").len(), 0);
    let partial = rec.text("_response_partial.txt");
    assert!(partial.starts_with("HTTP/1.1 200 OK\n"), "{partial}");
    assert!(
        partial.ends_with(&format!(
            "[body not audited: over audit_body_limit and the auditor does not stream, {TOTAL} bytes seen]\n"
        )),
        "{partial}"
    );
    // The prefix (up to the limit) and the chunks the writer has not taken
    // yet: not the body. Reserved bytes only; `tests/heap.rs` measures the heap.
    let peak = client.inner.transport.audit.pending().peak();
    assert!(peak < 512 * 1024, "peak {peak} bytes");
}

#[tokio::test]
async fn a_body_the_caller_drops_halfway_gets_only_a_partial_record() {
    // Under the limit (collected) and over it (not streamed).
    for limit in [4 * 1024 * 1024, 1000] {
        let url = raw_server(stalled).await;
        let rec = Arc::new(Recorder::default());
        let client = client(&url, &rec).audit_body_limit(limit).built();
        let resp = audited_get(&client, "/big").await;
        let mut stream = resp.bytes_stream();
        let first = stream.next().await.expect("chunk").expect("ok");
        assert!(!first.is_empty());
        drop(stream);

        settle(&client).await;
        assert_eq!(rec.stored("_response.txt").len(), 0, "limit {limit}");
        let partial = rec.text("_response_partial.txt");
        assert!(partial.starts_with("HTTP/1.1 200 OK\n"), "{partial}");
        assert!(
            partial.ends_with(&format!("[body incomplete: {} bytes seen]\n", first.len())),
            "{partial}"
        );
    }
}

#[tokio::test]
async fn a_streamed_body_the_caller_drops_halfway_stores_nothing_under_response() {
    let url = raw_server(stalled).await;
    let rec = Arc::new(Recorder::kept());
    let client = client(&url, &rec).audit_body_limit(500).built();
    let resp = audited_get(&client, "/big").await;
    let mut stream = resp.bytes_stream();
    let first = stream.next().await.expect("chunk").expect("ok");
    drop(stream);

    settle(&client).await;
    // The stream ended in an error, so the auditor kept nothing.
    assert_eq!(rec.streamed().len(), 0);
    let partial =
        String::from_utf8(rec.stored("_response_partial.txt")[0].1.clone()).expect("utf8");
    assert!(
        partial.ends_with(&format!("[body incomplete: {} bytes seen]\n", first.len())),
        "{partial}"
    );
}

#[tokio::test]
async fn a_large_body_is_streamed_not_held_whole() {
    const TOTAL: usize = 8 * 1024 * 1024;
    let url = raw_server(|s| send_pieces(s, TOTAL / BLOCK, BLOCK, Duration::ZERO, false)).await;
    let rec = Arc::new(Recorder::streaming());
    let client = client(&url, &rec).audit_body_limit(1024 * 1024).built();
    let (got, pieces) = call(&client, AuditConfig::new("t")).await;
    assert_eq!(got, TOTAL);
    assert!(pieces > 1);
    settle(&client).await;
    assert_eq!(rec.total.load(Ordering::SeqCst), TOTAL);
    assert!(rec.pieces.load(Ordering::SeqCst) > 1);
    assert!(
        rec.max_piece.load(Ordering::SeqCst) < 1024 * 1024,
        "a piece of {} bytes",
        rec.max_piece.load(Ordering::SeqCst)
    );
    // The prefix (1 MiB at most) and the pieces the writer has not taken yet:
    // not 8 MiB. Reserved bytes only; `tests/heap.rs` measures the heap.
    let peak = client.inner.transport.audit.pending().peak();
    assert!(peak < 4 * 1024 * 1024, "peak {peak} bytes");
}

/// `audit_body_limit` is capped at `audit_pending_bytes`: a body between
/// the two is not collected, as it could never be held whole.
#[tokio::test]
async fn the_body_limit_is_capped_at_the_audit_budget() {
    let server = serve(|n, _| ok("z".repeat(if n == 0 { 600 } else { 1500 }))).await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec)
        .audit_body_limit(1024 * 1024)
        .audit_pending_bytes(1000)
        .built();
    let (small, _) = call(&client, AuditConfig::new("t")).await;
    let (large, _) = call(&client, AuditConfig::new("t")).await;
    assert_eq!((small, large), (600, 1500));
    settle(&client).await;
    assert_eq!(rec.stored("_response.txt").len(), 1);
    assert_eq!(rec.stored("_response.txt")[0].1.len(), 600);
    assert!(
        rec.text("_response_partial.txt")
            .contains("does not stream, 1500 bytes seen"),
        "the body between the budget and the limit is only counted"
    );
    assert_eq!(client.audit_pending_bytes(), 0);
}

/// A record larger than the whole budget is taken when nothing else is
/// held, so it never waits for room that cannot come. A body larger than
/// the budget is not collected at all (`audit_body_limit` is capped at the
/// budget), so it takes none of it.
#[tokio::test]
async fn a_body_larger_than_the_whole_budget_is_not_collected_and_waits_for_nothing() {
    let body = "y".repeat(500);
    let server = serve(move |_, _| ok(&body)).await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec).audit_pending_bytes(10).built();
    let (got, _) = tokio::time::timeout(
        Duration::from_secs(10),
        call(&client, AuditConfig::new("t")),
    )
    .await
    .expect("waited for room that cannot come");
    assert_eq!(got, 500);
    settle(&client).await;
    assert_eq!(rec.stored("_request.txt").len(), 1);
    assert_eq!(rec.stored("_response.txt").len(), 0);
    assert!(
        rec.text("_response_partial.txt")
            .contains("does not stream, 500 bytes seen"),
        "a body over the capped limit is only counted"
    );
    assert_eq!(client.audit_pending_bytes(), 0);
}

const PRETTY_MAX: usize = 256 * 1024;

/// A compact JSON array of exactly `len` bytes.
fn json_of_len(len: usize) -> Vec<u8> {
    let mut s = String::from("[");
    while s.len() + 2 < len {
        if s.len() > 1 {
            s.push(',');
        }
        s.push('1');
    }
    // Pad with spaces before the closing bracket to hit the exact length.
    while s.len() + 1 < len {
        s.push(' ');
    }
    s.push(']');
    assert_eq!(s.len(), len);
    s.into_bytes()
}

/// Whatever its size, shape and encoding, a response the caller reads is stored
/// as received, never re-rendered.
#[tokio::test]
async fn a_response_is_stored_as_received() {
    let binary: Vec<u8> = (0..PRETTY_MAX + 1000)
        .map(|i| u8::try_from(i % 256).expect("fits"))
        .collect();
    let cases: [(&str, Vec<u8>); 5] = [
        ("json of the pretty limit", json_of_len(PRETTY_MAX)),
        ("json above the pretty limit", json_of_len(PRETTY_MAX + 1)),
        ("small json", br#"{"b":1,"a":[true,null]}"#.to_vec()),
        ("small non-utf8", vec![b'a', 0xff, 0xfe, b'\'', 0x00, b'z']),
        ("large non-utf8", binary),
    ];
    for (name, body) in cases {
        let payload = body.clone();
        let server = serve(move |_, _| ok(&payload)).await;
        let rec = Arc::new(Recorder::default());
        let client = client(&server.url, &rec).built();
        let (got, _) = call_bytes(&client, AuditConfig::new("t")).await;
        settle(&client).await;
        // Compared as flags: a failure must not print the body.
        assert!(got == body, "{name}: the caller's body differs");
        let stored = rec.stored("_response.txt");
        assert!(
            stored.len() == 1 && stored[0].1 == body,
            "{name}: stored {} records",
            stored.len()
        );
    }
}

/// An auditor whose every write of a response body fails; it keeps the other
/// records.
struct Failing {
    records: std::sync::Mutex<Vec<(String, String)>>,
    /// Take the stream to its end before failing.
    take: bool,
}

impl crate::audit::Auditor for Failing {
    fn write_audit_chunks(
        &self,
        path: &str,
        chunks: Vec<bytes::Bytes>,
    ) -> futures::future::BoxFuture<'static, Result<(), crate::APIClientError>> {
        let failed = path.ends_with("_response.txt");
        if !failed {
            let record = String::from_utf8_lossy(&chunks.concat()).into_owned();
            let record = (path.to_owned(), record);
            self.records.lock().expect("lock").push(record);
        }
        Box::pin(async move {
            if failed {
                return Err(std::io::Error::other("the store is full").into());
            }
            Ok(())
        })
    }

    fn streams_bodies(&self, _path: &str) -> bool {
        true
    }

    fn write_audit_stream<'a>(
        &'a self,
        _path: &str,
        mut body: futures::stream::BoxStream<'static, Result<bytes::Bytes, std::io::Error>>,
    ) -> futures::future::BoxFuture<'a, Result<(), crate::APIClientError>> {
        Box::pin(async move {
            while self.take && body.next().await.is_some() {}
            Err(std::io::Error::other("the store is full").into())
        })
    }
}

/// The caller reads the whole body, but the auditor fails to store it: the
/// record says so, and not that the body was incomplete.
#[tokio::test]
async fn a_streamed_body_the_auditor_fails_to_store_is_not_recorded_as_incomplete() {
    for take in [false, true] {
        let url = raw_server(|s| send_pieces(s, 20, 1024, Duration::from_millis(1), true)).await;
        let auditor = Arc::new(Failing {
            records: std::sync::Mutex::default(),
            take,
        });
        let client = APIClient::new(&url)
            .with_auditor(auditor.clone())
            .audit_body_limit(100)
            .built();
        let (got, _) = call(&client, AuditConfig::new("t")).await;
        assert_eq!(got, 20 * 1024);
        settle(&client).await;
        let records = auditor.records.lock().expect("lock").clone();
        let partial = records
            .iter()
            .find(|(path, _)| path.ends_with("_response_partial.txt"))
            .unwrap_or_else(|| panic!("no record of the response (take: {take})"));
        assert!(
            partial.1.contains("[body not stored: the auditor failed"),
            "{}",
            partial.1
        );
    }
}
