use super::*;
#[cfg(feature = "gzip")]
use crate::unit_tests::support::raw::gzip_server;
use crate::unit_tests::support::raw::{raw_server, send_pieces};
use crate::unit_tests::support::{Reply, ok, serve};
use futures::FutureExt;
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// `calls`, made while the store is blocked: they must end, bodies read and
/// all, with nothing stored. Then the store is opened, and every record comes.
async fn while_blocked<T>(client: &APIClient, rec: &Recorder, calls: impl Future<Output = T>) -> T {
    let got = tokio::time::timeout(Duration::from_secs(10), calls)
        .await
        .expect("a call waited for the store");
    assert!(rec.all("").is_empty(), "the store was not blocked");
    assert!(
        client.flush_audit().now_or_never().is_none(),
        "flush_audit did not wait for the records"
    );
    rec.open();
    settle(client).await;
    got
}

/// The length of the body of an audited `GET`.
async fn body_len(client: &APIClient, path: &str) -> usize {
    let resp = audited_get(client, path).await;
    resp.bytes().await.expect("bytes").len()
}

#[tokio::test]
async fn the_request_record_is_written_while_the_server_answers() {
    let rec = Arc::new(Recorder::default());
    let stored = rec.clone();
    // The server answers only once the request record is stored.
    let url = raw_server(move |s| {
        let rec = stored.clone();
        async move {
            while rec.stored("_request.txt").is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            send_pieces(s, 1, 2, Duration::ZERO, false).await;
        }
    })
    .await;
    let client = client(&url, &rec).built();
    let len = tokio::time::timeout(Duration::from_secs(10), body_len(&client, "/slow"))
        .await
        .expect("the request record waited for the response");
    assert_eq!(len, 2);
    settle(&client).await;
    assert_eq!(rec.stored("_response.txt").len(), 1);
}

#[tokio::test]
async fn a_blocked_store_holds_up_neither_the_call_nor_the_next_one() {
    let server = serve(|_, _| ok("x")).await;
    let rec = Arc::new(Recorder::blocked());
    let client = client(&server.url, &rec).max_concurrent(Some(1)).built();

    // Each call frees the only permit when its body has been read.
    while_blocked(&client, &rec, async {
        assert_eq!(body_len(&client, "/first").await, 1);
        assert_eq!(body_len(&client, "/second").await, 1);
    })
    .await;
    assert_eq!(rec.stored("_request.txt").len(), 2);
    assert_eq!(rec.stored("_response.txt").len(), 2);
}

#[tokio::test]
async fn the_audit_write_limit_bounds_the_writes_in_flight() {
    let server = serve(|_, _| ok("x")).await;
    let rec = Arc::new(Recorder {
        delay: Duration::from_millis(40),
        ..Recorder::default()
    });
    let client = client(&server.url, &rec)
        .max_concurrent(Some(8))
        .audit_write_limit(Some(1))
        .built();

    fetch_all(&client, 4).await;
    client.flush_audit().await;

    assert_eq!(rec.count(), 8);
    assert_eq!(rec.max_in_flight.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn without_a_limit_writes_overlap() {
    let server = serve(|_, _| ok("x")).await;
    let rec = Arc::new(Recorder {
        delay: Duration::from_millis(100),
        ..Recorder::default()
    });
    let client = client(&server.url, &rec)
        .max_concurrent(Some(8))
        .audit_write_limit(None)
        .built();

    fetch_all(&client, 4).await;
    client.flush_audit().await;
    assert!(rec.max_in_flight.load(Ordering::SeqCst) > 1);
}

#[tokio::test]
async fn a_blocked_store_does_not_slow_the_caller_for_any_kind_of_body() {
    // Several pieces each, a few milliseconds apart.
    let known = raw_server(|s| send_pieces(s, 20, 512, Duration::from_millis(2), false)).await;
    let unknown = raw_server(|s| send_pieces(s, 20, 512, Duration::from_millis(2), true)).await;
    for (name, url, limit, streams) in [
        ("known length", &known, 1_000_000, false),
        ("unknown length", &unknown, 1_000_000, false),
        ("over the limit, not streamed", &known, 2000, false),
        ("over the limit, streamed", &known, 2000, true),
    ] {
        let rec = Arc::new(Recorder {
            streams,
            keep: true,
            ..Recorder::blocked()
        });
        let client = client(url, &rec).audit_body_limit(limit).built();
        let len = while_blocked(&client, &rec, body_len(&client, "/b")).await;
        assert_eq!(len, 20 * 512, "{name}");
        // A streamed body is behind, and still gets there whole.
        let streamed: Vec<usize> = rec.streamed().iter().map(|(_, b)| b.len()).collect();
        assert_eq!(streamed, vec![20 * 512; usize::from(streams)], "{name}");
        let partial = usize::from(limit == 2000 && !streams);
        assert_eq!(rec.stored("_response_partial.txt").len(), partial, "{name}");
    }
}

/// With room for everything, no caller waits for the store: small, chunked
/// and gzip bodies, several at once, end while it is blocked, and no
/// reservation had to wait.
#[tokio::test]
async fn with_room_for_everything_concurrent_bodies_never_wait() {
    const CALLERS: usize = 10;
    let known = serve(|_, _| ok("k".repeat(2000))).await;
    let chunked = raw_server(|s| send_pieces(s, 6, 512, Duration::from_millis(2), true)).await;
    #[cfg_attr(not(feature = "gzip"), allow(unused_mut))]
    let mut urls = vec![known.url.clone(), chunked];
    #[cfg(feature = "gzip")]
    urls.push(gzip_server(&[b'g'; 3000]).await);
    for url in &urls {
        let rec = Arc::new(Recorder::blocked());
        let client = client(url, &rec).max_concurrent(Some(CALLERS)).built();
        let lens = while_blocked(&client, &rec, call_all(&client, CALLERS, 10, "stuck")).await;
        assert!(lens.iter().all(|n| *n > 0), "{lens:?}");
        // Every request and body was admitted at once.
        assert_eq!(
            client.inner.transport.audit.pending().waited(),
            0,
            "{url}: a reservation waited"
        );
        assert_eq!(rec.stored("_response.txt").len(), CALLERS);
    }
}

#[tokio::test]
async fn a_body_held_unread_takes_no_audit_write_slot() {
    let server = serve(|_, req| {
        if req.contains("/held") {
            Reply::raw(format!(
                "HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\nConnection: close\r\n\r\n{}",
                "a".repeat(1000)
            ))
        } else {
            ok("ok")
        }
    })
    .await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec)
        .audit_body_limit(1000)
        .audit_write_limit(Some(1))
        .built();

    // The response stays open: its body is neither read nor dropped.
    let held = audited_get(&client, "/held").await;

    // With one write slot, another call still stores both its records.
    tokio::time::timeout(Duration::from_secs(3), async {
        audited_get(&client, "/two")
            .await
            .bytes()
            .await
            .expect("bytes");
        while rec.stored("_response.txt").is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the second call waited for a write slot");
    assert_eq!(rec.stored("_response.txt").len(), 1);
    drop(held);
    settle(&client).await;
}
