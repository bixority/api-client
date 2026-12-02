use super::*;
#[cfg(feature = "gzip")]
use crate::unit_tests::support::raw::gzip_server;
use crate::unit_tests::support::raw::{raw_server, send_pieces};
use crate::unit_tests::support::{Reply, ok, response, serve};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;
use tokio::sync::Notify;

/// How long `send()` took, how long it took with the whole body read, and
/// the body.
async fn timed_call(client: &APIClient) -> (Duration, Duration, usize) {
    let started = Instant::now();
    let resp = audited_get(client, "/timed").await;
    let sent = started.elapsed();
    let body = resp.bytes().await.expect("bytes");
    (sent, started.elapsed(), body.len())
}

#[tokio::test]
async fn the_request_record_is_written_while_the_server_answers() {
    let server =
        serve(|_, _| Reply::After(Duration::from_millis(200), response("200 OK", &[], "ok"))).await;
    let rec = Arc::new(Recorder {
        request_delay: Duration::from_millis(200),
        ..Recorder::default()
    });
    let client = client(&server.url, &rec).built();

    let started = Instant::now();
    let resp = audited_get(&client, "/slow").await;
    let took = started.elapsed();
    assert_eq!(resp.bytes().await.expect("bytes"), "ok");

    assert!(took < Duration::from_millis(350), "took {took:?}");
    client.flush_audit().await;
    assert_eq!(rec.stored("_request.txt").len(), 1);
    assert_eq!(rec.stored("_response.txt").len(), 1);
}

#[tokio::test]
async fn a_blocked_response_write_holds_up_neither_the_call_nor_the_next_one() {
    let server = serve(|_, _| ok("x")).await;
    let gate = Arc::new(Notify::new());
    let rec = Arc::new(Recorder {
        response_gate: Some(gate.clone()),
        ..Recorder::default()
    });
    let client = client(&server.url, &rec).max_concurrent(Some(1)).built();

    // The store blocks every response write; the call still ends, body read
    // and all, and frees the only permit.
    for path in ["/first", "/second"] {
        let body = tokio::time::timeout(Duration::from_secs(3), async {
            client
                .get(path)
                .audit(AuditConfig::new("t"))
                .send()
                .await
                .expect("send")
                .bytes()
                .await
                .expect("bytes")
        })
        .await
        .expect("the call waited for the store");
        assert_eq!(body, "x");
    }
    assert_eq!(server.hits(), 2);
    assert_eq!(rec.stored("_response.txt").len(), 0);

    let flush = client.flush_audit();
    tokio::pin!(flush);
    loop {
        tokio::select! {
            () = &mut flush => break,
            () = tokio::time::sleep(Duration::from_millis(10)) => gate.notify_waiters(),
        }
    }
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
async fn a_slow_request_record_does_not_delay_send() {
    let server = serve(|_, _| ok("x")).await;
    let rec = Arc::new(Recorder {
        request_delay: Duration::from_millis(500),
        ..Recorder::default()
    });
    let client = client(&server.url, &rec).built();
    let (sent, total, _) = timed_call(&client).await;
    assert!(sent < Duration::from_millis(250), "send took {sent:?}");
    assert!(total < Duration::from_millis(250), "total {total:?}");
    settle(&client).await;
    assert_eq!(rec.stored("_request.txt").len(), 1);
    assert_eq!(rec.stored("_response.txt").len(), 1);
}

#[tokio::test]
async fn a_slow_auditor_does_not_slow_the_caller_for_any_kind_of_body() {
    let delay = Duration::from_millis(500);
    // Several pieces each, a few milliseconds apart.
    let known = raw_server(|s| send_pieces(s, 20, 512, Duration::from_millis(2), false)).await;
    let unknown = raw_server(|s| send_pieces(s, 20, 512, Duration::from_millis(2), true)).await;
    for (name, url, limit) in [
        ("known length", &known, 1_000_000),
        ("unknown length", &unknown, 1_000_000),
        // Over the limit, the auditor does not stream.
        ("over the limit", &known, 2000),
    ] {
        let rec = Arc::new(Recorder {
            delay,
            ..Recorder::default()
        });
        let client = client(url, &rec).audit_body_limit(limit).built();
        let (sent, total, len) = timed_call(&client).await;
        assert_eq!(len, 20 * 512, "{name}");
        assert!(sent < delay / 2, "{name}: send took {sent:?}");
        assert!(total < delay / 2, "{name}: total {total:?}");
        settle(&client).await;
    }

    // Over the limit, the auditor streams, and takes a piece in 50 ms.
    let rec = Arc::new(Recorder {
        piece_delay: Duration::from_millis(50),
        delay,
        keep: true,
        ..Recorder::streaming()
    });
    let client = client(&known, &rec).audit_body_limit(2000).built();
    let (sent, total, len) = timed_call(&client).await;
    assert_eq!(len, 20 * 512);
    assert!(sent < delay / 2, "streamed: send took {sent:?}");
    assert!(total < delay / 2, "streamed: total {total:?}");
    // It is behind, and still gets the whole body.
    settle(&client).await;
    let streamed = rec.streamed();
    assert_eq!(streamed.len(), 1);
    assert_eq!(streamed[0].1.len(), 20 * 512);
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
}

/// With room for everything, no caller waits for the store: small, chunked
/// and gzip bodies, several at once, finish in a fraction of the time the
/// store takes for one write, and no reservation had to wait.
#[tokio::test]
async fn with_a_fast_store_concurrent_bodies_never_wait() {
    const CALLERS: usize = 10;
    const STORE: Duration = Duration::from_millis(400);
    let known = serve(|_, _| ok("k".repeat(2000))).await;
    let chunked = raw_server(|s| send_pieces(s, 6, 512, Duration::from_millis(2), true)).await;
    let rec = Arc::new(Recorder {
        delay: STORE,
        ..Recorder::default()
    });
    #[cfg_attr(not(feature = "gzip"), allow(unused_mut))]
    let mut urls = vec![known.url.clone(), chunked];
    #[cfg(feature = "gzip")]
    urls.push(gzip_server(&[b'g'; 3000]).await);
    for url in &urls {
        let client = client(url, &rec).max_concurrent(Some(CALLERS)).built();
        let started = Instant::now();
        let lens = call_all(&client, CALLERS, 30, "stuck").await;
        let took = started.elapsed();
        assert!(lens.iter().all(|n| *n > 0), "{lens:?}");
        // The writes take STORE each; reading the bodies must not.
        assert!(took < STORE / 2, "{url}: took {took:?}");
        // Every request and body was admitted at once.
        assert_eq!(
            client.inner.transport.audit.pending().waited(),
            0,
            "{url}: a reservation waited"
        );
        settle(&client).await;
    }
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
    assert_eq!(rec.stored("_response.txt").len(), urls.len() * CALLERS);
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

#[tokio::test]
async fn flush_audit_returns_only_after_the_request_and_response_are_written() {
    let server = serve(|_, _| ok("body")).await;
    let rec = Arc::new(Recorder {
        delay: Duration::from_millis(500),
        ..Recorder::default()
    });
    let client = client(&server.url, &rec).built();
    let (sent, total, _) = timed_call(&client).await;
    assert!(sent < Duration::from_millis(250), "send took {sent:?}");
    assert!(total < Duration::from_millis(250), "total {total:?}");
    assert_eq!(rec.count(), 0, "records written before the flush");
    settle(&client).await;
    assert_eq!(rec.stored("_request.txt").len(), 1);
    assert_eq!(rec.text("_response.txt"), "body");
}
