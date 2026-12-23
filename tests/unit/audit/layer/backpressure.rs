use super::*;
use crate::unit_tests::support::raw::{BLOCK, raw_server, reply, send_pieces};
use crate::unit_tests::support::{ok, serve};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use tokio::sync::Notify;

/// A body that holds a prefix and needs room for its next chunk is not
/// kept waiting behind a reservation that needs that prefix given back (a
/// request record here), which only the body's end does. The auditor does
/// not stream, so the body is collected whole.
#[tokio::test]
async fn a_growing_body_is_not_kept_behind_a_request_record_that_needs_its_prefix() {
    let conns = Arc::new(AtomicUsize::new(0));
    let url = raw_server(move |s| {
        let nth = conns.fetch_add(1, Ordering::SeqCst);
        async move {
            if nth == 0 {
                send_pieces(s, 8, 256, Duration::from_millis(100), true).await;
            } else {
                let head = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n";
                reply(s, head, b"ok").await;
            }
        }
    })
    .await;
    let rec = Arc::new(Recorder::default());
    let client = client(&url, &rec)
        .audit_body_limit(4096)
        .audit_pending_bytes(4096)
        .built();
    let download = tokio::spawn({
        let client = client.clone();
        async move { call(&client, AuditConfig::new("t")).await.0 }
    });
    // The download holds 1024 bytes; the record of the upload (about
    // 3.6 KB) does not fit in the 3072 left, so it waits in line.
    tokio::time::sleep(Duration::from_millis(350)).await;
    let upload = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .post("/up")
                .body(vec![b'x'; 3500])
                .audit(AuditConfig::new("u"))
                .send()
                .await
                .expect("send")
                .bytes()
                .await
                .expect("bytes")
                .len()
        }
    });
    let (down, up) = tokio::time::timeout(Duration::from_secs(10), async {
        (download.await.expect("task"), upload.await.expect("task"))
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "a growing body waited behind a record that needs its prefix: used {}",
            client.audit_pending_bytes()
        )
    });
    assert_eq!((down, up), (8 * 256, 2));
    settle(&client).await;
    let mut lens: Vec<usize> = rec
        .stored("_response.txt")
        .iter()
        .map(|(_, body)| body.len())
        .collect();
    lens.sort_unstable();
    assert_eq!(lens, vec![2, 8 * 256], "both bodies stored whole");
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
}

/// With a client-wide budget that has no room for a body chunk, a body
/// over the limit for an auditor that does not stream is still a
/// configuration fact: the chunks it would not use take no budget, so the
/// caller does not wait for any.
async fn over_limit_in_a_small_budget(chunked: bool) {
    let url = raw_server(move |s| send_pieces(s, 5, 1024, Duration::from_millis(1), chunked)).await;
    let rec = Arc::new(Recorder::default());
    // Room for the request record and the collected 100 bytes, none for
    // the rest of the body.
    let client = client(&url, &rec)
        .audit_body_limit(100)
        .audit_pending_bytes(200)
        .built();
    let (got, _) = call(&client, AuditConfig::new("t")).await;
    assert_eq!(got, 5 * 1024);
    settle(&client).await;
    assert_eq!(rec.stored("_request.txt").len(), 1);
    assert_eq!(rec.stored("_response.txt").len(), 0);
    let partial = rec.text("_response_partial.txt");
    assert!(
        partial.ends_with(
            "[body not audited: over audit_body_limit and the auditor does not stream, 5120 bytes seen]\n"
        ),
        "{partial}"
    );
}

#[tokio::test]
async fn an_unknown_length_over_limit_body_does_not_wait_in_a_small_budget() {
    over_limit_in_a_small_budget(true).await;
}

#[tokio::test]
async fn a_known_length_over_limit_body_does_not_wait_in_a_small_budget() {
    over_limit_in_a_small_budget(false).await;
}

/// The promises of bodies being collected are as large as the budget, so one
/// that is read slowly does not keep the next from starting.
#[tokio::test]
async fn a_body_read_halfway_does_not_keep_the_next_one_from_starting() {
    let url = raw_server(|s| send_pieces(s, 2, 100, Duration::ZERO, true)).await;
    let rec = Arc::new(Recorder::default());
    let client = client(&url, &rec).audit_body_limit(1000).built();
    let mut halfway = audited_get(&client, "/1")
        .await
        .bytes_stream()
        .expect("stream");
    assert!(halfway.next().await.is_some());

    let next = tokio::time::timeout(Duration::from_secs(5), call(&client, AuditConfig::new("t")));
    assert_eq!(next.await.expect("the second body waited").0, 200);
    drop(halfway);
    settle(&client).await;
}

/// The deadlock guard. A body of unknown length reserves the room it may
/// need whole before its first chunk reaches the caller; reserved chunk by
/// chunk instead, bodies half read would hold the budget while their
/// callers wait for each other, and none would ever end. The budget here
/// holds two bodies of the limit, the callers twelve.
#[tokio::test]
async fn bodies_of_unknown_length_that_do_not_fit_together_all_complete() {
    const CALLERS: usize = 12;
    const PIECES: usize = 8;
    const SIZE: usize = 1024;
    let url = raw_server(|s| send_pieces(s, PIECES, SIZE, Duration::from_millis(5), true)).await;
    let rec = Arc::new(Recorder {
        delay: Duration::from_millis(30),
        ..Recorder::default()
    });
    let client = client(&url, &rec)
        .max_concurrent(Some(CALLERS))
        .audit_body_limit((PIECES * SIZE) as u64)
        .audit_pending_bytes(20_000)
        .built();

    let lens = call_all(
        &client,
        CALLERS,
        20,
        "the bodies waited for each other: a deadlock",
    )
    .await;
    assert!(lens.iter().all(|n| *n == PIECES * SIZE), "{lens:?}");
    settle(&client).await;
    assert_eq!(rec.stored("_request.txt").len(), CALLERS);
    assert_eq!(rec.stored("_response.txt").len(), CALLERS);
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
    let peak = client.inner.transport.audit.pending().peak();
    assert!(peak <= 20_000, "peak {peak} bytes");
}

/// The same guard with an auditor that streams, so bodies of unknown
/// length that outgrow their room are streamed while others collect.
#[tokio::test]
async fn collecting_and_streamed_bodies_that_do_not_fit_together_all_complete() {
    const CALLERS: usize = 12;
    let url = raw_server(|s| send_pieces(s, 16, 1024, Duration::from_millis(3), true)).await;
    let rec = Arc::new(Recorder {
        piece_delay: Duration::from_millis(2),
        keep: true,
        ..Recorder::streaming()
    });
    let client = client(&url, &rec)
        .max_concurrent(Some(CALLERS))
        .audit_body_limit(8 * 1024)
        .audit_pending_bytes(20_000)
        .built();

    let lens = call_all(
        &client,
        CALLERS,
        20,
        "the bodies waited for each other: a deadlock",
    )
    .await;
    assert!(lens.iter().all(|n| *n == 16 * 1024), "{lens:?}");
    settle(&client).await;
    let streamed = rec.streamed();
    assert_eq!(streamed.len(), CALLERS);
    assert!(streamed.iter().all(|(_, b)| b.len() == 16 * 1024));
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
}

/// `callers` concurrent calls, each reading `pieces` chunks of `size`
/// bytes `gap` apart, with a streaming store that keeps what it gets. All
/// must end and be stored whole (a deadlock would hit the timeout).
async fn overflowing_bodies_all_complete(
    callers: usize,
    pieces: usize,
    size: usize,
    gap: Duration,
    limit: u64,
    pending: u64,
) {
    let url = raw_server(move |s| send_pieces(s, pieces, size, gap, true)).await;
    let rec = Arc::new(Recorder::kept());
    let client = client(&url, &rec)
        .max_concurrent(Some(callers))
        .audit_body_limit(limit)
        .audit_pending_bytes(pending)
        .built();
    let lens = call_all(
        &client,
        callers,
        10,
        "a body waited for room that only its own prefix held: a deadlock",
    )
    .await;
    assert!(lens.iter().all(|n| *n == pieces * size), "{lens:?}");
    settle(&client).await;
    let streamed = rec.streamed();
    assert_eq!(streamed.len(), callers);
    assert!(streamed.iter().all(|(_, b)| b.len() == pieces * size));
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
}

/// The first chunk past the limit needs room, and the room is held by the
/// prefix of the same body: the writer has to start before the wait.
#[tokio::test]
async fn a_body_that_outgrows_a_budget_of_its_own_size_is_streamed_whole() {
    overflowing_bodies_all_complete(1, 4, 512, Duration::ZERO, 1000, 1000).await;
}

#[tokio::test]
async fn a_body_that_outgrows_a_budget_smaller_than_the_limit_is_streamed_whole() {
    overflowing_bodies_all_complete(1, 16, 1024, Duration::ZERO, 8 * 1024, 4 * 1024).await;
}

#[tokio::test]
async fn bodies_that_outgrow_the_budget_together_are_all_streamed_whole() {
    let gap = Duration::from_millis(100);
    overflowing_bodies_all_complete(4, 4, 512, gap, 1000, 4400).await;
    let gap = Duration::from_millis(5);
    overflowing_bodies_all_complete(2, 16, 1024, gap, 8 * 1024, 16 * 1024).await;
    overflowing_bodies_all_complete(3, 16, 1024, gap, 8 * 1024, 24 * 1024).await;
}

/// A body read slowly holds what it has received, not the limit: with a
/// streaming store, slow bodies of unknown length do not make a fast one
/// wait for room, though the limit of each would fill the budget.
#[tokio::test]
async fn slow_bodies_of_unknown_length_do_not_hold_the_limit_against_a_fast_one() {
    const SLOW: usize = 4;
    let connections = Arc::new(AtomicUsize::new(0));
    let url = raw_server(move |s| {
        let nth = connections.fetch_add(1, Ordering::SeqCst);
        async move {
            if nth < SLOW {
                send_pieces(s, 8, 256, Duration::from_millis(250), true).await;
            } else {
                send_pieces(s, 4, 256, Duration::from_millis(2), true).await;
            }
        }
    })
    .await;
    let rec = Arc::new(Recorder::kept());
    let client = client(&url, &rec)
        .max_concurrent(Some(16))
        .audit_body_limit(64 * 1024)
        .audit_pending_bytes(SLOW as u64 * 64 * 1024)
        .built();
    let slow = spawn_calls(&client, SLOW);
    // The slow ones have started and each has read a piece.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let started = Instant::now();
    let (got, _) = tokio::time::timeout(
        Duration::from_secs(10),
        call(&client, AuditConfig::new("t")),
    )
    .await
    .expect("stuck");
    let took = started.elapsed();
    assert_eq!(got, 4 * 256);
    assert!(
        took < Duration::from_millis(800),
        "the fast body waited {took:?} for the slow ones"
    );
    for task in slow {
        assert_eq!(task.await.expect("task"), 8 * 256);
    }
    settle(&client).await;
    assert_eq!(client.inner.transport.audit.pending().waited(), 0);
    assert_eq!(rec.stored("_response.txt").len(), SLOW + 1);
}

/// A store that does not take bytes stops the caller once the room for
/// them is full, and loses nothing when it starts again.
#[tokio::test]
async fn a_full_budget_makes_a_streamed_body_wait_for_the_store_and_nothing_is_lost() {
    const TOTAL: usize = 512 * 1024;
    let url = raw_server(|s| send_pieces(s, TOTAL / BLOCK, BLOCK, Duration::ZERO, false)).await;
    let gate = Arc::new(Notify::new());
    let rec = Arc::new(Recorder {
        gate: Some(gate.clone()),
        keep: true,
        ..Recorder::streaming()
    });
    let client = client(&url, &rec)
        .audit_body_limit(1000)
        .audit_pending_bytes(128 * 1024)
        .built();

    let reading = tokio::spawn({
        let client = client.clone();
        async move { call(&client, AuditConfig::new("t")).await.0 }
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !reading.is_finished(),
        "the caller did not wait for the store"
    );
    // It is held for room, not for the network: only what fits was read.
    let held = client.audit_pending_bytes();
    assert!(held > 0, "the pending bytes are not reported");
    assert!(held <= 128 * 1024 + 64 * 1024, "held {held} bytes");

    gate.notify_one();
    let got = tokio::time::timeout(Duration::from_secs(10), reading)
        .await
        .expect("the caller did not go on")
        .expect("task");
    assert_eq!(got, TOTAL);
    settle(&client).await;
    let streamed = rec.streamed();
    assert_eq!(streamed.len(), 1);
    assert!(
        streamed[0].1.len() == TOTAL,
        "stored {}",
        streamed[0].1.len()
    );
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
}

/// A slow streaming store, several large bodies, small buffers: every
/// body is stored whole, none given up, and no audit byte is left.
#[tokio::test]
async fn a_slow_store_with_large_bodies_stores_everything() {
    const CALLERS: usize = 4;
    const TOTAL: usize = 768 * 1024;
    const PIECE: Duration = Duration::from_millis(4);
    let url = raw_server(|s| send_pieces(s, TOTAL / BLOCK, BLOCK, Duration::ZERO, true)).await;
    let rec = Arc::new(Recorder {
        piece_delay: PIECE,
        keep: true,
        ..Recorder::streaming()
    });
    let client = client(&url, &rec)
        .max_concurrent(Some(CALLERS))
        .audit_body_limit(64 * 1024)
        .audit_pending_bytes(512 * 1024)
        .built();

    let started = Instant::now();
    let lens = call_all(&client, CALLERS, 30, "callers stuck").await;
    let took = started.elapsed();
    assert!(lens.iter().all(|n| *n == TOTAL), "{lens:?}");
    settle(&client).await;
    let streamed = rec.streamed();
    assert_eq!(streamed.len(), CALLERS);
    assert!(streamed.iter().all(|(_, b)| b.len() == TOTAL));
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
    assert_eq!(rec.total.load(Ordering::SeqCst), CALLERS * TOTAL);

    // The callers are slowed to the store's rate, no more and no less:
    // the writers take a piece each PIECE, in parallel, and the budget
    // holds only a part of each body.
    let pieces = rec.pieces.load(Ordering::SeqCst) / CALLERS;
    let store = PIECE * u32::try_from(pieces).expect("pieces");
    assert!(
        took >= store / 2,
        "the caller did not wait for the store: {took:?} against {store:?}"
    );
    assert!(
        took <= store + Duration::from_secs(2),
        "slower than the store: {took:?} against {store:?}"
    );
}

/// With room for one record at a time, the request record of the next
/// call waits in `send()` until the store has written the one before.
#[tokio::test]
async fn a_full_budget_holds_a_request_until_the_store_has_made_room() {
    let server = serve(|_, _| ok("x")).await;
    let rec = Arc::new(Recorder {
        request_delay: Duration::from_millis(300),
        ..Recorder::default()
    });
    let client = client(&server.url, &rec).audit_pending_bytes(1).built();

    let sends = (0..2).map(|i| {
        let client = client.clone();
        async move {
            let started = Instant::now();
            let resp = audited_get(&client, format!("/n{i}")).await;
            let sent = started.elapsed();
            assert_eq!(resp.bytes().await.expect("bytes"), "x");
            sent
        }
    });
    let times = tokio::time::timeout(Duration::from_secs(10), futures::future::join_all(sends))
        .await
        .expect("stuck");
    let slowest = times.into_iter().max().expect("two calls");
    assert!(
        slowest >= Duration::from_millis(250),
        "send took {slowest:?}"
    );
    settle(&client).await;
    assert_eq!(rec.stored("_request.txt").len(), 2);
    assert_eq!(rec.stored("_response.txt").len(), 2);
}

/// A caller that stops polling a body that waits for room, but keeps it
/// (a `timeout` or a `select!` branch that lost), holds up nobody else:
/// once the store has made room, every other call goes on. The budget is
/// smaller than the pieces the server's reads grow to, which are cut so that
/// the kept body is granted at most half of it.
#[tokio::test]
async fn a_body_kept_but_not_polled_while_it_waits_for_room_blocks_no_other_call() {
    const TOTAL: usize = 512 * 1024;
    let url = raw_server(|s| send_pieces(s, TOTAL / BLOCK, BLOCK, Duration::ZERO, false)).await;
    let gate = Arc::new(Notify::new());
    let rec = Arc::new(Recorder {
        gate: Some(gate.clone()),
        keep: true,
        ..Recorder::streaming()
    });
    let client = client(&url, &rec)
        .audit_body_limit(1000)
        .audit_pending_bytes(32 * 1024)
        .built();

    let resp = audited_get(&client, "/big").await;
    let mut stream = resp.bytes_stream().expect("stream");
    let mut got = 0;
    // Read until the body waits for room: the store is closed.
    while let Ok(piece) = tokio::time::timeout(Duration::from_millis(300), stream.next()).await {
        got += piece.expect("some").expect("ok").len();
    }
    assert!(got < TOTAL, "the body did not wait for the store");
    // The store opens and takes everything queued; the body is not polled.
    gate.notify_one();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let other = tokio::time::timeout(
        Duration::from_secs(5),
        client.get("/other").audit(AuditConfig::new("t")).send(),
    )
    .await
    .expect("a call waited for a body that nobody polls")
    .expect("send");
    drop(other);

    // The kept body is still whole when it is read on.
    while let Some(piece) = stream.next().await {
        got += piece.expect("ok").len();
    }
    assert_eq!(got, TOTAL);
    drop(stream);
    settle(&client).await;
    assert!(rec.streamed().iter().any(|(_, b)| b.len() == TOTAL));
}

/// Bodies of unknown length that are open together do not make `send()`
/// wait: what they promise holds no memory, and a body that has to wait
/// for its promise (the budget has room for two) holds nothing and delays
/// nobody's request. Nothing is lost: all of them are stored.
#[tokio::test]
async fn idle_bodies_of_unknown_length_do_not_stall_send_for_other_calls() {
    const LIMIT: u64 = 8 * 1024;
    let connections = Arc::new(AtomicUsize::new(0));
    let url = raw_server(move |s| {
        let nth = connections.fetch_add(1, Ordering::SeqCst);
        async move {
            if nth < 3 {
                // Three trickling bodies: two promises fit the budget.
                send_pieces(s, 6, 100, Duration::from_millis(150), true).await;
            } else {
                send_pieces(s, 1, 100, Duration::ZERO, false).await;
            }
        }
    })
    .await;
    let rec = Arc::new(Recorder::default());
    let client = client(&url, &rec)
        .audit_body_limit(LIMIT)
        .audit_pending_bytes(2 * LIMIT)
        .built();
    let trickling = spawn_calls(&client, 3);
    // Two of them promised the whole budget and read; the third waits.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let started = Instant::now();
    let resp = tokio::time::timeout(
        Duration::from_secs(5),
        client.get("/n").audit(AuditConfig::new("t")).send(),
    )
    .await
    .expect("send stuck behind the bodies")
    .expect("send");
    let sent = started.elapsed();
    assert!(
        sent < Duration::from_millis(250),
        "send waited {sent:?} for bodies that hold almost nothing"
    );
    // Its own body waits for a promise like the third one, and is read
    // once the first two have ended.
    assert_eq!(resp.bytes().await.expect("bytes").len(), 100);
    for task in trickling {
        assert_eq!(task.await.expect("task"), 6 * 100);
    }
    settle(&client).await;
    assert_eq!(rec.stored("_response.txt").len(), 4);
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
}

/// With a streaming auditor, bodies within the limit that find the budget
/// full are not turned into streamed writes (which no write limit counts):
/// they wait for room and are written as records, within the limit.
#[tokio::test]
async fn a_full_budget_does_not_turn_small_bodies_into_uncounted_streams() {
    const CALLERS: usize = 24;
    let url = raw_server(|s| send_pieces(s, 1, 2048, Duration::ZERO, true)).await;
    let rec = Arc::new(Recorder {
        delay: Duration::from_millis(40),
        keep: true,
        ..Recorder::streaming()
    });
    let client = client(&url, &rec)
        .max_concurrent(Some(CALLERS))
        .audit_write_limit(Some(2))
        .audit_pending_bytes(6 * 1024)
        .built();
    let lens = call_all(&client, CALLERS, 20, "stuck").await;
    assert!(lens.iter().all(|n| *n == 2048), "{lens:?}");
    settle(&client).await;
    assert_eq!(rec.streamed().len(), 0, "bodies were streamed under load");
    assert_eq!(rec.stored("_response.txt").len(), CALLERS);
    assert_eq!(rec.stored("_response_partial.txt").len(), 0);
}
