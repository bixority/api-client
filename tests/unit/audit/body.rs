//! The body the caller reads: what the audit task is told, and when.

use crate::audit::{self, Budget, Outcome, Piece, Plan, Tee};
use bytes::Bytes;
use futures::{FutureExt, Stream, StreamExt};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

/// A response body of `lens.len()` chunks of the given sizes.
fn body<const N: usize>(
    lens: [usize; N],
) -> impl futures::Stream<Item = reqwest::Result<Bytes>> + Unpin + use<N> {
    futures::stream::iter(lens.into_iter().map(|n| Ok(Bytes::from(vec![b'x'; n]))))
}

type Body = Pin<Box<dyn Stream<Item = reqwest::Result<Bytes>>>>;

/// [`audit::tee`] with the caller's body boxed, to poll it by hand.
fn tee(
    body: impl Stream<Item = reqwest::Result<Bytes>> + Unpin + 'static,
    client: Arc<Budget>,
    promises: Arc<Budget>,
    plan: Plan,
) -> Tee<Body> {
    let Tee { caller, rx } = audit::tee(body, client, promises, plan);
    Tee {
        caller: Box::pin(caller),
        rx,
    }
}

const WAIT: Duration = Duration::from_secs(5);

/// The writer of a body that outgrows the client budget has to be started
/// before the caller waits for room for the first streamed chunk: that room
/// can only come from the writer taking the prefix.
#[tokio::test]
async fn the_stream_outcome_is_sent_before_the_caller_waits_for_streamed_room() {
    let client = Budget::new(100);
    let promises = Budget::new(100);
    let plan = Plan {
        collect: 1000,
        streams: true,
    };
    let mut tee = tee(body([60, 60, 60]), client.clone(), promises, plan);

    assert_eq!(
        tee.caller.next().await.expect("chunk").expect("ok").len(),
        60
    );
    // The second chunk finds no room next to the prefix: the body goes on as a
    // stream and waits for room for it.
    assert!(
        tee.caller.next().now_or_never().is_none(),
        "the caller should be waiting for room"
    );
    let Ok(Outcome::Stream {
        prefix,
        room,
        mut rx,
        ..
    }) = tee.rx.try_recv()
    else {
        panic!("the writer was not started before the caller waited");
    };
    assert_eq!(prefix.len(), 1);
    let room = room.expect("the prefix holds room");
    assert_eq!(room.bytes(), 60);
    assert!(rx.try_recv().is_err(), "nothing is streamed yet");

    // The writer takes the prefix: the room comes back, and the caller goes on.
    drop(room);
    let chunk = tokio::time::timeout(WAIT, tee.caller.next())
        .await
        .expect("the room was not granted")
        .expect("chunk")
        .expect("ok");
    assert_eq!(chunk.len(), 60);
    let Some(Piece::Data { bytes, room }) = rx.recv().await else {
        panic!("the chunk was not streamed");
    };
    assert_eq!(bytes.len(), 60);
    drop(room);
    assert_eq!(
        tokio::time::timeout(WAIT, tee.caller.next())
            .await
            .expect("the room was not granted")
            .expect("chunk")
            .expect("ok")
            .len(),
        60
    );
    assert!(tee.caller.next().await.is_none());
    assert!(matches!(rx.recv().await, Some(Piece::Data { .. })));
    assert!(matches!(rx.recv().await, Some(Piece::End)));
    drop(tee);
    assert_eq!(client.used(), 0);
}

#[tokio::test]
async fn a_body_that_ends_within_the_limit_hands_over_its_prefix_and_room_at_once() {
    let client = Budget::new(1000);
    let promises = Budget::new(1000);
    let plan = Plan {
        collect: 100,
        streams: false,
    };
    let mut tee = tee(body([10, 20, 30]), client.clone(), promises.clone(), plan);

    let mut tee_rx = tee.rx;
    assert_eq!(
        tee.caller.next().await.expect("chunk").expect("ok").len(),
        10
    );
    // Nothing is sent per chunk.
    assert!(tee_rx.try_recv().is_err());
    // The promise is held while the body collects, and the room of what was read.
    assert_eq!(promises.used(), 100);
    assert_eq!(client.used(), 10);
    while tee.caller.next().await.is_some() {}

    let Ok(Outcome::Ended {
        prefix,
        room,
        seen,
        span,
    }) = tee_rx.try_recv()
    else {
        panic!("the end was not reported");
    };
    assert_eq!(prefix.iter().map(Bytes::len).sum::<usize>(), 60);
    assert_eq!(
        room.as_ref().map(crate::audit::Reservation::bytes),
        Some(60)
    );
    assert_eq!(seen, 60);
    assert!(span.ms().is_some());
    // The promise went with the end; the room stays with the prefix.
    assert_eq!(promises.used(), 0);
    assert_eq!(client.used(), 60);
    drop(room);
    assert_eq!(client.used(), 0);
}

#[tokio::test]
async fn a_body_dropped_halfway_reports_what_the_caller_read() {
    let client = Budget::new(1000);
    let promises = Budget::new(1000);
    let plan = Plan {
        collect: 100,
        streams: false,
    };
    let mut tee = tee(body([10, 20, 30]), client.clone(), promises.clone(), plan);

    tee.caller.next().await.expect("chunk").expect("ok");
    tee.caller.next().await.expect("chunk").expect("ok");
    drop(tee.caller);

    let Ok(Outcome::Incomplete { seen, .. }) = tee.rx.try_recv() else {
        panic!("the drop was not reported");
    };
    assert_eq!(seen, 30);
    // What it held is back.
    assert_eq!(client.used(), 0);
    assert_eq!(promises.used(), 0);
}

#[tokio::test]
async fn a_body_dropped_before_its_first_chunk_reports_nothing_seen() {
    let client = Budget::new(1000);
    let plan = Plan {
        collect: 100,
        streams: true,
    };
    let tee = tee(body([10]), client, Budget::new(1000), plan);
    let mut rx = tee.rx;
    drop(tee.caller);
    let Ok(Outcome::Incomplete { seen, .. }) = rx.try_recv() else {
        panic!("the drop was not reported");
    };
    assert_eq!(seen, 0);
}

#[tokio::test]
async fn a_body_over_the_limit_that_is_not_streamed_gives_back_its_room_at_once() {
    let client = Budget::new(1000);
    let promises = Budget::new(1000);
    let plan = Plan {
        collect: 25,
        streams: false,
    };
    let mut tee = tee(
        body([10, 10, 10, 10]),
        client.clone(),
        promises.clone(),
        plan,
    );

    tee.caller.next().await.expect("chunk").expect("ok");
    tee.caller.next().await.expect("chunk").expect("ok");
    assert_eq!(client.used(), 20);
    // The third chunk is over the limit: what was collected is dropped.
    tee.caller.next().await.expect("chunk").expect("ok");
    assert_eq!(client.used(), 0);
    assert_eq!(promises.used(), 0);
    // Nothing is told until the end.
    assert!(tee.rx.try_recv().is_err());
    while tee.caller.next().await.is_some() {}
    let Ok(Outcome::Discarded { seen, .. }) = tee.rx.try_recv() else {
        panic!("the end was not reported");
    };
    assert_eq!(seen, 40);
}

#[tokio::test]
async fn a_body_dropped_after_the_limit_without_streaming_is_incomplete() {
    let client = Budget::new(1000);
    let plan = Plan {
        collect: 5,
        streams: false,
    };
    let mut tee = tee(body([10, 10]), client, Budget::new(1000), plan);
    tee.caller.next().await.expect("chunk").expect("ok");
    drop(tee.caller);
    let Ok(Outcome::Incomplete { seen, .. }) = tee.rx.try_recv() else {
        panic!("the drop was not reported");
    };
    assert_eq!(seen, 10);
}

/// A streamed body dropped halfway only closes its channel, after the pieces
/// it has sent.
#[tokio::test]
async fn a_streamed_body_dropped_halfway_closes_its_channel_without_an_end() {
    let client = Budget::new(1000);
    let plan = Plan {
        collect: 5,
        streams: true,
    };
    let mut tee = tee(body([10, 10, 10]), client.clone(), Budget::new(1000), plan);
    tee.caller.next().await.expect("chunk").expect("ok");
    tee.caller.next().await.expect("chunk").expect("ok");
    drop(tee.caller);
    let Ok(Outcome::Stream { prefix, mut rx, .. }) = tee.rx.try_recv() else {
        panic!("the body was not streamed");
    };
    assert_eq!(prefix.len(), 0);
    assert!(matches!(rx.recv().await, Some(Piece::Data { .. })));
    assert!(matches!(rx.recv().await, Some(Piece::Data { .. })));
    assert!(rx.recv().await.is_none());
}

/// A body that holds nothing yet waits in the line like anyone else; only one
/// that holds a prefix goes ahead of it.
#[tokio::test]
async fn the_first_chunk_does_not_pass_a_reservation_that_waits() {
    let client = Budget::new(100);
    let held = client.try_reserve(100).expect("fits");
    let mut first = Box::pin(client.reserve(60));
    assert!((&mut first).now_or_never().is_none());
    let plan = Plan {
        collect: 100,
        streams: false,
    };
    let mut tee = tee(body([60]), client.clone(), Budget::new(100), plan);
    assert!(tee.caller.next().now_or_never().is_none());

    drop(held);
    let first = first.now_or_never().expect("the chunk went first");
    assert!(tee.caller.next().now_or_never().is_none());
    drop(first);
    let chunk = tee.caller.next().now_or_never().expect("room");
    assert_eq!(chunk.expect("chunk").expect("ok").len(), 60);
}
