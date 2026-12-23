use crate::APIClientError;
use crate::audit::{Auditor, BackgroundAuditor, BackgroundOptions};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

/// The store behind the background auditor.
#[derive(Default)]
struct Inner {
    /// Every write takes a permit from this when set.
    gate: Option<Arc<Semaphore>>,
    delay: Duration,
    written: Mutex<Vec<String>>,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    streamed: AtomicBool,
}

impl Inner {
    fn count(&self) -> usize {
        self.written.lock().expect("lock").len()
    }
}

/// An inner store that waits for a permit of `gate` for every write.
fn gated(gate: &Arc<Semaphore>) -> Arc<Inner> {
    Arc::new(Inner {
        gate: Some(gate.clone()),
        ..Inner::default()
    })
}

struct InnerHandle(Arc<Inner>);

impl Auditor for InnerHandle {
    fn write_audit_data(
        &self,
        path: &str,
        _data: &[u8],
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        let inner = self.0.clone();
        let path = path.to_owned();
        async move {
            let now = inner.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            inner.max_in_flight.fetch_max(now, Ordering::SeqCst);
            if let Some(gate) = &inner.gate {
                gate.acquire().await.expect("open").forget();
            }
            tokio::time::sleep(inner.delay).await;
            inner.written.lock().expect("lock").push(path);
            inner.in_flight.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        }
        .boxed()
    }

    fn streams_bodies(&self, path: &str) -> bool {
        path.starts_with("streams/")
    }

    fn write_audit_stream<'a>(
        &'a self,
        _path: &str,
        mut body: futures::stream::BoxStream<'static, Result<Bytes, std::io::Error>>,
    ) -> BoxFuture<'a, Result<(), APIClientError>> {
        async move {
            while let Some(piece) = body.next().await {
                piece?;
            }
            self.0.streamed.store(true, Ordering::SeqCst);
            Ok(())
        }
        .boxed()
    }
}

fn small_queue() -> BackgroundOptions {
    BackgroundOptions {
        queue_bytes: 100,
        writers: 1,
        ..BackgroundOptions::default()
    }
}

fn background(inner: &Arc<Inner>, options: BackgroundOptions) -> BackgroundAuditor {
    BackgroundAuditor::new(Arc::new(InnerHandle(inner.clone())), options)
}

#[tokio::test]
async fn enqueue_returns_at_once_while_the_store_is_stalled() {
    let gate = Arc::new(Semaphore::new(0));
    let inner = gated(&gate);
    let auditor = background(&inner, BackgroundOptions::default());

    let started = Instant::now();
    for i in 0..5 {
        auditor
            .write_audit_chunks(&format!("p{i}"), vec![Bytes::from_static(b"data")])
            .await
            .expect("write");
    }
    assert!(started.elapsed() < Duration::from_millis(100));
    assert_eq!(inner.count(), 0);

    gate.add_permits(5);
    auditor.flush().await;
    assert_eq!(inner.count(), 5);
}

/// A record that does not fit waits for room, in order, and is stored once
/// the store has made some: nothing is dropped, not even a record larger than
/// the whole queue.
#[tokio::test]
async fn a_full_queue_makes_the_write_wait_and_nothing_is_dropped() {
    let gate = Arc::new(Semaphore::new(0));
    let inner = gated(&gate);
    let auditor = background(&inner, small_queue());

    // Two of 40 bytes fit at once.
    for i in 0..2 {
        tokio::time::timeout(
            Duration::from_secs(5),
            auditor.write_audit_owned(&format!("p{i}"), vec![0u8; 40]),
        )
        .await
        .expect("room")
        .expect("write");
    }
    // The third (120 in all) and one bigger than the whole queue wait.
    let write = |path: &'static str, size: usize| {
        let auditor = auditor.clone();
        tokio::spawn(async move { auditor.write_audit_owned(path, vec![0u8; size]).await })
    };
    let third = write("p2", 40);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let huge = write("huge", 101);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!third.is_finished(), "dropped or queued past the limit");
    assert!(!huge.is_finished());

    gate.add_permits(4);
    for waiting in [third, huge] {
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("never queued")
            .expect("task")
            .expect("write");
    }
    auditor.flush().await;
    assert_eq!(
        *inner.written.lock().expect("lock"),
        vec![
            "p0".to_owned(),
            "p1".to_owned(),
            "p2".to_owned(),
            "huge".to_owned()
        ]
    );
    // The room is free again once the writes are done.
    gate.add_permits(1);
    tokio::time::timeout(
        Duration::from_secs(5),
        auditor.write_audit_owned("again", vec![0u8; 100]),
    )
    .await
    .expect("room")
    .expect("write");
    auditor.flush().await;
}

/// A write that is polled once and then left alone (a caller that gave up
/// waiting but kept the future) does not hold up the records behind it.
#[tokio::test]
async fn a_write_left_waiting_for_room_does_not_block_the_queue() {
    let gate = Arc::new(Semaphore::new(0));
    let inner = gated(&gate);
    let auditor = background(&inner, small_queue());
    auditor
        .write_audit_owned("first", vec![0u8; 100])
        .await
        .expect("write");
    let mut parked = auditor.write_audit_owned("parked", vec![0u8; 50]);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut parked)
            .await
            .is_err()
    );
    gate.add_permits(1);
    // The store made room; the parked record holds its share and nothing else.
    tokio::time::timeout(
        Duration::from_secs(5),
        auditor.write_audit_owned("later", vec![0u8; 10]),
    )
    .await
    .expect("blocked behind a write nobody polls")
    .expect("write");
    gate.add_permits(5);
    parked.await.expect("write");
    auditor.flush().await;
    assert_eq!(inner.count(), 3);
}

#[tokio::test]
async fn a_write_past_the_timeout_is_counted() {
    let inner = gated(&Arc::new(Semaphore::new(0)));
    let auditor = background(
        &inner,
        BackgroundOptions {
            write_timeout: Duration::from_millis(50),
            ..BackgroundOptions::default()
        },
    );
    assert_eq!(auditor.timed_out(), 0);
    auditor.write_audit_data("slow", b"x").await.expect("write");
    tokio::time::timeout(Duration::from_secs(3), auditor.flush())
        .await
        .expect("flush");
    assert_eq!(auditor.timed_out(), 1);
    assert_eq!(inner.count(), 0);
}

#[tokio::test]
async fn flush_waits_for_the_queued_writes() {
    let inner = Arc::new(Inner {
        delay: Duration::from_millis(100),
        ..Inner::default()
    });
    let auditor = background(&inner, BackgroundOptions::default());
    for i in 0..3 {
        auditor
            .write_audit_data(&format!("p{i}"), b"x")
            .await
            .expect("write");
    }
    assert_eq!(inner.count(), 0);
    auditor.flush().await;
    assert_eq!(inner.count(), 3);
}

#[tokio::test]
async fn flush_returns_at_once_when_idle() {
    let inner = Arc::new(Inner::default());
    let auditor = background(&inner, BackgroundOptions::default());
    tokio::time::timeout(Duration::from_millis(100), auditor.flush())
        .await
        .expect("flush");
}

#[tokio::test]
async fn at_most_writers_writes_run_at_once() {
    let inner = Arc::new(Inner {
        delay: Duration::from_millis(30),
        ..Inner::default()
    });
    let auditor = background(
        &inner,
        BackgroundOptions {
            writers: 2,
            ..BackgroundOptions::default()
        },
    );
    for i in 0..8 {
        auditor
            .write_audit_data(&format!("p{i}"), b"x")
            .await
            .expect("write");
    }
    auditor.flush().await;
    assert_eq!(inner.count(), 8);
    assert_eq!(inner.max_in_flight.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn the_stream_method_goes_to_the_inner_auditor() {
    let inner = Arc::new(Inner::default());
    let auditor = background(&inner, BackgroundOptions::default());
    let body = futures::stream::iter(vec![
        Ok(Bytes::from_static(b"a")),
        Ok(Bytes::from_static(b"b")),
    ])
    .boxed();
    auditor.write_audit_stream("p", body).await.expect("stream");
    assert!(inner.streamed.load(Ordering::SeqCst));
    assert_eq!(inner.count(), 0);
}

#[test]
fn the_background_auditor_says_what_the_store_behind_it_says_about_streaming() {
    let inner = Arc::new(Inner::default());
    let auditor = background(&inner, BackgroundOptions::default());
    assert!(auditor.streams_bodies("streams/a"));
    assert!(!auditor.streams_bodies("buffers/a"));
}

/// A store that panics on some paths.
struct Panicky(InnerHandle);

impl Auditor for Panicky {
    fn write_audit_data<'a>(
        &'a self,
        path: &'a str,
        data: &[u8],
    ) -> BoxFuture<'a, Result<(), APIClientError>> {
        assert!(!path.starts_with("bad"), "the store panics");
        self.0.write_audit_data(path, data)
    }
}

/// A panicking write is lost, but the writer lives on: `flush` returns, the
/// room goes back, and later records are written. Otherwise the pool shrinks
/// with every panic, and writes waiting for room wait forever.
#[tokio::test]
async fn a_panicking_write_does_not_kill_the_writer() {
    let inner = Arc::new(Inner::default());
    let auditor = BackgroundAuditor::new(
        Arc::new(Panicky(InnerHandle(inner.clone()))),
        BackgroundOptions {
            writers: 2,
            queue_bytes: 100,
            write_timeout: Duration::from_secs(5),
        },
    );
    for i in 0..4 {
        auditor
            .write_audit_data(&format!("bad{i}"), &[0; 10])
            .await
            .expect("queued");
    }
    tokio::time::timeout(Duration::from_secs(5), auditor.flush())
        .await
        .expect("flush waited for a write that panicked");
    // More than the queue holds, so the writes wait for room that the
    // writers must give back.
    let writes = async {
        for i in 0..10 {
            auditor
                .write_audit_data(&format!("ok{i}"), &[0; 30])
                .await
                .expect("queued");
        }
        auditor.flush().await;
    };
    tokio::time::timeout(Duration::from_secs(5), writes)
        .await
        .expect("the writers died with the panics");
    assert_eq!(inner.count(), 10);
}

/// Dropping the last handle ends every writer: none stays waiting for work that
/// will never come, so the store behind the auditor is released. The writers
/// idle on one notification that must reach all of them, also those that are
/// only about to wait when the handle goes, hence many writers, a runtime with
/// several threads and many rounds.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn dropping_the_last_handle_ends_all_the_writers() {
    for round in 0..2000 {
        let store = Arc::new(InnerHandle(Arc::new(Inner::default())));
        let released = Arc::downgrade(&store);
        let auditor = BackgroundAuditor::new(
            store,
            BackgroundOptions {
                writers: 64,
                ..BackgroundOptions::default()
            },
        );
        // The first record starts the writers.
        auditor.write_audit_data("p", b"data").await.expect("write");
        // Let the writers get as far as the wait, to varying depths.
        for _ in 0..round % 4 {
            tokio::task::yield_now().await;
        }
        drop(auditor);

        tokio::time::timeout(Duration::from_mins(1), async {
            while released.strong_count() > 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("round {round}: a writer is still waiting after the drop"));
    }
}
