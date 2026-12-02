//! An auditor that writes in the background.

use super::Auditor;
use super::budget::{Budget, Reservation};
use crate::types::APIClientError;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tracing::{debug, warn};

/// Limits of a [`BackgroundAuditor`].
#[derive(Clone, Copy, Debug)]
pub struct BackgroundOptions {
    /// The most bytes of records held at once, queued or being written. A
    /// record that would go over it waits for room (its write call does not
    /// return until it is queued), so nothing is dropped; one larger than the
    /// whole limit is queued when nothing else is held. Default 64 MiB.
    pub queue_bytes: usize,
    /// How many records are written at once. Default 16.
    pub writers: usize,
    /// How long one write may take before it is given up, as a guard against a
    /// store that hangs; the record is then lost and counted
    /// ([`BackgroundAuditor::timed_out`]). Default 30 s.
    pub write_timeout: Duration,
}

impl Default for BackgroundOptions {
    fn default() -> Self {
        Self {
            queue_bytes: 64 * 1024 * 1024,
            writers: 16,
            write_timeout: Duration::from_secs(30),
        }
    }
}

struct Record {
    path: String,
    chunks: Vec<Bytes>,
    /// The room of the record in the queue, until it is written.
    held: Reservation,
}

#[derive(Default)]
struct State {
    queue: VecDeque<Record>,
    in_flight: usize,
    closed: bool,
}

struct Shared {
    inner: Arc<dyn Auditor>,
    options: BackgroundOptions,
    /// The bytes of the queued records and of those being written.
    room: Arc<Budget>,
    state: Mutex<State>,
    /// A record was queued, or the auditor was closed.
    work: Notify,
    /// The queue ran empty with nothing in flight.
    idle: Notify,
    started: AtomicBool,
    timed_out: AtomicU64,
}

/// Closes the auditor when the last handle goes: the writers finish the queue
/// and end. The handles share one of these, so a clone is one `Arc`.
struct CloseOnDrop(Arc<Shared>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        if let Ok(mut state) = self.0.state.lock() {
            state.closed = true;
        }
        // Every writer that is waiting, or that is about to (it registers
        // before it reads `closed`, see `writer`), is woken. A stored permit
        // would reach only one of them.
        self.0.work.notify_waiters();
    }
}

/// An [`Auditor`] that hands every record to a pool of background writers and
/// returns at once, so a slow or failing store never delays a request.
///
/// The records wait in a queue bounded by bytes
/// ([`BackgroundOptions::queue_bytes`]). One that does not fit waits for room:
/// its write call returns once it is queued, which is at once as long as the
/// store keeps up, and nothing is dropped for load. Each write is given
/// [`BackgroundOptions::write_timeout`] ([`Self::timed_out`]), a guard against
/// a store that hangs. The writers start on the first record, so a Tokio
/// runtime is needed from then on. A clone is another handle to the same
/// queue.
///
/// What it costs, against writing in the call:
/// - records still queued are lost when the process is killed or crashes; call
///   [`Self::flush`] before a clean shutdown;
/// - a record is queued when its write call is polled, not when it is made;
/// - the request record is no longer stored before the request is sent;
/// - the records of retried attempts are written concurrently and may land
///   in any order (their keys are the same, so the last writer wins).
///
/// [`Auditor::write_audit_stream`] (a response body longer than
/// `audit_body_limit`) goes to the inner auditor directly: the layer already
/// runs it detached from the call, within a byte budget.
///
/// The client's own audit budget (`audit_pending_bytes`) is released when a
/// record is queued here, not when it is written, and
/// [`APIClient::flush_audit`](crate::APIClient::flush_audit) does not wait for
/// this queue: before a shutdown, call [`Self::flush`] as well.
///
/// ```no_run
/// # use api_client::{APIClient, BackgroundAuditor, BackgroundOptions, Auditor};
/// # use std::sync::Arc;
/// # async fn demo(store: Arc<dyn Auditor>) -> Result<(), api_client::APIClientError> {
/// let auditor = BackgroundAuditor::new(store, BackgroundOptions::default());
/// let client = APIClient::new("https://api.example.com")
///     .with_auditor(Arc::new(auditor.clone()))
///     .build()?;
/// // ... requests ...
/// auditor.flush().await; // before shutdown
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct BackgroundAuditor(Arc<CloseOnDrop>);

impl BackgroundAuditor {
    #[must_use]
    pub fn new(inner: Arc<dyn Auditor>, options: BackgroundOptions) -> Self {
        let shared = Arc::new(Shared {
            inner,
            room: Budget::new(u64::try_from(options.queue_bytes).unwrap_or(u64::MAX)),
            options,
            state: Mutex::new(State::default()),
            work: Notify::new(),
            idle: Notify::new(),
            started: AtomicBool::new(false),
            timed_out: AtomicU64::new(0),
        });
        Self(Arc::new(CloseOnDrop(shared)))
    }

    fn shared(&self) -> &Arc<Shared> {
        &self.0.0
    }

    /// How many writes were given up after the write timeout.
    #[must_use]
    pub fn timed_out(&self) -> u64 {
        self.shared().timed_out.load(Ordering::Relaxed)
    }

    /// Wait until the queue is empty and no write is in flight.
    pub async fn flush(&self) {
        loop {
            let notified = self.shared().idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let busy = self
                .shared()
                .state
                .lock()
                .is_ok_and(|s| !s.queue.is_empty() || s.in_flight > 0);
            if !busy {
                return;
            }
            notified.await;
        }
    }

    /// Queue a record, waiting for room in the queue when it is full.
    fn enqueue(
        &self,
        path: &str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        // The handle keeps the writers alive until the record is queued.
        let this = self.clone();
        let path = path.to_owned();
        async move {
            let size: usize = chunks.iter().map(Bytes::len).sum();
            let held = this
                .shared()
                .room
                .reserve(u64::try_from(size).unwrap_or(u64::MAX))
                .await;
            if let Ok(mut state) = this.shared().state.lock() {
                state.queue.push_back(Record { path, chunks, held });
            }
            this.start_writers();
            this.shared().work.notify_one();
            Ok(())
        }
        .boxed()
    }

    fn start_writers(&self) {
        let shared = self.shared();
        // The plain load keeps the callers after the first off the cache line
        // of a failed exchange.
        if shared.started.load(Ordering::Acquire)
            || shared
                .started
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return;
        }
        for _ in 0..shared.options.writers.max(1) {
            tokio::spawn(writer(shared.clone()));
        }
    }
}

async fn writer(shared: Arc<Shared>) {
    loop {
        let work = shared.work.notified();
        tokio::pin!(work);
        let next = {
            let Ok(mut state) = shared.state.lock() else {
                return;
            };
            let next = state.queue.pop_front();
            if next.is_some() {
                state.in_flight += 1;
            } else if state.closed {
                return;
            } else {
                // Registered while the state lock is held: a record or a close
                // comes after the lock is let go, so it finds this writer
                // waiting. A bare `notified().await` after the lock would miss
                // it, and `notify_one` keeps one permit only.
                work.as_mut().enable();
            }
            next
        };
        let Some(record) = next else {
            work.await;
            continue;
        };

        let Record { path, chunks, held } = record;
        // An auditor that panics must not take the writer with it: the record
        // would stay in flight for good and the pool would shrink until nothing
        // frees room for the writes waiting for it.
        let write =
            AssertUnwindSafe(async { shared.inner.write_audit_chunks(&path, chunks).await })
                .catch_unwind();
        match tokio::time::timeout(shared.options.write_timeout, write).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(e))) => debug!("audit write to {path} failed: {e}"),
            Ok(Err(_)) => warn!("audit write to {path} panicked"),
            Err(_) => {
                shared.timed_out.fetch_add(1, Ordering::Relaxed);
                warn!(
                    "audit write to {path} timed out after {:?}",
                    shared.options.write_timeout
                );
            }
        }
        // The room goes back to the records waiting for it.
        drop(held);

        if let Ok(mut state) = shared.state.lock() {
            state.in_flight -= 1;
            if state.queue.is_empty() && state.in_flight == 0 {
                shared.idle.notify_waiters();
            }
        }
    }
}

impl Auditor for BackgroundAuditor {
    fn write_audit_data(
        &self,
        path: &str,
        data: &[u8],
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        self.enqueue(path, vec![Bytes::copy_from_slice(data)])
    }

    fn write_audit_owned(
        &self,
        path: &str,
        data: Vec<u8>,
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        self.enqueue(path, vec![Bytes::from(data)])
    }

    fn write_audit_chunks(
        &self,
        path: &str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        self.enqueue(path, chunks)
    }

    fn streams_bodies(&self, path: &str) -> bool {
        self.shared().inner.streams_bodies(path)
    }

    fn write_audit_stream<'a>(
        &'a self,
        path: &str,
        body: BoxStream<'static, Result<Bytes, std::io::Error>>,
    ) -> BoxFuture<'a, Result<(), APIClientError>> {
        self.shared().inner.write_audit_stream(path, body)
    }
}
