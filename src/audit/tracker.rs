//! Counting the audit writes that outlive their call.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;

/// Counts the audit writes that outlive their call, so that they can be waited
/// for.
#[derive(Default)]
pub struct Tracker {
    running: AtomicUsize,
    idle: Notify,
}

/// Held by a running write; releasing it may wake the waiters.
pub struct TaskGuard(Arc<Tracker>);

impl Drop for TaskGuard {
    fn drop(&mut self) {
        if self.0.running.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

impl Tracker {
    /// Register a write. Do it before the task is spawned, so that a flush
    /// that follows cannot miss it.
    pub(crate) fn start(self: &Arc<Self>) -> TaskGuard {
        self.running.fetch_add(1, Ordering::SeqCst);
        TaskGuard(self.clone())
    }

    /// Wait until no write is running.
    pub(crate) async fn wait(&self) {
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            // Registered before the check, so a wake-up in between is kept.
            notified.as_mut().enable();
            if self.running.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }
}
