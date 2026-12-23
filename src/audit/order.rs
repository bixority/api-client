//! The order in which the audit writes of the attempts of a request are made.

use std::sync::{Mutex, PoisonError};
use tokio::sync::oneshot;

/// Puts the audit writes of the attempts of one request in order. They share
/// their keys, so the last attempt must be the last to write: each attempt's
/// writer waits for the one before it, in the background.
#[derive(Default)]
pub struct AttemptOrder {
    last: Mutex<Option<oneshot::Receiver<()>>>,
}

impl AttemptOrder {
    /// The place of the next attempt in the line. Take it when the attempt's
    /// request is sent or its response arrives, so the places follow the
    /// attempts.
    pub(crate) fn turn(&self) -> Turn {
        let (done, finished) = oneshot::channel();
        let prev = self
            .last
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .replace(finished);
        Turn { prev, _done: done }
    }
}

/// One attempt's place in the line. Dropping it lets the next attempt write.
pub struct Turn {
    prev: Option<oneshot::Receiver<()>>,
    _done: oneshot::Sender<()>,
}

impl Turn {
    /// Wait until the attempt before this one has written. Never waits for
    /// the caller: only the audit task calls it.
    pub(crate) async fn wait(&mut self) {
        if let Some(prev) = &mut self.prev {
            // The sender is only ever dropped, which is the signal.
            let _ = prev.await;
            self.prev = None;
        }
    }
}
