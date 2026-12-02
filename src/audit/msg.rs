//! What the caller's side of a response body tells the audit task.

use super::budget::Reservation;
use bytes::Bytes;
use std::time::Instant;
use tokio::sync::mpsc::UnboundedReceiver;

/// How a body ended, as the audit task is told once, when it is over (or, for
/// a streamed body, when it has outgrown what can be collected). Sent on a
/// oneshot channel, so the task wakes once per response, not once per chunk.
pub enum Outcome {
    /// The body ended normally within the limit. The caller's side held the
    /// chunks and their room in the client budget; the task takes both over.
    Ended {
        prefix: Vec<Bytes>,
        room: Option<Reservation>,
        seen: u64,
        span: Span,
    },
    /// For an auditor that streams: the body cannot be collected any further
    /// (over the limit, or the client budget has no room for more). The task
    /// starts the writer on the collected prefix, which gives back the room it
    /// holds as the writer takes it; every chunk after it comes as a [`Piece`].
    /// Sent before the caller waits for room for the next chunk, which may
    /// depend on it.
    Stream {
        prefix: Vec<Bytes>,
        room: Option<Reservation>,
        rx: UnboundedReceiver<Piece>,
        span: Span,
    },
    /// The body ended normally but was over the limit, and the auditor does not
    /// stream it: what was collected was dropped, the rest only counted.
    Discarded { seen: u64, span: Span },
    /// The body was dropped or failed before its end (and was not streamed).
    Incomplete { seen: u64, span: Span },
}

/// What the caller's side sends after [`Outcome::Stream`].
pub enum Piece {
    /// A chunk, with its room in the client budget: given back when the writer
    /// has taken the chunk.
    Data { bytes: Bytes, room: Reservation },
    /// The body ended normally. A channel that closes without it tells the
    /// task that the body was dropped or failed.
    End,
}

/// The time between the first and the last chunk of a body.
#[derive(Clone, Copy, Default)]
pub struct Span {
    first: Option<Instant>,
    last: Option<Instant>,
}

impl Span {
    /// A chunk has been read: the first one starts the span.
    pub(super) fn begin(&mut self) {
        if self.first.is_none() {
            self.first = Some(Instant::now());
        }
    }

    /// The body is over now (it ended, was dropped, or the writer of a streamed
    /// body has returned).
    pub(super) fn end(&mut self) {
        self.last = Some(Instant::now());
    }

    pub(crate) fn ms(&self) -> Option<u64> {
        Some(super::store::ms(self.last?.duration_since(self.first?)))
    }
}
