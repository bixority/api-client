//! A body streamed to an auditor that can: the writer takes the collected
//! prefix, and the rest as the caller reads it.

use super::budget::Reservation;
use super::msg::{Piece, Span};
use super::task::{BodyTask, Target};
use bytes::Bytes;
use futures::StreamExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;
use tokio::sync::mpsc::UnboundedReceiver;

/// What the writer's stream learns on the way.
#[derive(Default)]
struct Tail {
    /// The end marker arrived.
    ended: AtomicBool,
    /// Bytes taken off the channel.
    taken: AtomicU64,
}

impl BodyTask {
    /// Hand the collected chunks and the rest of the body to the auditor's
    /// stream writer. Each chunk goes back to the client budget once the
    /// writer has taken it.
    pub(super) async fn stream(
        &self,
        target: &Target,
        prefix: Vec<Bytes>,
        room: Option<Reservation>,
        rx: UnboundedReceiver<Piece>,
        mut span: Span,
    ) {
        let head_bytes: u64 = prefix.iter().map(|c| c.len() as u64).sum();
        // This attempt's record must be written after the previous attempt's,
        // which can take a while (a write slot, the store). The caller does
        // not wait for it: the chunks it reads wait in the channel, each
        // holding its room in the client budget like the prefix, and the
        // caller waits only if that fills the budget.
        target.turn.wait().await;
        // The prefix is covered by its room, which goes back as the writer
        // takes it.
        let mut room = room;
        let head = futures::stream::iter(prefix).map(move |bytes| {
            if let Some(space) = room.as_mut() {
                space.shrink_to(space.bytes().saturating_sub(bytes.len() as u64));
            }
            Ok::<Bytes, std::io::Error>(bytes)
        });
        // Ends with an `Err` unless the end marker arrives: the auditor then
        // stores nothing.
        let tail = Arc::new(Tail::default());
        let rest = futures::stream::unfold(Some((rx, tail.clone())), |state| async move {
            let (mut rx, tail) = state?;
            match rx.recv().await {
                Some(Piece::Data { bytes, room }) => {
                    drop(room);
                    tail.taken.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                    Some((Ok(bytes), Some((rx, tail))))
                }
                Some(Piece::End) => {
                    tail.ended.store(true, Ordering::SeqCst);
                    None
                }
                None => Some((Err(std::io::Error::other("response body abandoned")), None)),
            }
        });
        let started = Instant::now();
        let _ = target
            .store
            .auditor()
            .write_audit_stream(&target.response, head.chain(rest).boxed())
            .await;
        let took = started.elapsed();
        span.end();
        let seen = head_bytes + tail.taken.load(Ordering::Relaxed);
        if tail.ended.load(Ordering::SeqCst) {
            self.event("stored (streamed)", seen, &span, Some(took));
        } else {
            self.unended(seen, &span).await;
        }
    }
}
