//! A body streamed to an auditor that can: the writer takes the collected
//! prefix, and the rest as the caller reads it.

use super::budget::Reservation;
use super::msg::{Piece, Span};
use super::task::{BodyTask, Target};
use bytes::Bytes;
use futures::StreamExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;
use tokio::sync::mpsc::UnboundedReceiver;
use tracing::warn;

/// What the writer's stream learns on the way.
#[derive(Default)]
struct Tail {
    /// Whether the body ended normally: `false` when the channel closed without
    /// the end marker, not set when the writer stopped before either.
    ended: OnceLock<bool>,
    /// Bytes taken off the channel.
    taken: AtomicU64,
}

/// The response head, the first piece of a stored stream, with the budget room
/// it holds (none when it did not fit).
pub(super) struct HeadPiece {
    pub(super) bytes: Bytes,
    pub(super) room: Option<Reservation>,
}

impl BodyTask {
    /// Hand the collected chunks and the rest of the body to the auditor's
    /// stream writer. Each chunk goes back to the client budget once the
    /// writer has taken it.
    pub(super) async fn stream(
        &self,
        target: &Target,
        head: HeadPiece,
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
        // The head's room goes back once the writer has taken the head.
        let mut head_room = head.room;
        let head = futures::stream::once(std::future::ready(Ok::<Bytes, std::io::Error>(
            head.bytes,
        )))
        .map(move |piece| {
            drop(head_room.take());
            piece
        });
        let prefix = futures::stream::iter(prefix).map(move |bytes| {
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
                    let _ = tail.ended.set(true);
                    None
                }
                None => {
                    let _ = tail.ended.set(false);
                    let abandoned = std::io::Error::other("response body abandoned");
                    Some((Err(abandoned), None))
                }
            }
        });
        let started = Instant::now();
        let written = target
            .store
            .auditor()
            .write_audit_stream(&target.response, head.chain(prefix).chain(rest).boxed())
            .await;
        let took = started.elapsed();
        span.end();
        let seen = head_bytes + tail.taken.load(Ordering::Relaxed);
        match (tail.ended.get(), written) {
            (Some(true), Ok(())) => self.event("stored (streamed)", seen, &span, Some(took)),
            (Some(false), _) => self.unended(seen, &span).await,
            // The writer failed, or stopped before the end of the body: how
            // the body ended for the caller is not known here.
            (_, written) => {
                let path = &target.response;
                match written {
                    Ok(()) => warn!("The auditor gave up the audit data of {path}"),
                    Err(e) => warn!("Failed to write audit data to {path}: {e}"),
                }
                let note = format!("[body not stored: the auditor failed after {seen} bytes]");
                self.partial(&note, "partial: auditor failed", seen, &span)
                    .await;
            }
        }
    }
}
