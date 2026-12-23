//! The task that audits one response: told how the body ended, it writes the
//! record of it, or logs it.

use super::budget::Reservation;
use super::msg::{Outcome, Piece, Span};
use super::order::Turn;
use super::record::log_body;
use super::store::{RequestAudit, Store, ms};
use bytes::Bytes;
use futures::StreamExt;
use reqwest::StatusCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::UnboundedReceiver;
use tracing::{debug, warn};

/// Where what the task learns of a response goes.
pub enum Sink {
    Store(Target),
    /// Only logged.
    Log(Arc<RequestAudit>, StatusCode),
}

impl Sink {
    pub(super) async fn run(self, outcome: Outcome) {
        match self {
            Self::Store(target) => target.write(outcome).await,
            Self::Log(audit, status) => log(&audit, status, &outcome),
        }
    }
}

/// Log how the body of a response that is not stored ended.
fn log(audit: &RequestAudit, status: StatusCode, outcome: &Outcome) {
    let call = audit.prefix();
    match outcome {
        Outcome::Ended { prefix, .. } => {
            debug!("{call} response: {status}\n{}", log_body(&prefix.concat()));
        }
        Outcome::Discarded { seen, .. } => debug!(
            "{call} response: {status} [body not logged: over audit_body_limit, {seen} bytes seen]"
        ),
        Outcome::Incomplete { seen, .. } => {
            debug!("{call} response: {status} [body incomplete: {seen} bytes seen]");
        }
        Outcome::Stream { .. } => unreachable!("only a stored body is streamed"),
    }
}

/// What a stored response is written with.
pub struct Target {
    pub(super) store: Arc<Store>,
    /// The key of the response record.
    pub(super) response: String,
    /// Where this attempt stands among the attempts of the request.
    pub(super) turn: Turn,
    /// The response head, the start of its record. A few lines, and not
    /// counted in the client budget.
    pub(super) head: Bytes,
}

/// What the writer's stream learns on the way.
#[derive(Default)]
struct Tail {
    /// Whether the body ended normally: `false` when the channel closed without
    /// the end marker, not set when the writer stopped before either.
    ended: OnceLock<bool>,
    /// Bytes taken off the channel.
    taken: AtomicU64,
}

impl Target {
    async fn write(mut self, outcome: Outcome) {
        // The records of the attempts of a request share their keys, and the
        // last attempt must be the last to write. The caller does not wait for
        // this: the chunks it reads wait in the channel, each holding its room
        // in the client budget like the prefix, and the caller waits only if
        // that fills the budget.
        self.turn.wait().await;
        match outcome {
            Outcome::Ended {
                prefix,
                room,
                seen,
                span,
            } => {
                let mut chunks = prefix;
                chunks.insert(0, self.head.clone());
                let (took, outcome) = self.store.write(&self.response, chunks, "stored").await;
                drop(room);
                self.event(outcome, seen, &span, took);
            }
            Outcome::Stream {
                prefix,
                room,
                rx,
                span,
            } => Box::pin(self.stream(prefix, room, rx, span)).await,
            // Over the limit, and the auditor does not stream: the body was
            // only read to learn how it ends. This is how the auditor is,
            // nothing lost to load.
            Outcome::Discarded { seen, span } => {
                let note = format!(
                    "[body not audited: over audit_body_limit and the auditor does not stream, {seen} bytes seen]"
                );
                let outcome = "partial: over the limit, auditor does not stream";
                self.partial(note, outcome, seen, &span).await;
            }
            Outcome::Incomplete { seen, span } => self.incomplete(seen, &span).await,
        }
    }

    /// Hand the collected chunks and the rest of the body to the auditor's
    /// stream writer. Each chunk goes back to the client budget once the
    /// writer has taken it.
    async fn stream(
        &self,
        prefix: Vec<Bytes>,
        mut room: Option<Reservation>,
        rx: UnboundedReceiver<Piece>,
        mut span: Span,
    ) {
        let collected: u64 = prefix.iter().map(|c| c.len() as u64).sum();
        // The head, then the prefix, whose room goes back as the writer takes it.
        let prefix = prefix.into_iter().inspect(move |bytes| {
            if let Some(room) = room.as_mut() {
                room.shrink_to(room.bytes().saturating_sub(bytes.len() as u64));
            }
        });
        let start = std::iter::once(self.head.clone()).chain(prefix).map(Ok);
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
        let body = futures::stream::iter(start).chain(rest).boxed();
        let path = &self.response;
        let started = Instant::now();
        let written = self.store.auditor.write_audit_stream(path, body).await;
        let took = started.elapsed();
        span.end();
        let seen = collected + tail.taken.load(Ordering::Relaxed);
        match (tail.ended.get(), written) {
            (Some(true), Ok(())) => self.event("stored (streamed)", seen, &span, took),
            (Some(false), _) => self.incomplete(seen, &span).await,
            // The writer failed, or stopped before the end of the body: how
            // the body ended for the caller is not known here.
            (_, written) => {
                match written {
                    Ok(()) => warn!("The auditor gave up the audit data of {path}"),
                    Err(e) => warn!("Failed to write audit data to {path}: {e}"),
                }
                let note = format!("[body not stored: the auditor failed after {seen} bytes]");
                self.partial(note, "partial: auditor failed", seen, &span)
                    .await;
            }
        }
    }

    /// The caller dropped the body, or it failed.
    async fn incomplete(&self, seen: u64, span: &Span) {
        let note = format!("[body incomplete: {seen} bytes seen]");
        self.partial(note, "partial: incomplete", seen, span).await;
    }

    /// Store a `response_partial` record: the head and `note`.
    async fn partial(&self, note: String, outcome: &str, seen: u64, span: &Span) {
        let path = self.store.key("response_partial");
        let record = vec![self.head.clone(), Bytes::from(note + "\n")];
        let (took, outcome) = self.store.write(&path, record, outcome).await;
        self.event(outcome, seen, span, took);
    }

    /// The DEBUG event of a finished audit.
    fn event(&self, outcome: &str, seen: u64, span: &Span, took: Duration) {
        debug!(
            path = self.response.as_str(),
            outcome,
            response_bytes = seen,
            body_ms = span.ms(),
            response_record_ms = ms(took),
            "audit"
        );
    }
}
