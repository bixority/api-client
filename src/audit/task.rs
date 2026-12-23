//! The task that audits one response body: it takes what the caller reads off
//! the channel, and writes what it learns once the body ends, or is given up.

use super::budget::Reservation;
use super::msg::{Outcome, Span};
use super::order::{RequestAudit, Turn};
use super::record::{LogPrefix, head_block, head_record, log_body};
use super::store::{Store, ms};
use super::stream::HeadPiece;
use crate::types::Method;
use bytes::Bytes;
use reqwest::header::HeaderMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tracing::debug;

/// What a stored response is written with.
pub struct Target {
    pub(super) store: Arc<Store>,
    /// The key of the response record.
    pub(super) response: String,
    pub(super) method: Method,
    /// Where this attempt stands among the attempts of the request.
    pub(super) turn: Turn,
    /// Whether the auditor streams bodies past the limit, as it answered when
    /// the response arrived.
    pub(super) streams: bool,
    /// The response head, for a `response_partial` record.
    pub(super) version: reqwest::Version,
    pub(super) headers: HeaderMap,
}

/// Where what the task learns goes.
pub enum Sink {
    Store(Target),
    /// Only logged: the request's audit data, for the log prefix.
    Log(Option<Arc<RequestAudit>>),
}

impl Sink {
    /// Whether the body is streamed to the auditor past the limit.
    pub(super) const fn streams(&self) -> bool {
        matches!(self, Self::Store(Target { streams: true, .. }))
    }
}

/// One response's audit task: it waits for the caller's side to say how the
/// body ended (see [`Outcome`]), and writes what it learns, or logs it.
pub struct BodyTask {
    pub(super) sink: Sink,
    pub(super) status: reqwest::StatusCode,
}

impl BodyTask {
    pub(super) async fn run(mut self, rx: oneshot::Receiver<Outcome>) {
        // The caller's side always sends before it goes; a sender that went
        // without is as good as an incomplete body.
        let outcome = rx.await.unwrap_or(Outcome::Incomplete {
            seen: 0,
            span: Span::default(),
        });
        // The records of the attempts of a request share their keys, and the
        // last attempt must be the last to write. The caller does not wait for
        // this: the chunks it reads wait in the channel, each holding its room
        // in the client budget like the prefix, and the caller waits only if
        // that fills the budget.
        if let Sink::Store(target) = &mut self.sink {
            target.turn.wait().await;
        }
        match outcome {
            Outcome::Ended {
                prefix,
                room,
                seen,
                span,
            } => self.finish(prefix, room, seen, &span).await,
            Outcome::Stream {
                prefix,
                room,
                rx,
                span,
            } => {
                // Sent only for a body that is stored, to an auditor that
                // streams.
                let Sink::Store(target) = &self.sink else {
                    unreachable!("only a stored body is streamed")
                };
                let bytes = self.head(target);
                let head_room = target.store.layer.pending.try_reserve(bytes.len() as u64);
                let head = HeadPiece {
                    bytes,
                    room: head_room,
                };
                self.stream(target, head, prefix, room, rx, span).await;
            }
            Outcome::Discarded { seen, span } => self.discarded(seen, &span).await,
            Outcome::Incomplete { seen, span } => self.unended(seen, &span).await,
        }
    }

    /// The status line and headers of the response, as the first chunk of its
    /// record. Small, and not covered by a body reservation.
    fn head(&self, target: &Target) -> Bytes {
        Bytes::from(head_block(target.version, self.status, &target.headers))
    }

    /// The body ended within the limit: store it as received.
    async fn finish(&self, prefix: Vec<Bytes>, room: Option<Reservation>, seen: u64, span: &Span) {
        let mut chunks = prefix;
        let Sink::Store(target) = &self.sink else {
            if tracing::event_enabled!(tracing::Level::DEBUG) {
                debug!(
                    "{} response: {}\n{}",
                    self.prefix(),
                    self.status,
                    log_body(&chunks.concat())
                );
            }
            return;
        };
        // The record starts with the status line and the headers, then the body.
        // The head is held in the budget when it fits, else written without it.
        let head = self.head(target);
        let head_room = target.store.layer.pending.try_reserve(head.len() as u64);
        chunks.insert(0, head);
        let (took, outcome) = target.store.write(&target.response, chunks, "stored").await;
        drop(head_room);
        drop(room);
        self.event(outcome, seen, span, Some(took));
    }

    /// The body ended over the limit, and the auditor does not stream: it was
    /// only read to learn how it ends. This is how the auditor is, nothing
    /// lost to load.
    async fn discarded(&self, seen: u64, span: &Span) {
        if matches!(self.sink, Sink::Store(_)) {
            let note = format!(
                "[body not audited: over audit_body_limit and the auditor does not stream, {seen} bytes seen]"
            );
            self.partial(
                &note,
                "partial: over the limit, auditor does not stream",
                seen,
                span,
            )
            .await;
        } else {
            debug!(
                "{} response: {} [body not logged: over audit_body_limit, {seen} bytes seen]",
                self.prefix(),
                self.status
            );
        }
    }

    /// The caller dropped the body, or it failed.
    pub(super) async fn unended(&self, seen: u64, span: &Span) {
        let note = format!("[body incomplete: {seen} bytes seen]");
        self.partial(&note, "partial: incomplete", seen, span).await;
    }

    /// Store a `response_partial` record with `note`, or log it.
    pub(super) async fn partial(&self, note: &str, outcome: &str, seen: u64, span: &Span) {
        let Sink::Store(target) = &self.sink else {
            debug!("{} response: {} {note}", self.prefix(), self.status);
            return;
        };
        let path = target
            .store
            .stored()
            .meta
            .path(target.method, "response_partial");
        let record = head_record(target.version, self.status, &target.headers, note);
        let (took, outcome) = target
            .store
            .write(&path, vec![Bytes::from(record)], outcome)
            .await;
        self.event(outcome, seen, span, Some(took));
    }

    /// The log prefix of the call.
    fn prefix(&self) -> LogPrefix<'_> {
        LogPrefix(match &self.sink {
            Sink::Store(target) => Some(&target.store.audit),
            Sink::Log(audit) => audit.as_deref(),
        })
    }

    /// The DEBUG event of a finished audit.
    pub(super) fn event(&self, outcome: &str, seen: u64, span: &Span, record: Option<Duration>) {
        debug!(
            path = match &self.sink {
                Sink::Store(target) => Some(target.response.as_str()),
                Sink::Log(_) => None,
            },
            outcome,
            response_bytes = seen,
            body_ms = span.ms(),
            response_record_ms = record.map(ms),
            "audit"
        );
    }
}
