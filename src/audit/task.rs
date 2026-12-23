//! The task that audits one response body: it takes what the caller reads off
//! the channel, and writes what it learns once the body ends, or is given up.

use super::budget::Reservation;
use super::msg::{Outcome, Span};
use super::order::Turn;
use super::record::{head_block, head_record, log_body};
use super::store::{RequestAudit, Store, ms};
use super::stream::HeadPiece;
use bytes::Bytes;
use reqwest::header::HeaderMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::debug;

/// What a stored response is written with.
pub struct Target {
    pub(super) store: Arc<Store>,
    /// The key of the response record.
    pub(super) response: String,
    /// Where this attempt stands among the attempts of the request.
    pub(super) turn: Turn,
    /// The response head, for a `response_partial` record.
    pub(super) version: reqwest::Version,
    pub(super) headers: HeaderMap,
}

impl Target {
    /// The DEBUG event of a finished audit.
    pub(super) fn event(&self, outcome: &str, seen: u64, span: &Span, took: Duration) {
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

/// Where what the task learns goes.
pub enum Sink {
    Store(Target),
    /// Only logged: the request's audit data, for the log prefix.
    Log(Arc<RequestAudit>),
}

/// One response's audit task: told how the body ended (see [`Outcome`]), it
/// writes what it learns, or logs it.
pub struct BodyTask {
    pub(super) sink: Sink,
    pub(super) status: reqwest::StatusCode,
}

impl BodyTask {
    pub(super) async fn run(mut self, outcome: Outcome) {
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
        let target = match &self.sink {
            Sink::Store(target) => target,
            Sink::Log(audit) => {
                debug!(
                    "{} response: {}\n{}",
                    audit.prefix(),
                    self.status,
                    log_body(&chunks.concat())
                );
                return;
            }
        };
        // The record starts with the status line and the headers, then the body.
        // The head is held in the budget when it fits, else written without it.
        let head = self.head(target);
        let head_room = target.store.layer.pending.try_reserve(head.len() as u64);
        chunks.insert(0, head);
        let (took, outcome) = target.store.write(&target.response, chunks, "stored").await;
        drop(head_room);
        drop(room);
        target.event(outcome, seen, span, took);
    }

    /// The body ended over the limit, and the auditor does not stream: it was
    /// only read to learn how it ends. This is how the auditor is, nothing
    /// lost to load.
    async fn discarded(&self, seen: u64, span: &Span) {
        if let Sink::Log(audit) = &self.sink {
            debug!(
                "{} response: {} [body not logged: over audit_body_limit, {seen} bytes seen]",
                audit.prefix(),
                self.status
            );
            return;
        }
        let note = format!(
            "[body not audited: over audit_body_limit and the auditor does not stream, {seen} bytes seen]"
        );
        let outcome = "partial: over the limit, auditor does not stream";
        self.partial(&note, outcome, seen, span).await;
    }

    /// The caller dropped the body, or it failed.
    pub(super) async fn unended(&self, seen: u64, span: &Span) {
        let note = format!("[body incomplete: {seen} bytes seen]");
        self.partial(&note, "partial: incomplete", seen, span).await;
    }

    /// Store a `response_partial` record with `note`, or log it.
    pub(super) async fn partial(&self, note: &str, outcome: &str, seen: u64, span: &Span) {
        let target = match &self.sink {
            Sink::Store(target) => target,
            Sink::Log(audit) => {
                debug!("{} response: {} {note}", audit.prefix(), self.status);
                return;
            }
        };
        let path = target.store.key("response_partial");
        let record = head_record(target.version, self.status, &target.headers, note);
        let (took, outcome) = target
            .store
            .write(&path, vec![Bytes::from(record)], outcome)
            .await;
        target.event(outcome, seen, span, took);
    }
}
