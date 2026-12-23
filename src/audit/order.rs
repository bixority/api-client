//! What the audit layer knows of one request, and the order in which the audit
//! writes of its attempts are made.

use crate::types::{AuditConfig, AuditMetadata};
use futures::FutureExt;
use futures::future::Shared;
use std::sync::{Mutex, PoisonError};
use tokio::sync::oneshot;

/// Puts the audit writes of the attempts of one request in order. They share
/// their keys, so the last attempt must be the last to write: each attempt's
/// writer waits for the one before it, in the background.
#[derive(Debug, Default)]
pub struct AttemptOrder {
    last: Mutex<Option<Shared<oneshot::Receiver<()>>>>,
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
            .replace(finished.shared());
        Turn { prev, _done: done }
    }
}

/// One attempt's place in the line. Dropping it lets the next attempt write.
#[derive(Debug)]
pub struct Turn {
    prev: Option<Shared<oneshot::Receiver<()>>>,
    _done: oneshot::Sender<()>,
}

impl Turn {
    /// Wait until the attempt before this one has written. Never waits for
    /// the caller: only the audit task calls it.
    pub(crate) async fn wait(&self) {
        if let Some(prev) = &self.prev {
            // The sender is only ever dropped, which is the signal.
            let _ = prev.clone().await;
        }
    }
}

/// What the audit layer needs of one request, shared by its attempts: cloning
/// a request clones the `Arc`, not the strings.
#[derive(Debug)]
pub struct RequestAudit {
    pub(crate) name: Option<String>,
    /// Whether the response body is audited too (not muted).
    pub(crate) audit_response_body: bool,
    /// `Some` when the request is written to the auditor.
    pub(crate) stored: Option<Stored>,
}

/// What a request that is stored has: its keys, and the order of its writes.
#[derive(Debug)]
pub struct Stored {
    pub(crate) meta: AuditMetadata,
    /// Orders the writes of the request records of the attempts.
    pub(crate) requests: AttemptOrder,
    /// Orders the writes of the response records of the attempts.
    pub(crate) order: AttemptOrder,
}

impl RequestAudit {
    /// `store` is whether an auditor is set; a request is stored when it is
    /// also named. The path moves out of `config`.
    pub(crate) fn new(config: AuditConfig, uri: &str, store: bool) -> Self {
        let AuditConfig {
            name,
            path,
            audit_response_body,
        } = config;
        let stored = name.as_deref().filter(|_| store).map(|name| Stored {
            meta: AuditMetadata::new(name, uri).with_root_path(path),
            requests: AttemptOrder::default(),
            order: AttemptOrder::default(),
        });
        Self {
            name,
            audit_response_body,
            stored,
        }
    }
}
