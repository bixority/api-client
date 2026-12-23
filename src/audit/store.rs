//! Writing the records of a stored call.

use super::Auditor;
use super::layer::AuditLayer;
use super::order::{RequestAudit, Stored};
use super::record::LogPrefix;
use super::utils::{request_size, request_to_curl, request_to_curl_chunks};
use crate::transport::AuditTimings;
use crate::types::HttpRequest;
use bytes::Bytes;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, SemaphorePermit};
use tracing::{debug, warn};

/// What a call that is stored needs.
pub struct Store {
    pub(super) layer: AuditLayer,
    /// The request's audit data; `stored` is `Some` (see [`AuditLayer::stores`]).
    pub(super) audit: Arc<RequestAudit>,
}

/// Whole milliseconds, saturating.
pub fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// A slot for one audit write. `None` when there is no limit (or the limiter
/// was closed, which nothing does).
async fn write_slot(writes: Option<&Arc<Semaphore>>) -> Option<SemaphorePermit<'_>> {
    writes?.acquire().await.ok()
}

impl Store {
    /// The keys and the write order of the request.
    pub(super) fn stored(&self) -> &Stored {
        let Some(stored) = &self.audit.stored else {
            unreachable!("a Store is only made for a stored request")
        };
        stored
    }

    /// The auditor the records go to.
    pub(super) fn auditor(&self) -> &Arc<dyn Auditor> {
        let Some(auditor) = &self.layer.auditor else {
            unreachable!("a Store is only made when an auditor is set")
        };
        auditor
    }

    /// Write one record under `path`, holding a write slot while it is
    /// written; returns how long the write itself took, and `outcome`, or
    /// `failed`. A failed write is logged; nothing else can be done about it.
    pub(super) async fn write<'a>(
        &self,
        path: &str,
        chunks: Vec<Bytes>,
        outcome: &'a str,
    ) -> (Duration, &'a str) {
        let _slot = write_slot(self.layer.writes.as_ref()).await;
        let started = Instant::now();
        let result = self.auditor().write_audit_chunks(path, chunks).await;
        let took = started.elapsed();
        match result {
            Ok(()) => (took, outcome),
            Err(e) => {
                warn!("Failed to write audit data to {path}: {e}");
                (took, "failed")
            }
        }
    }
}

/// Start writing the request record, or log the request when nothing is
/// stored. The write is a task of its own: it ends even when the caller's
/// future is dropped, it overlaps the exchange, and nothing waits for it
/// except `flush_audit`. Its bytes are reserved first, which waits when the
/// audit memory is full and the store has to make room.
pub async fn record_request(
    req: &HttpRequest,
    store: Option<&Arc<Store>>,
    cookies: Option<&str>,
    prefix: LogPrefix<'_>,
    timings: &mut AuditTimings,
    layer: &AuditLayer,
) {
    let Some(store) = store else {
        let curl = request_to_curl(
            req.url.as_str(),
            req.method,
            &req.headers,
            req.body.as_deref(),
            cookies,
        );
        timings.request_bytes = curl.len() as u64;
        debug!("{prefix} request: {curl}");
        return;
    };
    // Reserved before the record is made, as it can be a copy of the body: what
    // waits for room holds nothing but the request itself.
    let mut held = layer.pending.reserve(request_size(req) as u64).await;
    let chunks = request_to_curl_chunks(
        req.url.as_str(),
        req.method,
        &req.headers,
        req.body.as_ref(),
        cookies,
    );
    let bytes: u64 = chunks.iter().map(|c| c.len() as u64).sum();
    timings.request_bytes = bytes;
    let path = store.stored().meta.path(req.method, "request");
    held.resize(bytes);
    let store = store.clone();
    let mut turn = store.stored().requests.turn();
    let guard = layer.tracker.start();
    tokio::spawn(async move {
        let _guard = guard;
        turn.wait().await;
        let (took, outcome) = store.write(&path, chunks, "stored").await;
        drop(held);
        debug!(
            path = path.as_str(),
            outcome,
            request_bytes = bytes,
            request_record_ms = ms(took),
            "audit"
        );
    });
}
