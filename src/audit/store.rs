//! What the audit layer knows of one request, and writing its records.

use super::Auditor;
use super::layer::AuditLayer;
use super::order::AttemptOrder;
use super::record::LogPrefix;
use super::utils::{request_size, request_to_curl, request_to_curl_chunks};
use crate::types::{AuditConfig, HttpRequest, Method, new_key_stem};
use bytes::Bytes;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

/// Whole milliseconds, saturating.
pub fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// What the tasks, the keys and the head of one call take besides its records.
/// Counted with the request record, so that many small records cannot take far
/// more memory than the budget; next to nothing of a very small budget.
const CALL_COST: u64 = 3 * 1024;

/// What the audit layer needs of one request, shared by its attempts: cloning
/// a request clones the `Arc`, not the strings.
pub struct RequestAudit {
    pub(crate) name: Option<String>,
    /// Whether the response body is audited too (not muted).
    pub(crate) audit_response_body: bool,
    /// `Some` when the request is written to the auditor, else it is only
    /// logged.
    pub(crate) stored: Option<Arc<Store>>,
}

/// A request that is stored: where its records go, their keys, and the order
/// of the writes of its attempts. Shared with the tasks that write them.
pub struct Store {
    pub(super) layer: Arc<AuditLayer>,
    pub(super) auditor: Arc<dyn Auditor>,
    /// What the keys of its records start with; the kind of the record follows.
    stem: String,
    /// Orders the request records of the attempts.
    requests: AttemptOrder,
    /// Orders the response records of the attempts.
    pub(super) order: AttemptOrder,
}

impl RequestAudit {
    /// A request is stored when it is named and the client has an auditor. One
    /// that is not is only logged, at DEBUG: `None` when nobody reads that, and
    /// the request is then sent as if it was not audited.
    pub(crate) fn new(
        config: AuditConfig,
        uri: &str,
        method: Method,
        layer: &Arc<AuditLayer>,
    ) -> Option<Self> {
        let AuditConfig {
            name,
            path,
            audit_response_body,
        } = config;
        let stored = name.as_deref().zip(layer.auditor.as_ref());
        if stored.is_none() && !tracing::event_enabled!(tracing::Level::DEBUG) {
            return None;
        }
        let stored = stored.map(|(name, auditor)| {
            Arc::new(Store {
                layer: layer.clone(),
                auditor: auditor.clone(),
                stem: new_key_stem(path.as_deref(), name, uri, method),
                requests: AttemptOrder::default(),
                order: AttemptOrder::default(),
            })
        });
        Some(Self {
            name,
            audit_response_body,
            stored,
        })
    }

    /// The prefix of the log lines of the request.
    pub(super) fn prefix(&self) -> LogPrefix<'_> {
        LogPrefix(self.name.as_deref())
    }

    /// Start writing the request record, or log the request when nothing is
    /// stored; returns its size. The write is a task of its own: it ends even
    /// when the caller's future is dropped, it overlaps the exchange, and
    /// nothing waits for it except `flush_audit`. Its bytes are reserved first,
    /// which waits when the audit memory is full and the store has to make
    /// room, and before the record is made, as that can be a copy of the body:
    /// what waits for room holds nothing but the request itself.
    pub(super) async fn record_request(&self, req: &HttpRequest, cookies: Option<&str>) -> u64 {
        let (url, method, headers) = (req.url.as_str(), req.method, &req.headers);
        let Some(store) = &self.stored else {
            let curl = request_to_curl(url, method, headers, req.body.as_deref(), cookies);
            debug!("{} request: {curl}", self.prefix());
            return curl.len() as u64;
        };
        let pending = &store.layer.pending;
        let cost = CALL_COST.min(pending.limit() / 64);
        let mut held = pending.reserve(request_size(req) as u64 + cost).await;
        let chunks = request_to_curl_chunks(url, method, headers, req.body.as_ref(), cookies);
        let bytes = chunks.iter().map(|c| c.len() as u64).sum();
        held.resize(bytes + cost);
        let write = store.clone();
        let mut turn = store.requests.turn();
        store.layer.spawn(async move {
            turn.wait().await;
            let path = write.key("request");
            let (took, outcome) = write.write(&path, chunks, "stored").await;
            drop(held);
            debug!(
                path = path.as_str(),
                outcome,
                request_bytes = bytes,
                request_record_ms = ms(took),
                "audit"
            );
        });
        bytes
    }
}

impl Store {
    /// The key of the record `kind` of the request.
    pub(super) fn key(&self, kind: &str) -> String {
        [&self.stem, kind, ".txt"].concat()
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
        // `None` when there is no limit (or it was closed, which nothing does).
        let _slot = match &self.layer.writes {
            Some(writes) => writes.acquire().await.ok(),
            None => None,
        };
        let started = Instant::now();
        let result = self.auditor.write_audit_chunks(path, chunks).await;
        let took = started.elapsed();
        match result {
            Ok(()) => (took, outcome),
            Err(e) => {
                warn!("Failed to write audit data to {path}: {e}");
                (took, "failed")
            }
        }
    }

    /// Write the record of a call that got no response, for which `text` says
    /// why, in a task of its own. It is a few lines, and not reserved.
    pub(super) fn record_error(self: &Arc<Self>, text: &str) {
        let line = Bytes::from(format!("{text}\n"));
        let store = self.clone();
        let mut turn = self.order.turn();
        self.layer.spawn(async move {
            turn.wait().await;
            let path = store.key("response_error");
            let (took, outcome) = store.write(&path, vec![line], "error").await;
            debug!(
                path = path.as_str(),
                outcome,
                response_record_ms = ms(took),
                "audit"
            );
        });
    }
}
