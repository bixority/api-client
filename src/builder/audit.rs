//! The audit settings of [`APIClientBuilder`].

use super::{APIClientBuilder, limiter};
use crate::audit::{AuditLayer, Auditor};
use crate::cookies::CookieJar;
use std::sync::Arc;
use tracing::debug;

/// The audit options of the builder.
#[derive(Clone)]
pub struct AuditSettings {
    pub(crate) auditor: Option<Arc<dyn Auditor>>,
    /// `None`: not set, so twice `max_concurrent`.
    #[allow(clippy::option_option)]
    pub(crate) write_limit: Option<Option<usize>>,
    pub(crate) body_limit: u64,
    pub(crate) pending_bytes: u64,
}

impl Default for AuditSettings {
    fn default() -> Self {
        Self {
            auditor: None,
            write_limit: None,
            body_limit: 4 * 1024 * 1024,
            pending_bytes: 64 * 1024 * 1024,
        }
    }
}

impl AuditSettings {
    /// The audit layer of a client that sends at most `max_concurrent` requests
    /// at once.
    pub(super) fn into_layer(
        self,
        cookies: Arc<CookieJar>,
        max_concurrent: Option<usize>,
    ) -> AuditLayer {
        let writes = self
            .write_limit
            .unwrap_or_else(|| max_concurrent.map(|n| n.saturating_mul(2)))
            .map(limiter);
        AuditLayer::new(
            cookies,
            self.auditor,
            writes,
            self.body_limit,
            self.pending_bytes,
        )
    }
}

impl APIClientBuilder {
    /// Set the auditor for request logging.
    #[must_use]
    pub fn with_auditor(mut self, auditor: Arc<dyn Auditor>) -> Self {
        debug!("API client auditor is set");
        self.audit.auditor = Some(auditor);
        self
    }

    /// Limit how many audit records are written at once, across all calls of
    /// the client. The default is twice `max_concurrent`; `None` is no limit.
    /// A response body streamed to the auditor (longer than
    /// [`Self::audit_body_limit`]) is not counted, only its `response_partial`
    /// record is; neither is a body that, with an auditor that streams, started
    /// to be collected and then found the budget full. A body that has received
    /// nothing yet waits for room instead. A write waits for a slot without
    /// holding a concurrency permit, but keeps its bytes reserved in
    /// [`Self::audit_pending_bytes`] meanwhile.
    #[must_use]
    pub const fn audit_write_limit(mut self, limit: Option<usize>) -> Self {
        self.audit.write_limit = Some(limit);
        self
    }

    /// Set the largest response body, in bytes, that is collected whole to be
    /// audited. The default is 4 MiB. It is capped at
    /// [`Self::audit_pending_bytes`]: a body that could not fit the audit
    /// memory is never collected whole.
    ///
    /// The caller gets every response as soon as its head arrives. A body is
    /// copied to a task of its own as the caller reads it, and stored under
    /// `response` once it has ended. A body that may be collected (its length
    /// is unknown, or within the limit) reserves its room in
    /// [`Self::audit_pending_bytes`] chunk by chunk, so a slow body holds only
    /// what it has received. For an auditor that does not stream, the body
    /// first promises the most it may collect (its `Content-Length`, or this
    /// limit when the length is unknown) against a second budget as large as
    /// [`Self::audit_pending_bytes`] that holds no memory: promises never add
    /// up to more than the memory can hold, so bodies never wait for each
    /// other. Thus at most `audit_pending_bytes / audit_body_limit` bodies of
    /// unknown length are collected at once; a further one waits for a promise
    /// before its first chunk is handed over, holding nothing, and no request
    /// is held up by it. For an auditor that streams ([`Auditor::streams_bodies`])
    /// nothing is promised: a body that finds no room after it has started is
    /// streamed from there instead of waiting. When a body grows past the limit
    /// (or its `Content-Length` is over it), the copy stops being kept: an
    /// auditor that streams stores the whole body as it arrives, and for
    /// another one only a `response_partial` record is stored.
    ///
    /// A body the caller drops or fails to read to its end is not stored; a
    /// `response_partial` record says how much was seen.
    #[must_use]
    pub const fn audit_body_limit(mut self, bytes: u64) -> Self {
        self.audit.body_limit = bytes;
        self
    }

    /// Set the most audit bytes held in memory at once across the client:
    /// request records, response chunks collected, and chunks waiting for the
    /// stream writer. The default is 64 MiB. It also caps
    /// [`Self::audit_body_limit`].
    ///
    /// Bytes are reserved before they are held and released when written or
    /// discarded. Nothing is dropped when the budget is full: the request, or
    /// the read of the body that needs room, waits until the store has written
    /// enough. A single piece larger than the whole budget is accepted when
    /// nothing else is held. Room that is waited for is granted in order, by
    /// whoever gives it back, so a response that is kept but not polled while
    /// it waits only holds what was granted to it.
    ///
    /// A body streamed to the auditor has no limit of its own: its chunks wait
    /// for the writer holding room from this budget, and nothing else. A slow
    /// store with one large download can therefore fill the whole budget, and
    /// then every other call that needs room waits for that store. Size the
    /// budget for the largest download the store has to absorb at the rate of
    /// the network.
    ///
    /// Known limit: a task that keeps responses it has not read to the end
    /// while it reads another can wait forever when the bodies it holds have
    /// taken all the budget (the same class as holding unread responses with a
    /// connection limit). Read or drop a response before relying on another
    /// one, or give the budget room for the bodies that are open together: up
    /// to [`Self::audit_body_limit`] each.
    ///
    /// Each request record also counts about 3 KiB for the tasks and keys of its
    /// call, so that many small records stay near the budget (less in a budget
    /// below 200 KiB).
    ///
    /// The budget counts body bytes, not the buffers they were read into. A
    /// chunk shares its read buffer with its neighbours, which is freed only
    /// when the last of them is, so the heap in use can exceed the budget by
    /// about one read buffer (a few hundred KiB) per response being audited. A
    /// body of at most 4 KiB is copied when it ends, so that many small responses
    /// waiting for the store hold no read buffers.
    /// Measured: 10 to 20 MiB over a 64 MiB budget with 16 large responses held
    /// by a slow store.
    ///
    /// Nor does it count what a streaming auditor took from a body: the
    /// `ObjectStorageAuditor` holds up to about 40 MiB for each long body it
    /// streams (parts of 8 MiB). With a slow store, 8 long downloads held 283
    /// MiB beside a budget of 16 MiB.
    #[must_use]
    pub const fn audit_pending_bytes(mut self, bytes: u64) -> Self {
        self.audit.pending_bytes = bytes;
        self
    }
}
