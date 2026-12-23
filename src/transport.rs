//! The HTTP call itself, with the audit in front when the request is audited.

use crate::types::{APIClientError, HttpRequest};

#[cfg(feature = "audit-core")]
use crate::audit::AuditLayer;
#[cfg(feature = "audit-core")]
use std::sync::Arc;

/// What the transport returns: the response, and what the audit learned.
pub struct Sent {
    pub(crate) resp: reqwest::Response,
    /// Timings and sizes filled by the audit, for the per-call event; `None`
    /// when the call was not audited.
    pub(crate) audit: Option<AuditTimings>,
}

/// Sends requests: the HTTP client and, with `audit-core`, the audit state.
pub struct Transport {
    http: reqwest::Client,
    #[cfg(feature = "audit-core")]
    pub(crate) audit: Arc<AuditLayer>,
}

impl Transport {
    #[cfg(feature = "audit-core")]
    pub(crate) const fn new(http: reqwest::Client, audit: Arc<AuditLayer>) -> Self {
        Self { http, audit }
    }

    #[cfg(not(feature = "audit-core"))]
    pub(crate) const fn new(http: reqwest::Client) -> Self {
        Self { http }
    }

    /// Send `req`, audited when it carries audit data. The audited call is
    /// boxed: it is large, and one that is not audited must not carry it.
    pub(crate) fn send(
        &self,
        #[cfg_attr(not(feature = "audit-core"), allow(unused_mut))] mut req: HttpRequest,
    ) -> impl std::future::Future<Output = Result<Sent, APIClientError>> + Send + '_ {
        use futures::FutureExt;
        #[cfg(feature = "audit-core")]
        if let Some(audit) = req.audit.take() {
            return futures::future::Either::Left(Box::pin(self.audit.send(self, req, audit)));
        }
        let f = self
            .send_http(req)
            .map(|r| r.map(|resp| Sent { resp, audit: None }));
        #[cfg(feature = "audit-core")]
        return futures::future::Either::Right(f);
        #[cfg(not(feature = "audit-core"))]
        f
    }

    /// Send `req` as it is: no audit.
    pub(crate) fn send_http(
        &self,
        req: HttpRequest,
    ) -> impl std::future::Future<Output = Result<reqwest::Response, APIClientError>> + Send + 'static
    {
        use futures::TryFutureExt;
        let mut r = self
            .http
            .request(req.method.into_reqwest(), req.url)
            .headers(req.headers);

        if let Some(timeout) = req.timeout {
            r = r.timeout(timeout);
        }

        if let Some(body) = req.body {
            r = r.body(body);
        }

        r.send().map_err(APIClientError::from)
    }
}

/// How the response body of an audited call was audited.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(not(feature = "audit-core"), allow(dead_code))]
pub enum BodyAudit {
    /// The body goes to a task of its own, which stores (or logs) it, or a
    /// `response_partial` record, once the caller has read it.
    Collect,
    /// Only the head is logged: the length is known to be over the limit.
    HeadOnly,
}

impl BodyAudit {
    #[cfg_attr(not(feature = "audit-core"), allow(dead_code))]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Collect => "collect",
            Self::HeadOnly => "head_only",
        }
    }
}

/// What the audit knows of one call when `send()` returns. Milliseconds
/// throughout. The rest (the body, the records) is reported by the audit
/// tasks, in their own DEBUG events.
#[derive(Clone, Copy, Debug, Default)]
#[cfg_attr(not(feature = "audit-core"), allow(dead_code))]
pub struct AuditTimings {
    /// From sending the request to the response head.
    pub(crate) head_ms: u64,
    pub(crate) request_bytes: u64,
    /// `None` when the response body is muted.
    pub(crate) body: Option<BodyAudit>,
}
