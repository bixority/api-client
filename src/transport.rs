//! The HTTP call itself, with the audit in front when the request is audited.

use crate::types::{APIClientError, HttpRequest};
use futures::TryFutureExt;
use std::time::Duration;

#[cfg(feature = "audit-core")]
use crate::audit::AuditLayer;
#[cfg(feature = "audit-core")]
use futures::future::Either;
#[cfg(feature = "audit-core")]
use std::sync::Arc;

/// What the transport returns: the response, and what the audit learned until
/// then, for the `call` event. The rest (the body, the records) is reported by
/// the audit tasks, in their own DEBUG events.
pub struct Sent {
    pub(crate) resp: reqwest::Response,
    /// From sending the request to the response head, without the wait for
    /// audit memory before it; `None`, like the rest, when it is not audited.
    pub(crate) head: Option<Duration>,
    /// The size of the request record.
    pub(crate) request_bytes: Option<u64>,
    /// What happens to the response body: `collect` (a task of its own stores
    /// or logs it once the caller has read it) or `head_only` (it is over the
    /// limit, and only logged). `None` when it is muted.
    pub(crate) body: Option<&'static str>,
}

/// Sends requests: the HTTP client and, with `audit-core`, the audit state.
pub struct Transport {
    pub(crate) http: reqwest::Client,
    #[cfg(feature = "audit-core")]
    pub(crate) audit: Arc<AuditLayer>,
}

impl Transport {
    /// Send `req`, audited when it carries audit data. The audited call is
    /// boxed: it is large, and one that is not audited must not carry it.
    pub(crate) fn send(
        &self,
        #[cfg_attr(not(feature = "audit-core"), allow(unused_mut))] mut req: HttpRequest,
    ) -> impl Future<Output = Result<Sent, APIClientError>> + Send + '_ {
        #[cfg(feature = "audit-core")]
        if let Some(audit) = req.audit.take() {
            return Either::Left(Box::pin(self.audit.send(self, req, audit)));
        }
        let sent = self.send_http(req).map_ok(|resp| Sent {
            resp,
            head: None,
            request_bytes: None,
            body: None,
        });
        #[cfg(feature = "audit-core")]
        let sent = Either::Right(sent);
        sent
    }

    /// Send `req` as it is: no audit.
    pub(crate) fn send_http(
        &self,
        req: HttpRequest,
    ) -> impl Future<Output = Result<reqwest::Response, APIClientError>> + Send + 'static {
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
