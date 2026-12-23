//! The audit part of the transport: what every audited call shares, and what
//! it does with the request and the head of the response.

use super::Auditor;
use super::body::{Plan, tee};
use super::budget::Budget;
use super::msg::{Outcome, Span};
use super::store::{RequestAudit, ms};
use super::task::{BodyTask, Sink, Target};
use super::tracker::Tracker;
use crate::cookies::CookieJar;
use crate::transport::{AuditTimings, BodyAudit, Sent, Transport};
use crate::types::{APIClientError, HttpRequest, Method};
use futures::FutureExt;
use futures::future::Either;
use reqwest::ResponseBuilderExt;
use reqwest::header::COOKIE;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;
use tracing::{debug, error};

/// The audit part of the transport: what every audited call shares, with the
/// tasks that write the records.
pub struct AuditLayer {
    cookies: Arc<CookieJar>,
    pub(super) auditor: Option<Arc<dyn Auditor>>,
    /// Bounds the audit writes in flight; `None` is unbounded.
    pub(super) writes: Option<Semaphore>,
    /// The largest response body collected whole to be audited, at most the
    /// client budget (`pending`): a body that could not fit it would never be
    /// collected whole.
    body_limit: u64,
    /// The audit writes in flight.
    pub(super) tracker: Arc<Tracker>,
    /// The audit bytes held in memory, client-wide.
    pub(super) pending: Arc<Budget>,
    /// What the bodies being collected may take at most, promised before they
    /// start, as large as `pending`: no set of collecting bodies can need more
    /// than `pending` could give them, so none waits for another (see
    /// `Collecting::promise`). It holds nothing itself.
    collecting: Arc<Budget>,
}

impl AuditLayer {
    pub fn new(
        cookies: Arc<CookieJar>,
        auditor: Option<Arc<dyn Auditor>>,
        writes: Option<Semaphore>,
        body_limit: u64,
        pending_bytes: u64,
    ) -> Self {
        Self {
            cookies,
            auditor,
            writes,
            body_limit: body_limit.min(pending_bytes),
            tracker: Arc::new(Tracker::default()),
            collecting: Budget::new(pending_bytes),
            pending: Budget::new(pending_bytes),
        }
    }

    /// Wait until every audit write has ended.
    pub(crate) async fn flush(&self) {
        self.tracker.wait().await;
    }

    /// The audit bytes held in memory now.
    pub(crate) fn pending_bytes(&self) -> u64 {
        self.pending.used()
    }

    /// The client-wide audit budget, for tests that read its counters.
    #[cfg(test)]
    pub(crate) fn pending(&self) -> &Budget {
        &self.pending
    }

    /// Run `task` on its own: the caller does not wait for it, `flush` does.
    pub(super) fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        let guard = self.tracker.start();
        tokio::spawn(task.map(move |()| drop(guard)));
    }

    /// Send `req` through `transport`, auditing it: the request is recorded
    /// first, and the response body is handed to a task of its own. A request
    /// whose audit nobody reads goes straight through, without the audit state
    /// machine. That one is boxed: it is large, and a call that is not audited
    /// must not carry it.
    pub(crate) fn send<'a>(
        &'a self,
        transport: &'a Transport,
        req: HttpRequest,
        audit: Arc<RequestAudit>,
    ) -> impl Future<Output = Result<Sent, APIClientError>> + Send + 'a {
        if !audit.is_read() {
            return Either::Left(
                transport
                    .send_http(req)
                    .map(|r| r.map(|resp| Sent { resp, audit: None })),
            );
        }
        Either::Right(Box::pin(self.audited(transport, req, audit)))
    }

    async fn audited(
        &self,
        transport: &Transport,
        req: HttpRequest,
        audit: Arc<RequestAudit>,
    ) -> Result<Sent, APIClientError> {
        let method = req.method;
        // The cookies the client adds: none when the request sets its own.
        let cookie_header = if req.headers.contains_key(COOKIE) {
            None
        } else {
            self.cookies.cookie_header(&req.url)
        };
        let cookies = cookie_header.as_ref().and_then(|h| h.to_str().ok());
        // Waits only when the audit memory is full.
        let request_bytes = audit.record_request(&req, cookies).await;

        let called = Instant::now();
        let sent = transport.send_http(req).await;
        let head_ms = ms(called.elapsed());
        let resp = match sent {
            Ok(resp) => resp,
            Err(err) => {
                // Without the URL's query: search parameters can carry personal
                // codes.
                let text = err.redacted();
                error!("{} error response: {}", audit.prefix(), text);
                // The request record has no response record without this: the error record
                // carries the request's id, so the two can be matched.
                if let Some(store) = &audit.stored {
                    store.record_error(&text);
                }
                return Err(err);
            }
        };
        let (resp, body) = self.answer(&audit, method, resp)?;
        let timings = AuditTimings {
            head_ms,
            request_bytes,
            body,
        };
        Ok(Sent {
            resp,
            audit: Some(timings),
        })
    }

    /// Audit the response: its body goes to the caller, and to a task of its
    /// own that stores (or logs) it once the caller has read it. `send()` does
    /// not wait for it.
    fn answer(
        &self,
        audit: &Arc<RequestAudit>,
        method: Method,
        mut resp: reqwest::Response,
    ) -> Result<(reqwest::Response, Option<BodyAudit>), APIClientError> {
        let (status, version) = (resp.status(), resp.version());
        if !audit.audit_response_body {
            if audit.stored.is_none() {
                debug!("{} response: {status} (body muted)", audit.prefix());
            }
            return Ok((resp, None));
        }
        // Nothing to read: the reply to a `HEAD`, a 204 or 304, or a
        // `Content-Length` of 0.
        let known = resp.content_length();
        let empty =
            method == Method::Head || matches!(status.as_u16(), 204 | 304) || known == Some(0);
        let over = known.filter(|n| !empty && *n > self.body_limit);
        let mut streams = false;
        let sink = if let Some(store) = &audit.stored {
            let response = store.key("response");
            // Past the limit a body goes on only to an auditor that
            // streams it. For any other the caller's side stops sending
            // at the limit (at the first byte when the length is known to
            // be over), so that the rest takes no budget.
            streams = store.auditor.streams_bodies(&response);
            Sink::Store(Target {
                turn: store.order.turn(),
                store: store.clone(),
                response,
                version,
                headers: resp.headers().clone(),
            })
        } else {
            if let Some(n) = over {
                debug!(
                    "{} response: {status} [body not logged: content-length {n}]",
                    audit.prefix()
                );
                return Ok((resp, Some(BodyAudit::HeadOnly)));
            }
            Sink::Log(audit.clone())
        };
        let task = BodyTask { sink, status };
        if empty {
            // Not left to the caller, who may never read it.
            self.spawn(task.run(Outcome::Ended {
                prefix: Vec::new(),
                room: None,
                seen: 0,
                span: Span::default(),
            }));
            return Ok((resp, Some(BodyAudit::Collect)));
        }

        // The caller's response gets the head as it is, moved out of the one
        // that is read here.
        let headers = std::mem::take(resp.headers_mut());
        let extensions = std::mem::take(resp.extensions_mut());
        let url = resp.url().clone();
        // The most a collecting body may take (see `Plan`): the length when it
        // is known and within the limit, else the limit; none when the body is
        // known to be over it.
        let collect = if over.is_some() {
            0
        } else {
            known.unwrap_or(self.body_limit)
        };
        let tee = tee(
            resp.bytes_stream(),
            self.pending.clone(),
            self.collecting.clone(),
            Plan { collect, streams },
        );
        let mut http_resp = http::Response::builder()
            .status(status)
            .version(version)
            .url(url)
            .body(reqwest::Body::wrap_stream(tee.caller))?;
        *http_resp.headers_mut() = headers;
        http_resp.extensions_mut().extend(extensions);
        // Spawned now, not when the body is dropped: a drop may happen outside
        // a runtime.
        self.spawn(async move {
            // The caller's side always sends before it goes; a sender that went
            // without is as good as an incomplete body.
            let outcome = tee.rx.await.unwrap_or(Outcome::Incomplete {
                seen: 0,
                span: Span::default(),
            });
            task.run(outcome).await;
        });
        Ok((http_resp.into(), Some(BodyAudit::Collect)))
    }
}
