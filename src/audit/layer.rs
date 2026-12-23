//! The audit part of the transport: what every audited call shares, and what
//! it does with the request and the head of the response.

use super::Auditor;
use super::body::{Plan, tee};
use super::budget::Budget;
use super::order::RequestAudit;
use super::record::{LogPrefix, head_block, log_body};
use super::store::{Store, ms, record_request};
use super::task::{BodyTask, Sink, Target};
use super::tracker::Tracker;
use crate::cookies::CookieJar;
use crate::transport::{AuditTimings, BodyAudit, Sent, Transport};
use crate::types::{APIClientError, HttpRequest, Method};
use bytes::Bytes;
use futures::FutureExt;
use futures::future::Either;
use reqwest::ResponseBuilderExt;
use reqwest::header::COOKIE;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;
use tracing::{debug, error};

/// The audit part of the transport: what every audited call shares. Cheap to
/// clone, as the tasks that write the records keep it.
#[derive(Clone)]
pub struct AuditLayer(Arc<AuditShared>);

pub struct AuditShared {
    cookies: Arc<CookieJar>,
    pub(super) auditor: Option<Arc<dyn Auditor>>,
    /// Bounds the audit writes in flight; `None` is unbounded.
    pub(super) writes: Option<Arc<Semaphore>>,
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

impl std::ops::Deref for AuditLayer {
    type Target = AuditShared;

    fn deref(&self) -> &AuditShared {
        &self.0
    }
}

impl AuditLayer {
    pub fn new(
        cookies: Arc<CookieJar>,
        auditor: Option<Arc<dyn Auditor>>,
        writes: Option<Arc<Semaphore>>,
        body_limit: u64,
        pending_bytes: u64,
    ) -> Self {
        let pending = Budget::new(pending_bytes);
        Self(Arc::new(AuditShared {
            cookies,
            auditor,
            writes,
            body_limit: body_limit.min(pending_bytes),
            tracker: Arc::new(Tracker::default()),
            collecting: Budget::new(pending.limit()),
            pending,
        }))
    }

    /// Whether an auditor is set.
    pub(crate) fn has_auditor(&self) -> bool {
        self.auditor.is_some()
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

    /// Whether the call of `audit` is stored; else it is only logged.
    fn stores(&self, audit: &RequestAudit) -> bool {
        self.auditor.is_some() && audit.stored.is_some()
    }

    /// Send `req` through `transport`, auditing it: the request is recorded
    /// first, and the response body is handed to a task of its own. A request
    /// that is neither stored nor logged at DEBUG goes straight through,
    /// without the audit state machine. That one is boxed: it is large, and
    /// a call that is not audited must not carry it.
    pub(crate) fn send<'a>(
        &'a self,
        transport: &'a Transport,
        req: HttpRequest,
    ) -> impl Future<Output = Result<Sent, APIClientError>> + Send + 'a {
        let stored = req.audit.as_deref().is_some_and(|audit| self.stores(audit));
        if !stored && !tracing::event_enabled!(tracing::Level::DEBUG) {
            return Either::Left(
                transport
                    .send_http(req)
                    .map(|r| r.map(|resp| Sent { resp, audit: None })),
            );
        }
        Either::Right(Box::pin(self.audited(transport, req, stored)))
    }
}

/// What the response handling of one call works with.
struct Ctx<'a> {
    method: Method,
    /// Set when the call is stored; shared with the tasks that write its records.
    store: Option<Arc<Store>>,
    /// The request's audit data when the call is only logged.
    audit: Option<Arc<RequestAudit>>,
    timings: AuditTimings,
    layer: &'a AuditLayer,
}

impl AuditLayer {
    async fn audited(
        &self,
        transport: &Transport,
        mut req: HttpRequest,
        stored: bool,
    ) -> Result<Sent, APIClientError> {
        let audit = req.audit.take();
        let audit_response_body = audit.as_ref().is_none_or(|a| a.audit_response_body);
        // A stored call keeps the request's audit data in its `Store`, a
        // logged one in the context.
        let (store, audit) = match audit {
            Some(audit) if stored => (
                Some(Arc::new(Store {
                    layer: self.clone(),
                    audit,
                })),
                None,
            ),
            audit => (None, audit),
        };
        // The cookies the client adds: none when the request sets its own.
        let cookie_header = if req.headers.contains_key(COOKIE) {
            None
        } else {
            self.cookies.cookie_header(&req.url)
        };
        let cookies = cookie_header.as_ref().and_then(|h| h.to_str().ok());

        let mut ctx = Ctx {
            method: req.method,
            store,
            audit,
            timings: AuditTimings::default(),
            layer: self,
        };
        // Waits only when the audit memory is full.
        record_request(
            &req,
            ctx.store.as_ref(),
            cookies,
            log_prefix(ctx.store.as_deref(), ctx.audit.as_deref()),
            &mut ctx.timings,
            self,
        )
        .await;

        let called = Instant::now();
        let sent = transport.send_http(req).await;
        ctx.timings.head_ms = ms(called.elapsed());

        let resp = match sent {
            Ok(resp) => resp,
            Err(err) => {
                // Without the URL's query: search parameters can carry personal
                // codes.
                let text = err.redacted();
                error!("{} error response: {}", ctx.prefix(), text);
                // The request record has no response record without this: the error record
                // carries the request's id, so the two can be matched.
                if let Some(store) = ctx.store.take() {
                    let path = store.stored().meta.path(ctx.method, "response_error");
                    self.write_apart(store, path, format!("{text}\n"), "error");
                }
                return Err(err);
            }
        };

        if !audit_response_body {
            if ctx.store.is_none() {
                debug!("{} response: {} (body muted)", ctx.prefix(), resp.status());
            }
            return Ok(ctx.sent(resp));
        }
        if has_no_body(ctx.method, &resp) {
            return Ok(ctx.empty(resp));
        }
        if ctx.store.is_none()
            && resp
                .content_length()
                .is_some_and(|n| n > ctx.layer.body_limit)
        {
            return Ok(ctx.head_only(resp));
        }
        ctx.collect(resp)
    }
}

impl AuditLayer {
    /// Write a small `record` of a response without a body in a task of its
    /// own, after the records of the attempts before it. The caller does not
    /// wait for it. It is not reserved in the budget: it holds a few lines.
    fn write_apart(&self, store: Arc<Store>, path: String, record: String, outcome: &'static str) {
        let guard = self.tracker.start();
        let mut turn = store.stored().order.turn();
        tokio::spawn(async move {
            let _guard = guard;
            turn.wait().await;
            let record = vec![Bytes::from(record)];
            let (took, outcome) = store.write(&path, record, outcome).await;
            debug!(
                path = path.as_str(),
                outcome,
                response_bytes = 0u64,
                response_record_ms = ms(took),
                "audit"
            );
        });
    }
}

/// Whether the response has no body to read: the reply to a `HEAD`, a 204 or
/// 304, or a `Content-Length` of 0.
fn has_no_body(method: Method, resp: &reqwest::Response) -> bool {
    method == Method::Head
        || matches!(resp.status().as_u16(), 204 | 304)
        || resp.content_length() == Some(0)
}

/// The prefix of the log lines of a call, from its audit data.
fn log_prefix<'a>(store: Option<&'a Store>, audit: Option<&'a RequestAudit>) -> LogPrefix<'a> {
    LogPrefix(store.map(|s| &*s.audit).or(audit))
}

impl Ctx<'_> {
    fn prefix(&self) -> LogPrefix<'_> {
        log_prefix(self.store.as_deref(), self.audit.as_deref())
    }

    fn sent(self, resp: reqwest::Response) -> Sent {
        Sent {
            resp,
            audit: Some(self.timings),
        }
    }

    /// No body: the empty record is written at once.
    fn empty(mut self, resp: reqwest::Response) -> Sent {
        self.timings.body = Some(BodyAudit::Collect);
        if let Some(store) = self.store.take() {
            // The record is the status line and headers, with an empty body.
            let path = store.stored().meta.path(self.method, "response");
            let record = head_block(resp.version(), resp.status(), resp.headers());
            self.layer.write_apart(store, path, record, "stored");
        } else {
            debug!(
                "{} response: {}\n{}",
                self.prefix(),
                resp.status(),
                log_body(&[])
            );
        }
        self.sent(resp)
    }

    /// Nothing is stored and the body is longer than the limit: only the head
    /// is logged.
    fn head_only(mut self, resp: reqwest::Response) -> Sent {
        self.timings.body = Some(BodyAudit::HeadOnly);
        if let Some(n) = resp.content_length() {
            debug!(
                "{} response: {} [body not logged: content-length {n}]",
                self.prefix(),
                resp.status()
            );
        } else {
            debug!(
                "{} response: {} [body not logged: unknown length]",
                self.prefix(),
                resp.status()
            );
        }
        self.sent(resp)
    }

    /// The body goes to the caller, and to a task of its own that stores (or
    /// logs) it once the caller has read it. `send()` does not wait for it.
    fn collect(mut self, mut resp: reqwest::Response) -> Result<Sent, APIClientError> {
        self.timings.body = Some(BodyAudit::Collect);
        let (status, version) = (resp.status(), resp.version());
        let known = resp.content_length();
        let known_over = known.is_some_and(|n| n > self.layer.body_limit);
        // The caller's response gets the head as it is, moved out of the one
        // that is read here; the task keeps a copy only when it stores.
        let headers = std::mem::take(resp.headers_mut());
        let extensions = std::mem::take(resp.extensions_mut());
        let url = resp.url().clone();
        let sink = match self.store.take() {
            Some(store) => {
                let response = store.stored().meta.path(self.method, "response");
                // Past the limit a body goes on only to an auditor that
                // streams it. For any other the caller's side stops sending
                // at the limit (at the first byte when the length is known to
                // be over), so that the rest takes no budget.
                let streams = store.auditor().streams_bodies(&response);
                Sink::Store(Target {
                    turn: store.stored().order.turn(),
                    store,
                    response,
                    method: self.method,
                    streams,
                    version,
                    headers: headers.clone(),
                })
            }
            None => Sink::Log(self.audit.take()),
        };
        // The most a collecting body may take (see `Plan`): the length when it
        // is known and within the limit, else the limit; none when the body is
        // known to be over it.
        let collect = if known_over {
            0
        } else {
            known.unwrap_or(self.layer.body_limit)
        };
        let tee = tee(
            resp.bytes_stream(),
            self.layer.pending.clone(),
            self.layer.collecting.clone(),
            Plan {
                collect,
                streams: sink.streams(),
            },
        );

        let mut http_resp = http::Response::builder()
            .status(status)
            .version(version)
            .url(url)
            .body(reqwest::Body::wrap_stream(tee.caller))?;
        *http_resp.headers_mut() = headers;
        http_resp.extensions_mut().extend(extensions);

        let task = BodyTask { sink, status };
        // Spawned now, not when the body is dropped: a drop may happen outside
        // a runtime.
        let guard = self.layer.tracker.start();
        tokio::spawn(async move {
            let _guard = guard;
            task.run(tee.rx).await;
        });
        Ok(self.sent(reqwest::Response::from(http_resp)))
    }
}
