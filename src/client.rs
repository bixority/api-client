use crate::builder::APIClientBuilder;
use crate::cookies::CookieJar;
use crate::request_builder::RequestBuilder;
use crate::retry::RetryPolicy;
use crate::transport::Transport;
use crate::types::{APIClientError, Method};
use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use url::Url;

#[derive(Clone)]
pub struct APIClient {
    base_url: Arc<str>,
    pub(crate) inner: Arc<ClientInner>,
}

pub struct ClientInner {
    pub(crate) transport: Transport,
    pub(crate) semaphore: Option<Arc<Semaphore>>,
    pub(crate) cookies: Arc<CookieJar>,
    /// Whether `cookies` is the client's cookie store; `false` when cookies are off.
    pub(crate) cookie_store: bool,
    /// The total time limit of a request that sets none of its own.
    pub(crate) default_timeout: Option<Duration>,
    pub(crate) retry: RetryPolicy,
    pub(crate) queue_deadline: Option<Duration>,
    pub(crate) hold_permit_default: bool,
}

impl APIClient {
    pub(crate) fn from_parts(base_url: String, inner: Arc<ClientInner>) -> Self {
        Self {
            base_url: base_url.into(),
            inner,
        }
    }

    /// The base URL every request is made against, as given to
    /// [`APIClient::new`].
    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Create a new [`APIClientBuilder`] with default settings.
    #[allow(clippy::new_ret_no_self)]
    #[must_use]
    pub fn new(base_url: impl Into<String>) -> APIClientBuilder {
        APIClientBuilder::new(base_url)
    }

    /// Create a new [`APIClientBuilder`] with default settings.
    #[must_use]
    pub fn builder(base_url: impl Into<String>) -> APIClientBuilder {
        APIClientBuilder::new(base_url)
    }

    /// Start a `GET` request to `base_url + uri`.
    pub fn get<'a>(&'a self, uri: impl Into<Cow<'a, str>>) -> RequestBuilder<'a> {
        self.req(Method::Get, uri)
    }

    /// Start a `POST` request to `base_url + uri`.
    pub fn post<'a>(&'a self, uri: impl Into<Cow<'a, str>>) -> RequestBuilder<'a> {
        self.req(Method::Post, uri)
    }

    /// Start a `PUT` request to `base_url + uri`.
    pub fn put<'a>(&'a self, uri: impl Into<Cow<'a, str>>) -> RequestBuilder<'a> {
        self.req(Method::Put, uri)
    }

    /// Start a `PATCH` request to `base_url + uri`.
    pub fn patch<'a>(&'a self, uri: impl Into<Cow<'a, str>>) -> RequestBuilder<'a> {
        self.req(Method::Patch, uri)
    }

    /// Start a `DELETE` request to `base_url + uri`.
    pub fn delete<'a>(&'a self, uri: impl Into<Cow<'a, str>>) -> RequestBuilder<'a> {
        self.req(Method::Delete, uri)
    }

    /// Start a `HEAD` request to `base_url + uri`.
    pub fn head<'a>(&'a self, uri: impl Into<Cow<'a, str>>) -> RequestBuilder<'a> {
        self.req(Method::Head, uri)
    }

    /// Start a request with `method` to `base_url + uri`.
    pub fn req<'a>(&'a self, method: Method, uri: impl Into<Cow<'a, str>>) -> RequestBuilder<'a> {
        RequestBuilder::new(self, method, uri.into())
    }

    /// Drop every cookie currently held by the underlying HTTP client.
    /// Does nothing when the cookie store is off.
    pub fn clear_cookies(&self) {
        if self.inner.cookie_store {
            self.inner.cookies.clear();
        }
    }

    /// Wait until every audit record has been written: the request record, the
    /// response body (stored once the caller has read it to its end) and the
    /// `response_partial` record of a body that ended early. Nothing is dropped
    /// for load: `send()` and body reads wait only while the audit memory
    /// ([`APIClientBuilder::audit_pending_bytes`]) is full. Call it before
    /// shutting down, or records still pending are cut off. Writes started
    /// while it waits are waited for too; it returns at once when none runs.
    ///
    /// A response the caller keeps but never reads to its end or drops keeps
    /// this call waiting; see the known limit at
    /// [`APIClientBuilder::audit_pending_bytes`].
    ///
    /// With a [`BackgroundAuditor`](crate::BackgroundAuditor), also call its
    /// `flush()`: it accepts a record at once, and this does not wait for its
    /// queue.
    #[cfg(feature = "audit-core")]
    pub async fn flush_audit(&self) {
        self.inner.transport.audit.flush().await;
    }

    /// The audit bytes held in memory now; zero once every record is written
    /// or discarded. For tests. The budget they count against, and the limit
    /// of waiting for it, are described at
    /// [`APIClientBuilder::audit_pending_bytes`].
    #[cfg(feature = "audit-core")]
    #[doc(hidden)]
    #[must_use]
    pub fn audit_pending_bytes(&self) -> u64 {
        self.inner.transport.audit.pending_bytes()
    }

    /// `query` is the encoded query string to append, without a leading `?`.
    pub(crate) fn build_url(&self, uri: &str, query: &str) -> Result<Url, APIClientError> {
        let base = self.base_url.trim_end_matches('/');
        let path = uri.trim_start_matches('/');
        let mut url = Url::parse(&format!("{base}/{path}"))?;

        if !query.is_empty() {
            match url.query().filter(|q| !q.is_empty()) {
                Some(existing) => {
                    let joined = format!("{existing}&{query}");
                    url.set_query(Some(&joined));
                }
                None => url.set_query(Some(query)),
            }
        }
        Ok(url)
    }
}
