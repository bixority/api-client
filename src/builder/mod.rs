#[cfg(feature = "audit-core")]
mod audit;

#[cfg(feature = "audit-core")]
use self::audit::AuditSettings;
#[cfg(feature = "audit-core")]
use crate::audit::AuditLayer;
use crate::cookies::CookieJar;
use crate::retry::RetryPolicy;
use crate::transport::Transport;
use crate::types::APIClientError;
use crate::{APIClient, ClientInner};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

/// How redirect responses are followed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RedirectPolicy {
    /// Follow up to this many redirects, then fail. `Follow(10)` is the default.
    Follow(usize),
    /// Never follow a redirect: the 3xx response is returned as it is.
    None,
}

impl RedirectPolicy {
    fn to_reqwest(self) -> reqwest::redirect::Policy {
        match self {
            Self::Follow(limit) => reqwest::redirect::Policy::limited(limit),
            Self::None => reqwest::redirect::Policy::none(),
        }
    }
}

/// A semaphore of `n` permits, brought into the range that works: with 0 every
/// call would wait forever, and above `MAX_PERMITS` tokio panics.
fn limiter(n: usize) -> Semaphore {
    Semaphore::new(n.clamp(1, Semaphore::MAX_PERMITS))
}

/// Builder for [`APIClient`].
// Each bool is an independent on/off setting, read once in `build`.
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone)]
pub struct APIClientBuilder {
    pub(crate) base_url: String,
    pub(crate) timeout_secs: u64,
    pub(crate) max_concurrent: Option<usize>,
    pub(crate) pool_max_idle_per_host: Option<usize>,
    pub(crate) connect_timeout_secs: u64,
    pub(crate) read_timeout: Option<Duration>,
    pub(crate) http1_only: bool,
    pub(crate) http2_connection_window: Option<u32>,
    pub(crate) queue_deadline: Option<Duration>,
    pub(crate) retry: RetryPolicy,
    pub(crate) hold_permit_until_body_end: bool,
    pub(crate) redirect_policy: RedirectPolicy,
    pub(crate) cookie_store: bool,
    pub(crate) danger_accept_invalid_certs: bool,
    pub(crate) use_env_proxy: bool,
    #[cfg(test)]
    pub(crate) root_certificates: Vec<reqwest::Certificate>,
    #[cfg(feature = "audit-core")]
    pub(crate) audit: AuditSettings,
}

impl APIClientBuilder {
    /// Create a new builder with default settings:
    /// - `timeout_secs`: 60
    /// - `connect_timeout_secs`: 10
    /// - `max_concurrent`: 10
    /// - `pool_max_idle_per_host`: `max_concurrent` (unlimited without one)
    /// - HTTP/2 is negotiated through ALPN, with a connection window of
    ///   `(max_concurrent + 2) * 2 MiB`
    #[must_use]
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            timeout_secs: 60,
            max_concurrent: Some(10),
            pool_max_idle_per_host: None,
            connect_timeout_secs: 10,
            read_timeout: None,
            http1_only: false,
            http2_connection_window: None,
            queue_deadline: None,
            retry: RetryPolicy::default(),
            hold_permit_until_body_end: false,
            redirect_policy: RedirectPolicy::Follow(10),
            cookie_store: true,
            danger_accept_invalid_certs: false,
            use_env_proxy: true,
            #[cfg(test)]
            root_certificates: Vec::new(),
            #[cfg(feature = "audit-core")]
            audit: AuditSettings::default(),
        }
    }

    /// Set the default total time limit of a request in seconds, from sending
    /// it to the end of the body. A request can override it with
    /// [`RequestBuilder::timeout`](crate::RequestBuilder::timeout) or
    /// [`RequestBuilder::no_timeout`](crate::RequestBuilder::no_timeout).
    #[must_use]
    pub const fn timeout_secs(mut self, timeout_secs: u64) -> Self {
        self.timeout_secs = timeout_secs;
        self
    }

    /// Set the maximum number of concurrent requests; 0 counts as 1.
    /// Use `None` to disable concurrency limiting.
    #[must_use]
    pub const fn max_concurrent(mut self, max_concurrent: Option<usize>) -> Self {
        self.max_concurrent = max_concurrent;
        self
    }

    /// Set the maximum number of idle connections per host in the pool.
    #[must_use]
    pub const fn pool_max_idle_per_host(mut self, max: usize) -> Self {
        self.pool_max_idle_per_host = Some(max);
        self
    }

    /// Set the connect timeout in seconds. Defaults to 10.
    #[must_use]
    pub const fn connect_timeout_secs(mut self, connect_timeout_secs: u64) -> Self {
        self.connect_timeout_secs = connect_timeout_secs;
        self
    }

    /// Set a read timeout: the time to the first byte of the response and the
    /// longest gap allowed between body chunks. Off by default.
    #[must_use]
    pub const fn read_timeout(mut self, read_timeout: Duration) -> Self {
        self.read_timeout = Some(read_timeout);
        self
    }

    /// Use HTTP/1.1 only. By default HTTP/2 is negotiated through ALPN when
    /// the server offers it.
    #[must_use]
    pub const fn http1_only(mut self) -> Self {
        self.http1_only = true;
        self
    }

    /// Set the HTTP/2 connection-level flow-control window in bytes, at most
    /// `2^31 - 1`; a larger value counts as that.
    ///
    /// The default is `(max_concurrent + 2) * 2 MiB`, at most `2^31 - 1`; with
    /// no concurrency limit and no override the HTTP/2 default is kept.
    /// Ignored with [`Self::http1_only`].
    #[must_use]
    pub const fn http2_connection_window(mut self, bytes: u32) -> Self {
        self.http2_connection_window = Some(bytes);
        self
    }

    /// Give up waiting for a concurrency permit after `deadline`: the request
    /// then fails with [`APIClientError::QueueTimeout`] and is not sent. Off by
    /// default, so a request waits as long as it takes.
    #[must_use]
    pub const fn queue_deadline(mut self, deadline: Duration) -> Self {
        self.queue_deadline = Some(deadline);
        self
    }

    /// Set the retry policy. The default is [`RetryPolicy::default`]; use
    /// [`RetryPolicy::none`] to never retry.
    #[must_use]
    pub fn retry(mut self, policy: RetryPolicy) -> Self {
        self.retry = policy;
        self
    }

    /// Hold the concurrency permit until the response body has been read to its
    /// end (or the response is dropped), instead of releasing it when the
    /// response head arrives. Off by default; a request can opt in with
    /// [`RequestBuilder::hold_permit_until_body_end`](crate::RequestBuilder::hold_permit_until_body_end).
    ///
    /// Deadlock hazard: a task that holds `max_concurrent` responses with unread
    /// bodies and then awaits another request on the same client waits for
    /// itself. Read or drop a response before starting the next request.
    #[must_use]
    pub const fn hold_permit_until_body_end(mut self, hold: bool) -> Self {
        self.hold_permit_until_body_end = hold;
        self
    }

    /// Set how redirects are followed. The default is
    /// [`RedirectPolicy::Follow`] with a limit of 10, as `reqwest` has it.
    /// [`RedirectPolicy::None`] returns the 3xx response itself.
    #[must_use]
    pub const fn redirect_policy(mut self, policy: RedirectPolicy) -> Self {
        self.redirect_policy = policy;
        self
    }

    /// Keep cookies between requests, from `Set-Cookie` responses to later
    /// `Cookie` requests. On by default. With `false` no cookie is stored or
    /// sent, and [`APIClient::clear_cookies`](crate::APIClient::clear_cookies)
    /// does nothing. A `Cookie` header set by hand is still sent.
    #[must_use]
    pub const fn cookie_store(mut self, enabled: bool) -> Self {
        self.cookie_store = enabled;
        self
    }

    /// Accept any TLS certificate, including self-signed and expired ones and
    /// those for another host name. Off by default, and it must stay off
    /// outside tests: it disables the server authentication of TLS. Use it
    /// only for a local CA or a test server. Building a client with it on logs
    /// a warning.
    #[must_use]
    pub const fn danger_accept_invalid_certs(mut self, accept: bool) -> Self {
        self.danger_accept_invalid_certs = accept;
        self
    }

    /// Use the proxy named by the environment (`HTTP_PROXY`, `HTTPS_PROXY`,
    /// `ALL_PROXY` and `NO_PROXY`, in upper or lower case), as `reqwest` does.
    /// On by default. With `false` the environment is ignored and every
    /// request connects directly.
    #[must_use]
    pub const fn use_env_proxy(mut self, enabled: bool) -> Self {
        self.use_env_proxy = enabled;
        self
    }

    /// Trust an extra root certificate; for tests only.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn add_root_certificate(mut self, cert: reqwest::Certificate) -> Self {
        self.root_certificates.push(cert);
        self
    }

    /// The idle connections kept per host: the explicit setting, else the
    /// concurrency limit.
    pub(crate) fn effective_pool_max_idle_per_host(&self) -> Option<usize> {
        self.pool_max_idle_per_host.or(self.max_concurrent)
    }

    /// The HTTP/2 connection window to apply, if any.
    pub(crate) fn effective_http2_connection_window(&self) -> Option<u32> {
        if self.http1_only {
            return None;
        }
        let window = match self.http2_connection_window {
            Some(bytes) => bytes as usize,
            None => self
                .max_concurrent?
                .saturating_add(2)
                .saturating_mul(2 * 1024 * 1024),
        };
        // The most HTTP/2 allows; h2 panics above it.
        Some(u32::try_from(window).map_or(i32::MAX as u32, |w| w.min(i32::MAX as u32)))
    }

    /// Build the [`APIClient`].
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying HTTP client fails to initialize.
    pub fn build(self) -> Result<APIClient, APIClientError> {
        let cookies = Arc::new(CookieJar::new());
        let mut client_builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(self.connect_timeout_secs))
            .redirect(self.redirect_policy.to_reqwest());

        if self.cookie_store {
            client_builder = client_builder.cookie_provider(cookies.clone());
        }

        if !self.use_env_proxy {
            client_builder = client_builder.no_proxy();
        }

        if self.danger_accept_invalid_certs {
            tracing::warn!(
                "TLS certificate verification is disabled: any server certificate is accepted. \
                 Use this only for a local CA or a test server."
            );
            client_builder = client_builder.danger_accept_invalid_certs(true);
        }

        if let Some(read_timeout) = self.read_timeout {
            client_builder = client_builder.read_timeout(read_timeout);
        }

        if let Some(max) = self.effective_pool_max_idle_per_host() {
            client_builder = client_builder.pool_max_idle_per_host(max);
        }

        if self.http1_only {
            client_builder = client_builder.http1_only();
        } else if let Some(window) = self.effective_http2_connection_window() {
            client_builder = client_builder.http2_initial_connection_window_size(window);
        }

        #[cfg(test)]
        for cert in &self.root_certificates {
            client_builder = client_builder.add_root_certificate(cert.clone());
        }

        let client = client_builder.build()?;

        #[cfg(feature = "audit-core")]
        let audit_writes = self
            .audit
            .write_limit
            .unwrap_or_else(|| self.max_concurrent.map(|n| n.saturating_mul(2)))
            .map(limiter);
        #[cfg(feature = "audit-core")]
        let transport = Transport::new(
            client,
            Arc::new(AuditLayer::new(
                cookies.clone(),
                self.audit.auditor,
                audit_writes,
                self.audit.body_limit,
                self.audit.pending_bytes,
            )),
        );
        #[cfg(not(feature = "audit-core"))]
        let transport = Transport::new(client);

        let inner = Arc::new(ClientInner {
            transport,
            semaphore: self.max_concurrent.map(|n| Arc::new(limiter(n))),
            cookies,
            cookie_store: self.cookie_store,
            default_timeout: Some(Duration::from_secs(self.timeout_secs)),
            retry: self.retry,
            queue_deadline: self.queue_deadline,
            hold_permit_default: self.hold_permit_until_body_end,
        });

        Ok(APIClient::from_parts(self.base_url, inner))
    }
}
