#[cfg(feature = "audit-core")]
use crate::audit::RequestAudit;
#[cfg(feature = "audit-core")]
use crate::types::AuditConfig;
use crate::types::{HttpRequest, header_pair};
use crate::{APIClient, APIClientError, Headers, HttpResponse, Method};
use bytes::Bytes;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderValue, InvalidHeaderValue};
use serde::Serialize;
use std::borrow::Cow;
use std::time::Duration;
use url::form_urlencoded::Serializer;

/// A request under construction, started with [`APIClient::get`],
/// [`APIClient::post`], [`APIClient::req`] and the like. Nothing is sent until
/// [`Self::send`]; a bad header or JSON value is reported there.
#[must_use = "a request is only sent by `send().await`"]
pub struct RequestBuilder<'a> {
    client: &'a APIClient,
    method: Method,
    uri: Cow<'a, str>,
    /// The encoded query string, without a leading `?`.
    query: String,
    headers: HeaderMap,
    body: Option<Bytes>,
    /// Instead of the client's `timeout_secs`; `Duration::MAX` is no limit.
    timeout: Option<Duration>,
    hold_permit: Option<bool>,
    error: Option<APIClientError>,
    #[cfg(feature = "audit-core")]
    audit: Option<AuditConfig>,
}

impl<'a> RequestBuilder<'a> {
    pub(crate) fn new(client: &'a APIClient, method: Method, uri: Cow<'a, str>) -> Self {
        Self {
            client,
            method,
            uri,
            query: String::new(),
            headers: HeaderMap::new(),
            body: None,
            timeout: None,
            hold_permit: None,
            error: None,
            #[cfg(feature = "audit-core")]
            audit: None,
        }
    }

    /// Set the query as given, without a leading `?`. What is encoded already
    /// is not decoded or encoded again, so `%20` and repeated keys stay as they
    /// are. It replaces an earlier `raw_query` or [`Self::query`], and a
    /// `query` call after it appends to it. The URL parser still
    /// percent-encodes a space, `"`, `#`, `<`, `>`, `'`, control characters and
    /// anything that is not ASCII, and it removes tabs and line breaks: encode
    /// those yourself when the exact bytes matter, as for a signed query.
    pub fn raw_query(mut self, query: &str) -> Self {
        query.clone_into(&mut self.query);
        self
    }

    /// Append query parameters. Names may repeat; the order is kept.
    pub fn query<I, K, V>(mut self, pairs: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        // Room for a few parameters in one step.
        self.query.reserve(64);
        let mut encoder = Serializer::for_suffix(std::mem::take(&mut self.query), 0);
        encoder.extend_pairs(pairs);
        self.query = encoder.finish();
        self
    }

    /// Set a header, replacing an earlier one of the same name. An invalid name
    /// or value makes [`Self::send`] fail with [`APIClientError::InvalidHeader`].
    pub fn header(self, name: &str, value: &str) -> Self {
        self.set(name, HeaderValue::try_from(value), false)
    }

    /// Add a header after any earlier one of the same name, so the header is
    /// sent once per value. The error cases are those of [`Self::header`].
    pub fn header_append(self, name: &str, value: &str) -> Self {
        self.set(name, HeaderValue::try_from(value), true)
    }

    /// Set a header from raw bytes, replacing an earlier one of the same name.
    /// Bytes that are not a valid header value (such as a line break) make
    /// [`Self::send`] fail with [`APIClientError::InvalidHeader`].
    pub fn header_bytes(self, name: &str, value: impl AsRef<[u8]>) -> Self {
        self.set(name, HeaderValue::from_bytes(value.as_ref()), false)
    }

    fn set(
        mut self,
        name: &str,
        value: Result<HeaderValue, InvalidHeaderValue>,
        append: bool,
    ) -> Self {
        match header_pair(name, value) {
            Ok((name, value)) if append => {
                self.headers.append(name, value);
            }
            Ok((name, value)) => {
                self.headers.insert(name, value);
            }
            Err(e) => self.fail(APIClientError::InvalidHeader(e)),
        }
        self
    }

    /// Merge `headers` in; a name set here already is replaced. An invalid one
    /// among them makes [`Self::send`] fail with [`APIClientError::InvalidHeader`].
    pub fn headers(mut self, headers: Headers) -> Self {
        match headers.into_map() {
            Ok(headers) if self.headers.is_empty() => self.headers = headers,
            Ok(headers) => self.headers.extend(headers),
            Err(e) => self.fail(e),
        }
        self
    }

    /// Send `value` serialized as JSON, with `Content-Type: application/json`
    /// unless the request has another one.
    /// A serialization error makes [`Self::send`] fail with [`APIClientError::Json`].
    pub fn json<T: Serialize + ?Sized>(mut self, value: &T) -> Self {
        match serde_json::to_vec(value) {
            Ok(body) => {
                self.body = Some(Bytes::from(body));
                self.headers
                    .entry(CONTENT_TYPE)
                    .or_insert(HeaderValue::from_static("application/json"));
            }
            Err(e) => self.fail(APIClientError::Json(e)),
        }
        self
    }

    /// Send `body` as the request body.
    pub fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = Some(body.into());
        self
    }

    /// Limit the time of each attempt, from sending to the end of the body,
    /// instead of the client's `timeout_secs`. An attempt that times out is
    /// retried under the [`RetryPolicy`](crate::RetryPolicy), and the waits
    /// between attempts and for a permit are not counted, so `send()` can take
    /// a few times as long.
    ///
    /// A call that is dropped before its response arrives, as an outer
    /// `tokio::time::timeout` does, leaves only the request record in the audit;
    /// one that ends by this timeout gets a `response_error` record too.
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Put no time limit on this request.
    pub const fn no_timeout(mut self) -> Self {
        self.timeout = Some(Duration::MAX);
        self
    }

    /// Hold the concurrency permit until the response body has been read to its
    /// end (or the response is dropped), instead of releasing it at the
    /// response head. See the deadlock hazard at
    /// [`APIClientBuilder::hold_permit_until_body_end`](crate::APIClientBuilder::hold_permit_until_body_end).
    pub const fn hold_permit_until_body_end(mut self) -> Self {
        self.hold_permit = Some(true);
        self
    }

    /// Audit this request.
    #[cfg(feature = "audit-core")]
    pub fn audit(mut self, config: AuditConfig) -> Self {
        self.audit = Some(config);
        self
    }

    /// Send the request, retrying under the client's
    /// [`RetryPolicy`](crate::RetryPolicy).
    ///
    /// # Errors
    ///
    /// Returns an error if a builder step was invalid, the URL cannot be
    /// parsed, the permit wait ran out, or the HTTP call fails.
    pub async fn send(self) -> Result<HttpResponse, APIClientError> {
        if let Some(e) = self.error {
            return Err(e);
        }
        let url = self.client.build_url(&self.uri, &self.query)?;

        let inner = &self.client.inner;
        let req = HttpRequest {
            method: self.method,
            url,
            headers: self.headers,
            body: self.body,
            timeout: self.timeout,
            hold_permit: self.hold_permit.unwrap_or(inner.hold_permit_default),
            #[cfg(feature = "audit-core")]
            audit: self.audit.and_then(|config| {
                let layer = &inner.transport.audit;
                RequestAudit::new(config, &self.uri, self.method, layer).map(std::sync::Arc::new)
            }),
        };
        self.client.execute(req).await
    }

    /// Keep the first error.
    fn fail(&mut self, e: APIClientError) {
        self.error.get_or_insert(e);
    }
}
