#[cfg(feature = "audit-core")]
use crate::audit::RequestAudit;
#[cfg(feature = "audit-core")]
use crate::types::AuditConfig;
use crate::types::HttpRequest;
use crate::{APIClient, APIClientError, Headers, HttpResponse, Method};
use bytes::Bytes;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::Serialize;
use std::borrow::Cow;
use std::time::Duration;
use url::form_urlencoded::Serializer;

/// The total time limit of a request, before it is resolved against the
/// client's default.
#[derive(Clone, Copy)]
enum RequestTimeout {
    /// The client's `timeout_secs`.
    Default,
    /// This limit instead.
    After(Duration),
    /// No limit.
    None,
}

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
    timeout: RequestTimeout,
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
            timeout: RequestTimeout::Default,
            hold_permit: None,
            error: None,
            #[cfg(feature = "audit-core")]
            audit: None,
        }
    }

    /// Set the query exactly as given, without a leading `?`, and send it
    /// byte for byte: nothing is decoded or re-encoded, so `%20` and repeated
    /// keys stay as they are. It replaces an earlier `raw_query`, and a
    /// [`Self::query`] call after it appends to it. The URL parser still
    /// percent-encodes a space, `"`, `#`, `<` and `>`, which cannot appear in
    /// a query as given.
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
        let mut encoder = Serializer::for_suffix(std::mem::take(&mut self.query), 0);
        encoder.extend_pairs(pairs);
        self.query = encoder.finish();
        self
    }

    /// Set a header, replacing an earlier one of the same name. An invalid name
    /// or value makes [`Self::send`] fail with [`APIClientError::InvalidHeader`].
    pub fn header(mut self, name: &str, value: &str) -> Self {
        match (HeaderName::try_from(name), HeaderValue::try_from(value)) {
            (Ok(n), Ok(v)) => {
                self.headers.insert(n, v);
            }
            (Err(_), _) => self.fail(invalid_name(name)),
            // The value is not echoed: it may be a credential.
            (_, Err(_)) => self.fail(invalid_value(name)),
        }
        self
    }

    /// Add a header after any earlier one of the same name, so the header is
    /// sent once per value. The error cases are those of [`Self::header`].
    pub fn header_append(mut self, name: &str, value: &str) -> Self {
        match (HeaderName::try_from(name), HeaderValue::try_from(value)) {
            (Ok(n), Ok(v)) => {
                self.headers.append(n, v);
            }
            (Err(_), _) => self.fail(invalid_name(name)),
            (_, Err(_)) => self.fail(invalid_value(name)),
        }
        self
    }

    /// Set a header from raw bytes, replacing an earlier one of the same name.
    /// Bytes that are not a valid header value (such as a line break) make
    /// [`Self::send`] fail with [`APIClientError::InvalidHeader`].
    pub fn header_bytes(mut self, name: &str, value: impl AsRef<[u8]>) -> Self {
        match (
            HeaderName::try_from(name),
            HeaderValue::from_bytes(value.as_ref()),
        ) {
            (Ok(n), Ok(v)) => {
                self.headers.insert(n, v);
            }
            (Err(_), _) => self.fail(invalid_name(name)),
            (_, Err(_)) => self.fail(invalid_value(name)),
        }
        self
    }

    /// Merge `headers` in; a name set here already is replaced.
    pub fn headers(mut self, headers: Headers) -> Self {
        if self.headers.is_empty() {
            self.headers = headers.into_map();
        } else {
            self.headers.extend(headers.into_map());
        }
        self
    }

    /// Send `value` serialized as JSON, with `Content-Type: application/json`.
    /// A serialization error makes [`Self::send`] fail with [`APIClientError::Json`].
    pub fn json<T: Serialize + ?Sized>(mut self, value: &T) -> Self {
        match serde_json::to_vec(value) {
            Ok(body) => {
                self.body = Some(Bytes::from(body));
                self.headers.insert(
                    reqwest::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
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

    /// Limit this request's total time, from sending to the end of the body,
    /// instead of the client's `timeout_secs`.
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = RequestTimeout::After(timeout);
        self
    }

    /// Put no time limit on this request.
    pub const fn no_timeout(mut self) -> Self {
        self.timeout = RequestTimeout::None;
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
            timeout: match self.timeout {
                RequestTimeout::Default => inner.default_timeout,
                RequestTimeout::After(limit) => Some(limit),
                RequestTimeout::None => None,
            },
            hold_permit: self.hold_permit.unwrap_or(inner.hold_permit_default),
            #[cfg(feature = "audit-core")]
            audit: self.audit.map(|config| {
                std::sync::Arc::new(RequestAudit::new(
                    config,
                    &self.uri,
                    inner.transport.audit.has_auditor(),
                ))
            }),
        };
        self.client.execute(req).await
    }

    /// Keep the first error.
    fn fail(&mut self, e: APIClientError) {
        self.error.get_or_insert(e);
    }
}

/// The error for a header name that is not valid.
fn invalid_name(name: &str) -> APIClientError {
    APIClientError::InvalidHeader(format!("invalid header name `{name}`"))
}

/// The error for a header value that is not valid. The value is not echoed:
/// it may be a credential.
fn invalid_value(name: &str) -> APIClientError {
    APIClientError::InvalidHeader(format!("invalid value for header `{name}`"))
}
