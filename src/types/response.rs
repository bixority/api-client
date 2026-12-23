use crate::types::{APIClientError, StatusCode};
use bytes::Bytes;
use futures::{Stream, StreamExt};
use serde::de::DeserializeOwned;
use tokio::sync::OwnedSemaphorePermit;

/// Response wrapper that keeps `reqwest` an implementation detail.
pub struct HttpResponse {
    status: StatusCode,
    inner: reqwest::Response,
    /// The concurrency permit, when it is held until the body ends.
    permit: Option<OwnedSemaphorePermit>,
}

impl HttpResponse {
    pub(crate) fn from_reqwest(
        inner: reqwest::Response,
        permit: Option<OwnedSemaphorePermit>,
    ) -> Self {
        let status = StatusCode(inner.status().as_u16());
        Self {
            status,
            inner,
            permit,
        }
    }

    #[must_use]
    pub const fn status(&self) -> StatusCode {
        self.status
    }

    /// Get a single header value as a string; `None` also when it is not
    /// visible ASCII. [`Self::header_value`] borrows it, whatever it holds.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<String> {
        self.header_value(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    }

    /// Borrow a single header value without conversion or allocation.
    /// This is the first value when the header is sent more than once.
    #[must_use]
    pub fn header_value(&self, name: &str) -> Option<&http::HeaderValue> {
        self.inner.headers().get(name)
    }

    /// Borrow every value of a header, in the order received, without
    /// conversion or allocation. Empty when the header is absent.
    pub fn header_values<'a>(
        &'a self,
        name: &str,
    ) -> impl Iterator<Item = &'a http::HeaderValue> + use<'a> {
        self.inner.headers().get_all(name).iter()
    }

    /// Borrow all the response headers, without a copy. Use
    /// [`Self::header_values`] for a header that is sent more than once.
    #[must_use]
    pub fn headers(&self) -> &http::HeaderMap {
        self.inner.headers()
    }

    /// Consume the response, parsing the body as JSON.
    ///
    /// # Errors
    ///
    /// Returns an error if the body cannot be read or fails to deserialize into `T`.
    pub async fn json<T: DeserializeOwned>(self) -> Result<T, APIClientError> {
        let _permit = self.permit;
        self.inner.json::<T>().await.map_err(APIClientError::from)
    }

    /// Consume the response, returning the body as UTF-8 text; what is not
    /// valid UTF-8 is replaced with `U+FFFD`. Another `charset` is decoded only
    /// when some crate in the build turns on the `charset` feature of `reqwest`.
    ///
    /// # Errors
    ///
    /// Returns an error if the body cannot be read.
    pub async fn text(self) -> Result<String, APIClientError> {
        let other_charset = self.header_value("content-type").is_some_and(|v| {
            let v = v.as_bytes().to_ascii_lowercase();
            let names = |s: &[u8]| v.windows(s.len()).any(|w| w == s);
            names(b"charset") && !names(b"utf-8")
        });
        if other_charset {
            let _permit = self.permit;
            return self.inner.text().await.map_err(APIClientError::from);
        }
        let body = self.collect(usize::MAX).await?;
        let marks = [&b"\xef\xbb\xbf"[..], b"\xff\xfe", b"\xfe\xff"];
        if marks.iter().any(|mark| body.starts_with(mark)) {
            // `reqwest` drops the byte order mark, and decodes UTF-16 by it,
            // with that feature only.
            return Ok(reqwest::Response::from(http::Response::new(body))
                .text()
                .await?);
        }
        // Valid UTF-8 in a buffer of our own is taken over, not copied.
        Ok(String::from_utf8(Vec::from(body))
            .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned()))
    }

    /// Consume the response, returning the body as bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if the body cannot be read.
    pub async fn bytes(self) -> Result<Bytes, APIClientError> {
        self.collect(usize::MAX).await
    }

    /// Consume the response, returning at most `limit` bytes of its body.
    ///
    /// Both the declared content length and the actual streamed bytes are
    /// checked. A body that exceeds the limit is not returned.
    ///
    /// # Errors
    ///
    /// Returns an error if the body cannot be read or exceeds `limit`.
    pub async fn bytes_limited(self, limit: usize) -> Result<Bytes, APIClientError> {
        self.collect(limit).await
    }

    /// Read the body, of at most `limit` bytes: a body that arrives in one
    /// piece as it is, any other into one buffer of its declared length.
    /// (`reqwest` keeps the pieces and then joins them: the body twice.)
    async fn collect(mut self, limit: usize) -> Result<Bytes, APIClientError> {
        // The body of an audited response does not know its length; the header
        // does, but it counts for nothing beside a transfer encoding.
        let declared = self.inner.content_length().or_else(|| {
            if self.header_value("transfer-encoding").is_some() {
                return None;
            }
            let value = self.header_value("content-length")?;
            value.to_str().ok()?.parse().ok()
        });
        let declared = declared.map_or(0, |n| usize::try_from(n).unwrap_or(usize::MAX));
        if declared > limit {
            return Err(APIClientError::ResponseTooLarge { limit });
        }
        // The header values share the first read buffer, which could not be
        // used again while they live.
        self.inner.headers_mut().clear();
        let mut whole = Bytes::new();
        let mut body = Vec::new();
        while let Some(chunk) = self
            .inner
            .chunk()
            .await
            .map_err(|e| e.with_url(self.inner.url().clone()))?
        {
            // One of the two is empty.
            if chunk.len() > limit - whole.len() - body.len() {
                return Err(APIClientError::ResponseTooLarge { limit });
            }
            if whole.is_empty() && body.is_empty() && chunk.len() == declared {
                whole = chunk;
                continue;
            }
            if body.is_empty() {
                // Only a hint: when it cannot be had, the buffer grows.
                let _ = body.try_reserve_exact(declared);
                // More than was declared: it was not the whole body.
                body.extend_from_slice(&std::mem::take(&mut whole));
            }
            body.extend_from_slice(&chunk);
        }
        // The caller may keep the body: no more than its length.
        body.shrink_to_fit();
        Ok(if body.is_empty() { whole } else { body.into() })
    }

    /// Consume the response, returning the body as a stream of bytes.
    ///
    /// A permit held until the body ends (see
    /// [`APIClientBuilder::hold_permit_until_body_end`](crate::APIClientBuilder::hold_permit_until_body_end))
    /// is released when the stream yields `None`, or when it is dropped.
    ///
    /// # Errors
    ///
    /// None: the result is always `Ok`.
    pub fn bytes_stream(
        self,
    ) -> Result<impl Stream<Item = reqwest::Result<Bytes>>, APIClientError> {
        let Self { inner, permit, .. } = self;
        // The permit moves into a stream that ends without items once the body
        // stream is done; dropping the chain earlier drops it too.
        // (`ready` keeps the stream `Unpin`.)
        let release = futures::stream::once(std::future::ready(permit)).filter_map(|permit| {
            drop(permit);
            std::future::ready(None::<reqwest::Result<Bytes>>)
        });
        Ok(inner.bytes_stream().chain(release))
    }
}
