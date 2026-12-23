use crate::types::APIClientError;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, InvalidHeaderValue};

/// The name and value of a header, or why they cannot be one. The value is not
/// echoed: it may be a credential.
pub fn header_pair(
    name: &str,
    value: Result<HeaderValue, InvalidHeaderValue>,
) -> Result<(HeaderName, HeaderValue), String> {
    let key = HeaderName::try_from(name).map_err(|_| format!("invalid header name `{name}`"))?;
    let value = value.map_err(|_| format!("invalid value for header `{name}`"))?;
    Ok((key, value))
}

/// Builder for the request header collection. A header with an invalid name or
/// value is not set, and makes [`RequestBuilder::send`](crate::RequestBuilder::send)
/// fail with [`APIClientError::InvalidHeader`].
#[derive(Clone, Debug, Default)]
pub struct Headers {
    inner: HeaderMap,
    /// Why the first header that is not valid could not be set.
    invalid: Option<String>,
}

impl Headers {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn insert(self, key: &str, value: &str) -> Self {
        self.set(key, HeaderValue::try_from(value))
    }

    fn set(mut self, name: &str, value: Result<HeaderValue, InvalidHeaderValue>) -> Self {
        match header_pair(name, value) {
            Ok((name, value)) => {
                self.inner.insert(name, value);
            }
            Err(e) => {
                self.invalid.get_or_insert(e);
            }
        }
        self
    }

    #[must_use]
    pub fn content_type(self, content_type: &str) -> Self {
        self.insert("content-type", content_type)
    }

    #[must_use]
    pub fn authorization_bearer(self, token: &str) -> Self {
        // Marked sensitive: the token stays out of `Debug` output and out of
        // the HTTP/2 header compression table.
        let value = HeaderValue::try_from(format!("Bearer {token}")).map(|mut value| {
            value.set_sensitive(true);
            value
        });
        self.set("authorization", value)
    }

    /// The headers, or the first one that is not valid.
    pub(crate) fn into_map(self) -> Result<HeaderMap, APIClientError> {
        match self.invalid {
            None => Ok(self.inner),
            Some(e) => Err(APIClientError::InvalidHeader(e)),
        }
    }

    #[must_use]
    pub fn get(&self, key: &str) -> Option<String> {
        self.inner
            .get(key)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    }
}
