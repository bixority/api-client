use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};

/// Builder for the request header collection.
#[derive(Clone, Debug, Default)]
pub struct Headers {
    inner: HeaderMap,
}

impl Headers {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn insert(mut self, key: &str, value: &str) -> Self {
        if let (Ok(name), Ok(val)) = (HeaderName::try_from(key), HeaderValue::try_from(value)) {
            self.inner.insert(name, val);
        }
        self
    }

    #[must_use]
    pub fn content_type(self, content_type: &str) -> Self {
        self.insert("content-type", content_type)
    }

    #[must_use]
    pub fn authorization_bearer(mut self, token: &str) -> Self {
        // Marked sensitive: the token stays out of `Debug` output and out of
        // the HTTP/2 header compression table.
        if let Ok(mut value) = HeaderValue::try_from(format!("Bearer {token}")) {
            value.set_sensitive(true);
            self.inner.insert(AUTHORIZATION, value);
        }
        self
    }

    pub(crate) fn into_map(self) -> HeaderMap {
        self.inner
    }

    #[must_use]
    pub fn get(&self, key: &str) -> Option<String> {
        self.inner
            .get(key)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    }
}
