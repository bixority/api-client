use reqwest::cookie::{CookieStore, Jar};
use reqwest::header::HeaderValue;
use std::sync::{PoisonError, RwLock, RwLockReadGuard};
use url::Url;

/// Cookie store shared between the `reqwest` client and the audit layer.
///
/// Wraps [`reqwest::cookie::Jar`] in an [`RwLock`] so the inner jar can be
/// replaced when callers ask to clear all cookies.
#[derive(Default)]
pub struct CookieJar {
    inner: RwLock<Jar>,
}

impl CookieJar {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn read(&self) -> RwLockReadGuard<'_, Jar> {
        self.inner.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Drop every stored cookie.
    pub(crate) fn clear(&self) {
        let mut guard = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        *guard = Jar::default();
    }

    /// Return the `Cookie` header value that would be sent for `url`, if any.
    pub(crate) fn cookie_header(&self, url: &Url) -> Option<HeaderValue> {
        self.read().cookies(url)
    }
}

impl CookieStore for CookieJar {
    fn set_cookies(&self, cookie_headers: &mut dyn Iterator<Item = &HeaderValue>, url: &Url) {
        self.read().set_cookies(cookie_headers, url);
    }

    fn cookies(&self, url: &Url) -> Option<HeaderValue> {
        self.cookie_header(url)
    }
}
