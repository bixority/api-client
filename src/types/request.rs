#[cfg(feature = "audit-core")]
use crate::audit::RequestAudit;
use crate::types::Method;
use reqwest::header::HeaderMap;
use std::time::Duration;

/// Internal request representation handed to the transport.
#[derive(Clone, Debug)]
pub struct HttpRequest {
    pub(crate) method: Method,
    pub(crate) url: url::Url,
    pub(crate) headers: HeaderMap,
    pub(crate) body: Option<bytes::Bytes>,
    /// The total time limit, resolved against the client's default when the
    /// request is built; `None` is no limit.
    pub(crate) timeout: Option<Duration>,
    pub(crate) hold_permit: bool,
    /// Shared by the clones of this request, i.e. its attempts.
    #[cfg(feature = "audit-core")]
    pub(crate) audit: Option<std::sync::Arc<RequestAudit>>,
}
