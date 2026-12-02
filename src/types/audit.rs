use crate::types::Method;
use chrono::Utc;
use std::sync::OnceLock;
use uuid::Uuid;

/// The root path from `API_CLIENT_AUDIT_PATH`, read once: a change to the
/// variable after the first [`AuditConfig`] is made is ignored.
fn env_audit_path() -> Option<String> {
    static PATH: OnceLock<Option<String>> = OnceLock::new();
    PATH.get_or_init(|| std::env::var("API_CLIENT_AUDIT_PATH").ok())
        .clone()
}

/// Configuration for auditing a single request.
#[derive(Clone, Debug)]
pub struct AuditConfig {
    /// Optional name for this audit entry.
    pub name: Option<String>,
    /// Optional root path for audit storage.
    pub path: Option<String>,
    /// Whether to audit the response body. If false, the response can be streamed.
    /// The body is stored once the caller has read it to its end.
    pub audit_response_body: bool,
}

impl AuditConfig {
    /// Create a new audit configuration with the given name.
    ///
    /// The audit path starts as `API_CLIENT_AUDIT_PATH`, if set (read once, see
    /// [`Self::default`]).
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            ..Self::default()
        }
    }

    /// Set the root path for audit storage.
    #[must_use]
    pub fn with_path(mut self, path: impl Into<String>) -> Self {
        self.path = Some(path.into());
        self
    }

    /// Set the root path for audit storage.
    #[deprecated(since = "0.3.0", note = "use `with_path`")]
    #[must_use]
    pub fn path(self, path: impl Into<String>) -> Self {
        self.with_path(path)
    }

    /// Set the name for this audit entry.
    #[must_use]
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Disable auditing of the response body, allowing it to be streamed.
    #[must_use]
    pub const fn mute_response(mut self) -> Self {
        self.audit_response_body = false;
        self
    }
}

impl Default for AuditConfig {
    /// No name; the path comes from `API_CLIENT_AUDIT_PATH`, read once (see [`Self::new`]).
    fn default() -> Self {
        Self {
            name: None,
            path: env_audit_path(),
            audit_response_body: true,
        }
    }
}

/// Hex digits of the request id: the tail of a random UUID, the same digits
/// that end its hyphenated form (its last group).
const REQUEST_ID_LEN: usize = 12;

/// Metadata for auditing a request/response pair.
#[derive(Clone, Debug)]
pub struct AuditMetadata {
    pub root_path: Option<String>,
    pub date_path: String,
    pub timestamp: String,
    pub request_id: String,
    pub uri_path: String,
    pub audit_name: String,
}

impl AuditMetadata {
    #[must_use]
    pub fn new(audit_name: impl Into<String>, uri: &str) -> Self {
        let now = Utc::now();
        let mut buf = Uuid::encode_buffer();
        let hex = Uuid::new_v4().simple().encode_lower(&mut buf);
        let request_id = hex[hex.len() - REQUEST_ID_LEN..].to_owned();

        Self {
            root_path: None,
            date_path: now.format("%Y/%m/%d").to_string(),
            timestamp: now.format("%y%m%d_%H%M%S").to_string(),
            request_id,
            uri_path: uri.trim_matches('/').to_owned(),
            audit_name: audit_name.into(),
        }
    }

    #[must_use]
    pub fn with_root_path(mut self, root_path: Option<String>) -> Self {
        self.root_path = root_path;
        self
    }

    #[must_use]
    pub fn path(&self, method: Method, suffix: &str) -> String {
        use std::fmt::Write as _;

        let root = self
            .root_path
            .as_deref()
            .map(|r| r.trim_matches('/'))
            .filter(|r| !r.is_empty());
        let cap = root.map_or(0, |r| r.len() + 1)
            + self.date_path.len()
            + self.audit_name.len()
            + self.uri_path.len()
            + self.timestamp.len()
            + self.request_id.len()
            + suffix.len()
            + 32;
        let mut out = String::with_capacity(cap);
        if let Some(root) = root {
            out.push_str(root);
            out.push('/');
        }
        out.push_str(&self.date_path);
        out.push('/');
        out.push_str(&self.audit_name);
        out.push('/');
        // Empty URI segments (a request to `/`) are skipped: an empty object
        // path segment is refused by the object storage client.
        for segment in self.uri_path.split('/').filter(|s| !s.is_empty()) {
            out.push_str(segment);
            out.push('/');
        }
        let _ = write!(
            out,
            "{method}_{}_{}_{suffix}.txt",
            self.timestamp, self.request_id
        );
        out
    }
}
