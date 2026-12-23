use crate::types::Method;
use chrono::{Datelike, Timelike, Utc};
use percent_encoding::percent_decode_str;
use std::fmt::{Display, Write as _};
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
    /// Whether to audit the response. Its body is stored once the caller has
    /// read it to its end. If false, only the request is recorded, and the
    /// error of a call that fails.
    pub audit_response_body: bool,
}

impl AuditConfig {
    /// Create a new audit configuration with the given name.
    ///
    /// The name is part of the key of each record. What a key cannot have is
    /// replaced or left out there, and a very long name is cut.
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

    /// Do not audit the response: only the request is recorded, and the error
    /// of a call that fails.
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

/// The most bytes of one segment of a key that come from a name or a URI: what
/// a file name can have.
const SEGMENT_MAX: usize = 255;

/// Where the part of a key that comes from the name and the URI ends: an S3 key
/// has at most 1024 bytes, and the file name still follows.
const STEM_MAX: usize = 900;

/// Append the segments of `part`, each with a `/` behind it, spelled so that an
/// object URL can hold them: a store refuses any other key, and the record
/// would be lost. Empty segments (a request to `/`) and dots are left out, `?`,
/// `#`, `\` and control characters become `_`, and the `%` of a segment whose
/// escapes hide any of these, or bytes that are not UTF-8, is escaped itself.
/// What is too long is cut; the record has the whole URL.
fn push_segments(out: &mut String, part: &str) {
    let skipped = |segment: &str| matches!(segment, "" | "." | "..");
    for segment in part.split('/') {
        let room = SEGMENT_MAX.min(STEM_MAX.saturating_sub(out.len()));
        let segment = &segment[..segment.floor_char_boundary(room)];
        if skipped(segment) {
            continue;
        }
        let decodes = percent_decode_str(segment)
            .decode_utf8()
            .is_ok_and(|s| !s.contains(|c: char| c.is_control()) && !s.split('/').any(skipped));
        for c in segment.chars() {
            match c {
                '%' if !decodes => out.push_str("%25"),
                '?' | '#' | '\\' => out.push('_'),
                c if c.is_control() => out.push('_'),
                c => out.push(c),
            }
        }
        out.push('/');
    }
}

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
        let mut out = key_stem(
            self.root_path.as_deref(),
            &self.date_path,
            &self.audit_name,
            &self.uri_path,
            method,
            &self.timestamp,
            &self.request_id,
        );
        out.push_str(suffix);
        out.push_str(".txt");
        out
    }
}

/// What the keys of the records of a new request start with; only what kind of
/// record it is follows. Written in one go: it is what [`AuditMetadata::path`]
/// makes of its parts, without them.
pub fn new_key_stem(root: Option<&str>, name: &str, uri: &str, method: Method) -> String {
    let now = Utc::now();
    let (year, month, day) = (now.year(), now.month(), now.day());
    let mut buf = Uuid::encode_buffer();
    let hex = Uuid::new_v4().simple().encode_lower(&mut buf);
    key_stem(
        root,
        format_args!("{year:04}/{month:02}/{day:02}"),
        name,
        uri,
        method,
        format_args!(
            "{:02}{month:02}{day:02}_{:02}{:02}{:02}",
            year % 100,
            now.hour(),
            now.minute(),
            now.second()
        ),
        &hex[hex.len() - REQUEST_ID_LEN..],
    )
}

/// `[{root}/]{date}/{name}/{uri}/{METHOD}_{timestamp}_{id}_`. Only the path of
/// `uri` is kept: an object URL cannot hold a query or a fragment, and
/// `RequestBuilder::query` adds none to the key either.
fn key_stem(
    root: Option<&str>,
    date: impl Display,
    name: &str,
    uri: &str,
    method: Method,
    timestamp: impl Display,
    id: &str,
) -> String {
    let root = root.map(|r| r.trim_matches('/')).filter(|r| !r.is_empty());
    let cap = root.map_or(0, str::len) + name.len() + uri.len() + id.len() + 64;
    let mut out = String::with_capacity(cap);
    if let Some(root) = root {
        out.push_str(root);
        out.push('/');
    }
    let _ = write!(out, "{date}/");
    push_segments(&mut out, name);
    push_segments(&mut out, uri.split(['?', '#']).next().unwrap_or_default());
    let _ = write!(out, "{method}_{timestamp}_{id}_");
    out
}
