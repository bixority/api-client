//! How a response is rendered into audit records and the log.

use super::utils::{REDACTED, is_credential, pretty_body};
use reqwest::header::{HeaderName, HeaderValue, SET_COOKIE};
use std::fmt;

/// The most a body is parsed and pretty-printed for the log.
const PRETTY_MAX: usize = 256 * 1024;

/// A response body as it is logged: valid JSON of at most `PRETTY_MAX` bytes
/// pretty-printed, other valid UTF-8 as is, anything else as a size.
pub fn log_body(body: &[u8]) -> std::borrow::Cow<'_, str> {
    use std::borrow::Cow;
    match std::str::from_utf8(body) {
        Ok(_) if body.len() <= PRETTY_MAX => Cow::Owned(pretty_body(body)),
        Ok(text) => Cow::Borrowed(text),
        Err(_) => Cow::Owned(format!("<{} bytes, not UTF-8>", body.len())),
    }
}

/// The response head as every response record starts with it: the status line,
/// the headers (a credential header and every `set-cookie` value as
/// [`REDACTED`]) and a blank line.
pub fn head_block(resp: &reqwest::Response) -> String {
    use std::fmt::Write as _;
    let headers = resp.headers();
    let size = |(name, value): (&HeaderName, &HeaderValue)| name.as_str().len() + value.len() + 3;
    let mut out = String::with_capacity(64 + headers.iter().map(size).sum::<usize>());
    let _ = writeln!(out, "{:?} {}", resp.version(), resp.status());
    for (name, value) in headers {
        out.push_str(name.as_str());
        out.push_str(": ");
        if name == SET_COOKIE || is_credential(name, value) {
            out.push_str(REDACTED);
        } else {
            out.push_str(&String::from_utf8_lossy(value.as_bytes()));
        }
        out.push('\n');
    }
    out.push('\n');
    out
}

/// The prefix of the log lines of one call: `[audit]`, or `[audit:name]`. It
/// only formats when a log line is written.
#[derive(Clone, Copy)]
pub struct LogPrefix<'a>(pub(super) Option<&'a str>);

impl fmt::Display for LogPrefix<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(name) => write!(f, "[audit:{name}]"),
            None => f.write_str("[audit]"),
        }
    }
}
