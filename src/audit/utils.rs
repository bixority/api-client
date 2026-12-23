use crate::types::{HttpRequest, Method};
use bytes::Bytes;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue, PROXY_AUTHORIZATION};

/// What a credential is replaced with in an audited request.
pub const REDACTED: &str = "<redacted>";

/// Whether a header's value is a credential: `Authorization`,
/// `Proxy-Authorization`, or any value marked sensitive.
pub(super) fn is_credential(name: &HeaderName, value: &HeaderValue) -> bool {
    value.is_sensitive() || name == AUTHORIZATION || name == PROXY_AUTHORIZATION
}

/// Whether `b` can appear in a shell word without quoting.
const fn is_safe_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'_' | b'-' | b'.' | b'/' | b':' | b'=' | b'@' | b',' | b'+'
        )
}

/// POSIX-shell-quote a string.
#[must_use]
pub fn shell_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    push_quoted(&mut out, &[s]);
    out
}

/// Append `parts` (concatenated) to `out`, POSIX-shell-quoted: as is when every
/// byte is safe, otherwise in single quotes. [`shell_quote`] is this for one part.
fn push_quoted(out: &mut String, parts: &[&str]) {
    if parts.iter().all(|p| p.is_empty()) {
        out.push_str("''");
        return;
    }
    if parts.iter().all(|p| p.bytes().all(is_safe_byte)) {
        for p in parts {
            out.push_str(p);
        }
        return;
    }
    out.push('\'');
    for p in parts {
        for (i, chunk) in p.split('\'').enumerate() {
            if i > 0 {
                out.push_str(r"'\''");
            }
            out.push_str(chunk);
        }
    }
    out.push('\'');
}

/// The size of what [`request_to_curl_chunks`] makes of a request, without
/// the escapes in its body (nor what a body that is not UTF-8 grows by).
pub(super) fn request_size(req: &HttpRequest) -> usize {
    let headers = req.headers.iter();
    let headers: usize = headers.map(|(n, v)| n.as_str().len() + v.len() + 8).sum();
    let body = req.body.as_ref().map_or(0, Bytes::len);
    req.url.as_str().len() + headers + body + 24
}

/// Write everything of the curl command that precedes the body (`curl -i -X
/// <method> <url> -H ... [-b ...]`) into a `String` with room for `extra` more
/// bytes.
fn curl_head(
    url: &str,
    method: Method,
    headers: &HeaderMap,
    cookies: Option<&str>,
    extra: usize,
) -> String {
    let method = method.as_str();
    let mut cap = "curl -i -X ".len() + method.len() + 1 + url.len() + 2 + extra;
    for (name, value) in headers {
        // `REDACTED` stands in for a credential. For any other value the same
        // bytes are room for three escaped single quotes (3 extra bytes
        // each), so a quote in a header does not grow the buffer.
        cap += " -H ".len() + name.as_str().len() + 2 + value.len() + 2 + REDACTED.len();
    }
    if let Some(c) = cookies {
        cap += " -b ".len() + c.len() + 2;
    }

    let mut out = String::with_capacity(cap);
    out.push_str("curl -i -X ");
    out.push_str(method);
    out.push(' ');
    push_quoted(&mut out, &[url]);

    for (name, value) in headers {
        out.push_str(" -H ");
        if is_credential(name, value) {
            match value.to_str().unwrap_or("").split_once(' ') {
                Some((scheme, _)) if !scheme.is_empty() => {
                    push_quoted(&mut out, &[name.as_str(), ": ", scheme, " ", REDACTED]);
                }
                _ => push_quoted(&mut out, &[name.as_str(), ": ", REDACTED]),
            }
        } else {
            let value = String::from_utf8_lossy(value.as_bytes());
            push_quoted(&mut out, &[name.as_str(), ": ", &value]);
        }
    }

    if let Some(c) = cookies {
        out.push_str(" -b ");
        push_quoted(&mut out, &[c]);
    }

    out
}

/// Build a `curl` command string that reproduces the given request, with the
/// credentials of `Authorization`, `Proxy-Authorization` and any sensitive
/// header replaced by [`REDACTED`].
///
/// The command is written into a single pre-sized `String`; the body is
/// quoted straight into it without intermediate copies.
#[must_use]
pub fn request_to_curl(
    url: &str,
    method: Method,
    headers: &HeaderMap,
    body: Option<&[u8]>,
    cookies: Option<&str>,
) -> String {
    // Quotes plus room for a few escaped single quotes.
    let extra = body.map_or(0, |b| " -d ".len() + b.len() + 16);
    let mut out = curl_head(url, method, headers, cookies, extra);
    if let Some(b) = body {
        out.push_str(" -d ");
        match std::str::from_utf8(b) {
            Ok(text) => push_quoted(&mut out, &[text]),
            Err(_) => push_quoted(&mut out, &[&format!("<{} bytes, not UTF-8>", b.len())]),
        }
    }
    out
}

/// Body spans at least this long are audited as slices of the body: the
/// object storage uploader copies shorter chunks into its own blocks.
const ZERO_COPY_MIN: usize = 64 * 1024;
/// The largest owned piece made from a body that is not valid UTF-8.
const WINDOW: usize = 64 * 1024;
/// A single quote inside a single-quoted shell word.
const QUOTE_ESCAPE: &[u8] = br"'\''";

/// Call `span(range, quoted)` for each span of `text` between single
/// quotes, in order; `quoted` is whether a single quote follows it.
fn for_each_span(text: &str, mut span: impl FnMut(std::ops::Range<usize>, bool)) {
    let mut start = 0;
    for (i, _) in text.match_indices('\'') {
        span(start..i, true);
        start = i + 1;
    }
    span(start..text.len(), false);
}

/// Same command as [`request_to_curl`], as pieces.
///
/// Their concatenation is byte-identical to `request_to_curl(..)`, except for
/// a body that is not valid UTF-8: the log line shows only its size, while the
/// stored one keeps the body, lossily converted (each invalid sequence becomes
/// U+FFFD) in windows of at most `WINDOW` bytes.
///
/// Everything before the body is one owned piece. A valid UTF-8 body is not
/// copied: it is returned as zero-copy slices of `body` (cut at each single
/// quote, with the `'\''` escape as a piece in between). A body that is not
/// valid UTF-8 is quoted from its lossy conversion, as [`request_to_curl`]
/// does, which copies it.
#[must_use]
pub fn request_to_curl_chunks(
    url: &str,
    method: Method,
    headers: &HeaderMap,
    body: Option<&Bytes>,
    cookies: Option<&str>,
) -> Vec<Bytes> {
    let mut head = curl_head(url, method, headers, cookies, " -d ".len());
    let Some(body) = body else {
        return vec![Bytes::from(head)];
    };
    head.push_str(" -d ");
    let mut chunks = vec![Bytes::from(head)];

    let Ok(text) = std::str::from_utf8(body) else {
        push_lossy_quoted(body, &mut chunks);
        return chunks;
    };

    if text.is_empty() {
        chunks.push(Bytes::from_static(b"''"));
    } else if text.bytes().all(is_safe_byte) {
        chunks.push(body.clone());
    } else {
        // Spans of at least ZERO_COPY_MIN bytes are shared with the body.
        // The shorter spans and the escapes between two shared spans go
        // into one owned buffer, so a body full of quotes does not become a
        // list of tiny pieces. A first pass sizes each buffer exactly: a
        // `Bytes` made from a `Vec` keeps all of its capacity.
        let mut sizes = Vec::new();
        let mut size = 1; // the opening quote
        for_each_span(text, |span, quoted| {
            if span.len() >= ZERO_COPY_MIN {
                sizes.push(size);
                size = 0;
            } else {
                size += span.len();
            }
            if quoted {
                size += QUOTE_ESCAPE.len();
            }
        });
        sizes.push(size + 1); // the closing quote

        let mut sizes = sizes.into_iter();
        let mut buf = Vec::with_capacity(sizes.next().unwrap_or(0));
        buf.push(b'\'');
        for_each_span(text, |span, quoted| {
            if span.len() >= ZERO_COPY_MIN {
                let next = Vec::with_capacity(sizes.next().unwrap_or(0));
                chunks.push(Bytes::from(std::mem::replace(&mut buf, next)));
                chunks.push(body.slice(span));
            } else {
                buf.extend_from_slice(&body[span]);
            }
            if quoted {
                buf.extend_from_slice(QUOTE_ESCAPE);
            }
        });
        buf.push(b'\'');
        chunks.push(Bytes::from(buf));
    }
    chunks
}

/// Append `piece` to the window `buf`, handing each full window to `chunks`.
fn put_windowed(buf: &mut Vec<u8>, chunks: &mut Vec<Bytes>, mut piece: &[u8]) {
    while !piece.is_empty() {
        let take = piece.len().min(WINDOW - buf.len());
        buf.extend_from_slice(&piece[..take]);
        piece = &piece[take..];
        if buf.len() == WINDOW {
            let next = Vec::with_capacity(WINDOW);
            chunks.push(Bytes::from(std::mem::replace(buf, next)));
        }
    }
}

/// Quote `body`, which is not valid UTF-8, as `push_quoted` would quote its
/// `String::from_utf8_lossy`, but one window at a time: the whole lossy copy
/// is never held. Valid spans of at least [`ZERO_COPY_MIN`] bytes between
/// quotes are shared with `body`.
fn push_lossy_quoted(body: &Bytes, chunks: &mut Vec<Bytes>) {
    let mut buf = Vec::with_capacity(WINDOW.min(body.len() + 16));
    put_windowed(&mut buf, chunks, b"'");
    let mut offset = 0;
    for part in body.utf8_chunks() {
        let valid = part.valid();
        let base = offset;
        for_each_span(valid, |span, quoted| {
            if span.len() >= ZERO_COPY_MIN {
                if !buf.is_empty() {
                    chunks.push(Bytes::from(std::mem::take(&mut buf)));
                }
                chunks.push(body.slice(base + span.start..base + span.end));
                buf = Vec::with_capacity(WINDOW);
            } else {
                put_windowed(&mut buf, chunks, &valid.as_bytes()[span]);
            }
            if quoted {
                put_windowed(&mut buf, chunks, QUOTE_ESCAPE);
            }
        });
        offset += valid.len();
        if !part.invalid().is_empty() {
            put_windowed(&mut buf, chunks, "\u{FFFD}".as_bytes());
            offset += part.invalid().len();
        }
    }
    put_windowed(&mut buf, chunks, b"'");
    if !buf.is_empty() {
        buf.shrink_to_fit();
        chunks.push(Bytes::from(buf));
    }
}

/// Render a response body for the log.
///
/// Pretty-printed when it is valid JSON (so FHIR `OperationOutcome`/`Bundle`
/// job results are readable), otherwise the raw bytes as a lossy UTF-8 string.
/// Not used for what is stored.
#[must_use]
pub fn pretty_body(body: &[u8]) -> String {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|v| serde_json::to_string_pretty(&v).ok())
        .unwrap_or_else(|| String::from_utf8_lossy(body).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A few single quotes in a header value must fit the pre-sized head:
    /// a grown buffer would be copied and, on the store path, kept whole.
    #[test]
    fn curl_head_has_room_for_quotes_in_a_header() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-disposition",
            HeaderValue::from_static("attachment; filename='a.txt'"),
        );
        let head = curl_head("https://example.com/x", Method::Get, &headers, None, 0);
        assert!(head.contains(r"filename='\''a.txt'\''"), "{head}");
        let cap = "curl -i -X ".len()
            + Method::Get.as_str().len()
            + 1
            + "https://example.com/x".len()
            + 2
            + " -H ".len()
            + "content-disposition".len()
            + 2
            + "attachment; filename='a.txt'".len()
            + 2
            + REDACTED.len();
        assert_eq!(head.capacity(), cap, "the head was reallocated");
    }
}
