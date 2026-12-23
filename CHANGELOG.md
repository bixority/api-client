# Changelog

## 0.6.0

### Breaking changes

- `object-storage-client` 0.6 is required: `ObjectStorageAuditor::new` takes a client of that version. A named AWS
  profile (`with_s3_profile`) needs the feature `audit-aws-profile`, also one with static keys. Without it the AWS SDK is
  no longer linked.
- `APIClient::request`, `APIClient::request_json` (deprecated since 0.2.0) and `AuditConfig::path` (since 0.3.0) are
  gone: use `APIClient::req` and the request builder, and `AuditConfig::with_path`.
- `HttpResponse::header` and `Headers::get` borrow: they return `Option<&str>`, not `Option<String>`.
- `HttpResponse::bytes_stream` returns the stream, not a `Result` that was always `Ok`.
- `Auditor` has one method to write a record, `write_audit_chunks`, and it is required. `write_audit_data` and
  `write_audit_owned` are gone: `chunks.concat()` gives the record in one piece. The futures of the trait may borrow the
  auditor and the path.
- `BackgroundAuditor` and `BackgroundOptions` are gone. The client writes the records in the background itself since
  0.3.0; pass the inner auditor to `with_auditor`, and call `APIClient::flush_audit` before a shutdown. Its limit of
  30 s per write is gone too: an auditor that can hang needs a time limit of its own.
- An audit root path that starts with `/` keeps it, so the records of `ObjectStorageAuditor` land in that directory. They
  landed below the current directory. A key given to another auditor now starts with `/` too.
- `AuditMetadata`, `HttpRequest` and the module `audit::utils` are no longer public. The functions of that module are
  still in `audit`; the constant `REDACTED` is not.

### Added

- `ObjectStorageAuditor` takes any client of `object-storage-client`, so an `EncryptedObjectStorageClient` stores the
  audit log encrypted.

### Fixed

- A call that fails without a response returns at once. It waited until its `response_error` record was stored, and a
  caller that gave up in between lost the record. `APIClient::flush_audit` waits for the record.
- An audit write that fails is reported as failed. `ObjectStorageAuditor` returned `Ok`, so the `audit` event said
  `stored`. It now returns `APIClientError::Io`; the request itself still does not fail.
- Any audit name and any URI give a key that object storage accepts. A query, a fragment, `.` or `..` segments, control
  characters and long paths lost both records.
- The request record that stays is always the one of the last attempt; a slow store could keep an earlier one.
- The recorded `curl` command shows a header value that is not ASCII; it was empty. It shows no cookies of the cookie
  store when the request sets its own `Cookie` header, as they are not sent then.
- `bytes_limited` with a very large limit no longer panics on a very large `Content-Length`, and it refuses an audited
  response that declares a longer body at once, as it does any other.
- `max_concurrent`, `audit_write_limit` and `http2_connection_window` take every value; very large ones panicked. A
  limit of 0 counts as 1; no request was ever sent with it.
- A header of `Headers` with an invalid name or value, such as a token with a line break, makes the request fail with
  `InvalidHeader`. It was left out, and the request was sent without it.
- `json` keeps a `Content-Type` that was set before it.

### Changed

- Less memory: calls that wait for audit memory hold no copy of their request body, small records waiting for a slow
  store hold no read buffers, and what a call costs besides its records counts in `audit_pending_bytes`.
- A streamed body that the auditor fails to store gets a `response_partial` record with the note
  `[body not stored: ...]`.
- `text()` and `bytes()` read a body of several pieces into one buffer; it was in memory twice.

## 0.5.2

- Dependency updates.

## 0.5.1

### Added

- An attempt that fails without a response stores a `response_error` record with the error, without the URL's query. It
  has the id of the request record.

## 0.5.0

### Changed

- Every `response` record starts with the status line and the headers (credentials and `set-cookie` values as
  `<redacted>`) and a blank line; the body as received follows. It was the body alone.

### Added

- `APIClientBuilder::redirect_policy(RedirectPolicy)`: `RedirectPolicy::Follow(limit)` (the default, `Follow(10)`, as
  before) or `RedirectPolicy::None`, which returns a 3xx response unchanged. `RedirectPolicy` is exported at the crate
  root.
- `APIClientBuilder::cookie_store(bool)`, on by default. With `false` no cookie is stored or sent, and
  `APIClient::clear_cookies` does nothing.
- `APIClientBuilder::danger_accept_invalid_certs(bool)`, off by default. With `true` any TLS certificate is accepted,
  and building the client logs a warning. For a local CA or a test server only.
- `APIClientBuilder::use_env_proxy(bool)`, on by default, as before: the proxy from `HTTP_PROXY`, `HTTPS_PROXY`,
  `ALL_PROXY` and `NO_PROXY` is used. With `false` the environment is ignored.
- `HttpResponse::headers()` borrows the whole `HeaderMap`, and `HttpResponse::header_values(name)` iterates every value
  of a header, such as several `Set-Cookie` lines. `header()` and `header_value()` are unchanged.
- `RequestBuilder::header_append(name, value)` adds a header after an existing one of the same name instead of
  replacing it.
- `RequestBuilder::header_bytes(name, value)` sets a header from raw bytes; a value that is not a valid header value
  fails at `send()` with `InvalidHeader`, without echoing the value.
- `RequestBuilder::raw_query(query)` sends the query exactly as given, without re-encoding it.

## 0.4.1

### Added

- `HttpResponse::header_value(name)` borrows a header value.
- `HttpResponse::bytes_limited(limit)` reads a body of at most `limit` bytes, and fails with
  `APIClientError::ResponseTooLarge` on a longer one.
- `APIClientError::is_timeout()`.

## 0.4.0

### Breaking changes

- `ObjectStorageAuditor` takes the client of `object-storage-client` 0.5. It was 0.4.

0.3.2, 0.3.3, 0.3.4 and 0.4.2 only update dependencies.

## 0.3.1

### Fixed

- A response body kept but not polled while it waits for audit memory no longer holds up every other call when one of
  its chunks is as large as the whole `audit_pending_bytes`. A chunk larger than half that budget (at least 16 KiB) is
  cut, without a copy, into pieces that reserve room in turn. 0.3.0 was not published.

## 0.3.0

### Breaking changes

- `AuditConfig::tee_response` is removed. The response reaches the caller at once and is audited from a copy read by a
  separate task. A body up to `audit_body_limit` (default 4 MiB) is stored under `response`, whether or not its length
  was known up front, so a decoded (gzip, brotli, zstd, deflate) body is stored too. A longer body is stored whole
  through `Auditor::write_audit_stream` when `Auditor::streams_bodies` is true, otherwise a `response_partial` record
  with the head and a note is stored.
- No audit record is dropped for load. With a store that keeps up, no caller waits. When the audit memory
  (`audit_pending_bytes`) is full, `send()` or the read of a body waits for the store to make room, and only then.
  A caller that keeps responses it has not read to the end while it reads another can wait forever when they have taken
  all of the audit memory; read or drop a response first.
- A response body that fails while the caller reads it is no longer retried or re-read by the layer.
- The concurrency permit is released at the response head, or, with `hold_permit_until_body_end`, once the body has been
  read or the response dropped. An audited body no longer holds it until it has been read.
- `APIClient::base_url` is no longer a public field: it is read with the `APIClient::base_url()` accessor.
- The request builder verbs take the URI as `impl Into<Cow<str>>`: a `&str` or a `String` is taken without a copy.
  `headers` takes its `Headers` by value.
- `API_CLIENT_AUDIT_PATH` is read once, when the first `AuditConfig` is made; a change after that is ignored.
- The error of `Method::from_str` shows the input as given, not lower-cased.
- The `call` debug event carries the request size and the timings of the permit wait and the head. Each audit task
  reports its own `audit` debug event with the record path, the outcome (stored, streamed, or partial and why), the
  sizes and the timings of the body and the write.

### Added

- `APIClientBuilder::audit_pending_bytes` (default 64 MiB): the bound on the audit bytes a client holds, and the cap of
  `audit_body_limit`. A streamed response has no limit of its own, so one slow download can fill it.
- `Auditor::streams_bodies`.
- `AuditMetadata::new` takes `impl Into<String>` for the audit name.
- A body of a retryable status is read to its end before the retry so its record is complete; read errors there are
  ignored.
- `response_partial` records for bodies dropped by the caller or that failed, and for bodies over the limit with a
  non-streaming auditor.

### Changed

- The `tower` dependency is removed.

### Fixed

- The `INFO` log of a retry shows the path of the URL without the query (it showed the URI as given, which could carry
  personal codes), and the base path is part of it.
- `ObjectStorageAuditor` no longer copies a single-piece record on http(s) stores, and holds an http(s) response body
  twice at most instead of three times.
- `BackgroundAuditor` no longer misses a wake-up when it shuts down.

### Deprecated

- `AuditConfig::path`; use `AuditConfig::with_path`.

0.2.1 and 0.2.2 only update dependencies.

## 0.2.0

### Breaking changes

- The audit record of a response is stored exactly as received, at every size. It was pretty-printed JSON up to 256 KiB.
- A response with no `Content-Length`, or one above `audit_body_limit` (default 4 MiB), is no longer buffered. The caller
  gets its body as a stream and the audit stores a head-only record (status line, headers without credentials and
  cookies, and a note of the length), unless the request asked for `AuditConfig::tee_response()`, which stores the whole
  body as the caller reads it.
- Response decompression (`gzip`, `brotli`, `zstd`, `deflate`) is on by default. A decoded response has no
  `Content-Length`, so its audit record is head-only. Use `default-features = false` to turn decompression off.
- The audit logs moved from INFO to DEBUG: the curl line, the response, the muted-response line and
  `Audit data written to`. Failures to write stay at WARN. A non-UTF-8 request body is logged as
  `<N bytes, not UTF-8>`.
- A request with no `AuditConfig` is not audited at all. A non-UTF-8 request body is stored lossily converted, in windows.
- `AuditLayer` is no longer public. `APIClientError` is `#[non_exhaustive]` and has new variants (such as
  `QueueTimeout`, `InvalidHeader` and `Json`).
- The tokio features are trimmed to `sync`, `time` and `rt`. A dependent that needs other tokio features declares them.
- `timeout_secs` is now the default total time of each request, from sending to the end of the body, not a client-wide
  timeout. A request can override it.
- The audit layer and its types are behind the new `audit-core` feature; `audit` adds `ObjectStorageAuditor`.
- HTTP/2 is negotiated by default with a connection window of `(max_concurrent + 2) * 2 MiB`.
- The idle connections per host default to `max_concurrent`.
- The concurrency permit is released at the response head (or, for an audited unmuted body, once it has been read)
  instead of after the audit writes. The request record is written while the request is in flight.
- `Auditor::write_audit_chunks` is the method the layer calls; override it rather than `write_audit_data` to avoid
  copies. Its default passes a single piece straight to `write_audit_data`.

### Added

- The request builder: `APIClient::get`, `post`, `put`, `patch`, `delete`, `head` and `req`, with `query`, `header`,
  `headers`, `json`, `body`, `timeout`, `no_timeout`, `audit` and `send`.
- `RetryPolicy`: attempts, delays, jitter, `Retry-After`, retried statuses and methods. The defaults match 0.1.
- `APIClientBuilder::queue_deadline`, which fails a request with `QueueTimeout` if no permit comes in time.
- `hold_permit_until_body_end`, per client and per request, to keep the permit until the body is read or dropped.
- `connect_timeout_secs`, `read_timeout`, `http1_only`, `http2_connection_window` and `pool_max_idle_per_host` defaults.
- `audit_write_limit` (default twice `max_concurrent`), `audit_body_limit`, `AuditConfig::tee_response`,
  `Auditor::write_audit_stream` and `APIClient::flush_audit`.
- `BackgroundAuditor` and `BackgroundOptions`, which write audit records in the background.
- A single `call` debug event per request with the method, status, version and the timings of the permit wait, the head,
  the body and the audit writes; it carries no URL, query or body.

### Deprecated

- `APIClient::request` and `APIClient::request_json`; use the request builder.
