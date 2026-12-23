# api-client

An HTTP API client for Rust built on `reqwest`.

## Features

- **Audit**: An optional layer (`audit-core`) that records requests as `curl` commands and
  responses as received. Credentials (`Authorization`, `Proxy-Authorization` and any header marked sensitive) are written as
  `<redacted>`, keeping their scheme; retry and error log lines leave out the URL's query.
- **Custom & S3 Auditors**: The `Auditor` trait for your own backend, and `ObjectStorageAuditor` (`audit`) for
  S3/Garage object storage.
- **Concurrency Limit**: An optional semaphore that bounds the number of requests in flight.
- **Connection Pooling**: Configurable idle connection limits per host; by default the idle cap equals
  `max_concurrent`.
- **HTTP/2**: Negotiated through ALPN by default; `http1_only()` switches to HTTP/1.1.
- **Response Decompression**: gzip, brotli, zstd and deflate, on by default.
- **Cookie Support**: Cookie jar shared by all requests, with session clearing.
- **GET Retry**: A hand-written retry loop for `GET` requests on transient network errors and 502/503/504 statuses
  (3 attempts, 100 ms then 200 ms backoff).
- **Response Streaming**: Stream large response bodies with audit mute support.

## Installation

The crate is in the Codeberg registry of Bixority. Name the registry in `.cargo/config.toml`:

```toml
[registries.bixority-codeberg]
index = "sparse+https://codeberg.org/api/packages/bixority/cargo/"
```

and add the crate to your `Cargo.toml`:

```toml
[dependencies]
api-client = { version = "0.5", registry = "bixority-codeberg" }
```

For the audit log in S3/Garage object storage, enable the `audit` feature. `object-storage-client` must have the version
`api-client` uses, or `ObjectStorageAuditor::new` does not take your client:

```toml
[dependencies]
api-client = { version = "0.5", registry = "bixority-codeberg", features = ["audit"] }
object-storage-client = { version = "0.5", registry = "bixority-codeberg", default-features = false, features = ["s3"] }
```

With `audit`, `api-client` links only the S3 backend of `object-storage-client` (no CLI, encryption, GCS, Azure or HTTP
backends), so the audit path must be an `s3://` or a `file://` URL. For AWS profiles that use SSO or
`credential_process`, enable `audit-aws-profile` instead. If your own code needs other backends, enable them on your own
`object-storage-client` dependency; Cargo unifies the features.

### Cargo features

| Feature             | Default | Meaning                                                                                  |
|---------------------|---------|------------------------------------------------------------------------------------------|
| `gzip`              | yes     | Decompress `gzip` responses.                                                             |
| `brotli`            | yes     | Decompress `br` responses.                                                               |
| `zstd`              | yes     | Decompress `zstd` responses.                                                             |
| `deflate`           | yes     | Decompress `deflate` responses.                                                          |
| `audit-core`        | no      | The audit layer, the `Auditor` trait and `AuditConfig`; no storage backend is linked.    |
| `audit`             | no      | `audit-core` plus `ObjectStorageAuditor` (S3 and local files).                           |
| `audit-aws-profile` | no      | `audit`, plus AWS profiles that use SSO or `credential_process`.                         |

Compressed responses are decoded transparently and carry no `Content-Length`. To turn decompression off, use
`default-features = false`.

### Builder options

- `timeout_secs(u64)`: time limit of each attempt, to the end of the body, default 60.
- `connect_timeout_secs(u64)`: connect timeout, default 10.
- `read_timeout(Duration)`: time to the first byte and the longest gap between body chunks; off by default.
- `max_concurrent(Option<usize>)`: concurrency limit, default `Some(10)`.
- `pool_max_idle_per_host(usize)`: idle connections per host; defaults to `max_concurrent` (unlimited when that is
  `None`).
- `http1_only()`: use HTTP/1.1 only. HTTP/2 is the default when the server offers it.
- `http2_connection_window(u32)`: HTTP/2 connection window in bytes. The default is `(max_concurrent + 2) * 2 MiB`,
  at most `2^31 - 1`; with `max_concurrent(None)` the HTTP/2 default is kept.
- `queue_deadline(Duration)`: the longest wait for a free place under `max_concurrent`; no limit by default.
- `hold_permit_until_body_end(bool)`: keep that place until the body has been read; off by default.
- `retry(RetryPolicy)`: which requests are retried, when and how often.
- `redirect_policy(RedirectPolicy)`: follow up to 10 redirects by default.
- `cookie_store(bool)`, `use_env_proxy(bool)`: both on by default.
- `danger_accept_invalid_certs(bool)`: off by default; for test servers only.
- `with_auditor`, `audit_body_limit`, `audit_pending_bytes`, `audit_write_limit`: see [Audit Logging](#audit-logging).

### musl builds

If you ship a musl binary that uses this crate, set a global allocator such as `mimalloc` in your binary; musl's
default allocator is slow under concurrent load. This library does not set one.

## Environment Variables

When using the `audit` feature with `ObjectStorageAuditor`, connection settings and S3 credentials are automatically 
loaded from environment variables:

- `API_CLIENT_AUDIT_PATH`: Root path for audit log storage (loaded into `AuditConfig`). It is read once, when the first
  `AuditConfig` is made; a change after that is ignored.
- `S3_ENDPOINT` (or `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT`, `AWS_ENDPOINT_URL`): Custom endpoint URL for S3 or 
S3-compatible storage (e.g., `http://localhost:3900` for Garage).
- `S3_ACCESS_KEY_ID` (or `AWS_ACCESS_KEY_ID`): Access key ID / username.
- `S3_SECRET_ACCESS_KEY` (or `AWS_SECRET_ACCESS_KEY`): Secret access key / password.
- `S3_REGION` (or `AWS_REGION`, `AWS_DEFAULT_REGION`): Storage region (defaults to `us-east-1` if not specified).
- `S3_ALLOW_HTTP`: Set to `true` to allow plain HTTP connections for local development (automatically permitted if 
endpoint begins with `http://`).

### Environment Configuration Example

```bash
export S3_ENDPOINT="http://localhost:9000"
export S3_ACCESS_KEY_ID="rootroot"
export S3_SECRET_ACCESS_KEY="rootrootrootroot"
export S3_REGION="us-east-1"
export S3_ALLOW_HTTP=true
```

## Usage

A client that stores its audit log with `ObjectStorageAuditor`, which takes its settings from the environment
variables above:

```rust,no_run
use api_client::{APIClient, AuditConfig, ObjectStorageAuditor};
use object_storage_client::ObjectStorageClient;
use std::collections::HashMap;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let auditor = ObjectStorageAuditor::new(ObjectStorageClient::new());
    let client = APIClient::new("https://httpbin.org")
        .timeout_secs(10)
        .max_concurrent(Some(10))
        .with_auditor(Arc::new(auditor))
        .build()?;

    let response = client
        .post("/post")
        .header("authorization", "Bearer your-token")
        .json(&HashMap::from([("username", "alice")]))
        .audit(AuditConfig::new("user-login"))
        .send()
        .await?;
    if response.status().is_success() {
        println!("Response: {}", response.text().await?);
    }

    // The records are written in the background.
    client.flush_audit().await;
    Ok(())
}
```

## Audit Logging

> **Note:** The audit layer requires the `audit-core` feature, and `ObjectStorageAuditor` requires `audit`.

The client includes an auditing layer that captures:
1. **Request:** Reconstructs the outgoing request as an executable `curl` command.
2. **Response:** The status line and the headers (credentials and `set-cookie` values as `<redacted>`), a blank line,
   and the body exactly as received, at every size. On the log path (no auditor, or
   no audit name) the status and body go to `tracing` at `DEBUG`: JSON up to 256 KiB pretty-printed, other
   UTF-8 as is, and a body that is not UTF-8 as `<N bytes, not UTF-8>`.

The response reaches the caller at once, whatever its size. The audit reads a copy of the body in a separate task.
A body up to `APIClientBuilder::audit_body_limit` (default 4 MiB) is collected and stored under `response`, as
received (for a compressed body, as decoded), whether or not its length was known up front. A body that turns out
longer is stored whole when the auditor streams bodies (`Auditor::streams_bodies`, true for object storage paths that
are not HTTP), through `Auditor::write_audit_stream`. Otherwise a `response_partial` record is stored with the head
and a note that the auditor does not stream. The `response` record of a response with no body (HEAD, 204, 304,
`Content-Length: 0`) is the head alone. An attempt that fails without a response gets a `response_error` record with the
error.

Nothing is dropped for load. Audit memory is bounded: all audits of a client together hold at most
`APIClientBuilder::audit_pending_bytes` (default 64 MiB), which also caps `audit_body_limit`. What a streaming auditor
took from a body no longer counts: `ObjectStorageAuditor` holds up to about 40 MiB more (four parts of 8 MiB being
uploaded and one being filled) for each long body it streams. A streamed response has
no limit of its own: one slow download can fill the whole budget, and other calls then wait for that store as well.
With a store that keeps up, no caller waits. When the memory is full, `send()` or the read of a body waits until the store has made room, and then
only for that: the caller is slowed to the rate of the store, and no record is lost. A body that may be collected
reserves its room chunk by chunk, so a slow body holds what it has received, not `audit_body_limit`. For an auditor
that does not stream, it first promises the most it may collect (its `Content-Length`, or `audit_body_limit` when the
length is unknown) against a budget as large as `audit_pending_bytes` that holds no memory, so that bodies that are
read never wait for each other: at most `audit_pending_bytes / audit_body_limit` bodies of unknown length are collected
at once, and a further one waits for a promise before its first chunk, holding nothing and delaying no request. For
one that streams, a body that finds no room after it started is streamed to the store from there on instead of
waiting. If the caller drops the body early, only a `response_partial` record (`[body incomplete: N bytes seen]`) is
stored. Known limit: a task that keeps responses it has not read to the end, or has read half of, while it reads
another can wait forever when they have taken all of `audit_pending_bytes`; read or drop a response before relying on
another one. Audit writes are asynchronous: call `APIClient::flush_audit().await` before shutdown, and before reading
stored records in tests.

A retryable status (such as 503) has its body read to the end before the next attempt, so its audit record is
complete (an over-limit body is stored whole by an auditor that streams); a read error in that body is ignored and the
retry goes ahead.
The attempts of a request share their keys, so the audit write of each attempt waits, in the background, for the one
before it: the last attempt's record is the one that stays.

A request with no `AuditConfig` is not audited at all. The record of the request is written while the call is in
flight, and the concurrency permit is released before the response record is written. Records are written under a
separate limit, `APIClientBuilder::audit_write_limit` (default twice `max_concurrent`, `None` for no limit).

### Default Tracing Auditor

If no custom auditor is passed via `.with_auditor(...)`, the client automatically logs audit output through the 
`tracing` crate at `DEBUG` level.

### Object Storage Auditor (S3 / Garage)

`ObjectStorageAuditor` uploads audit files to any S3-compatible object storage. It writes each audit object under the 
key provided by `AuditConfig` / `AuditMetadata` without adding any prefix of its own. The root path comes from 
`AuditConfig` (set via `API_CLIENT_AUDIT_PATH` or `AuditConfig::with_path(...)`).

#### Audit File Path Format

When an audit name is provided in `AuditConfig`, files are uploaded using the following structured path layout:
```text
[{root_path}/]YYYY/MM/DD/{audit_name}/{uri_path}/{METHOD}_{YYMMDD_HHMMSS}_{request_id}_{kind}.txt
```

`{kind}` is `request`, `response`, `response_partial` or `response_error`.

### Custom Auditor

You can implement the `Auditor` trait to route audit entries to any backend (e.g., custom database, message queue, or 
stdout console). The layer calls `write_audit_chunks` for every record; override it to store the pieces without
joining them. Its default passes a single piece to `write_audit_data` and joins several for `write_audit_owned`.
See [examples/audit.rs](examples/audit.rs) for a complete working example.

```rust
use api_client::{APIClient, APIClientError, Auditor};
use futures::future::{BoxFuture, FutureExt};
use std::sync::Arc;

struct ConsoleAuditor;

impl Auditor for ConsoleAuditor {
    fn write_audit_data(
        &self,
        path: &str,
        data: &[u8],
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        let path = path.to_string();
        let content = String::from_utf8_lossy(data).into_owned();
        async move {
            println!("Audit entry [{path}]:\n{content}");
            Ok(())
        }
        .boxed()
    }
}

fn client() -> Result<APIClient, APIClientError> {
    APIClient::new("https://api.example.com")
        .with_auditor(Arc::new(ConsoleAuditor))
        .build()
}
```

### Background writes

`BackgroundAuditor` wraps any auditor and writes in the background, so a slow store does not delay a request, until its queue is full:

```rust
use api_client::{APIClient, APIClientError, Auditor, BackgroundAuditor, BackgroundOptions};
use std::sync::Arc;

async fn run(auditor: Arc<dyn Auditor>) -> Result<(), APIClientError> {
    let background = BackgroundAuditor::new(auditor, BackgroundOptions::default());
    let client = APIClient::new("https://api.example.com")
        .with_auditor(Arc::new(background.clone()))
        .build()?;

    // ... requests ...

    client.flush_audit().await;
    background.flush().await; // before a clean shutdown
    Ok(())
}
```

Records wait in a queue bounded by bytes (default 64 MiB); one that does not fit waits for room, as the client's own
audit memory does, so nothing is dropped for load. 16 writers run at once and each write gets 30 s (`timed_out()`, the
guard against a store that hangs); see `BackgroundOptions`. The trade-offs:
records still queued are lost if the process is killed, the request record is no longer stored before the request is
sent, and the records of retried `GET` attempts may land out of order. Streamed response bodies are passed to the
inner auditor directly. `APIClient::flush_audit` waits for the audit tasks of the client; call
`BackgroundAuditor::flush` as well to wait for the queued writes.

### Per-Request Configuration

Audit logging is configured per request with `RequestBuilder::audit(AuditConfig)`: the audit name, the root path
(`with_path`), and whether the response is audited (`mute_response`). The next section has an example.

## Streaming

A response body reaches you as it arrives. Its audit is a copy read by a separate task: a body up to
`audit_body_limit` is stored whole whatever its length, a longer one only through an auditor that streams (see Audit
Logging). Reading the body waits for the store only when the audit memory is full. To skip the response audit altogether, mute it with
`AuditConfig::mute_response()`.

```rust
use api_client::{APIClient, AuditConfig};
use futures::StreamExt;

async fn download(client: &APIClient) -> Result<(), Box<dyn std::error::Error>> {
    let audit = AuditConfig::new("large-download").mute_response();
    let response = client.get("/stream").audit(audit).send().await?;
    let mut stream = response.bytes_stream()?;
    while let Some(chunk) = stream.next().await {
        println!("Received chunk: {} bytes", chunk?.len());
    }
    Ok(())
}
```

## Cookie Management

The client manages cookies across requests automatically. `client.clear_cookies()` resets the session and drops the
stored cookies.

## Migrating from 0.1

See [CHANGELOG.md](CHANGELOG.md) for the changes in 0.2.0 and 0.3.0: the request builder, the changed audit record
format, the INFO to DEBUG move of the audit logs, and the other breaking changes.

## License

GPL-3.0-only
