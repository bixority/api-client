//! Performance and memory benchmark for the audit layer.
//!
//! An in-process HTTP/1.1 server serves four kinds of response, and the client
//! fetches them through two kinds of auditor (a fast and a slow store). For each
//! combination the harness reports caller latency, throughput, heap use and what
//! the auditor received, as one JSON object per case.
//!
//! Run: `cargo bench --bench audit_perf --all-features`
//!
//! Environment:
//! - `BENCH_N`      calls per case (default 200, or 16 for the large scenarios)
//! - `BENCH_C`      concurrency (default 32, or 4 for the large scenarios)
//! - `BENCH_FILTER` only run cases whose name contains this text
//! - `BENCH_OUT`    also append the JSON lines to this file
//! - `BENCH_PENDING_MIB` client-wide audit budget in MiB
//!
//! Case names look like `scenario/auditor/config`.

use std::future::Future;
use std::io::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use api_client::{APIClient, APIClientBuilder, APIClientError, AuditConfig, Auditor};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use peak_alloc::PeakAlloc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

/// Counts current and peak heap bytes for the whole process.
#[global_allocator]
static ALLOC: PeakAlloc = PeakAlloc;

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;

/// The audit body limit the client is built with.
const BODY_LIMIT: u64 = 4 * MIB as u64;

/// Size of one piece written by the server for large and chunked bodies.
const SERVER_PIECE: usize = 64 * KIB;

/// Heap bytes in use right now.
fn heap_now() -> u64 {
    ALLOC.current_usage() as u64
}

/// Highest heap use since the last reset.
fn heap_peak() -> u64 {
    ALLOC.peak_usage() as u64
}

/// One kind of response the server serves at `/<name>`.
struct Scenario {
    name: &'static str,
    /// Index into the bodies the server holds.
    body: usize,
    /// Body size the caller sees after decoding.
    decoded_len: usize,
    /// Content-Encoding of the stored body.
    encoding: Option<&'static str>,
    /// Chunked with pieces of this size; `None` is a known length.
    chunk: Option<usize>,
    /// Fewer, slower calls by default.
    large: bool,
}

const SCENARIOS: [Scenario; 4] = [
    // 1 KiB JSON with Content-Length.
    Scenario {
        name: "small",
        body: 0,
        decoded_len: KIB,
        encoding: None,
        chunk: None,
        large: false,
    },
    // 200 KiB JSON, gzip-encoded, chunked: the decoded length is unknown.
    Scenario {
        name: "gzip",
        body: 1,
        decoded_len: 200 * KIB,
        encoding: Some("gzip"),
        chunk: Some(16 * KIB),
        large: false,
    },
    // 32 MiB with Content-Length.
    Scenario {
        name: "large",
        body: 2,
        decoded_len: 32 * MIB,
        encoding: None,
        chunk: None,
        large: true,
    },
    // 32 MiB, chunked.
    Scenario {
        name: "chunked_large",
        body: 2,
        decoded_len: 32 * MIB,
        encoding: None,
        chunk: Some(SERVER_PIECE),
        large: true,
    },
];

/// The fast and the slow store. The slow one delays every write call and every
/// streamed chunk, like a distant object store.
const AUDITORS: [(&str, Option<(Duration, Duration)>); 2] = [
    ("fast", None),
    (
        "slow",
        Some((Duration::from_millis(50), Duration::from_millis(5))),
    ),
];

/// Text that looks like JSON, exactly `len` bytes long.
fn json_text(len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    let mut i: u64 = 0;
    while out.len() < len {
        // Vary the numbers so gzip has something to do.
        let line = format!(
            "{{\"id\":{i},\"name\":\"item-{}\",\"value\":{}}},",
            i.wrapping_mul(2_654_435_761) % 100_003,
            i.wrapping_mul(40_503) % 9_973
        );
        out.extend_from_slice(line.as_bytes());
        i += 1;
    }
    out.truncate(len);
    out
}

/// Start the server on a free local port and return its address.
async fn start_server() -> std::net::SocketAddr {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(&json_text(SCENARIOS[1].decoded_len))
        .expect("gzip write");
    // The bodies, built once before any measurement.
    let bodies = Arc::new([
        json_text(SCENARIOS[0].decoded_len),
        enc.finish().expect("gzip finish"),
        json_text(SCENARIOS[2].decoded_len),
    ]);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let bodies = Arc::clone(&bodies);
            tokio::spawn(async move {
                let _ = serve_connection(sock, &bodies).await;
            });
        }
    });
    addr
}

/// Serve requests on one connection until the client closes it.
async fn serve_connection(mut sock: TcpStream, bodies: &[Vec<u8>; 3]) -> std::io::Result<()> {
    sock.set_nodelay(true)?;
    let mut buf = Vec::with_capacity(2 * KIB);
    let mut tmp = [0u8; 2 * KIB];
    loop {
        // Read one request head (the requests have no body).
        buf.clear();
        while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = sock.read(&mut tmp).await?;
            if n == 0 {
                return Ok(());
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let head = String::from_utf8_lossy(&buf);
        let path = head.split_whitespace().nth(1).unwrap_or("/");
        let found = SCENARIOS
            .iter()
            .find(|sc| path.strip_prefix('/') == Some(sc.name));
        match found {
            Some(sc) => send(&mut sock, sc, &bodies[sc.body]).await?,
            None => {
                sock.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                    .await?;
            }
        }
    }
}

/// Write one response: known length, or chunked in pieces of `sc.chunk`.
async fn send(sock: &mut TcpStream, sc: &Scenario, body: &[u8]) -> std::io::Result<()> {
    let enc = sc
        .encoding
        .map_or_else(String::new, |e| format!("Content-Encoding: {e}\r\n"));
    let framing = match sc.chunk {
        Some(_) => "Transfer-Encoding: chunked".to_owned(),
        None => format!("Content-Length: {}", body.len()),
    };
    let head =
        format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n{enc}{framing}\r\n\r\n");
    sock.write_all(head.as_bytes()).await?;
    let Some(piece) = sc.chunk else {
        for piece in body.chunks(SERVER_PIECE) {
            sock.write_all(piece).await?;
        }
        return Ok(());
    };
    for part in body.chunks(piece) {
        sock.write_all(format!("{:x}\r\n", part.len()).as_bytes())
            .await?;
        sock.write_all(part).await?;
        sock.write_all(b"\r\n").await?;
    }
    sock.write_all(b"0\r\n\r\n").await
}

/// What an auditor has been given. Shared with the harness.
#[derive(Default)]
struct Counters {
    requests: AtomicU64,
    responses: AtomicU64,
    partials: AtomicU64,
    other: AtomicU64,
    /// Bytes stored under `response`, `response_partial` and `request` records.
    response_bytes: AtomicU64,
    partial_bytes: AtomicU64,
    request_bytes: AtomicU64,
    /// Streamed uploads that ended in an error (the auditor stored nothing).
    stream_aborted: AtomicU64,
}

impl Counters {
    /// Count one finished record by the suffix of its path (`..._<suffix>.txt`).
    fn record(&self, path: &str, bytes: u64) {
        let (count, total) = if path.ends_with("_response_partial.txt") {
            (&self.partials, &self.partial_bytes)
        } else if path.ends_with("_response.txt") {
            (&self.responses, &self.response_bytes)
        } else if path.ends_with("_request.txt") {
            (&self.requests, &self.request_bytes)
        } else {
            (&self.other, &self.request_bytes)
        };
        count.fetch_add(1, Ordering::Relaxed);
        total.fetch_add(bytes, Ordering::Relaxed);
    }
}

/// An in-memory store that keeps only counters.
struct TestAuditor {
    counters: Arc<Counters>,
    /// Delay per write call, and per streamed chunk.
    delays: Option<(Duration, Duration)>,
}

impl TestAuditor {
    /// A future that waits out the per-write delay, if any.
    fn write_delay(&self) -> impl Future<Output = ()> + Send + 'static {
        let delay = self.delays.map(|d| d.0);
        async move {
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
        }
    }
}

impl Auditor for TestAuditor {
    fn write_audit_data(
        &self,
        path: &str,
        data: &[u8],
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        let counters = Arc::clone(&self.counters);
        let path = path.to_owned();
        let len = data.len() as u64;
        let delay = self.write_delay();
        async move {
            delay.await;
            counters.record(&path, len);
            Ok(())
        }
        .boxed()
    }

    /// Count the pieces without joining them, so the auditor itself adds no copy.
    fn write_audit_chunks(
        &self,
        path: &str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        let counters = Arc::clone(&self.counters);
        let path = path.to_owned();
        let delay = self.write_delay();
        async move {
            let len: usize = chunks.iter().map(Bytes::len).sum();
            drop(chunks);
            delay.await;
            counters.record(&path, len as u64);
            Ok(())
        }
        .boxed()
    }

    /// Drain the body chunk by chunk, holding none of it.
    fn write_audit_stream<'a>(
        &'a self,
        path: &str,
        mut body: BoxStream<'static, Result<Bytes, std::io::Error>>,
    ) -> BoxFuture<'a, Result<(), APIClientError>> {
        let counters = Arc::clone(&self.counters);
        let path = path.to_owned();
        let chunk_delay = self.delays.map(|d| d.1);
        async move {
            let mut len: u64 = 0;
            while let Some(piece) = body.next().await {
                match piece {
                    Ok(b) => len += b.len() as u64,
                    Err(e) => {
                        counters.stream_aborted.fetch_add(1, Ordering::Relaxed);
                        return Err(e.into());
                    }
                }
                if let Some(d) = chunk_delay {
                    tokio::time::sleep(d).await;
                }
            }
            counters.record(&path, len);
            Ok(())
        }
        .boxed()
    }

    // Large bodies reach `write_audit_stream`.
    fn streams_bodies(&self, _path: &str) -> bool {
        true
    }
}

/// Timings of one call.
struct CallResult {
    /// Time until `send()` returned.
    send: Duration,
    /// Time until the body was read to the end.
    full: Duration,
    /// Decoded body bytes the caller read.
    body_len: usize,
    ok: bool,
}

/// One call: send, then read the body to the end without keeping it.
// The response is consumed by `bytes_stream`; the lint cannot see that.
#[allow(clippy::significant_drop_tightening)]
async fn one_call(client: &APIClient, sc: &Scenario) -> CallResult {
    let start = Instant::now();
    let resp = client
        .get(format!("/{}", sc.name))
        .audit(AuditConfig::new("b"))
        .send()
        .await;
    let send = start.elapsed();
    let mut body_len = 0;
    let mut ok = false;
    if let Ok(resp) = resp
        && let Ok(mut stream) = resp.bytes_stream()
    {
        ok = true;
        while let Some(piece) = stream.next().await {
            if let Ok(b) = piece {
                body_len += b.len();
            } else {
                ok = false;
                break;
            }
        }
    }
    CallResult {
        send,
        full: start.elapsed(),
        body_len,
        ok: ok && body_len == sc.decoded_len,
    }
}

/// Percentile of a sorted list, in milliseconds.
fn pct_ms(sorted: &[Duration], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    let idx = (((sorted.len() - 1) as f64) * p).round() as usize;
    sorted[idx].as_secs_f64() * 1000.0
}

fn env_usize(name: &str) -> Option<usize> {
    std::env::var(name).ok().and_then(|v| v.parse().ok())
}

#[allow(clippy::cast_precision_loss)]
fn mib(bytes: u64) -> f64 {
    bytes as f64 / MIB as f64
}

/// Run one case and return its JSON result.
async fn run_case(
    addr: std::net::SocketAddr,
    name: &str,
    sc: &'static Scenario,
    (auditor, delays): (&str, Option<(Duration, Duration)>),
) -> serde_json::Value {
    let (def_n, def_c) = if sc.large { (16, 4) } else { (200, 32) };
    let n = env_usize("BENCH_N").unwrap_or(def_n);
    let c = env_usize("BENCH_C").unwrap_or(def_c).max(1);

    let counters = Arc::new(Counters::default());
    let aud = Arc::new(TestAuditor {
        counters: Arc::clone(&counters),
        delays,
    });
    let builder = APIClientBuilder::new(format!("http://{addr}"))
        .http1_only()
        .max_concurrent(Some(c))
        .audit_body_limit(BODY_LIMIT)
        .with_auditor(aud);
    // The client-wide audit budget, in MiB (`BENCH_PENDING_MIB`).
    let builder = match env_usize("BENCH_PENDING_MIB") {
        Some(mib) => builder.audit_pending_bytes(mib as u64 * 1024 * 1024),
        None => builder,
    };
    let client = Arc::new(builder.build().expect("build client"));

    // Heap use before the case, so the numbers show what the case added.
    let base = heap_now();
    ALLOC.reset_peak_usage();

    let gate = Arc::new(Semaphore::new(c));
    let started = Instant::now();
    let mut tasks = Vec::with_capacity(n);
    for _ in 0..n {
        let permit = Arc::clone(&gate).acquire_owned().await.expect("gate");
        let client = Arc::clone(&client);
        tasks.push(tokio::spawn(async move {
            let r = one_call(&client, sc).await;
            drop(permit);
            r
        }));
    }
    let mut results = Vec::with_capacity(n);
    for t in tasks {
        results.push(t.await.expect("call task"));
    }
    let wall = started.elapsed();
    let peak_calls = heap_peak().saturating_sub(base);
    let heap_before_flush = heap_now().saturating_sub(base);

    let flush_start = Instant::now();
    client.flush_audit().await;
    let flush = flush_start.elapsed();
    let peak_total = heap_peak().saturating_sub(base);
    let heap_after_flush = heap_now().saturating_sub(base);
    drop(client);

    let failed = results.iter().filter(|r| !r.ok).count();
    let body_bytes: u64 = results.iter().map(|r| r.body_len as u64).sum();
    let mut send: Vec<Duration> = results.iter().map(|r| r.send).collect();
    let mut full: Vec<Duration> = results.iter().map(|r| r.full).collect();
    send.sort();
    full.sort();
    let secs = wall.as_secs_f64().max(f64::EPSILON);

    #[allow(clippy::cast_precision_loss)]
    let calls_per_s = n as f64 / secs;
    let ld = |a: &AtomicU64| a.load(Ordering::Relaxed);
    serde_json::json!({
        "case": name,
        "scenario": sc.name,
        "auditor": auditor,
        "config": "default",
        "n": n,
        "concurrency": c,
        "failed_calls": failed,
        "send_p50_ms": pct_ms(&send, 0.50),
        "send_p99_ms": pct_ms(&send, 0.99),
        "full_p50_ms": pct_ms(&full, 0.50),
        "full_p99_ms": pct_ms(&full, 0.99),
        "wall_ms": wall.as_secs_f64() * 1000.0,
        "calls_per_s": calls_per_s,
        "mib_per_s": mib(body_bytes) / secs,
        "peak_heap_calls_mib": mib(peak_calls),
        "peak_heap_total_mib": mib(peak_total),
        "heap_before_flush_mib": mib(heap_before_flush),
        "heap_after_flush_mib": mib(heap_after_flush),
        "flush_ms": flush.as_secs_f64() * 1000.0,
        "records": {
            "request": ld(&counters.requests),
            "response": ld(&counters.responses),
            "response_partial": ld(&counters.partials),
            "other": ld(&counters.other),
            "stream_aborted": ld(&counters.stream_aborted),
        },
        "bytes_stored": {
            "request": ld(&counters.request_bytes),
            "response": ld(&counters.response_bytes),
            "response_partial": ld(&counters.partial_bytes),
        },
    })
}

fn main() {
    let filter = std::env::var("BENCH_FILTER").ok();
    let out_path = std::env::var("BENCH_OUT").ok();
    let mut out_file = out_path.map(|p| {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)
            .expect("open BENCH_OUT")
    });

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async {
        let addr = start_server().await;
        for sc in &SCENARIOS {
            for auditor in AUDITORS {
                let name = format!("{}/{}/default", sc.name, auditor.0);
                if filter.as_deref().is_some_and(|f| !name.contains(f)) {
                    continue;
                }
                let line = run_case(addr, &name, sc, auditor).await.to_string();
                println!("{line}");
                if let Some(f) = out_file.as_mut() {
                    writeln!(f, "{line}").expect("write BENCH_OUT");
                }
            }
        }
    });
}
