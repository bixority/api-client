//! The audit layer: what it stores, when, and which locks it holds meanwhile.

mod backpressure;
mod bodies;
mod debug_log;
mod latency;
mod records;

use crate::unit_tests::support::recorder::{Built, Recorder, client};
use crate::{APIClient, AuditConfig};
use futures::StreamExt;
use std::time::Duration;

/// Reads the body of a `GET` piece by piece, handing each piece to `each`,
/// and returns the number of pieces.
async fn drain(client: &APIClient, cfg: AuditConfig, mut each: impl FnMut(&[u8])) -> usize {
    let resp = client.get("/big").audit(cfg).send().await.expect("send");
    let mut stream = resp.bytes_stream().expect("stream");
    let mut pieces = 0;
    while let Some(piece) = stream.next().await {
        each(&piece.expect("piece"));
        pieces += 1;
        // Let the audit task run beside a fast body.
        tokio::task::yield_now().await;
    }
    pieces
}

/// The length of the body and the number of its pieces. The body itself is not
/// kept, so a large one costs the test no memory.
async fn call(client: &APIClient, cfg: AuditConfig) -> (usize, usize) {
    let mut len = 0;
    let pieces = drain(client, cfg, |piece| len += piece.len()).await;
    (len, pieces)
}

/// The body and the number of its pieces.
async fn call_bytes(client: &APIClient, cfg: AuditConfig) -> (Vec<u8>, usize) {
    let mut got = Vec::new();
    let pieces = drain(client, cfg, |piece| got.extend_from_slice(piece)).await;
    (got, pieces)
}

/// Wait for every record, and check that no audit byte is left reserved.
async fn settle(client: &APIClient) {
    tokio::time::timeout(Duration::from_secs(10), client.flush_audit())
        .await
        .expect("flush");
    assert_eq!(client.audit_pending_bytes(), 0, "audit bytes left reserved");
}

/// `n` concurrent `call`s: the length of each body. A call that is stuck
/// after `secs` fails the test with `stuck`.
async fn call_all(client: &APIClient, n: usize, secs: u64, stuck: &str) -> Vec<usize> {
    let calls = spawn_calls(client, n);
    let all =
        futures::future::join_all(calls.into_iter().map(|t| async { t.await.expect("task") }));
    tokio::time::timeout(Duration::from_secs(secs), all)
        .await
        .expect(stuck)
}

/// `n` `call`s running as tasks: the length of each body.
fn spawn_calls(client: &APIClient, n: usize) -> Vec<tokio::task::JoinHandle<usize>> {
    (0..n)
        .map(|_| {
            let client = client.clone();
            tokio::spawn(async move { call(&client, AuditConfig::new("t")).await.0 })
        })
        .collect()
}

/// `n` concurrent audited `GET /n{i}`, each read to its end.
async fn fetch_all(client: &APIClient, n: usize) {
    let calls = (0..n).map(|i| async move {
        let resp = client
            .get(format!("/n{i}"))
            .audit(AuditConfig::new("t"))
            .send()
            .await;
        resp.expect("send").bytes().await.expect("bytes");
    });
    futures::future::join_all(calls).await;
}

/// An audited `GET` of `path`, sent.
async fn audited_get(client: &APIClient, path: impl AsRef<str>) -> crate::HttpResponse {
    let call = client.get(path.as_ref()).audit(AuditConfig::new("t"));
    call.send().await.expect("send")
}
