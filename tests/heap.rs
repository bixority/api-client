//! Real heap use of the audit path. The unit tests read the audit budget's own
//! counter, which counts only what was reserved; a change that keeps bytes
//! after giving the reservation back would not show there. This binary counts
//! every heap byte of the process, so it holds a single test: no other test
//! runs beside it to add to the peak.

use api_client::{APIClient, APIClientError, AuditConfig, Auditor};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use peak_alloc::PeakAlloc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[global_allocator]
static ALLOC: PeakAlloc = PeakAlloc;

const MIB: usize = 1024 * 1024;
const TOTAL: usize = 32 * MIB;

/// Counts what it is given and keeps nothing of a body.
#[derive(Default)]
struct Counting {
    streams: bool,
    streamed: AtomicUsize,
    written: AtomicUsize,
}

struct Handle(Arc<Counting>);

impl Auditor for Handle {
    fn write_audit_data(
        &self,
        _path: &str,
        data: &[u8],
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        self.0.written.fetch_add(data.len(), Ordering::SeqCst);
        async { Ok(()) }.boxed()
    }

    fn streams_bodies(&self, _path: &str) -> bool {
        self.0.streams
    }

    fn write_audit_stream<'a>(
        &'a self,
        _path: &str,
        mut body: BoxStream<'static, Result<Bytes, std::io::Error>>,
    ) -> BoxFuture<'a, Result<(), APIClientError>> {
        async move {
            while let Some(piece) = body.next().await {
                self.0.streamed.fetch_add(piece?.len(), Ordering::SeqCst);
            }
            Ok(())
        }
        .boxed()
    }
}

/// Serves `TOTAL` bytes with a `Content-Length`, in 64 KiB blocks, to every
/// connection.
async fn serve() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = s.read(&mut buf).await;
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {TOTAL}\r\nConnection: close\r\n\r\n"
                );
                let _ = s.write_all(head.as_bytes()).await;
                let block = vec![b'q'; 64 * 1024];
                for _ in 0..TOTAL / block.len() {
                    if s.write_all(&block).await.is_err() {
                        return;
                    }
                }
                let _ = s.flush().await;
            });
        }
    });
    url
}

/// Reads a body to its end without keeping it, and returns how much of the
/// heap the call took at most, beyond what was in use before it.
async fn peak_of(client: &APIClient) -> usize {
    let base = ALLOC.current_usage();
    ALLOC.reset_peak_usage();
    let mut stream = client
        .get("/big")
        .audit(AuditConfig::new("heap"))
        .send()
        .await
        .expect("send")
        .bytes_stream()
        .expect("stream");
    let mut got = 0;
    while let Some(piece) = stream.next().await {
        got += piece.expect("piece").len();
    }
    assert_eq!(got, TOTAL);
    client.flush_audit().await;
    assert_eq!(client.audit_pending_bytes(), 0);
    ALLOC.peak_usage().saturating_sub(base)
}

#[tokio::test]
async fn the_audit_path_does_not_hold_a_large_body() {
    let url = serve().await;

    // A streaming auditor: at most the audit budget (4 MiB here, the body is
    // over the limit from its first byte) and a few chunks in flight; not the
    // 32 MiB body.
    let streaming = Arc::new(Counting {
        streams: true,
        ..Counting::default()
    });
    let client = APIClient::new(&url)
        .with_auditor(Arc::new(Handle(streaming.clone())))
        .audit_pending_bytes(4 * MIB as u64)
        .build()
        .expect("client");
    let peak = peak_of(&client).await;
    drop(client);
    // The record is the response head (a few hundred bytes at most) and then the body.
    let streamed = streaming.streamed.load(Ordering::SeqCst);
    assert!(
        (TOTAL..TOTAL + 1024).contains(&streamed),
        "streamed {streamed}"
    );
    assert!(peak < 20 * MIB, "streamed: heap peak {peak} bytes");

    // An auditor that does not stream: the body is only counted past the
    // limit, so nothing but the prefix up to the limit is ever held.
    let silent = Arc::new(Counting::default());
    let client = APIClient::new(&url)
        .with_auditor(Arc::new(Handle(silent.clone())))
        .audit_body_limit(256 * 1024)
        .build()
        .expect("client");
    let peak = peak_of(&client).await;
    drop(client);
    assert_eq!(silent.streamed.load(Ordering::SeqCst), 0);
    assert!(peak < 3 * MIB, "not streamed: heap peak {peak} bytes");
}
