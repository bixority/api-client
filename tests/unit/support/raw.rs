//! Servers that drive a connection by hand: a handler gets each accepted
//! stream after its request head, and writes the response as it likes.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// The size of the pieces `send_pieces` writes when it stands in for a block
/// transfer.
pub const BLOCK: usize = 64 * 1024;

/// Calls `handler` with each accepted connection, after its request head.
pub async fn raw_server<F, Fut>(handler: F) -> String
where
    F: Fn(TcpStream) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let handler = handler.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf).await;
                handler(stream).await;
            });
        }
    });
    url
}

/// Writes `head` and `body` at once, then keeps the socket open.
pub async fn reply(mut stream: TcpStream, head: &str, body: &[u8]) {
    let _ = stream.write_all(head.as_bytes()).await;
    let _ = stream.write_all(body).await;
    let _ = stream.flush().await;
    let mut rest = Vec::new();
    let _ = stream.read_to_end(&mut rest).await;
}

/// `count` pieces of `size` bytes, `gap` apart (none when it is zero). With
/// `chunked` each piece is one HTTP chunk and the length is unknown;
/// otherwise the head carries the `Content-Length`. It returns at once when
/// the client has hung up.
pub async fn send_pieces(
    mut s: TcpStream,
    count: usize,
    size: usize,
    gap: Duration,
    chunked: bool,
) {
    let head = if chunked {
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".to_owned()
    } else {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            count * size
        )
    };
    let _ = s.write_all(head.as_bytes()).await;
    let payload = vec![b'z'; size];
    let chunk_head = format!("{size:x}\r\n");
    for _ in 0..count {
        if chunked && s.write_all(chunk_head.as_bytes()).await.is_err() {
            return;
        }
        if s.write_all(&payload).await.is_err() {
            return;
        }
        if chunked {
            let _ = s.write_all(b"\r\n").await;
        }
        let _ = s.flush().await;
        if !gap.is_zero() {
            tokio::time::sleep(gap).await;
        }
    }
    if chunked {
        let _ = s.write_all(b"0\r\n\r\n").await;
    }
    let _ = s.flush().await;
    let mut rest = Vec::new();
    let _ = s.read_to_end(&mut rest).await;
}

/// The server sends the head and 1000 bytes of a longer body, then waits.
pub async fn stalled(mut s: TcpStream) {
    let _ = s
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\nConnection: close\r\n\r\n")
        .await;
    let _ = s.write_all(&[b'a'; 1000]).await;
    let _ = s.flush().await;
    let mut rest = Vec::new();
    let _ = s.read_to_end(&mut rest).await;
}

/// A server that answers every request with `data`, gzip-encoded.
#[cfg(feature = "gzip")]
pub async fn gzip_server(data: &[u8]) -> String {
    use std::io::Write as _;
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(data).expect("gzip write");
    let packed = enc.finish().expect("gzip finish");
    raw_server(move |s| {
        let packed = packed.clone();
        async move {
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                packed.len()
            );
            reply(s, &head, &packed).await;
        }
    })
    .await
}
