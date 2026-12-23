//! Test support: a raw TCP HTTP/1.1 server that answers by a handler ([`serve`]),
//! raw servers that drive a connection by hand (`raw`), and one recording
//! auditor (`recorder`).

#[cfg(feature = "audit-core")]
pub mod raw;
#[cfg(feature = "audit-core")]
pub mod recorder;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;

pub type TestResult = Result<(), Box<dyn std::error::Error>>;

pub enum Reply {
    /// Send these bytes after the delay.
    After(Duration, Vec<u8>),
    /// Never answer.
    Hang,
}

impl Reply {
    /// Send these bytes at once.
    pub fn raw(bytes: impl Into<Vec<u8>>) -> Self {
        Self::After(Duration::ZERO, bytes.into())
    }
}

pub fn ok(body: impl AsRef<[u8]>) -> Reply {
    Reply::raw(response("200 OK", &[], body))
}

/// A complete response with a `Content-Length` and `Connection: close`.
pub fn response(status: &str, headers: &[(&str, &str)], body: impl AsRef<[u8]>) -> Vec<u8> {
    let body = body.as_ref();
    let mut head = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in headers {
        let _ = write!(head, "{k}: {v}\r\n");
    }
    head.push_str("\r\n");
    let mut out = head.into_bytes();
    out.extend_from_slice(body);
    out
}

pub struct Server {
    pub url: String,
    pub hits: Arc<AtomicUsize>,
    pub requests: Arc<Mutex<Vec<String>>>,
}

impl Server {
    pub fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    pub fn request(&self, i: usize) -> String {
        self.requests.lock().expect("lock")[i].clone()
    }
}

/// The request head and, by `Content-Length`, its body.
async fn read_request(stream: &mut TcpStream) -> String {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    while let Ok(n) = stream.read(&mut chunk).await {
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        let text = String::from_utf8_lossy(&buf);
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let len = head
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                })
                .unwrap_or(0);
            if body.len() >= len {
                break;
            }
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

/// Starts the server. `handler` gets the 0-based request number and the raw request.
pub async fn serve(handler: impl Fn(usize, &str) -> Reply + Send + Sync + 'static) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    let hits = Arc::new(AtomicUsize::new(0));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let handler = Arc::new(handler);
    let (seen, log) = (hits.clone(), requests.clone());
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let (handler, hits, requests) = (handler.clone(), seen.clone(), log.clone());
            tokio::spawn(async move {
                let req = read_request(&mut stream).await;
                let n = hits.fetch_add(1, Ordering::SeqCst);
                let reply = handler(n, &req);
                requests.lock().expect("lock").push(req);
                match reply {
                    Reply::After(d, bytes) => {
                        if !d.is_zero() {
                            tokio::time::sleep(d).await;
                        }
                        let _ = stream.write_all(&bytes).await;
                        let _ = stream.flush().await;
                        // Keep the socket open until the client is done.
                        let mut rest = Vec::new();
                        let _ = stream.read_to_end(&mut rest).await;
                    }
                    Reply::Hang => tokio::time::sleep(Duration::from_secs(60)).await,
                }
            });
        }
    });
    Server {
        url,
        hits,
        requests,
    }
}

const CHILD: &str = "API_CLIENT_TEST_CHILD";

/// Whether this process was started by [`run_child`].
pub fn is_child() -> bool {
    std::env::var_os(CHILD).is_some()
}

/// Runs the test `name` again in a process of its own that has the variable
/// `key`, so that the variable changes nothing for the other tests.
pub async fn run_child(name: &'static str, key: &str, value: &str) -> TestResult {
    let mut child = std::process::Command::new(std::env::current_exe()?);
    child.args([name, "--test-threads=1"]);
    child.env_remove("no_proxy").env_remove("NO_PROXY");
    child.env(CHILD, "1").env(key, value);
    let out = tokio::task::spawn_blocking(move || child.output()).await??;
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success() && text.contains("1 passed"), "{text}");
    Ok(())
}

/// A TLS acceptor for 127.0.0.1 that offers `alpn`, and its self-signed
/// certificate.
pub fn self_signed_tls(
    alpn: &[&[u8]],
) -> Result<(TlsAcceptor, CertificateDer<'static>), Box<dyn std::error::Error>> {
    let certified = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()])?;
    let cert = certified.cert.der().clone();
    let key = PrivateKeyDer::try_from(certified.signing_key.serialize_der())?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)?;
    config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
    Ok((TlsAcceptor::from(Arc::new(config)), cert))
}
