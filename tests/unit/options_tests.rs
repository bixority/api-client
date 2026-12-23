//! Opt-in client options: redirect policy, cookie store, TLS verification,
//! proxy from the environment, and the header and query accessors. Every
//! server here listens on 127.0.0.1.

use crate::unit_tests::support::{Reply, is_child, ok, response, run_child, serve};
use crate::{APIClient, APIClientError, RedirectPolicy, RetryPolicy};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// A server that answers `/` with a 302 to `/final`, and `/final` with 200.
async fn redirecting_server() -> crate::unit_tests::support::Server {
    serve(|_, req| {
        if req.starts_with("GET /final ") {
            ok("done")
        } else {
            Reply::raw(response("302 Found", &[("Location", "/final")], ""))
        }
    })
    .await
}

#[tokio::test]
async fn redirect_none_returns_the_302_unchanged() -> TestResult {
    let server = redirecting_server().await;
    let client = APIClient::new(&server.url)
        .redirect_policy(RedirectPolicy::None)
        .build()?;
    let response = client.get("/").send().await?;
    assert_eq!(response.status().as_u16(), 302);
    assert_eq!(response.header("location").as_deref(), Some("/final"));
    assert_eq!(server.hits(), 1);
    Ok(())
}

#[tokio::test]
async fn redirect_follows_by_default() -> TestResult {
    let server = redirecting_server().await;
    let client = APIClient::new(&server.url).build()?;
    let response = client.get("/").send().await?;
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(response.text().await?, "done");
    assert_eq!(server.hits(), 2);
    Ok(())
}

#[tokio::test]
async fn redirect_follow_limit_is_enforced() -> TestResult {
    let server = redirecting_server().await;
    let client = APIClient::new(&server.url)
        .redirect_policy(RedirectPolicy::Follow(0))
        .build()?;
    let err = client.get("/").send().await;
    assert!(matches!(err, Err(APIClientError::Request(_))));
    assert_eq!(server.hits(), 1);
    Ok(())
}

#[tokio::test]
async fn cookie_store_off_neither_stores_nor_sends_cookies() -> TestResult {
    let server = serve(|n, _| {
        if n == 0 {
            Reply::raw(response(
                "200 OK",
                &[("Set-Cookie", "sid=abc; Path=/")],
                "a",
            ))
        } else {
            ok("b")
        }
    })
    .await;
    let client = APIClient::new(&server.url).cookie_store(false).build()?;
    client.get("/").send().await?.text().await?;
    client.get("/").send().await?.text().await?;
    assert!(!server.request(1).to_ascii_lowercase().contains("cookie:"));

    // Clearing does nothing when the store is off, and does not fail.
    client.clear_cookies();
    Ok(())
}

#[tokio::test]
async fn cookie_store_is_on_by_default() -> TestResult {
    let server = serve(|n, _| {
        if n == 0 {
            Reply::raw(response(
                "200 OK",
                &[("Set-Cookie", "sid=abc; Path=/")],
                "a",
            ))
        } else {
            ok("b")
        }
    })
    .await;
    let client = APIClient::new(&server.url).build()?;
    client.get("/").send().await?.text().await?;
    client.get("/").send().await?.text().await?;
    assert!(server.request(1).contains("cookie: sid=abc"));

    client.clear_cookies();
    client.get("/").send().await?.text().await?;
    assert!(!server.request(2).contains("cookie:"));
    Ok(())
}

/// A TLS server with a self-signed certificate for 127.0.0.1 that answers
/// every connection with `200 OK`. Returns its URL and the DER certificate.
async fn self_signed_tls_server()
-> Result<(String, rustls::pki_types::CertificateDer<'static>), Box<dyn std::error::Error>> {
    let certified = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()])?;
    let cert_der = certified.cert.der().clone();
    let key_der =
        rustls::pki_types::PrivateKeyDer::try_from(certified.signing_key.serialize_der())?;
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_no_client_auth()
    .with_single_cert(vec![cert_der.clone()], key_der)?;
    let acceptor = TlsAcceptor::from(Arc::new(config));

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("https://{}", listener.local_addr()?);
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                // A client that rejects the certificate closes the handshake here.
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let mut buf = [0u8; 1024];
                let _ = tls.read(&mut buf).await;
                let _ = tls
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
                let _ = tls.shutdown().await;
            });
        }
    });
    Ok((url, cert_der))
}

#[tokio::test]
async fn invalid_certs_are_rejected_by_default() -> TestResult {
    let (url, _cert) = self_signed_tls_server().await?;
    let client = APIClient::new(&url).timeout_secs(5).build()?;
    assert!(client.get("/").send().await.is_err());
    Ok(())
}

#[tokio::test]
async fn danger_accept_invalid_certs_accepts_a_self_signed_server() -> TestResult {
    let (url, _cert) = self_signed_tls_server().await?;
    let client = APIClient::new(&url)
        .danger_accept_invalid_certs(true)
        .timeout_secs(5)
        .build()?;
    let response = client.get("/").send().await?;
    assert_eq!(response.status().as_u16(), 200);
    Ok(())
}

#[tokio::test]
async fn use_env_proxy_decides_whether_the_proxy_variables_are_read() -> TestResult {
    if is_child() {
        // Nothing listens on port 1: only the proxy can answer.
        let client = |on| {
            APIClient::new("http://127.0.0.1:1")
                .use_env_proxy(on)
                .retry(RetryPolicy::none())
                .build()
        };
        assert_eq!(client(true)?.get("/").send().await?.text().await?, "proxy");
        assert!(client(false)?.get("/").send().await.is_err());
        return Ok(());
    }
    let proxy = serve(|_, _| ok("proxy")).await;
    run_child("use_env_proxy_decides", "http_proxy", &proxy.url).await?;
    assert_eq!(proxy.hits(), 1);
    Ok(())
}

#[tokio::test]
async fn header_values_returns_every_set_cookie() -> TestResult {
    let server = serve(|_, _| {
        Reply::raw(response(
            "200 OK",
            &[("Set-Cookie", "a=1"), ("Set-Cookie", "b=2")],
            "ok",
        ))
    })
    .await;
    let client = APIClient::new(&server.url).build()?;
    let response = client.get("/").send().await?;
    let values: Vec<&str> = response
        .header_values("set-cookie")
        .filter_map(|v| v.to_str().ok())
        .collect();
    assert_eq!(values, ["a=1", "b=2"]);
    // The single-value accessor keeps the first value.
    assert_eq!(response.header("set-cookie").as_deref(), Some("a=1"));
    assert_eq!(response.headers().get_all("set-cookie").iter().count(), 2);
    assert_eq!(response.header_values("x-missing").count(), 0);
    Ok(())
}

#[tokio::test]
async fn raw_query_is_sent_byte_for_byte() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    client
        .get("/p")
        .raw_query("a=x%20y&b=1&b=2&c=%2F")
        .send()
        .await?;
    let line = server.request(0).lines().next().unwrap_or("").to_owned();
    assert_eq!(line, "GET /p?a=x%20y&b=1&b=2&c=%2F HTTP/1.1");
    Ok(())
}

#[tokio::test]
async fn raw_query_follows_a_query_in_the_uri() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    client
        .get(String::from("/p?x=%20"))
        .raw_query("y=1&y=2")
        .send()
        .await?;
    let line = server.request(0).lines().next().unwrap_or("").to_owned();
    assert_eq!(line, "GET /p?x=%20&y=1&y=2 HTTP/1.1");
    Ok(())
}

#[tokio::test]
async fn header_append_keeps_both_values() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    client
        .get("/")
        .header_append("x-multi", "one")
        .header_append("x-multi", "two")
        .send()
        .await?;
    let request = server.request(0).to_ascii_lowercase();
    assert!(request.contains("x-multi: one\r\n"));
    assert!(request.contains("x-multi: two\r\n"));
    Ok(())
}

#[tokio::test]
async fn header_bytes_sends_a_raw_value_and_rejects_a_line_break() -> TestResult {
    let server = serve(|_, _| ok("ok")).await;
    let client = APIClient::new(&server.url).build()?;
    client.get("/").header_bytes("x-raw", b"abc").send().await?;
    assert!(
        server
            .request(0)
            .to_ascii_lowercase()
            .contains("x-raw: abc\r\n")
    );

    let err = client.get("/").header_bytes("x-raw", b"a\nb").send().await;
    assert!(matches!(err, Err(APIClientError::InvalidHeader(_))));
    assert_eq!(server.hits(), 1);
    Ok(())
}
