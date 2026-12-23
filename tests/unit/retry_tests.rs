use crate::retry::{jittered, parse_retry_after};
use crate::unit_tests::support::{Reply, TestResult, ok, response, serve};
use crate::{APIClient, APIClientError, RetryPolicy};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn unavailable() -> Reply {
    Reply::raw(response("503 Service Unavailable", &[], ""))
}

#[test]
fn default_policy_matches_the_old_behaviour() {
    let p = RetryPolicy::default();
    assert_eq!(p.max_attempts, 3);
    assert_eq!(p.delay(1, None), Duration::from_millis(100));
    assert_eq!(p.delay(2, None), Duration::from_millis(200));
    assert_eq!(p.retry_statuses, vec![502, 503, 504]);
    assert_eq!(RetryPolicy::none().max_attempts, 1);
}

#[test]
fn delay_doubles_and_is_capped() {
    let p = RetryPolicy {
        base_delay: Duration::from_millis(100),
        max_delay: Duration::from_millis(500),
        ..RetryPolicy::default()
    };
    assert_eq!(p.delay(3, None), Duration::from_millis(400));
    assert_eq!(p.delay(4, None), Duration::from_millis(500));
    assert_eq!(p.delay(200, None), Duration::from_millis(500));
}

#[test]
fn jitter_stays_within_half_to_full_delay() {
    let delay = Duration::from_millis(200);
    assert_eq!(jittered(delay, 0), Duration::from_millis(100));
    for r in [1, 12345, 99_999_999, u64::MAX, u64::MAX / 3] {
        let j = jittered(delay, r);
        assert!(j >= delay / 2 && j <= delay, "{j:?}");
    }
    let p = RetryPolicy {
        jitter: true,
        ..RetryPolicy::default()
    };
    let delays: Vec<Duration> = (0..50).map(|_| p.delay(2, None)).collect();
    for d in &delays {
        assert!(*d >= Duration::from_millis(100) && *d <= Duration::from_millis(200));
    }
    assert!(delays.iter().any(|d| *d != delays[0]), "not random");
}

#[test]
fn retry_after_is_honoured_and_capped() {
    let p = RetryPolicy {
        respect_retry_after: true,
        ..RetryPolicy::default()
    };
    assert_eq!(
        p.delay(1, Some(Duration::from_secs(1))),
        Duration::from_secs(1)
    );
    assert_eq!(p.delay(1, Some(Duration::from_secs(60))), p.max_delay);
    assert_eq!(p.delay(1, None), Duration::from_millis(100));

    let off = RetryPolicy::default();
    assert_eq!(
        off.delay(1, Some(Duration::from_secs(1))),
        Duration::from_millis(100)
    );
}

#[test]
fn retry_after_parses_delta_seconds_only() {
    assert_eq!(parse_retry_after("3"), Some(Duration::from_secs(3)));
    assert_eq!(parse_retry_after(" 0 "), Some(Duration::ZERO));
    assert_eq!(parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT"), None);
    assert_eq!(parse_retry_after("-1"), None);
}

#[tokio::test]
async fn get_is_retried_to_three_attempts_on_503() -> TestResult {
    let server = serve(|_, _| unavailable()).await;
    let client = APIClient::new(&server.url).build()?;
    let response = client.get("/").send().await?;
    assert_eq!(response.status().as_u16(), 503);
    assert_eq!(server.hits(), 3);
    Ok(())
}

#[tokio::test]
async fn get_recovers_when_a_retry_succeeds() -> TestResult {
    let server = serve(|n, _| if n < 1 { unavailable() } else { ok("fine") }).await;
    let client = APIClient::new(&server.url).build()?;
    let response = client.get("/").send().await?;
    assert_eq!(response.text().await?, "fine");
    assert_eq!(server.hits(), 2);
    Ok(())
}

/// The server hangs up on the first connection without an answer.
#[tokio::test]
async fn a_broken_connection_is_retried() -> TestResult {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move {
        drop(listener.accept().await?);
        let (mut second, _) = listener.accept().await?;
        let _ = second.read(&mut [0; 1024]).await?;
        second.write_all(&response("200 OK", &[], "done")).await
    });
    let client = APIClient::new(url).build()?;
    assert_eq!(client.get("/").send().await?.text().await?, "done");
    server.await??;
    Ok(())
}

#[tokio::test]
async fn post_is_not_retried() -> TestResult {
    let server = serve(|_, _| unavailable()).await;
    let client = APIClient::new(&server.url).build()?;
    let response = client.post("/").body("x").send().await?;
    assert_eq!(response.status().as_u16(), 503);
    assert_eq!(server.hits(), 1);
    Ok(())
}

#[tokio::test]
async fn none_policy_does_not_retry() -> TestResult {
    let server = serve(|_, _| unavailable()).await;
    let client = APIClient::new(&server.url)
        .retry(RetryPolicy::none())
        .build()?;
    client.get("/").send().await?;
    assert_eq!(server.hits(), 1);
    Ok(())
}

#[tokio::test]
async fn idempotent_methods_retries_put_only_when_enabled() -> TestResult {
    let server = serve(|_, _| unavailable()).await;
    let client = APIClient::new(&server.url).build()?;
    client.put("/").send().await?;
    assert_eq!(server.hits(), 1);

    let server = serve(|_, _| unavailable()).await;
    let client = APIClient::new(&server.url)
        .retry(RetryPolicy {
            idempotent_methods: true,
            base_delay: Duration::from_millis(1),
            ..RetryPolicy::default()
        })
        .build()?;
    client.put("/").send().await?;
    assert_eq!(server.hits(), 3);
    client.post("/").send().await?;
    assert_eq!(server.hits(), 4);
    Ok(())
}

#[tokio::test]
async fn timeouts_are_retried_unless_disabled() -> TestResult {
    for (retry_timeouts, hits) in [(true, 3), (false, 1)] {
        let server = serve(|_, _| Reply::Hang).await;
        let client = APIClient::new(&server.url)
            .retry(RetryPolicy {
                base_delay: Duration::from_millis(1),
                retry_timeouts,
                ..RetryPolicy::default()
            })
            .build()?;
        let err = client
            .get("/")
            .timeout(Duration::from_millis(100))
            .send()
            .await;
        assert!(matches!(&err, Err(APIClientError::Request(e)) if e.is_timeout()));
        assert_eq!(server.hits(), hits);
    }
    Ok(())
}

#[tokio::test]
async fn retry_after_is_honoured_and_capped_end_to_end() -> TestResult {
    let server = serve(|_, _| {
        Reply::raw(response(
            "503 Service Unavailable",
            &[("Retry-After", "30")],
            "",
        ))
    })
    .await;
    let client = APIClient::new(&server.url)
        .retry(RetryPolicy {
            max_attempts: 2,
            base_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(300),
            respect_retry_after: true,
            ..RetryPolicy::default()
        })
        .build()?;
    let started = Instant::now();
    client.get("/").send().await?;
    let took = started.elapsed();
    assert_eq!(server.hits(), 2);
    assert!(took >= Duration::from_millis(280), "{took:?}");
    assert!(took < Duration::from_secs(5), "{took:?}");
    Ok(())
}

/// What the audit stores of the responses that are retried.
#[cfg(feature = "audit-core")]
mod audited {
    use super::*;
    use crate::AuditConfig;
    use crate::unit_tests::support::Server;
    use crate::unit_tests::support::recorder::{Recorder, client};
    use std::sync::Arc;

    const BIG: usize = 400_000;

    fn policy() -> RetryPolicy {
        RetryPolicy {
            base_delay: Duration::from_millis(20),
            ..RetryPolicy::default()
        }
    }

    /// A server whose first `fails` answers are 503s with `body`, then `next`.
    async fn flaky(fails: usize, body: impl AsRef<[u8]>, next: impl AsRef<[u8]>) -> Server {
        let busy = response("503 Service Unavailable", &[], body);
        let next = response("200 OK", &[], next);
        serve(move |n, _| {
            Reply::raw(if n < fails {
                busy.clone()
            } else {
                next.clone()
            })
        })
        .await
    }

    /// A client whose auditor sees the hit counter of `server`.
    fn audited_client(server: &Server, limit: u64) -> (APIClient, Arc<Recorder>) {
        let rec = Arc::new(Recorder {
            hits: Some(server.hits.clone()),
            ..Recorder::default()
        });
        let client = client(&server.url, &rec)
            .audit_body_limit(limit)
            .retry(policy())
            .build()
            .expect("client");
        (client, rec)
    }

    /// A client whose auditor delays the first response write by 300 ms.
    fn slow_first(
        server: &Server,
        rec: Recorder,
    ) -> Result<(APIClient, Arc<Recorder>), Box<dyn std::error::Error>> {
        let rec = Arc::new(Recorder {
            first_response_delay: Duration::from_millis(300),
            ..rec
        });
        Ok((
            client(&server.url, &rec)
                .audit_body_limit(1024)
                .retry(policy())
                .build()?,
            rec,
        ))
    }

    async fn get(client: &APIClient) -> Result<crate::HttpResponse, APIClientError> {
        client.get("/").audit(AuditConfig::new("t")).send().await
    }

    #[tokio::test]
    async fn a_small_503_body_is_stored_before_the_next_attempt() -> TestResult {
        let server = flaky(1, "busy", "done").await;
        let (client, rec) = audited_client(&server, 1024);

        assert_eq!(get(&client).await?.text().await?, "done");
        client.flush_audit().await;

        assert_eq!(server.hits(), 2);
        let responses = rec.all("_response.txt");
        assert_eq!(responses.len(), 2);
        // Attempts share their keys; the 503 was stored first, while only its
        // own request had been seen.
        assert_eq!(responses[0].data, b"busy");
        assert_eq!(responses[0].hits, 1);
        assert_eq!(responses[1].data, b"done");
        assert_eq!(rec.all("_response_partial.txt").len(), 0);
        assert_eq!(client.audit_pending_bytes(), 0);
        Ok(())
    }

    /// Both attempts share the key: the 503's slow write must not land after
    /// the 200's and overwrite it. An empty final response is stored through
    /// `Ctx::empty`, and must wait for it too.
    #[tokio::test]
    async fn the_last_attempt_is_the_last_to_write_its_response() -> TestResult {
        for last in ["done", ""] {
            let server = flaky(1, "busy", last).await;
            let (client, rec) = slow_first(&server, Recorder::default())?;

            assert_eq!(get(&client).await?.text().await?, last);
            client.flush_audit().await;

            let responses = rec.all("_response.txt");
            assert_eq!(responses.len(), 2);
            assert_eq!(responses[0].data, b"busy");
            assert_eq!(responses[1].data, last.as_bytes());
        }
        Ok(())
    }

    /// The previous attempt's write is slow, and the retry's body is far
    /// over the limit: the wait for the previous write must not stop the
    /// caller from reading the body, or it would wait for it. And the streamed
    /// record is still the last to be written.
    #[tokio::test]
    async fn a_streamed_retry_waits_for_the_previous_write_without_losing_its_body() -> TestResult {
        let server = flaky(1, "busy", "x".repeat(BIG)).await;
        let (client, rec) = slow_first(&server, Recorder::kept())?;

        assert_eq!(get(&client).await?.bytes().await?.len(), BIG);
        client.flush_audit().await;

        let responses = rec.all("_response.txt");
        assert_eq!(responses.len(), 2);
        // Compared as lengths and flags: a failure must not print the body.
        assert!(
            responses[0].data == b"busy",
            "the 503 was not written first"
        );
        assert_eq!(responses[1].data.len(), BIG);
        assert_eq!(rec.all("_response_partial.txt").len(), 0);
        assert_eq!(client.audit_pending_bytes(), 0);
        Ok(())
    }

    /// The drain reads the retried body like any caller, so it waits for
    /// audit memory as one: with room for one record at a time the retry still
    /// goes through, and every record is stored.
    #[tokio::test]
    async fn the_drain_of_a_retried_body_does_not_deadlock_with_a_tiny_budget() -> TestResult {
        let server = flaky(2, "busy", "done").await;
        let rec = Arc::new(Recorder::default());
        let client = client(&server.url, &rec)
            .audit_pending_bytes(8)
            .retry(policy())
            .build()?;

        let response = tokio::time::timeout(Duration::from_secs(10), get(&client))
            .await
            .expect("the retry waited for itself")?;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), response.text())
                .await
                .expect("the body waited for itself")?,
            "done"
        );
        client.flush_audit().await;

        assert_eq!(server.hits(), 3);
        let responses = rec.all("_response.txt");
        assert_eq!(responses.len(), 3);
        assert_eq!(responses[0].data, b"busy");
        assert_eq!(responses[1].data, b"busy");
        assert_eq!(responses[2].data, b"done");
        assert_eq!(rec.all("_response_partial.txt").len(), 0);
        assert_eq!(rec.all("_request.txt").len(), 3);
        assert_eq!(client.audit_pending_bytes(), 0);
        Ok(())
    }

    /// Without an auditor and with DEBUG off, nothing reads a retried
    /// response's body, so the retry must not wait for it.
    #[tokio::test]
    async fn a_pass_through_retry_does_not_wait_for_the_body() -> TestResult {
        // The head of a 503, then a body that never comes.
        let server = serve(|n, _| {
            if n == 0 {
                Reply::raw("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 10\r\n\r\n")
            } else {
                ok("done")
            }
        })
        .await;
        let client = APIClient::new(&server.url).retry(policy()).build()?;
        let started = Instant::now();
        assert_eq!(get(&client).await?.text().await?, "done");
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
        Ok(())
    }

    /// An auditor that does not stream cannot store a body over the limit: the
    /// drain reads it to its end all the same, so the record says what is true
    /// (the auditor does not stream) and not that the body was cut short.
    #[tokio::test]
    async fn an_over_limit_503_body_gets_a_partial_record_and_the_retry_goes_ahead() -> TestResult {
        let server = flaky(1, "x".repeat(100), "done").await;
        let (client, rec) = audited_client(&server, 10);

        assert_eq!(get(&client).await?.text().await?, "done");
        client.flush_audit().await;

        assert_eq!(server.hits(), 2);
        let partial = rec.all("_response_partial.txt");
        assert_eq!(partial.len(), 1);
        let note = String::from_utf8(partial[0].data.clone())?;
        assert!(
            note.starts_with("HTTP/1.1 503 Service Unavailable\n"),
            "{note}"
        );
        assert!(
            note.contains(
                "[body not audited: over audit_body_limit and the auditor does not stream, 100 bytes seen]"
            ),
            "{note}"
        );
        // The only record under `response` is the last attempt's.
        let responses = rec.all("_response.txt");
        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].data, b"done");
        assert_eq!(client.audit_pending_bytes(), 0);
        Ok(())
    }

    /// With an auditor that streams, a retried body over the limit is read to
    /// its end by the drain and stored in full, not cut at the limit and left
    /// as a `response_partial` record.
    #[tokio::test]
    async fn an_over_limit_503_body_is_stored_whole_by_a_streaming_auditor() -> TestResult {
        let server = flaky(1, "x".repeat(BIG), "done").await;
        let rec = Arc::new(Recorder::kept());
        let client = client(&server.url, &rec)
            .audit_body_limit(1024)
            .retry(policy())
            .build()?;

        assert_eq!(get(&client).await?.text().await?, "done");
        client.flush_audit().await;

        assert_eq!(server.hits(), 2);
        assert_eq!(rec.all("_response_partial.txt").len(), 0);
        let responses = rec.all("_response.txt");
        assert_eq!(responses.len(), 2);
        // Compared as lengths: a failure must not print the body.
        assert_eq!(responses[0].data.len(), BIG);
        assert_eq!(responses[1].data, b"done");
        assert_eq!(client.audit_pending_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn a_503_body_that_cannot_be_read_does_not_stop_the_retry() -> TestResult {
        // The head promises more than is ever sent; the socket stays open.
        let server = serve(|n, _| {
            if n == 0 {
                Reply::raw(
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 1000\r\nConnection: close\r\n\r\nbusy",
                )
            } else {
                ok("done")
            }
        })
        .await;
        let (client, rec) = audited_client(&server, 1024);

        let response = client
            .get("/")
            .timeout(Duration::from_millis(300))
            .audit(AuditConfig::new("t"))
            .send()
            .await?;
        assert_eq!(response.text().await?, "done");
        client.flush_audit().await;

        assert_eq!(server.hits(), 2);
        let partial = rec.all("_response_partial.txt");
        assert_eq!(partial.len(), 1);
        let note = String::from_utf8(partial[0].data.clone())?;
        assert!(note.contains("[body incomplete: 4 bytes seen]"), "{note}");
        assert_eq!(rec.all("_response.txt").len(), 1);
        assert_eq!(client.audit_pending_bytes(), 0);
        Ok(())
    }
}
