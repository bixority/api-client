use crate::client::APIClient;
use crate::retry::parse_retry_after;
use crate::transport::{BodyAudit, Sent};
use crate::types::HttpRequest;
use crate::{APIClientError, HttpResponse};
use std::time::{Duration, Instant};
use tracing::{debug, info};

impl APIClient {
    async fn acquire_permit(
        &self,
    ) -> Result<Option<tokio::sync::OwnedSemaphorePermit>, APIClientError> {
        let Some(sem) = self.inner.semaphore.as_ref() else {
            return Ok(None);
        };
        let acquire = sem.clone().acquire_owned();
        let permit = match self.inner.queue_deadline {
            Some(deadline) => tokio::time::timeout(deadline, acquire)
                .await
                .map_err(|_| APIClientError::QueueTimeout)?,
            None => acquire.await,
        };
        Ok(Some(permit.map_err(|_| APIClientError::ConcurrencyClosed)?))
    }

    async fn request_once(&self, req: HttpRequest) -> Result<HttpResponse, APIClientError> {
        let queued = Instant::now();
        let permit = self.acquire_permit().await?;
        let permit_wait = queued.elapsed();

        let method = req.method;
        let hold = req.hold_permit;
        #[cfg(feature = "audit-core")]
        let audit = req.audit.clone();
        #[cfg(feature = "audit-core")]
        let audit_name = audit.as_ref().and_then(|a| a.name.as_deref());
        #[cfg(not(feature = "audit-core"))]
        let audit_name: Option<&str> = None;
        let sent = Instant::now();
        let Sent { resp, audit } = match self.inner.transport.send(req).await {
            Ok(sent) => sent,
            Err(err) => {
                debug!(
                    method = %method,
                    permit_wait_ms = permit_wait.as_millis(),
                    head_ms = sent.elapsed().as_millis(),
                    audit = audit_name,
                    error = %err.redacted(),
                    "call"
                );
                return Err(err);
            }
        };
        debug!(
            method = %method,
            status = resp.status().as_u16(),
            version = ?resp.version(),
            permit_wait_ms = permit_wait.as_millis(),
            head_ms = audit.map_or_else(|| sent.elapsed().as_millis(), |a| u128::from(a.head_ms)),
            audit = audit_name,
            request_bytes = audit.map(|a| a.request_bytes),
            body = audit.and_then(|a| a.body).map(BodyAudit::as_str),
            "call"
        );
        // Without the flag the permit ends here, at the response head.
        let permit = if hold { permit } else { None };
        Ok(HttpResponse::from_reqwest(resp, permit))
    }

    /// Send `req`, retrying under the client's [`RetryPolicy`](crate::RetryPolicy).
    pub(crate) async fn execute(&self, req: HttpRequest) -> Result<HttpResponse, APIClientError> {
        let policy = &self.inner.retry;
        let method = req.method;
        let retryable_method = policy.method_retryable(method);

        // Whether the body of a response that is retried is read to its end
        // first, so that the audit sees it whole. Only when the audit layer
        // collects it (it is stored, or logged at DEBUG): otherwise nothing
        // would read it, and the retry would wait for nothing.
        #[cfg(feature = "audit-core")]
        let drain = req.audit.as_ref().is_some_and(|audit| {
            audit.audit_response_body
                && (audit.stored.is_some() || tracing::event_enabled!(tracing::Level::DEBUG))
        });

        let mut attempt = 0;
        loop {
            attempt += 1;
            // A request that cannot be retried, or the last attempt, is moved.
            if !retryable_method || attempt >= policy.max_attempts {
                return self.request_once(req).await;
            }

            let (reason, retry_after): (String, Option<Duration>) =
                match self.request_once(req.clone()).await {
                    Ok(response) if policy.status_retryable(response.status().as_u16()) => {
                        let reason = response.status().as_u16().to_string();
                        let retry_after = response
                            .header("retry-after")
                            .as_deref()
                            .and_then(parse_retry_after);
                        #[cfg(feature = "audit-core")]
                        if drain {
                            self.drain_body(response).await;
                        }
                        (reason, retry_after)
                    }
                    Ok(response) => return Ok(response),
                    Err(e) if policy.error_retryable(&e) => (e.redacted(), None),
                    Err(e) => return Err(e),
                };

            let delay = policy.delay(attempt, retry_after);
            info!(
                "Retryable {} {} for {} {}, retrying in {}ms...",
                if attempt == 1 { "condition" } else { "error" },
                reason,
                method,
                // The path only: a query can carry personal codes.
                req.url.path(),
                delay.as_millis()
            );
            tokio::time::sleep(delay).await;
        }
    }

    /// Read the body of a response that is about to be retried to its end,
    /// then drop it, so that the audit task of the response sees an ended body
    /// and stores it, however long it is. A read error is ignored: the retry
    /// goes ahead. It also returns the connection to the pool. It reads the
    /// body like any caller, so it may wait for audit memory, as the store
    /// makes room; it holds nothing else meanwhile. The cost is the network
    /// time of the rest of the body: past the audit limit an auditor that
    /// streams stores it, and any other only counts it, so nothing is held
    /// beyond the audit budgets, and the request timeout still bounds the read.
    #[cfg(feature = "audit-core")]
    async fn drain_body(&self, response: HttpResponse) {
        use futures::StreamExt;

        let Ok(mut body) = response.bytes_stream() else {
            return;
        };
        while let Some(Ok(_)) = body.next().await {}
    }
}
