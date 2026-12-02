use super::Auditor;
use super::auditor::collect_and_write;
use crate::types::APIClientError;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use object_storage_client::ObjectStorageClient;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tracing::{debug, warn};

/// Auditor that writes audit data to object storage.
#[derive(Clone)]
pub struct ObjectStorageAuditor {
    client: ObjectStorageClient,
}

impl ObjectStorageAuditor {
    /// Create a new `ObjectStorageAuditor`.
    #[must_use]
    pub const fn new(client: ObjectStorageClient) -> Self {
        Self { client }
    }
}

impl Auditor for ObjectStorageAuditor {
    fn write_audit_data(
        &self,
        path: &str,
        data: &[u8],
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        self.write_audit_owned(path, data.to_vec())
    }

    fn write_audit_owned(
        &self,
        path: &str,
        data: Vec<u8>,
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        let path = path.to_owned();
        let client = self.client.clone();
        async move {
            let len = data.len();
            log_put(&path, len as u64, client.put(&path, data).await);
            // We don't want to fail the request if auditing fails
            Ok(())
        }
        .boxed()
    }

    fn write_audit_chunks(
        &self,
        path: &str,
        mut chunks: Vec<Bytes>,
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        let http = is_http(path);
        let path = path.to_owned();
        let client = self.client.clone();
        async move {
            let len: usize = chunks.iter().map(Bytes::len).sum();
            let result = if http {
                // The http(s) backend has no multipart upload: `put_stream`
                // would buffer the object anyway and refuses one above 1 GiB,
                // which `put` stores. So it gets the object in one piece: a
                // single piece as it is, several joined into an exact-size
                // buffer that `put` takes without copying.
                let data = if chunks.len() == 1 {
                    chunks.swap_remove(0)
                } else {
                    let mut joined = Vec::with_capacity(len);
                    for c in chunks {
                        joined.extend_from_slice(&c);
                    }
                    Bytes::from(joined)
                };
                client.put(&path, data).await
            } else {
                let stream = futures::stream::iter(chunks.into_iter().map(Ok));
                client.put_stream(&path, stream).await
            };
            log_put(&path, len as u64, result);
            // We don't want to fail the request if auditing fails
            Ok(())
        }
        .boxed()
    }

    fn streams_bodies(&self, path: &str) -> bool {
        !is_http(path)
    }

    fn write_audit_stream<'a>(
        &'a self,
        path: &str,
        body: BoxStream<'static, Result<Bytes, std::io::Error>>,
    ) -> BoxFuture<'a, Result<(), APIClientError>> {
        use futures::TryStreamExt;

        /// What the upload input saw, shared with the stream that feeds it.
        #[derive(Default)]
        struct Progress {
            /// An `Err` item came: the upload is aborted, not committed.
            failed: AtomicBool,
            written: AtomicU64,
        }

        let path = path.to_owned();
        let http = is_http(&path);
        let client = self.client.clone();
        async move {
            if http {
                // No multipart upload there: the body is buffered anyway.
                return collect_and_write(self, &path, body).await;
            }
            let progress = Arc::new(Progress::default());
            let seen = progress.clone();
            let input = body
                .map_err(move |e| {
                    seen.failed.store(true, Ordering::Relaxed);
                    object_storage_client::Error::from(e)
                })
                .inspect_ok({
                    let counted = progress.clone();
                    move |b| {
                        counted.written.fetch_add(b.len() as u64, Ordering::Relaxed);
                    }
                });
            // The upload is committed only when the input ends cleanly: an
            // `Err` item aborts it.
            let result = client.put_stream(&path, input).await;
            log_put(&path, progress.written.load(Ordering::Relaxed), result);
            if progress.failed.load(Ordering::Relaxed) {
                return Err(APIClientError::Io(std::io::Error::other(
                    "the response body did not end normally; nothing was stored",
                )));
            }
            // We don't want to fail the request if auditing fails
            Ok(())
        }
        .boxed()
    }
}

/// Log the outcome of a write of `bytes` bytes to `path`.
fn log_put(path: &str, bytes: u64, result: Result<(), object_storage_client::Error>) {
    match result {
        Ok(()) => debug!("Audit data written to {path}: {bytes} bytes"),
        Err(e) => warn!("Failed to write audit data to {path}: {e}"),
    }
}

/// Whether `url` is an `http(s)://` address.
fn is_http(url: &str) -> bool {
    url.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
    })
}
