use super::Auditor;
use super::auditor::collect_and_write;
use crate::types::APIClientError;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, TryStreamExt};
use object_storage_client::ObjectStorageClient;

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
        async move { client.put(&path, data).await.map_err(failed) }.boxed()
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
            let result = if http {
                // The http(s) backend has no multipart upload: `put_stream`
                // would buffer the object anyway and refuses one above 1 GiB,
                // which `put` stores. So it gets the object in one piece: a
                // single piece as it is, several joined into an exact-size
                // buffer that `put` takes without copying.
                let data = if chunks.len() == 1 {
                    chunks.swap_remove(0)
                } else {
                    let joined = chunks.concat();
                    drop(chunks);
                    Bytes::from(joined)
                };
                client.put(&path, data).await
            } else {
                let stream = futures::stream::iter(chunks.into_iter().map(Ok));
                client.put_stream(&path, stream).await
            };
            result.map_err(failed)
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
        let path = path.to_owned();
        let http = is_http(&path);
        let client = self.client.clone();
        async move {
            if http {
                // No multipart upload there: the body is buffered anyway.
                return collect_and_write(self, &path, body).await;
            }
            // The upload is committed only when the input ends cleanly: an
            // `Err` item aborts it, and is the error returned.
            let input = body.map_err(object_storage_client::Error::from);
            client.put_stream(&path, input).await.map_err(failed)
        }
        .boxed()
    }
}

/// The error of a write the store refused.
fn failed(e: object_storage_client::Error) -> APIClientError {
    APIClientError::Io(std::io::Error::other(e))
}

/// Whether `url` is an `http(s)://` address.
fn is_http(url: &str) -> bool {
    url.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
    })
}
