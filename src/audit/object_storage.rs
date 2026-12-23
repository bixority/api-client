use super::Auditor;
use crate::types::APIClientError;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, TryStreamExt};
use object_storage_client::ObjectStorageClient;

/// A smaller record is joined and stored in one piece. The stream upload would
/// copy its pieces as well, but into a block of this size.
const JOIN_BELOW: usize = 64 * 1024;

/// Auditor that writes audit data to object storage.
///
/// The client of `object-storage-client` repeats a write that fails, for a few
/// seconds in all. After that the record is lost and a warning is logged.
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
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        let path = path.to_owned();
        let client = self.client.clone();
        async move {
            let stored = if chunks.iter().map(Bytes::len).sum::<usize>() < JOIN_BELOW {
                let record = chunks.concat();
                drop(chunks);
                client.put(&path, record).await
            } else {
                let stream = futures::stream::iter(chunks.into_iter().map(Ok));
                client.put_stream(&path, stream).await
            };
            stored.map_err(failed)
        }
        .boxed()
    }

    /// Not for `http(s)://`, which has no multipart upload: the client would
    /// hold the whole body in memory.
    fn streams_bodies(&self, path: &str) -> bool {
        !path.split_once("://").is_some_and(|(scheme, _)| {
            scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
        })
    }

    fn write_audit_stream<'a>(
        &'a self,
        path: &str,
        body: BoxStream<'static, Result<Bytes, std::io::Error>>,
    ) -> BoxFuture<'a, Result<(), APIClientError>> {
        let path = path.to_owned();
        let client = self.client.clone();
        async move {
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
