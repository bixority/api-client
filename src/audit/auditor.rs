use crate::types::APIClientError;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};

/// Where audit records go.
///
/// The audit layer calls [`Self::write_audit_chunks`] for every record, so that
/// is the method to override to store pieces without joining them. The other
/// two are what its default falls back to.
///
/// An error is logged as a warning by the audit layer; it never fails the
/// request.
pub trait Auditor: Send + Sync {
    fn write_audit_data(
        &self,
        path: &str,
        data: &[u8],
    ) -> BoxFuture<'static, Result<(), APIClientError>>;

    /// Like [`Self::write_audit_data`], but takes ownership of the data so an
    /// implementation can store it without copying. The default borrows it.
    fn write_audit_owned(
        &self,
        path: &str,
        data: Vec<u8>,
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        self.write_audit_data(path, &data)
    }

    /// Like [`Self::write_audit_owned`], but the data comes as consecutive
    /// pieces, so a large request body can be audited without first joining
    /// it into one buffer. The stored object is the pieces concatenated.
    ///
    /// The default passes a single piece straight to
    /// [`Self::write_audit_data`], and joins several into one `Vec` for
    /// [`Self::write_audit_owned`]; an implementation that can stream should
    /// override it.
    fn write_audit_chunks(
        &self,
        path: &str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        if let [piece] = chunks.as_slice() {
            return self.write_audit_data(path, piece);
        }
        let total = chunks.iter().map(Bytes::len).sum();
        let mut data = Vec::with_capacity(total);
        for c in &chunks {
            data.extend_from_slice(c);
        }
        drop(chunks);
        self.write_audit_owned(path, data)
    }

    /// Whether [`Self::write_audit_stream`] stores the body at `path` without
    /// holding it all in memory. The audit layer calls it once a response body
    /// is longer than `audit_body_limit` (or, rarely, when a body that has
    /// started to be collected finds the audit memory full): a body is streamed
    /// to an auditor that says `true`, and for one that says `false` only a
    /// `response_partial` record is stored. The default is `false`.
    fn streams_bodies(&self, _path: &str) -> bool {
        false
    }

    /// Store a response body that arrives piece by piece while the caller
    /// still reads it. It is only called when [`Self::streams_bodies`] is
    /// `true` for `path`, with a body longer than `audit_body_limit` (or one
    /// that outgrew the audit memory, see [`Self::streams_bodies`]).
    ///
    /// The stream ends with an `Err` when the body did not end normally (the
    /// caller dropped it, or it failed): the implementation must then store
    /// nothing, or abort an upload in progress, and return an error. Pieces
    /// wait, each holding room in the client-wide `audit_pending_bytes`; a
    /// slow implementation does not slow the caller down until that is full,
    /// and from then on the caller waits for it to take pieces, so keep taking
    /// them.
    ///
    /// The default collects the pieces and calls [`Self::write_audit_chunks`],
    /// so it holds the whole body in memory; override it, and
    /// [`Self::streams_bodies`], to stream.
    fn write_audit_stream<'a>(
        &'a self,
        path: &str,
        body: BoxStream<'static, Result<Bytes, std::io::Error>>,
    ) -> BoxFuture<'a, Result<(), APIClientError>> {
        let path = path.to_owned();
        async move { collect_and_write(self, &path, body).await }.boxed()
    }
}

/// Collect the pieces of `body` and store them at `path` with
/// [`Auditor::write_audit_chunks`]. Stops with the error of the first piece
/// that fails, so nothing is stored for a body that did not end normally.
pub(super) async fn collect_and_write<A: Auditor + ?Sized>(
    auditor: &A,
    path: &str,
    mut body: BoxStream<'static, Result<Bytes, std::io::Error>>,
) -> Result<(), APIClientError> {
    let mut chunks = Vec::new();
    while let Some(piece) = body.next().await {
        chunks.push(piece?);
    }
    auditor.write_audit_chunks(path, chunks).await
}
