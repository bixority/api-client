use crate::types::APIClientError;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, TryStreamExt};

/// Where audit records go.
///
/// An error is logged as a warning by the audit layer; it never fails the
/// request. A write has no time limit: one that never ends keeps its room in the
/// audit memory (see
/// [`audit_pending_bytes`](crate::APIClientBuilder::audit_pending_bytes)).
///
/// The futures may borrow the auditor and the path, so an implementation needs
/// no copy of either; one that returns a `'static` future is accepted as well.
pub trait Auditor: Send + Sync {
    /// Store a record at `path`: the `chunks`, one after the other.
    ///
    /// The chunks of a large record share memory with the body of the call.
    /// `chunks.concat()` joins them for a backend that needs one buffer.
    fn write_audit_chunks<'a>(
        &'a self,
        path: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, Result<(), APIClientError>>;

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
        path: &'a str,
        body: BoxStream<'static, Result<Bytes, std::io::Error>>,
    ) -> BoxFuture<'a, Result<(), APIClientError>> {
        async move {
            // Stops at the first piece that fails: nothing is stored then.
            let chunks = body.err_into::<APIClientError>().try_collect().await?;
            self.write_audit_chunks(path, chunks).await
        }
        .boxed()
    }
}
