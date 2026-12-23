//! The response body the caller reads, which the audit task learns about.

use super::budget::{Budget, Reservation};
use super::msg::{Outcome, Piece, Span};
use bytes::Bytes;
use futures::{Stream, StreamExt};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

/// How a body is audited.
#[derive(Clone, Copy, Debug)]
pub struct Plan {
    /// The most bytes collected whole: the `Content-Length` when it is within
    /// the limit, else the limit (which is at most the client budget). An
    /// auditor that does not stream has it promised from the collect budget
    /// before the first chunk is handed to the caller (the body waits for it
    /// while it holds nothing), and then reserves room chunk by chunk, which
    /// can wait but never for another collecting body. One that streams
    /// promises nothing, and a body that finds no room after it has started to
    /// collect goes on as a stream instead of waiting while it holds a prefix.
    pub collect: u64,
    /// Past `collect`: stream the body to the auditor (`true`), or only count
    /// the rest (`false`).
    pub streams: bool,
}

/// The smallest piece a large chunk is cut into; see [`AuditBody::cap`].
const MIN_PIECE: u64 = 16 * 1024;

/// What the body has done with its chunks so far.
enum State {
    /// Chunks are kept here, within the room reserved for them.
    Collect(Collecting),
    /// Past the limit, for an auditor that streams: every chunk reserves its
    /// room and goes to the writer.
    Stream(mpsc::UnboundedSender<Piece>),
    /// Past the limit, for one that does not: chunks are only counted.
    Discard(oneshot::Sender<Outcome>),
    /// The audit is over or given up; the body only passes chunks on.
    Done,
}

/// A body of at most this size is copied when it ends: its slices would keep
/// the whole read buffer (8 KiB or more) while the record waits for the store,
/// and the budget does not count that.
const COPY_MAX: u64 = 4 * 1024;

struct Collecting {
    tx: oneshot::Sender<Outcome>,
    prefix: Vec<Bytes>,
    /// The room of the prefix in the client budget, merged into one.
    room: Option<Reservation>,
    /// What the body may collect at most, promised before it started (an
    /// auditor that does not stream). It holds no memory; it only keeps the
    /// bodies being collected together from promising more than the client
    /// budget can hold, so that none of them waits for room that only another
    /// of them could free. Given back when the body ends, or is given up.
    promise: Option<Reservation>,
    /// Bytes in `prefix`.
    collected: u64,
}

impl Collecting {
    /// Keep `chunk`, which has its `room`: the space grows with the body, so
    /// that a body read slowly holds no more than it has received.
    fn keep(&mut self, chunk: &Bytes, room: Reservation) {
        self.collected += chunk.len() as u64;
        self.prefix.push(chunk.clone());
        match self.room.as_mut() {
            Some(held) => held.merge(room),
            None => self.room = Some(room),
        }
    }

    /// The room of the next `len` bytes, waited for when the budgets are full.
    /// `None`: the body can not be collected any further.
    async fn room_for(
        &mut self,
        len: u64,
        client: &Arc<Budget>,
        promises: &Arc<Budget>,
        plan: Plan,
    ) -> Option<Reservation> {
        let started = self.collected > 0;
        if self.collected.saturating_add(len) > plan.collect {
            return None;
        }
        if plan.streams {
            // A body that holds a prefix goes on as a stream when there is no
            // room, so that it never waits while it holds one. One that holds
            // nothing yet waits; the store ends the wait.
            return if started {
                client.try_reserve(len)
            } else {
                Some(client.reserve(len).await)
            };
        }
        if self.promise.is_none() {
            self.promise = Some(promises.reserve(plan.collect).await);
        }
        // A body that holds a prefix goes ahead of the line: the reservation
        // first in it may need that prefix given back, which only the end of
        // this body does. One that holds nothing waits in the line.
        Some(client.reserve_at(len, started).await)
    }
}

/// The body the caller reads. A chunk that is collected reserves its own room
/// first and is kept here until the body ends: the audit task is told once,
/// with the whole prefix, and not per chunk. For an auditor that does not
/// stream, the body has promised its largest size before (see
/// [`Collecting::promise`]) and waits for the room, which only the store can
/// make. For one that streams, a body that holds nothing yet waits too, and one
/// that holds a prefix is streamed from there. Past the limit each chunk
/// reserves room first, and when there is none the caller waits until the store
/// has made some.
///
/// Every chunk past the prefix waits only for the client budget. It is given
/// back when the writer takes the chunk, which depends on the store alone, so
/// the wait ends; but one slow download can fill the whole budget, and every
/// other call that needs room then waits on that store as well.
///
/// The waits are plain `await`s in [`Self::next`]: [`tee`] keeps that future
/// between two polls of the caller, so a wait that is not polled for a while
/// goes on where it was, and dropping the body drops it.
struct AuditBody<S> {
    inner: S,
    client: Arc<Budget>,
    /// What bodies may collect at most, promised before they start.
    promises: Arc<Budget>,
    plan: Plan,
    state: State,
    /// Bytes the caller has read.
    seen: u64,
    span: Span,
    /// The most bytes one piece reserves: half the client budget, but at least
    /// [`MIN_PIECE`]. A larger chunk is cut (without a copy) and its pieces
    /// reserve in turn, so a body kept but not polled while it waits is granted
    /// at most half the budget and never holds up the other calls on its own.
    cap: usize,
    /// What is left of a chunk that was cut, handed on before the next one.
    rest: Bytes,
}

impl<S> AuditBody<S> {
    /// The body goes past the limit: an auditor that streams gets its writer
    /// started on the prefix at once, which frees the room the prefix holds.
    /// This is sent before the caller waits for room for the next chunk, which
    /// may depend on it. For any other, what was collected is dropped.
    fn over(&mut self) {
        let State::Collect(Collecting {
            tx, prefix, room, ..
        }) = std::mem::replace(&mut self.state, State::Done)
        else {
            return;
        };
        if !self.plan.streams {
            self.state = State::Discard(tx);
            return;
        }
        let (pieces, rx) = mpsc::unbounded_channel();
        let outcome = Outcome::Stream {
            prefix,
            room,
            rx,
            span: self.span,
        };
        if tx.send(outcome).is_ok() {
            self.state = State::Stream(pieces);
        }
    }

    /// The body ended normally.
    fn end(&mut self) {
        self.span.end();
        match std::mem::replace(&mut self.state, State::Done) {
            State::Collect(Collecting {
                tx,
                mut prefix,
                room,
                promise,
                collected,
            }) => {
                drop(promise);
                if (1..=COPY_MAX).contains(&collected) {
                    let copy = Bytes::from(prefix.concat());
                    prefix.clear();
                    prefix.push(copy);
                }
                let _ = tx.send(Outcome::Ended {
                    prefix,
                    room,
                    seen: self.seen,
                    span: self.span,
                });
            }
            State::Stream(pieces) => {
                let _ = pieces.send(Piece::End);
            }
            State::Discard(tx) => {
                let _ = tx.send(Outcome::Discarded {
                    seen: self.seen,
                    span: self.span,
                });
            }
            State::Done => {}
        }
    }

    /// The body failed, or is dropped before its end. A streamed one only
    /// closes its channel, which tells the writer.
    fn give_up(&mut self) {
        self.span.end();
        match std::mem::replace(&mut self.state, State::Done) {
            State::Collect(Collecting {
                tx,
                prefix,
                room,
                promise,
                ..
            }) => {
                // What was collected goes back before the task is told.
                drop((prefix, room, promise));
                let _ = tx.send(Outcome::Incomplete {
                    seen: self.seen,
                    span: self.span,
                });
            }
            State::Discard(tx) => {
                let _ = tx.send(Outcome::Incomplete {
                    seen: self.seen,
                    span: self.span,
                });
            }
            State::Stream(_) | State::Done => {}
        }
    }

    /// The next piece of `chunk`: all of it when it is within [`Self::cap`]
    /// or reserves nothing, else its first `cap` bytes, the rest kept.
    fn cut(&mut self, mut chunk: Bytes) -> Bytes {
        if chunk.len() > self.cap && matches!(self.state, State::Collect(_) | State::Stream(_)) {
            self.rest = chunk.split_off(self.cap);
        }
        chunk
    }

    /// Offer `chunk` to the audit: keep or send it once the budgets allow.
    async fn offer(&mut self, chunk: &Bytes) {
        let len = chunk.len() as u64;
        if let State::Collect(collecting) = &mut self.state {
            let room = collecting.room_for(len, &self.client, &self.promises, self.plan);
            if let Some(room) = room.await {
                collecting.keep(chunk, room);
                return;
            }
            self.over();
        }
        if let State::Stream(pieces) = &self.state {
            let room = self.client.reserve(len).await;
            let bytes = chunk.clone();
            if pieces.send(Piece::Data { bytes, room }).is_err() {
                self.state = State::Done;
            }
        }
    }
}

impl<S> AuditBody<S>
where
    S: Stream<Item = reqwest::Result<Bytes>> + Unpin,
{
    /// The next chunk for the caller, once the audit has taken it.
    async fn next(&mut self) -> Option<reqwest::Result<Bytes>> {
        let chunk = if self.rest.is_empty() {
            self.inner.next().await
        } else {
            Some(Ok(std::mem::take(&mut self.rest)))
        };
        match chunk {
            Some(Ok(chunk)) => {
                let chunk = self.cut(chunk);
                self.offer(&chunk).await;
                self.seen += chunk.len() as u64;
                self.span.begin();
                Some(Ok(chunk))
            }
            Some(Err(e)) => {
                self.give_up();
                Some(Err(e))
            }
            None => {
                self.end();
                None
            }
        }
    }
}

impl<S> Drop for AuditBody<S> {
    fn drop(&mut self) {
        self.give_up();
    }
}

/// What [`tee`] makes of a response body.
pub struct Tee<S> {
    /// The body for the caller.
    pub(crate) caller: S,
    /// What the audit task learns about it.
    pub(crate) rx: oneshot::Receiver<Outcome>,
}

/// Wrap a response body: the caller reads it as before, and the audit task is
/// told what became of it, as `plan` says. A chunk reserves room in the
/// `client` budget first, and the caller waits for it when the budget is full:
/// the store has to make room. A body that does not stream promises its
/// largest size from `promises` first.
pub fn tee<S>(
    body: S,
    client: Arc<Budget>,
    promises: Arc<Budget>,
    plan: Plan,
) -> Tee<impl Stream<Item = reqwest::Result<Bytes>>>
where
    S: Stream<Item = reqwest::Result<Bytes>> + Unpin,
{
    let (tx, rx) = oneshot::channel();
    let cap = usize::try_from((client.limit() / 2).max(MIN_PIECE)).unwrap_or(usize::MAX);
    let body = Box::new(AuditBody {
        inner: body,
        client,
        promises,
        plan,
        state: State::Collect(Collecting {
            tx,
            prefix: Vec::new(),
            room: None,
            promise: None,
            collected: 0,
        }),
        seen: 0,
        span: Span::default(),
        cap,
        rest: Bytes::new(),
    });
    let caller = futures::stream::unfold(body, async |mut body| {
        body.next().await.map(|chunk| (chunk, body))
    });
    Tee { caller, rx }
}
