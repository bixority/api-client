//! One recording auditor for the audit tests. It can slow or block its
//! writes, stream bodies and keep what it streams, so a test sets only what it
//! needs. Without `streams` it overrides only `write_audit_data`, so every
//! record must arrive there.

use crate::audit::Auditor;
use crate::builder::APIClientBuilder;
use crate::{APIClient, APIClientError};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};

/// A stored record, in the order the writes finished.
#[derive(Clone)]
pub struct Entry {
    pub path: String,
    pub data: Vec<u8>,
    /// What `hits` read when the write was called.
    pub hits: usize,
    /// It came through `write_audit_stream`.
    pub streamed: bool,
}

#[derive(Default)]
pub struct Recorder {
    // The first three fields are the recorder's own state. They are `pub` only
    // because a test builds a recorder with `..Recorder::default()`.
    pub log: Mutex<Vec<Entry>>,
    pub in_flight: AtomicUsize,
    pub slow_taken: AtomicBool,
    /// Say that bodies are streamed, and store them in `write_audit_stream`.
    pub streams: bool,
    /// Keep the bytes of a finished stream (otherwise only its length is kept).
    pub keep: bool,
    /// Added to every write whose path ends with `_request.txt`.
    pub request_delay: Duration,
    /// Added to every write.
    pub delay: Duration,
    /// Added to the first write whose path ends with `_response.txt`.
    pub first_response_delay: Duration,
    /// Nothing is stored before the test calls [`Recorder::open`].
    pub blocked: Option<Semaphore>,
    /// `write_audit_stream` waits for this before it takes a piece.
    pub gate: Option<Arc<Notify>>,
    /// Slept before each piece of a stream is taken.
    pub piece_delay: Duration,
    /// Read when a write is called, and kept with the record.
    pub hits: Option<Arc<AtomicUsize>>,
    /// Set when a response write starts.
    pub response_started: Arc<AtomicBool>,
    pub max_in_flight: AtomicUsize,
    pub pieces: AtomicUsize,
    pub max_piece: AtomicUsize,
    pub total: AtomicUsize,
}

impl Recorder {
    /// A recorder that streams bodies, and keeps no bytes of them.
    pub fn streaming() -> Self {
        Self {
            streams: true,
            ..Self::default()
        }
    }

    /// A recorder that streams bodies and keeps the bytes of each stream.
    pub fn kept() -> Self {
        Self {
            streams: true,
            keep: true,
            ..Self::default()
        }
    }

    /// A recorder that stores nothing until [`Self::open`].
    pub fn blocked() -> Self {
        Self {
            blocked: Some(Semaphore::new(0)),
            ..Self::default()
        }
    }

    /// Let every write of a blocked recorder go on, from now on.
    pub fn open(&self) {
        self.blocked.as_ref().expect("a blocked recorder").close();
    }

    async fn until_open(&self) {
        if let Some(blocked) = &self.blocked {
            // It has no permits: it only ever ends with the `Err` of `close`.
            let _ = blocked.acquire().await;
        }
    }

    /// The records written by `write_audit_data` whose path ends with `suffix`.
    pub fn stored(&self, suffix: &str) -> Vec<(String, Vec<u8>)> {
        self.entries(suffix, false)
    }

    /// Like [`Self::stored`], but a response record keeps its status line and
    /// headers.
    pub fn stored_raw(&self, suffix: &str) -> Vec<(String, Vec<u8>)> {
        self.log
            .lock()
            .expect("lock")
            .iter()
            .filter(|e| !e.streamed && e.path.ends_with(suffix))
            .map(|e| (e.path.clone(), e.data.clone()))
            .collect()
    }

    /// Every record written by `write_audit_data`.
    pub fn count(&self) -> usize {
        self.log
            .lock()
            .expect("lock")
            .iter()
            .filter(|e| !e.streamed)
            .count()
    }

    /// The streams `write_audit_stream` has taken to their end.
    pub fn streamed(&self) -> Vec<(String, Vec<u8>)> {
        self.entries("", true)
    }

    /// The single record `stored(suffix)` has, as text.
    pub fn text(&self, suffix: &str) -> String {
        let stored = self.stored(suffix);
        assert_eq!(stored.len(), 1, "{suffix}");
        String::from_utf8(stored[0].1.clone()).expect("utf8")
    }

    /// Every record, streamed or not, whose path ends with `suffix`.
    pub fn all(&self, suffix: &str) -> Vec<Entry> {
        self.log
            .lock()
            .expect("lock")
            .iter()
            .filter(|e| e.path.ends_with(suffix))
            .map(|e| Entry {
                data: body_view(&e.path, &e.data),
                ..e.clone()
            })
            .collect()
    }

    fn entries(&self, suffix: &str, streamed: bool) -> Vec<(String, Vec<u8>)> {
        self.log
            .lock()
            .expect("lock")
            .iter()
            .filter(|e| e.streamed == streamed && e.path.ends_with(suffix))
            .map(|e| (e.path.clone(), body_view(&e.path, &e.data)))
            .collect()
    }
}

pub struct Handle(pub Arc<Recorder>);

impl Auditor for Handle {
    fn write_audit_data(
        &self,
        path: &str,
        data: &[u8],
    ) -> BoxFuture<'static, Result<(), APIClientError>> {
        let rec = self.0.clone();
        let hits = rec.hits.as_ref().map_or(0, |h| h.load(Ordering::SeqCst));
        let is_request = path.ends_with("_request.txt");
        let slow = path.ends_with("_response.txt")
            && !rec.first_response_delay.is_zero()
            && !rec.slow_taken.swap(true, Ordering::SeqCst);
        let (path, data) = (path.to_owned(), data.to_vec());
        async move {
            let now = rec.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            rec.max_in_flight.fetch_max(now, Ordering::SeqCst);
            rec.until_open().await;
            if is_request {
                sleep(rec.request_delay).await;
            } else {
                rec.response_started.store(true, Ordering::SeqCst);
            }
            if slow {
                sleep(rec.first_response_delay).await;
            }
            sleep(rec.delay).await;
            rec.log.lock().expect("lock").push(Entry {
                path,
                data,
                hits,
                streamed: false,
            });
            rec.in_flight.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        }
        .boxed()
    }

    fn streams_bodies(&self, _path: &str) -> bool {
        self.0.streams
    }

    /// Nothing of a stream that ends in an `Err` is kept, as an auditor must do.
    fn write_audit_stream<'a>(
        &'a self,
        path: &str,
        mut body: futures::stream::BoxStream<'static, Result<Bytes, std::io::Error>>,
    ) -> BoxFuture<'a, Result<(), APIClientError>> {
        let rec = self.0.clone();
        let path = path.to_owned();
        async move {
            rec.until_open().await;
            if let Some(gate) = &rec.gate {
                gate.notified().await;
            }
            let mut all = Vec::new();
            // A response record starts with its head: the counts and the kept
            // bytes are of the body only, so the head is held back until its
            // blank line has come.
            let mut head = (path.ends_with("_response.txt")).then(Vec::new);
            while let Some(piece) = body.next().await {
                sleep(rec.piece_delay).await;
                let piece = piece?;
                let piece = match head.as_mut() {
                    None => piece,
                    Some(buf) => {
                        buf.extend_from_slice(&piece);
                        match head_end(buf) {
                            Some(end) => {
                                let body = Bytes::copy_from_slice(&buf[end..]);
                                head = None;
                                body
                            }
                            None => continue,
                        }
                    }
                };
                if piece.is_empty() {
                    continue;
                }
                rec.pieces.fetch_add(1, Ordering::SeqCst);
                rec.max_piece.fetch_max(piece.len(), Ordering::SeqCst);
                rec.total.fetch_add(piece.len(), Ordering::SeqCst);
                if rec.keep {
                    all.extend_from_slice(&piece);
                }
            }
            rec.log.lock().expect("lock").push(Entry {
                path,
                data: all,
                hits: 0,
                streamed: true,
            });
            Ok(())
        }
        .boxed()
    }
}

/// The index just past the blank line that ends a response head, if it has
/// come.
fn head_end(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\n\n").map(|i| i + 2)
}

/// The body of a stored record: a response record without its head.
pub fn body_of(record: &[u8]) -> &[u8] {
    head_end(record).map_or(record, |end| &record[end..])
}

/// What the recorder's accessors return for an entry: the body for a response
/// record, the record itself otherwise.
fn body_view(path: &str, data: &[u8]) -> Vec<u8> {
    if path.ends_with("_response.txt") {
        body_of(data).to_vec()
    } else {
        data.to_vec()
    }
}

async fn sleep(d: Duration) {
    if !d.is_zero() {
        tokio::time::sleep(d).await;
    }
}

/// A client that audits into `rec`.
pub fn client(url: &str, rec: &Arc<Recorder>) -> APIClientBuilder {
    APIClient::new(url).with_auditor(Arc::new(Handle(rec.clone())))
}

/// `build()` that panics on failure.
pub trait Built {
    fn built(self) -> APIClient;
}

impl Built for APIClientBuilder {
    fn built(self) -> APIClient {
        self.build().expect("client")
    }
}
