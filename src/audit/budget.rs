//! Byte budgets for the audit records held in memory.
//!
//! Reserving is lock-free: an atomic counter, as long as the bytes fit and
//! nobody waits. Only a reservation that does not fit waits. The waiting ones
//! are served in the order they came, and nobody jumps the line while any
//! waits, so a large reservation (even one larger than the whole budget, which
//! needs the budget empty) is not starved by a steady stream of small ones.
//!
//! One kind of reservation goes ahead of the others: a body that holds a prefix
//! and needs room for its next chunk (see [`Budget::reserve_at`]). Whoever is
//! first in the ordinary line may need that prefix given back, which only the
//! body's end does, so the body must not queue behind it.
//!
//! Room is handed over by whoever gives it back, not found by the waiter: a
//! release grants the waiters at the head of the line, in order, and parks each
//! grant in the waiter's own slot. A waiter that is not polled (its future
//! kept but not driven, as when a caller drops a `select!` branch and keeps the
//! body) therefore holds up nobody: it only holds the bytes granted to it, and
//! gives them back when it is dropped.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use tokio::sync::oneshot;

/// A cap on the bytes held at once. A holder reserves bytes before it keeps
/// them and gives them back by dropping the [`Reservation`], so every exit
/// path releases exactly once.
pub struct Budget {
    limit: u64,
    used: AtomicU64,
    /// How many reservations are waiting; a release looks at the line only
    /// when it is not zero, so the fast path takes no lock.
    waiting: AtomicUsize,
    /// How many of them are waiting ahead of the ordinary line.
    waiting_ahead: AtomicUsize,
    /// The waiting reservations, first come, first served.
    line: Mutex<Line>,
    /// The most bytes held at once; for tests.
    #[cfg(test)]
    peak: AtomicU64,
    /// How many reservations had to wait; for tests.
    #[cfg(test)]
    waited: AtomicU64,
}

#[derive(Default)]
struct Line {
    next: u64,
    /// Keyed by place in line: the ones that go ahead first (`false`), each
    /// group in the order it came.
    queue: BTreeMap<(bool, u64), Waiter>,
}

impl Line {
    /// Whether a reservation that goes `ahead` (or not) has nobody before it.
    fn clear_for(&self, ahead: bool) -> bool {
        if ahead {
            self.queue.first_key_value().is_none_or(|(key, _)| key.0)
        } else {
            self.queue.is_empty()
        }
    }
}

/// One reservation waiting for room.
struct Waiter {
    bytes: u64,
    grant: oneshot::Sender<Reservation>,
}

impl Budget {
    pub(crate) fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: AtomicU64::new(0),
            waiting: AtomicUsize::new(0),
            waiting_ahead: AtomicUsize::new(0),
            line: Mutex::new(Line::default()),
            #[cfg(test)]
            peak: AtomicU64::new(0),
            #[cfg(test)]
            waited: AtomicU64::new(0),
        })
    }

    /// The whole budget.
    pub(crate) const fn limit(&self) -> u64 {
        self.limit
    }

    /// Bytes reserved now.
    pub(crate) fn used(&self) -> u64 {
        self.used.load(Ordering::SeqCst)
    }

    /// The most bytes reserved at once so far.
    #[cfg(test)]
    pub(crate) fn peak(&self) -> u64 {
        self.peak.load(Ordering::SeqCst)
    }

    /// How many reservations have had to wait so far.
    #[cfg(test)]
    pub(crate) fn waited(&self) -> u64 {
        self.waited.load(Ordering::SeqCst)
    }

    fn lock(&self) -> MutexGuard<'_, Line> {
        self.line.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Reserve `bytes` if they fit, or if nothing else is held: a single piece
    /// larger than the whole budget can still pass through an empty one, so a
    /// wait for it always ends. Not while others wait: they were first.
    pub(crate) fn try_reserve(self: &Arc<Self>, bytes: u64) -> Option<Reservation> {
        self.try_reserve_at(bytes, false)
    }

    /// Like [`Self::try_reserve`], but with `ahead` only the reservations that
    /// go ahead (see [`Self::reserve_at`]) count as being first.
    pub(crate) fn try_reserve_at(self: &Arc<Self>, bytes: u64, ahead: bool) -> Option<Reservation> {
        let first = if ahead {
            &self.waiting_ahead
        } else {
            &self.waiting
        };
        if bytes > 0 && first.load(Ordering::SeqCst) > 0 {
            return None;
        }
        self.take(bytes)
    }

    /// Reserve `bytes` if they fit, or if nothing else is held.
    fn take(self: &Arc<Self>, bytes: u64) -> Option<Reservation> {
        if bytes == 0 {
            return Some(self.held(0));
        }
        let before = self
            .used
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |used| {
                let total = used.checked_add(bytes)?;
                (total <= self.limit || used == 0).then_some(total)
            })
            .ok()?;
        self.note_peak(before.saturating_add(bytes));
        Some(self.held(bytes))
    }

    #[cfg(test)]
    fn note_peak(&self, total: u64) {
        self.peak.fetch_max(total, Ordering::SeqCst);
    }

    #[cfg(not(test))]
    #[allow(clippy::unused_self)]
    const fn note_peak(&self, _total: u64) {}

    fn held(self: &Arc<Self>, bytes: u64) -> Reservation {
        Reservation {
            budget: self.clone(),
            bytes,
        }
    }

    /// Reserve `bytes`, waiting for others to give theirs back when they do
    /// not fit. Never waits when they fit, and never takes a lock then.
    ///
    /// The place in line is taken when the future is first polled, and the
    /// room is granted from then on by whoever gives it back, whether or not
    /// the future is polled again.
    pub(crate) async fn reserve(self: &Arc<Self>, bytes: u64) -> Reservation {
        self.reserve_at(bytes, false).await
    }

    /// Like [`Self::reserve`], but with `ahead` the place in line is ahead of
    /// every reservation made without it, and behind the ones made with it
    /// before. For a holder that needs more room to finish and give back
    /// what it holds, which a reservation ahead of it in the ordinary line
    /// may be waiting for. Used only by a bounded set of such holders (they
    /// never take more than they promised), so the ordinary line is held up
    /// for a limited time.
    pub(crate) async fn reserve_at(self: &Arc<Self>, bytes: u64, ahead: bool) -> Reservation {
        if let Some(held) = self.try_reserve_at(bytes, ahead) {
            return held;
        }
        #[cfg(test)]
        self.waited.fetch_add(1, Ordering::SeqCst);
        match self.enter(bytes, ahead) {
            Ok(held) => held,
            Err(queued) => queued.await,
        }
    }

    /// Join the line, unless there is room and nobody ahead.
    fn enter(self: &Arc<Self>, bytes: u64, ahead: bool) -> Result<Reservation, Queued> {
        let mut refused = Vec::new();
        let mut line = self.lock();
        if line.clear_for(ahead)
            && let Some(held) = self.take(bytes)
        {
            return Ok(held);
        }
        let id = (!ahead, line.next);
        line.next += 1;
        let (grant, slot) = oneshot::channel();
        line.queue.insert(id, Waiter { bytes, grant });
        // Counted before the room is looked for, so that a release that comes
        // after sees it: one of the two sees the other.
        self.waiting.fetch_add(1, Ordering::SeqCst);
        if ahead {
            self.waiting_ahead.fetch_add(1, Ordering::SeqCst);
        }
        self.serve(&mut line, &mut refused);
        drop(line);
        drop(refused);
        Err(Queued {
            budget: self.clone(),
            id,
            slot,
        })
    }

    /// Grant room to the waiters at the head of the line, while it lasts.
    /// A grant whose waiter has gone is left in `refused`, to be dropped once
    /// the lock is not held.
    fn serve(self: &Arc<Self>, line: &mut Line, refused: &mut Vec<Reservation>) {
        while let Some(head) = line.queue.first_entry() {
            let Some(held) = self.take(head.get().bytes) else {
                break;
            };
            // The key says whether the waiter went ahead.
            let ahead = !head.key().0;
            let waiter = head.remove();
            self.left(ahead);
            if let Err(held) = waiter.grant.send(held) {
                refused.push(held);
            }
        }
    }

    /// A waiter left the line.
    fn left(&self, ahead: bool) {
        self.waiting.fetch_sub(1, Ordering::SeqCst);
        if ahead {
            self.waiting_ahead.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Give `bytes` back and grant the room to the waiting reservations.
    fn give_back(self: &Arc<Self>, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.used.fetch_sub(bytes, Ordering::SeqCst);
        // A waiter counts itself before it looks at `used`, and this reads the
        // count after `used` went down: one of the two sees the other.
        if self.waiting.load(Ordering::SeqCst) > 0 {
            let mut refused = Vec::new();
            {
                let mut line = self.lock();
                self.serve(&mut line, &mut refused);
            }
            drop(refused);
        }
    }
}

/// A place in the line of a [`Budget`]. Leaving it, granted or not, is safe at
/// any time.
struct Queued {
    budget: Arc<Budget>,
    id: (bool, u64),
    slot: oneshot::Receiver<Reservation>,
}

impl Future for Queued {
    type Output = Reservation;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Reservation> {
        match Pin::new(&mut self.slot).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(held)) => Poll::Ready(held),
            // The line never drops a waiter it has not granted.
            Poll::Ready(Err(_)) => {
                debug_assert!(false, "a waiter was dropped from the line ungranted");
                Poll::Pending
            }
        }
    }
}

impl Drop for Queued {
    fn drop(&mut self) {
        let mut refused = Vec::new();
        {
            let mut line = self.budget.lock();
            // Still waiting: leave the line, and let the one behind have a go
            // at the room, which may have been kept for this one.
            if line.queue.remove(&self.id).is_some() {
                self.budget.left(!self.id.0);
                self.budget.serve(&mut line, &mut refused);
            }
        }
        // A grant that came in but was not taken goes back when `slot` drops.
        drop(refused);
    }
}

/// Bytes reserved from a [`Budget`]; they go back when this is dropped.
pub struct Reservation {
    budget: Arc<Budget>,
    bytes: u64,
}

impl Reservation {
    /// The bytes held.
    pub(crate) const fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Take over `other`, which is from the same budget: its bytes are held
    /// here from now on.
    pub(crate) fn merge(&mut self, mut other: Self) {
        debug_assert!(Arc::ptr_eq(&self.budget, &other.budget));
        self.bytes += std::mem::take(&mut other.bytes);
    }

    /// Hold `bytes` from now on, for a holder that learns the size of what it
    /// makes only when it is made. More than was reserved is taken without a
    /// wait, even when it does not fit: waiting while something is held could
    /// wait for itself. The others wait until it fits again.
    pub(crate) fn resize(&mut self, bytes: u64) {
        if let Some(more) = bytes.checked_sub(self.bytes) {
            let before = self.budget.used.fetch_add(more, Ordering::SeqCst);
            self.budget.note_peak(before.saturating_add(more));
            self.bytes = bytes;
        } else {
            self.shrink_to(bytes);
        }
    }

    /// Keep only `bytes` of what is held, and give the rest back now.
    pub(crate) fn shrink_to(&mut self, bytes: u64) {
        if bytes < self.bytes {
            self.budget.give_back(self.bytes - bytes);
            self.bytes = bytes;
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.give_back(self.bytes);
    }
}
