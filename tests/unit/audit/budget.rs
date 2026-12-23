//! The audit byte budget: what fits, and that a reservation that does not fit
//! waits for room and is woken when some comes back.

use crate::audit::{Budget, Reservation};
use futures::FutureExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::task::JoinHandle;

/// Waits for `bytes` in a task of its own and hands the reservation back.
fn spawn_reserve(budget: &Arc<Budget>, bytes: u64) -> JoinHandle<Reservation> {
    let budget = Arc::clone(budget);
    tokio::spawn(async move { budget.reserve(bytes).await })
}

/// The reservation of `waiter`, which must be granted within 5 seconds.
async fn done(waiter: JoinHandle<Reservation>) -> Reservation {
    let granted = tokio::time::timeout(Duration::from_secs(5), waiter);
    granted.await.expect("not woken").expect("task")
}

#[test]
fn a_reservation_that_fits_is_granted_and_given_back_on_drop() {
    let budget = Budget::new(100);
    let a = budget.try_reserve(60).expect("fits");
    assert_eq!(budget.used(), 60);
    assert!(budget.try_reserve(41).is_none());
    let b = budget.try_reserve(40).expect("fits");
    assert_eq!(budget.used(), 100);
    drop(a);
    assert_eq!(budget.used(), 40);
    drop(b);
    assert_eq!(budget.used(), 0);
}

#[test]
fn a_piece_larger_than_the_whole_budget_is_granted_only_when_nothing_is_held() {
    let budget = Budget::new(10);
    let big = budget.try_reserve(500).expect("empty budget");
    assert_eq!(budget.used(), 500);
    assert!(budget.try_reserve(1).is_none());
    drop(big);
    let small = budget.try_reserve(1).expect("fits");
    assert!(budget.try_reserve(500).is_none());
    drop(small);
}

#[test]
fn nothing_is_never_refused() {
    let budget = Budget::new(10);
    let _big = budget.try_reserve(500).expect("empty budget");
    let mut waiter = Box::pin(budget.reserve(1));
    assert!((&mut waiter).now_or_never().is_none());
    assert!(budget.try_reserve(0).is_some());
}

#[test]
fn shrinking_gives_back_the_difference() {
    let budget = Budget::new(100);
    let mut held = budget.try_reserve(80).expect("fits");
    held.shrink_to(30);
    assert_eq!(budget.used(), 30);
    assert_eq!(held.bytes(), 30);
    // Never grows.
    held.shrink_to(90);
    assert_eq!(budget.used(), 30);
    drop(held);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn a_waiting_reservation_goes_on_when_room_is_given_back() {
    let budget = Budget::new(100);
    let held = budget.try_reserve(80).expect("fits");
    let waiter = spawn_reserve(&budget, 50);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished());
    drop(held);
    let got = done(waiter).await.bytes();
    assert_eq!(got, 50);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn shrinking_wakes_a_waiting_reservation_too() {
    let budget = Budget::new(100);
    let mut held = budget.try_reserve(100).expect("fits");
    let waiter = spawn_reserve(&budget, 40);
    tokio::time::sleep(Duration::from_millis(50)).await;
    held.shrink_to(50);
    let got = done(waiter).await.bytes();
    assert_eq!(got, 40);
}

#[tokio::test]
async fn a_reservation_that_never_fits_whole_waits_for_an_empty_budget() {
    let budget = Budget::new(10);
    let held = budget.try_reserve(5).expect("fits");
    let waiter = spawn_reserve(&budget, 500);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished());
    drop(held);
    let got = done(waiter).await.bytes();
    assert_eq!(got, 500);
}

#[tokio::test]
async fn a_cancelled_wait_leaves_the_budget_usable() {
    let budget = Budget::new(100);
    let held = budget.try_reserve(100).expect("fits");
    let cancelled = tokio::time::timeout(Duration::from_millis(30), budget.reserve(10)).await;
    assert!(cancelled.is_err());
    drop(held);
    assert_eq!(budget.used(), 0);
    let again = tokio::time::timeout(Duration::from_secs(5), budget.reserve(10))
        .await
        .expect("stuck");
    assert_eq!(again.bytes(), 10);
}

/// Many holders and waiters over a budget that fits one at a time: a release
/// that missed a waiter would leave it asleep, and the timeout would fire.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_wake_up_is_lost_under_contention() {
    let budget = Budget::new(100);
    let mut tasks = Vec::new();
    for i in 0..64u64 {
        let budget = budget.clone();
        tasks.push(tokio::spawn(async move {
            for _ in 0..50 {
                let held = budget.reserve(60 + i % 3).await;
                tokio::task::yield_now().await;
                drop(held);
            }
        }));
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        for task in tasks {
            task.await.expect("task");
        }
    })
    .await
    .expect("a waiter was never woken");
    assert_eq!(budget.used(), 0);
}

/// Room that is given back goes to the one who waited longest: a small
/// reservation that fits does not pass a large one that does not, yet.
#[tokio::test]
async fn a_waiting_reservation_is_not_passed_by_a_later_one_that_fits() {
    let budget = Budget::new(100);
    let held = budget.try_reserve(50).expect("fits");
    let large = spawn_reserve(&budget, 95);
    tokio::time::sleep(Duration::from_millis(30)).await;
    // 10 would fit beside the 50 held, but the large one was first.
    assert!(budget.try_reserve(10).is_none());
    let small = spawn_reserve(&budget, 10);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!large.is_finished());
    assert!(!small.is_finished(), "passed the reservation ahead of it");
    drop(held);
    let large = done(large).await;
    assert_eq!(large.bytes(), 95);
    assert!(!small.is_finished());
    drop(large);
    let small = done(small).await;
    assert_eq!(small.bytes(), 10);
}

/// A reservation larger than the whole budget needs it empty. Small ones that
/// overlap in time, so that it is never empty, must not keep it waiting.
#[tokio::test]
async fn a_reservation_larger_than_the_budget_is_not_starved_by_overlapping_small_ones() {
    let budget = Budget::new(1024);
    let stop = Arc::new(AtomicBool::new(false));
    let mut traffic = Vec::new();
    for offset in 0..4u64 {
        let (budget, stop) = (budget.clone(), stop.clone());
        traffic.push(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(offset)).await;
            while !stop.load(Ordering::SeqCst) {
                let held = budget.reserve(10).await;
                tokio::time::sleep(Duration::from_millis(4)).await;
                drop(held);
            }
        }));
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    let big = tokio::time::timeout(Duration::from_secs(5), budget.reserve(4096))
        .await
        .expect("starved by the small reservations");
    assert_eq!(big.bytes(), 4096);
    drop(big);
    stop.store(true, Ordering::SeqCst);
    for task in traffic {
        task.await.expect("task");
    }
    assert_eq!(budget.used(), 0);
}

/// A waiting reservation whose future is kept but never polled again (the
/// caller gave up a `select!` branch or a `timeout` and kept the body that
/// owns it) holds up nobody: room is granted to it by whoever gives it back,
/// and only what is granted to it stays held.
#[tokio::test]
async fn a_waiter_that_is_not_polled_again_does_not_freeze_the_budget() {
    let budget = Budget::new(100);
    let held = budget.try_reserve(100).expect("fits");
    let mut parked = Box::pin(budget.reserve(50));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut parked)
            .await
            .is_err()
    );
    drop(held);
    // The parked one has its 50; the other 50 are free for everyone else.
    assert_eq!(budget.used(), 50);
    let small = budget
        .try_reserve(1)
        .expect("frozen behind a waiter nobody polls");
    let more = tokio::time::timeout(Duration::from_secs(2), budget.reserve(49))
        .await
        .expect("frozen behind a waiter nobody polls");
    assert_eq!(more.bytes(), 49);
    drop((small, more));
    // Dropped without being polled again: what was granted goes back.
    drop(parked);
    assert_eq!(budget.used(), 0);
}

/// The same with several waiting, one of them not the head.
#[tokio::test]
async fn waiters_that_are_not_polled_again_are_served_in_turn_all_the_same() {
    let budget = Budget::new(100);
    let held = budget.try_reserve(100).expect("fits");
    let mut first = Box::pin(budget.reserve(50));
    let mut second = Box::pin(budget.reserve(50));
    let mut third = Box::pin(budget.reserve(10));
    for waiter in [&mut first, &mut second, &mut third] {
        assert!(
            tokio::time::timeout(Duration::from_millis(20), waiter)
                .await
                .is_err()
        );
    }
    drop(held);
    // First and second were granted by the release; the third is next, and
    // waits for room, not for them to be polled.
    assert_eq!(budget.used(), 100);
    drop(first);
    let third = tokio::time::timeout(Duration::from_secs(2), third)
        .await
        .expect("the third waited for polls of the ones ahead");
    assert_eq!(third.bytes(), 10);
    drop((second, third));
    assert_eq!(budget.used(), 0);
}

/// A waiter that leaves the line before its turn does not keep the ones
/// behind it waiting for room it would have taken.
#[tokio::test]
async fn a_waiter_that_leaves_the_line_lets_the_one_behind_it_have_the_room() {
    let budget = Budget::new(100);
    let held = budget.try_reserve(60).expect("fits");
    let mut large = Box::pin(budget.reserve(80));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut large)
            .await
            .is_err()
    );
    let small = spawn_reserve(&budget, 30);
    tokio::time::sleep(Duration::from_millis(30)).await;
    // 30 fits beside the 60 held, but the large one is ahead of it.
    assert!(!small.is_finished());
    drop(large);
    let got = tokio::time::timeout(Duration::from_secs(2), small)
        .await
        .expect("kept waiting for a waiter that is gone")
        .expect("task")
        .bytes();
    assert_eq!(got, 30);
    drop(held);
    assert_eq!(budget.used(), 0);
}

/// With nobody waiting, a reservation that fits takes the path without a lock.
fn assert_nobody_waits(budget: &Arc<Budget>) {
    assert!(budget.try_reserve_at(1, true).is_some());
    assert!(budget.try_reserve_at(1, false).is_some());
}

#[tokio::test]
async fn a_waiter_that_leaves_the_line_is_no_longer_counted() {
    for ahead in [false, true] {
        let budget = Budget::new(100);
        let held = budget.try_reserve(100).expect("fits");
        assert!(budget.reserve_at(50, ahead).now_or_never().is_none());
        drop(held);
        assert_nobody_waits(&budget);
    }
}

/// A reservation that goes ahead is served before the ordinary line, so a
/// holder that needs room to finish is not kept behind one that needs it to
/// finish first.
#[tokio::test]
async fn a_reservation_ahead_is_not_kept_behind_the_ordinary_line() {
    let budget = Budget::new(100);
    let prefix = budget.try_reserve(60).expect("fits");
    // Needs 50 and only 40 are free: first in the ordinary line.
    let waiter = spawn_reserve(&budget, 50);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished());
    // The ordinary try refuses; the one ahead takes what is free.
    assert!(budget.try_reserve(40).is_none());
    let more = tokio::time::timeout(Duration::from_secs(5), budget.reserve_at(40, true))
        .await
        .expect("kept behind the ordinary line");
    assert_eq!(more.bytes(), 40);
    assert!(!waiter.is_finished());
    drop((prefix, more));
    let got = done(waiter).await.bytes();
    assert_eq!(got, 50);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn reservations_ahead_wait_in_turn_and_before_the_ordinary_line() {
    let budget = Budget::new(100);
    let held = budget.try_reserve(100).expect("fits");
    let order = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut tasks = Vec::new();
    for (name, ahead) in [("plain", false), ("ahead1", true), ("ahead2", true)] {
        tasks.push(tokio::spawn({
            let budget = budget.clone();
            let order = order.clone();
            async move {
                let held = if ahead {
                    budget.reserve_at(60, true).await
                } else {
                    budget.reserve(60).await
                };
                order.lock().expect("lock").push(name);
                drop(held);
            }
        }));
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    drop(held);
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("stuck")
            .expect("task");
    }
    assert_eq!(*order.lock().expect("lock"), ["ahead1", "ahead2", "plain"]);
    assert_eq!(budget.used(), 0);
    assert_nobody_waits(&budget);
}

/// A reservation grown past the budget waits for nobody, and the others wait
/// until it fits again.
#[tokio::test]
async fn a_reservation_can_be_resized_past_the_budget_without_a_wait() {
    let budget = Budget::new(100);
    let mut held = budget.reserve(60).await;
    held.resize(150);
    assert_eq!((held.bytes(), budget.used()), (150, 150));
    let mut next = Box::pin(budget.reserve(50));
    assert!(next.as_mut().now_or_never().is_none());
    held.resize(40);
    assert_eq!(next.now_or_never().map(|r| r.bytes()), Some(50));
    drop(held);
    assert_eq!(budget.used(), 0);
}
