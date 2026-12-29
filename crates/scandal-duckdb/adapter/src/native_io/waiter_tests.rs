use std::sync::Arc as StdArc;
use std::sync::atomic::{AtomicUsize, Ordering as StdOrdering};
use std::task::{Wake, Waker};

use super::WaitQueue;

struct CounterWaker(StdArc<AtomicUsize>);

impl CounterWaker {
    fn build(counter: &StdArc<AtomicUsize>) -> Waker {
        StdArc::new(Self(StdArc::clone(counter))).into()
    }
}

impl Wake for CounterWaker {
    fn wake(self: StdArc<Self>) {
        self.0.fetch_add(1, StdOrdering::SeqCst);
    }
}

#[test]
#[cfg(not(all(scandal_loom, feature = "loom")))]
fn register_detects_pre_advanced_epoch_and_wakes_parked() {
    let queue = WaitQueue::new();
    let stale = queue.waiter();
    let _ = queue.notify_all();

    let wakes = StdArc::new(AtomicUsize::new(0));
    assert!(stale.register_scoped(CounterWaker::build(&wakes)).is_none());
    assert_eq!(wakes.load(StdOrdering::SeqCst), 0);

    let live = queue.waiter();
    let _subscription = live.register_scoped(CounterWaker::build(&wakes)).unwrap();
    let _ = queue.notify_all();
    assert_eq!(wakes.load(StdOrdering::SeqCst), 1);
}

#[test]
#[cfg(not(all(scandal_loom, feature = "loom")))]
fn wait_registration_drop_evicts_stale_wakers_immediately_and_prevents_aba() {
    let queue = WaitQueue::new();
    let waiter = queue.waiter();

    let wakes_a = StdArc::new(AtomicUsize::new(0));
    let wakes_b = StdArc::new(AtomicUsize::new(0));
    let wakes_c = StdArc::new(AtomicUsize::new(0));

    let reg_a = waiter
        .register_scoped(CounterWaker::build(&wakes_a))
        .unwrap();
    let reg_b = waiter
        .register_scoped(CounterWaker::build(&wakes_b))
        .unwrap();
    let reg_c = waiter
        .register_scoped(CounterWaker::build(&wakes_c))
        .unwrap();
    assert_eq!(queue.waiter_count(), 3);

    // Cancel A and B early before notify_all -> immediately decrements waiter_count to 1!
    drop(reg_a);
    drop(reg_b);
    assert_eq!(queue.waiter_count(), 1);

    // Re-register D reusing a freed slab slot (bumping slot generation), then notify_all.
    let wakes_d = StdArc::new(AtomicUsize::new(0));
    let reg_d = waiter
        .register_scoped(CounterWaker::build(&wakes_d))
        .unwrap();
    assert_eq!(queue.waiter_count(), 2);

    let _ = queue.notify_all();
    assert_eq!(queue.waiter_count(), 0);
    assert_eq!(wakes_a.load(StdOrdering::SeqCst), 0);
    assert_eq!(wakes_b.load(StdOrdering::SeqCst), 0);
    assert_eq!(wakes_c.load(StdOrdering::SeqCst), 1);
    assert_eq!(wakes_d.load(StdOrdering::SeqCst), 1);

    // Dropping reg_c/reg_d after notify_all + slot reuse by a new epoch waiter must NOT evict the new waiter!
    let next_waiter = queue.waiter();
    let wakes_e = StdArc::new(AtomicUsize::new(0));
    let _reg_e = next_waiter
        .register_scoped(CounterWaker::build(&wakes_e))
        .unwrap();
    assert_eq!(queue.waiter_count(), 1);
    drop(reg_c);
    drop(reg_d);
    assert_eq!(queue.waiter_count(), 1);
    let _ = queue.notify_all();
    assert_eq!(wakes_e.load(StdOrdering::SeqCst), 1);
}

#[test]
#[cfg(all(scandal_loom, feature = "loom"))]
fn loom_waiter_never_misses_concurrent_notify() {
    loom::model(|| {
        let queue = WaitQueue::new();
        let waiter = queue.waiter();
        let q_notifier = queue.clone();

        let wakes = std::sync::Arc::new(AtomicUsize::new(0));
        let waker = CounterWaker::build(&wakes);

        let notifier = loom::thread::spawn(move || {
            q_notifier.notify_all();
        });

        let registration = waiter.register_scoped(waker);
        let already_advanced = registration.is_none();
        assert!(notifier.join().is_ok());

        let woke_count = wakes.load(StdOrdering::SeqCst);
        assert!(
            already_advanced || woke_count == 1,
            "lost wakeup: already_advanced={already_advanced}, woke_count={woke_count}"
        );
    });
}
