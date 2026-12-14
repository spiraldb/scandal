//! A drain observer must see quiescence. A cooperating worker only needs
//! to wake when it may be able to issue a read.

use std::sync::Arc;
use std::task::{Wake, Waker};

use parking_lot::Mutex;

use super::IoScheduler;
use crate::host::IssuedReads;
use crate::sync::{CallbackPanicGuard, WaitQueue, WaitRegistration, Waiter};

#[derive(Default)]
pub(super) struct Drivers {
    signals: Arc<Signals>,
    // The budget queue owns only Signals, never its own registration.
    refund: Mutex<Option<WaitRegistration>>,
}

#[derive(Default)]
struct Signals {
    observers: WaitQueue,
    dispatch: WaitQueue,
}

impl Signals {
    fn ready(&self) {
        let _callbacks = CallbackPanicGuard::enter();
        self.dispatch.notify_one();
        self.observers.notify_all();
    }
}

impl Wake for Signals {
    fn wake(self: Arc<Self>) {
        self.ready();
    }
}

impl Drivers {
    pub(super) fn observer(&self) -> Waiter {
        self.signals.observers.waiter()
    }

    pub(super) fn idle(&self) {
        self.signals.observers.notify_all();
    }

    pub(super) fn ready(&self) {
        self.signals.ready();
    }

    // All offers price against the same scheduler budget. Replace even
    // a spent registration, serializing installation so a stale offer
    // cannot overwrite a newer epoch. On failure the caller signals now.
    pub(super) fn arm_refund(&self, before_pricing: &Waiter) -> bool {
        let mut refund = self.refund.lock();
        let Some(registration) =
            before_pricing.register_scoped(Waker::from(Arc::clone(&self.signals)))
        else {
            return false;
        };
        *refund = Some(registration);
        true
    }
}

impl IoScheduler {
    /// Join the cooperating read drivers. Register before the final global
    /// read check. Retry if registration races a notification. Keep the
    /// registration while parked and call [`DispatchRegistration::resume`]
    /// on return, even if a different event woke the worker. The host must
    /// run or drop selected tasks and service the returned reads. Drivers
    /// that may block that executor should use [`Self::driver_waiter`].
    pub fn register_dispatch(self: &Arc<Self>, waker: Waker) -> Option<DispatchRegistration> {
        let registration = self
            .drivers
            .signals
            .dispatch
            .waiter()
            .register_scoped(waker)?;
        Some(DispatchRegistration {
            scheduler: Arc::clone(self),
            registration,
        })
    }
}

/// A selected driver owes one global read check. If it exits instead,
/// transfer the opportunity to a peer, even for a detached callback that
/// has yet to run. The wait queue's slot generation decides who won.
#[must_use]
pub struct DispatchRegistration {
    scheduler: Arc<IoScheduler>,
    registration: WaitRegistration,
}

impl DispatchRegistration {
    /// Issue up to `max` reads if selected. An unselected registration
    /// withdraws without touching the ready queue.
    pub fn resume(mut self, max: usize) -> IssuedReads<Arc<IoScheduler>> {
        if max == 0 || !self.registration.take_notification() {
            return Vec::new().into_iter();
        }
        // Defer callback panics until a capped drain has passed the next
        // opportunity on and the batch owns every admission.
        let _callbacks = CallbackPanicGuard::enter();
        let reads = self.scheduler.issue_owned_reads(None, max);
        if reads.len() == max && self.scheduler.has_formable_io() {
            self.scheduler.drivers.signals.dispatch.notify_one();
        }
        reads
    }
}

impl Drop for DispatchRegistration {
    fn drop(&mut self) {
        if self.registration.take_notification() {
            self.scheduler.drivers.signals.dispatch.notify_one();
        }
    }
}

#[cfg(all(test, not(all(loom, feature = "loom"))))]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, mpsc};
    use std::task::Wake;
    use std::thread;
    use std::time::Duration;

    use super::IoScheduler;
    use crate::budget::SegmentBudget;
    use crate::io::{
        ByteRead, FetchPriority, IoIntent, IoLimits, IoScope, IoSession, ObjectSpec, ReadTarget,
    };

    #[derive(Default)]
    struct Counter(AtomicUsize);

    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl Counter {
        fn count(&self) -> usize {
            self.0.load(Ordering::Relaxed)
        }
    }

    struct Paused(mpsc::SyncSender<()>);

    impl Wake for Paused {
        fn wake(self: Arc<Self>) {
            self.0.send(()).unwrap();
            self.0.send(()).unwrap();
        }
    }

    fn demand(io: &Arc<IoScheduler>, count: usize) -> (IoScope, IoSession) {
        let scope = io.scope();
        let mut session = scope.session();
        for i in 0..count {
            let object = io.register(ObjectSpec::nvme(format!("dispatch-{i}"), Some(64)));
            let _ = session.submit(
                ReadTarget::new(object, ByteRead::range(0, 64)),
                IoIntent::Fetch(FetchPriority::Normal),
            );
        }
        scope.flush(&mut session);
        (scope, session)
    }

    #[test]
    fn withdrawal_during_detached_wake_passes_the_only_opportunity() {
        let io = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let peer = Arc::new(Counter::default());
        let (send, receive) = mpsc::sync_channel(0);
        let selected = Arc::new(Paused(send));
        let other = io.register_dispatch(peer.clone().into()).unwrap();
        let registration = io.register_dispatch(selected.into()).unwrap();
        // The most recently allocated slot is selected. Its callback
        // cannot complete until after a new registration reuses the slot.
        thread::scope(|threads| {
            let gate = receive;
            let publish = threads.spawn(|| demand(&io, 1));
            gate.recv_timeout(Duration::from_secs(10)).unwrap();
            let replacement = Arc::new(Counter::default());
            let next = io.register_dispatch(replacement.clone().into()).unwrap();
            drop(registration);
            let transferred = peer.count() + replacement.count();
            gate.recv_timeout(Duration::from_secs(10)).unwrap();
            let _scope = publish.join().unwrap();
            assert_eq!(transferred, 1);
            let first = other.resume(1);
            let second = next.resume(1);
            assert_eq!(first.len() + second.len(), 1);
        });
        assert_eq!(io.in_flight_reads(), 0);
    }

    #[test]
    fn failed_callback_cannot_strand_the_other_dispatcher_or_observer() {
        struct Fail;
        impl Wake for Fail {
            fn wake(self: Arc<Self>) {
                panic!("reschedule failed")
            }
        }
        let io = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let _scope = demand(&io, 1);
        let wake = Arc::new(Counter::default());
        let observer = io
            .driver_waiter()
            .register_scoped(wake.clone().into())
            .unwrap();
        let peer = io.register_dispatch(wake.clone().into()).unwrap();
        let failed = io.register_dispatch(Arc::new(Fail).into()).unwrap();
        assert!(catch_unwind(AssertUnwindSafe(|| io.notify_driver())).is_err());
        assert_eq!(wake.count(), 2);
        assert_eq!(peer.resume(1).len(), 1);
        drop((failed, observer));
    }

    #[test]
    fn capped_dispatch_chains_and_an_unrelated_resume_cannot_steal_its_turn() {
        let io = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let wake = Arc::new(Counter::default());
        let mut drivers: Vec<_> = (0..4)
            .map(|_| io.register_dispatch(wake.clone().into()).unwrap())
            .collect();
        let _scope = demand(&io, 3);
        assert_eq!(wake.count(), 1);
        assert_eq!(drivers.remove(0).resume(1).len(), 0);
        let mut issued = Vec::new();
        for i in 1..=3 {
            assert_eq!(wake.count(), i);
            issued.extend(drivers.pop().unwrap().resume(1));
            assert_eq!(issued.len(), i);
        }
        assert!(!io.has_formable_io());
        drop(issued);
        assert_eq!(io.in_flight_reads(), 0);
    }

    #[test]
    fn refund_after_competing_drains_rearms_only_the_blocked_scheduler() {
        let budget = SegmentBudget::new(64).with_host_io_reservation(true);
        let io = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
        let peer = Arc::new(Counter::default());
        let idle = io.register_dispatch(peer.clone().into()).unwrap();
        drop(budget.try_force_acquire(64).unwrap());
        assert_eq!(peer.count(), 0);
        drop(idle);
        let _scope = demand(&io, 1);
        let held = budget.try_force_acquire(64).unwrap();
        let stale = budget.waiter();
        let driver = io.driver_waiter();
        let parked = io.register_dispatch(peer.clone().into()).unwrap();
        for _ in 0..3 {
            assert_eq!(io.issue_reads(None, 1).len(), 0);
        }
        assert_eq!(peer.count(), 0);
        drop(held);
        assert!(driver.has_advanced());
        assert_eq!(peer.count(), 1);
        let held = budget.try_force_acquire(64).unwrap();
        assert_eq!(parked.resume(1).len(), 0);
        let parked = io.register_dispatch(peer.clone().into()).unwrap();
        // An older, provisional drain must not overwrite the new wait.
        assert!(!io.drivers.arm_refund(&stale));
        drop(held);
        assert_eq!(peer.count(), 2);
        assert_eq!(parked.resume(1).len(), 1);
    }
}
