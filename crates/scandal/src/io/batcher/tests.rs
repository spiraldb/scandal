use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};

use bytes::Bytes;
use vortex_error::{VortexResult, vortex_err};

use super::ReadBatcher;
use crate::host::{HostIoDriver, MemoryObjectDriver};
use crate::io::{ByteRead, IoLimits, IoScheduler, ObjectSpec, ReadTarget};

#[tokio::test]
async fn producer_drop_submits_adjacent_requests_before_poll() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = scheduler.register(ObjectSpec::nvme("pages", Some(16)));
    driver.insert(object, Bytes::from_static(b"0123456789abcdef"));
    let reads = ReadBatcher::new(scheduler.scope());
    let page = |offset| ReadTarget::new(object, ByteRead::range(offset, 4));
    let first = reads.stage(vec![page(8), page(0)]);
    let second = reads.stage(vec![page(4), page(12)]);
    drop(reads);

    assert_eq!(
        scheduler
            .drive_reads(64, |read| driver.execute_read(read))
            .await,
        1
    );
    let mut output = first.await?.chain(second.await?);
    for expected in [b"89ab", b"0123", b"4567", b"cdef"] {
        let bytes = output
            .next()
            .ok_or_else(|| vortex_err!("missing page"))?
            .try_into_host_sync()?
            .into_bytes();
        assert_eq!(bytes.as_ref(), expected);
    }
    assert_eq!(driver.total_gets(), 1);
    Ok(())
}

#[derive(Default)]
struct WakeFlag(AtomicBool);

impl Wake for WakeFlag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn dropping_an_abandoned_wave_never_wakes_the_driver() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = scheduler.register(ObjectSpec::nvme("abandoned", Some(8)));
    driver.insert(object, Bytes::from_static(b"01234567"));
    let reads = ReadBatcher::new(scheduler.scope());
    let staged =
        [0, 4].map(|offset| reads.stage(vec![ReadTarget::new(object, ByteRead::range(offset, 4))]));
    let flag = Arc::new(WakeFlag::default());
    let _registration = scheduler
        .driver_waiter()
        .register_scoped(Waker::from(Arc::clone(&flag)));
    // A later page failed during scheduling, before any future was polled.
    drop(staged);
    drop(reads);
    assert!(!flag.0.load(Ordering::Acquire));
    assert_eq!(driver.drive_sync(&scheduler, 64)?, 0);
    assert_eq!(driver.total_gets(), 0);
    Ok(())
}

#[tokio::test]
async fn cancelling_leader_wakes_pending_sibling_to_retry() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = scheduler.register(ObjectSpec::nvme("cancel", Some(8)));
    driver.insert(object, Bytes::from_static(b"01234567"));
    let reads = ReadBatcher::new(scheduler.scope());
    let page = |offset| ReadTarget::new(object, ByteRead::range(offset, 4));
    let mut leader = Box::pin(reads.stage(vec![page(0)]));
    let mut sibling = Box::pin(reads.stage(vec![page(4)]));
    let mut followers = [0, 4].map(|offset| Box::pin(reads.stage(vec![page(offset)])));
    let flags = followers.each_ref().map(|_| Arc::new(WakeFlag::default()));
    let flag = Arc::new(WakeFlag::default());
    let waker = Waker::from(Arc::clone(&flag));
    let mut cx = Context::from_waker(&waker);
    assert!(
        leader
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(sibling.as_mut().poll(&mut cx).is_pending());
    assert!(!flag.0.load(Ordering::Acquire));
    drop(leader);
    assert!(flag.0.load(Ordering::Acquire));

    assert!(sibling.as_mut().poll(&mut cx).is_pending());
    for (request, flag) in followers.iter_mut().zip(&flags) {
        let waker = Waker::from(Arc::clone(flag));
        assert!(
            request
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
    }
    assert_eq!(
        scheduler
            .drive_reads(64, |read| driver.execute_read(read))
            .await,
        1
    );
    let bytes = sibling
        .await?
        .next()
        .ok_or_else(|| vortex_err!("missing page"))?
        .try_into_host_sync()?
        .into_bytes();
    assert_eq!(bytes.as_ref(), b"4567");
    assert!(flags.iter().all(|flag| flag.0.load(Ordering::Acquire)));
    for follower in followers {
        assert_eq!(follower.await?.len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn failed_wave_retries_without_sealing_new_requests() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = scheduler.register(ObjectSpec::nvme("retry", Some(16)));
    driver.insert(object, Bytes::from_static(b"0123456789abcdef"));
    let reads = ReadBatcher::new(scheduler.scope());
    let page = |offset| ReadTarget::new(object, ByteRead::range(offset, 4));
    let mut leader = Box::pin(reads.stage(vec![page(0)]));
    let mut sibling = Box::pin(reads.stage(vec![page(4)]));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(leader.as_mut().poll(&mut cx).is_pending());
    let failed = scheduler
        .drive_reads(64, |_| async { Err(Arc::new(vortex_err!("read failed"))) })
        .await;
    assert_eq!(failed, 1);
    assert!(leader.await.is_err());

    let next = reads.stage(vec![page(8)]);
    assert!(sibling.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
        scheduler
            .drive_reads(64, |read| driver.execute_read(read))
            .await,
        1
    );
    assert_eq!(sibling.await?.len(), 1);
    drop(reads);
    assert_eq!(
        scheduler
            .drive_reads(64, |read| driver.execute_read(read))
            .await,
        1
    );
    assert_eq!(next.await?.len(), 1);
    Ok(())
}

struct CheckLocks {
    shared: Arc<super::Shared>,
    wave: Arc<super::Wave>,
    available: AtomicBool,
}

impl Wake for CheckLocks {
    fn wake(self: Arc<Self>) {
        let available =
            self.shared.session.try_lock().is_some() && self.wave.state.try_lock().is_some();
        self.available.store(available, Ordering::Release);
    }
}

#[test]
fn driver_wake_can_reenter_batcher() -> VortexResult<()> {
    for submit_on_drop in [false, true] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let object = scheduler.register(ObjectSpec::nvme("wake", Some(4)));
        let reads = ReadBatcher::new(scheduler.scope());
        let mut request =
            Box::pin(reads.stage(vec![ReadTarget::new(object, ByteRead::range(0, 4))]));
        let wave = reads
            .shared
            .session
            .lock()
            .active
            .clone()
            .ok_or_else(|| vortex_err!("missing wave"))?;
        let check = Arc::new(CheckLocks {
            shared: Arc::clone(&reads.shared),
            wave,
            available: AtomicBool::new(false),
        });
        let _registration = scheduler
            .driver_waiter()
            .register_scoped(Waker::from(Arc::clone(&check)));
        if submit_on_drop {
            drop(reads);
        } else {
            assert!(
                request
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        assert!(check.available.load(Ordering::Acquire));
    }
    Ok(())
}

#[cfg(all(loom, feature = "loom"))]
struct RetryWake {
    wave: Arc<super::Wave>,
    retryable: AtomicBool,
}

#[cfg(all(loom, feature = "loom"))]
impl Wake for RetryWake {
    fn wake(self: Arc<Self>) {
        // A synchronous executor must be able to claim the abandoned wave
        // immediately, even before the cancelling thread returns.
        let retryable = self
            .wave
            .state
            .try_lock()
            .is_some_and(|state| matches!(state.phase, super::Phase::Staged));
        self.retryable.store(retryable, Ordering::Release);
    }
}

#[cfg(all(loom, feature = "loom"))]
#[test]
fn loom_follower_registration_races_leader_cancellation() {
    loom::model(|| {
        let wave = Arc::new(super::Wave::default());
        // Start at the point where the follower has sampled the epoch under
        // the wave lock. Registration races the real leader's drop.
        let waiter = {
            let mut state = wave.state.lock();
            state.phase = super::Phase::Running;
            wave.queue.waiter()
        };
        let wake = Arc::new(RetryWake {
            wave: Arc::clone(&wave),
            retryable: AtomicBool::new(false),
        });
        let cancel = loom::thread::spawn(move || drop(super::Leader(&wave)));
        let registration = waiter.register_scoped(Waker::from(Arc::clone(&wake)));
        assert!(cancel.join().is_ok());
        assert!(registration.is_none() || wake.retryable.load(Ordering::Acquire));
        assert!(matches!(wake.wave.state.lock().phase, super::Phase::Staged));
    });
}
