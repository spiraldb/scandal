// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

use parking_lot::Mutex;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::budget::{CacheTier, S3FifoCache};
use crate::io::{DeviceId, MemoryPlacement};

use super::{HostMemoryAccountant, ResidentBytesPermit, SegmentBudget};

const HOST: MemoryPlacement = MemoryPlacement::Host;
const DEVICE: MemoryPlacement = MemoryPlacement::Device(DeviceId(7));

#[test]
fn competing_claims_share_capacity_and_only_one_transfer_can_overshoot() {
    for placement in [HOST, DEVICE] {
        let budget = SegmentBudget::new(100).with_device_limit(DeviceId(7), 100);
        let gate = Barrier::new(2);
        for _ in 0..32 {
            thread::scope(|s| {
                let active = s.spawn(|| {
                    gate.wait();
                    budget.try_reserve_for(60, placement)
                });
                gate.wait();
                let cached = budget.try_reserve_resident_bytes_for(50, placement);
                let granted = active.join().expect("demand");
                assert_ne!(granted, cached.is_some());
                if granted {
                    budget.release_for(60, placement);
                }
            });
            let _cached = budget
                .try_reserve_resident_bytes_for(25, placement)
                .expect("cache");
            assert!(!budget.try_reserve_speculative(51, placement));
            assert!(budget.try_reserve_speculative(50, placement));
            assert!(matches!(
                budget.try_reserve_for_dispatch(110, placement, true),
                Ok(false)
            ));
            budget.release_for(50, placement);
            let progress = || {
                gate.wait();
                budget
                    .try_reserve_for_dispatch(110, placement, true)
                    .expect("progress")
            };
            thread::scope(|s| {
                let other = s.spawn(progress);
                let granted = progress();
                assert_ne!(granted, other.join().expect("competing progress"));
            });
            budget.release_for(110, placement);
        }
        assert_eq!(budget.total_bytes(), 0);
        assert_eq!(budget.device_active_bytes(DeviceId(7)), 0);
        assert_eq!(budget.device_resident_bytes(DeviceId(7)), 0);
    }
}

#[derive(Debug, Default)]
struct Reentrant {
    grow_victim: Mutex<Option<ResidentBytesPermit>>,
    shrink_victim: Mutex<Option<ResidentBytesPermit>>,
    used: AtomicUsize,
}

impl HostMemoryAccountant for Reentrant {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        let victim = self.grow_victim.lock().take();
        drop(victim);
        self.used.fetch_add(bytes, Ordering::AcqRel);
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        let victim = self.shrink_victim.lock().take();
        drop(victim);
        assert!(self.used.fetch_sub(bytes, Ordering::AcqRel) >= bytes);
    }
}

#[test]
fn reclaim_returns_rounded_credit_but_keeps_live_reads_and_output_aliases() {
    let host = Arc::new(Reentrant::default());
    let budget = SegmentBudget::new(64 << 20).with_accountant(Arc::clone(&host) as _);
    let read = budget.try_force_acquire(32).expect("read");
    let cache = S3FifoCache::for_pool(4096, 0, 64, &budget);
    let entry = cache
        .reserve_item(64)
        .expect("charge")
        .attach_host(ByteBuffer::full(7, 64))
        .expect("attach");
    let output = entry.clone();
    assert!(cache.insert(1, entry, 64, CacheTier::Data));
    assert_eq!(host.used.load(Ordering::Acquire), 4 << 20);

    let waiter = budget.waiter();
    budget.reclaim_to(96);
    assert!(waiter.has_advanced());
    assert!(cache.contains(&1));
    assert_eq!(host.used.load(Ordering::Acquire), 96);

    budget.reclaim_to(0);
    assert!(!cache.contains(&1));
    assert_eq!(output[0], 7);
    assert_eq!(budget.total_bytes(), 96);
    assert_eq!(host.used.load(Ordering::Acquire), 96);
    drop(output);
    budget.reclaim_to(0);
    assert_eq!(host.used.load(Ordering::Acquire), 32);
    drop(read);
    assert_eq!(host.used.load(Ordering::Acquire), 0);
}

#[test]
fn escaped_aliases_keep_only_their_own_bytes_after_retirement() {
    let host = Arc::new(Reentrant::default());
    let budget = SegmentBudget::new(64 << 20).with_accountant(Arc::clone(&host) as _);
    let own = |n| {
        budget
            .try_reserve_resident_bytes(n)
            .expect("charge")
            .attach_host(ByteBuffer::full(0, n))
            .expect("attach")
    };
    let a = own(13);
    let b = own(17);
    drop(budget);
    assert_eq!(host.used.load(Ordering::Acquire), 30);
    drop(a);
    assert_eq!(host.used.load(Ordering::Acquire), 17);
    drop(b);
    assert_eq!(host.used.load(Ordering::Acquire), 0);
}

#[test]
fn grow_and_shrink_can_synchronously_release_cached_grants() {
    let host = Arc::new(Reentrant::default());
    let budget = SegmentBudget::new(100).with_accountant(Arc::clone(&host) as _);
    let first = budget.try_reserve_resident_bytes(10).expect("first");
    let second = budget.try_reserve_resident_bytes(20).expect("second");
    *host.grow_victim.lock() = Some(first);
    *host.shrink_victim.lock() = Some(second);
    assert!(budget.try_reserve_speculative(45, HOST));
    assert_eq!(budget.resident_bytes(), 0);
    assert_eq!(budget.total_bytes(), 45);
    assert_eq!(host.used.load(Ordering::Acquire), 45);
    budget.release_for(45, HOST);
    assert_eq!(host.used.load(Ordering::Acquire), 0);
}

#[derive(Debug)]
struct PausedGrant {
    gate: Barrier,
    rejected: Barrier,
    used: AtomicUsize,
}

impl PausedGrant {
    fn new() -> Self {
        Self {
            gate: Barrier::new(2),
            rejected: Barrier::new(2),
            used: AtomicUsize::new(0),
        }
    }
}

impl HostMemoryAccountant for PausedGrant {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                (used + bytes <= 100).then_some(used + bytes)
            })
            .map_err(|_| {
                if bytes == 90 {
                    self.rejected.wait();
                    self.rejected.wait();
                }
                vortex_err!("host full")
            })?;
        if bytes == 60 {
            self.gate.wait();
            self.gate.wait();
        }
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        assert!(self.used.fetch_sub(bytes, Ordering::AcqRel) >= bytes);
    }
}

#[test]
fn concurrent_growth_is_transient_and_lost_prefetch_race_returns_the_grant() {
    let host = Arc::new(PausedGrant::new());
    let budget = SegmentBudget::new(100).with_accountant(Arc::clone(&host) as _);
    thread::scope(|s| {
        let speculative = s.spawn(|| budget.try_reserve_speculative(60, HOST));
        host.gate.wait();
        let waiter = budget.waiter();
        let blocked = budget.try_reserve_for_dispatch(50, HOST, false);
        let premature_wake = waiter.has_advanced();
        let demand = budget.try_reserve_for(40, HOST);
        host.gate.wait();
        assert!(matches!(blocked, Ok(false)));
        assert!(!premature_wake);
        assert!(demand);
        assert!(!speculative.join().expect("prefetch"));
        assert!(waiter.has_advanced());
    });
    assert_eq!(host.used.load(Ordering::Acquire), 40);
    assert_eq!(budget.total_bytes(), 40);
    budget.release_for(40, HOST);
    assert_eq!(host.used.load(Ordering::Acquire), 0);
    assert!(budget.try_reserve_for_dispatch(101, HOST, true).is_err());
    assert_eq!(budget.total_bytes(), 0);
}

#[test]
fn changing_device_limit_preserves_live_transfer_and_cached_claims() {
    let budget = SegmentBudget::new(100).with_device_limit(DeviceId(7), 100);
    let cached = budget
        .try_reserve_resident_bytes_for(30, DEVICE)
        .expect("cache");
    assert!(budget.try_reserve_for(60, DEVICE));
    budget.set_device_limit(DeviceId(7), 50);
    assert!(!budget.try_reserve_for(1, DEVICE));
    budget.release_for(60, DEVICE);
    assert!(budget.try_reserve_for(20, DEVICE));
    assert!(!budget.try_reserve_for(1, DEVICE));
    drop(cached);
    budget.release_for(20, DEVICE);
    assert!(budget.try_reserve_for(50, DEVICE));
    budget.release_for(50, DEVICE);
}

#[test]
fn first_limit_keeps_raw_active_and_cached_claims_across_host_bindings() {
    let original = SegmentBudget::new(100);
    let active = original.try_force_acquire_for(30, DEVICE).expect("active");
    let cached = original
        .try_reserve_resident_bytes_for(20, DEVICE)
        .expect("cache");
    assert!(original.try_reserve_for(10, DEVICE));
    assert_eq!(original.device_capacity_bytes(DeviceId(7)), None);
    let bound = original
        .clone()
        .with_accountant(Arc::new(Reentrant::default()));
    let sibling = original.clone().with_host_io_reservation(false);
    bound.set_device_limit(DeviceId(7), 60);
    assert!(!sibling.try_reserve_for(1, DEVICE));
    let waiter = sibling.waiter();
    drop(active);
    assert!(waiter.has_advanced());
    assert!(sibling.try_reserve_for(30, DEVICE));
    let waiter = bound.waiter();
    drop(cached);
    assert!(waiter.has_advanced());
    original.release_for(10, DEVICE);
    sibling.release_for(30, DEVICE);
    assert!(bound.try_reserve_for(60, DEVICE));
    bound.release_for(60, DEVICE);
}

#[test]
fn grant_committed_and_released_inside_rejected_growth_is_transient() {
    let host = Arc::new(PausedGrant::new());
    let budget = SegmentBudget::new(100).with_accountant(Arc::clone(&host) as _);
    thread::scope(|s| {
        let transfer = s.spawn(|| budget.try_reserve_for(60, HOST));
        host.gate.wait();
        let waiter = budget.waiter();
        let rejected = s.spawn(|| budget.try_reserve_for_dispatch(90, HOST, false));
        host.rejected.wait();
        host.gate.wait();
        let granted = transfer.join().expect("transfer");
        if granted {
            budget.release_for(60, HOST);
        }
        host.rejected.wait();
        assert!(granted);
        assert!(waiter.has_advanced());
        assert!(matches!(rejected.join().expect("demand"), Ok(false)));
    });
}

#[test]
fn callback_rollback_wakes_before_the_last_growth_finishes() {
    let host = Arc::new(PausedGrant::new());
    let budget = SegmentBudget::new(100).with_accountant(Arc::clone(&host) as _);
    thread::scope(|s| {
        let speculative = s.spawn(|| budget.try_reserve_speculative(60, HOST));
        host.gate.wait();
        let waiter = budget.waiter();
        let rejected = s.spawn(|| budget.try_reserve_for_dispatch(90, HOST, false));
        host.rejected.wait();
        // A competing transfer commits and forces a rollback. No blocked
        // callback has yet returned to register interest in the refund.
        let granted = budget.try_reserve_for(40, HOST);
        host.gate.wait();
        let prefetch = speculative.join();
        let rollback_woke = waiter.has_advanced();
        if granted {
            budget.release_for(40, HOST);
        }
        host.rejected.wait();
        assert!(granted);
        assert!(!prefetch.expect("prefetch"));
        assert!(rollback_woke);
        assert!(matches!(rejected.join().expect("demand"), Ok(false)));
    });
    assert!(budget.try_reserve_for(90, HOST));
    budget.release_for(90, HOST);
}

#[test]
fn optional_reads_and_cache_insertions_do_not_evict_auxiliary_data() {
    let host = Arc::new(PausedGrant::new());
    let budget = SegmentBudget::new(200).with_accountant(host);
    let active = budget.try_force_acquire(80).expect("active");
    let evictions = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&evictions);
    let cache = Arc::new(move || {
        count.fetch_add(1, Ordering::Relaxed);
        0
    });
    budget.register_cache(&cache);
    assert!(matches!(
        budget.try_reserve_optional_for_dispatch(30, HOST),
        Ok(false)
    ));
    assert!(budget.try_reserve_resident_bytes(30).is_none());
    assert_eq!(evictions.load(Ordering::Relaxed), 0);
    assert!(!budget.try_reserve_for(30, HOST));
    assert_eq!(evictions.load(Ordering::Relaxed), 1);
    drop(active);
}
