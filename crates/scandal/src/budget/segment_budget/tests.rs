// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, OnceLock, Weak};
use std::thread;

use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexResult, vortex_err};

use crate::budget::HostMemoryAccountant;
use crate::io::{DeviceId, MemoryPlacement};
use crate::sync::{OrderBuffer, OrderedStep};

use super::super::segment_cache::DetachPolicy;
use super::{BudgetAcquire, BudgetIntent, PioneerKey, SegmentBudget, TransferPolicy};

#[test]
fn s9_detach_on_retain_prevents_4000x_slice_pinning() {
    // S9 Gate: 16 MiB coalesced buffer sliced into 4 KiB retained segments (4,096x amplification).
    let parent_len = 16 * 1024 * 1024;
    let slice_len = 4 * 1024;
    assert!(DetachPolicy::should_detach(slice_len, parent_len));

    let coalesced = ByteBuffer::full(0xAB, parent_len);
    let coalesced_ptr_range = coalesced.as_ptr().addr()..(coalesced.as_ptr().addr() + parent_len);

    let detached = DetachPolicy::slice_host(
        &coalesced,
        4096..(4096 + slice_len),
        Alignment::new(64),
        true,
    );
    drop(coalesced);

    // Detached slice MUST point outside the freed 16 MiB parent range and maintain 64B alignment!
    assert!(!coalesced_ptr_range.contains(&detached.as_ptr().addr()));
    assert_eq!(detached.len(), slice_len);
    assert!(detached.is_aligned(Alignment::new(64)));
    assert!(detached.as_slice().iter().all(|&b| b == 0xAB));
}

#[test]
fn s0_tight_2mib_budget_16_workers_row_ordered_chaos() {
    // S0 Gate: Tight 2 MiB SegmentBudget, 16 OS threads executing out-of-order morsels (including
    // oversized 1.5 MiB Pioneer morsels and 0-row pruned morsels) into RowOrdered OrderBuffer.
    const TOTAL_MORSELS: u64 = 128;
    const ROWS_PER_MORSEL: u64 = 100;
    const WORKERS: usize = 16;

    let budget = SegmentBudget::new(2 * 1024 * 1024);
    let order_buf: OrderBuffer<u64> = OrderBuffer::new(TOTAL_MORSELS * ROWS_PER_MORSEL, None);
    let next_morsel = Arc::new(AtomicUsize::new(0));

    thread::scope(|s| {
        for worker_id in 0..WORKERS {
            let b = budget.clone();
            let ob = order_buf.clone();
            let claim = Arc::clone(&next_morsel);
            s.spawn(move || {
                loop {
                    let m = claim.fetch_add(1, Ordering::Relaxed);
                    if m as u64 >= TOTAL_MORSELS {
                        break;
                    }
                    let delivery_row_start = (m as u64) * ROWS_PER_MORSEL;
                    let range = delivery_row_start..(delivery_row_start + ROWS_PER_MORSEL);
                    let guard = ob.guard(range);

                    // Every 5th morsel is 0-I/O pruned (drops OrderedSpanCompletion directly -> Empty(range)).
                    if m % 5 == 0 {
                        drop(guard);
                        continue;
                    }

                    let key = PioneerKey::new(delivery_row_start, 0, worker_id as u32);
                    let _pioneer_reg = b.register_pioneer(key);
                    let req_bytes = if m % 17 == 0 {
                        1_600_000 // > 75% of 2 MiB budget — forces Pioneer coordination!
                    } else {
                        384 * 1024
                    };

                    // Spin-step via epoch-checked Waiter until granted.
                    let permit = loop {
                        match b.try_acquire(req_bytes, BudgetIntent::RankedDemand(key)) {
                            BudgetAcquire::Granted(p) => break p,
                            BudgetAcquire::Blocked(waiter) => {
                                if !waiter.has_advanced() {
                                    thread::yield_now();
                                }
                            }
                            BudgetAcquire::Declined => unreachable!(),
                        }
                    };

                    // Exercise ListReadState-style depth escalation on Pioneer (depth=1).
                    let elem_key = PioneerKey::new(delivery_row_start, 1, worker_id as u32);
                    let elem_permit = loop {
                        match b.try_acquire(64 * 1024, BudgetIntent::RankedDemand(elem_key)) {
                            BudgetAcquire::Granted(p) => break p,
                            BudgetAcquire::Blocked(waiter) => {
                                if !waiter.has_advanced() {
                                    thread::yield_now();
                                }
                            }
                            BudgetAcquire::Declined => unreachable!(),
                        }
                    };
                    drop(permit); // Drop offsets permit before completing elements (`S4`)!

                    guard.emit_batch(ROWS_PER_MORSEL, delivery_row_start, 0);
                    drop(elem_permit);
                }
            });
        }

        // Consumer drains RowOrdered batches concurrently, verifying exact monotonic row order & 0 gaps!
        let mut expected_morsels = Vec::new();
        for m in 0..TOTAL_MORSELS {
            if m % 5 != 0 {
                expected_morsels.push(m * ROWS_PER_MORSEL);
            }
        }

        let mut actual = Vec::with_capacity(expected_morsels.len());
        loop {
            match order_buf.pop_next() {
                OrderedStep::Batch {
                    delivery_row_range: range,
                    emitted_rows,
                    payload,
                    ..
                } => {
                    assert_eq!(range.start, payload);
                    assert_eq!(emitted_rows, ROWS_PER_MORSEL);
                    actual.push(payload);
                }
                OrderedStep::Blocked(_) => thread::yield_now(),
                OrderedStep::Done => break,
            }
        }

        assert_eq!(actual, expected_morsels);
    });

    assert_eq!(budget.active_bytes(), 0);
    assert!(budget.resident_bytes() <= budget.capacity_bytes());
}

#[derive(Debug)]
struct CappedAccountant {
    cap: usize,
    used: AtomicUsize,
}

impl HostMemoryAccountant for CappedAccountant {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        let mut cur = self.used.load(Ordering::Acquire);
        loop {
            if cur.saturating_add(bytes) > self.cap {
                return Err(vortex_err!(
                    "CappedAccountant limit {} exceeded by {}",
                    self.cap,
                    bytes
                ));
            }
            match self.used.compare_exchange_weak(
                cur,
                cur + bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn shrink(&self, bytes: usize) {
        let mut cur = self.used.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(bytes);
            match self
                .used
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

#[test]
fn cached_and_active_reservations_cannot_spend_the_same_host_grant() {
    const MIB: usize = 1024 * 1024;
    let acc = Arc::new(CappedAccountant {
        cap: 8 * MIB,
        used: AtomicUsize::new(0),
    });
    let budget = SegmentBudget::new(32 * MIB).with_accountant(Arc::clone(&acc) as _);
    for _ in 0..32 {
        // First reservation has 3 MiB of unused credit. A larger grant
        // and a cache insertion race for those same 3 MiB.
        let first = budget.try_force_acquire(MIB).expect("initial reservation");
        let gate = Barrier::new(2);
        let (active, cached) = thread::scope(|scope| {
            let grant = scope.spawn(|| {
                gate.wait();
                budget
                    .try_reserve_host_checked(7 * MIB, false)
                    .expect("pressure is transient")
            });
            gate.wait();
            let cached = budget.try_reserve_resident_bytes(3 * MIB);
            (grant.join().expect("worker"), cached)
        });
        assert_ne!(active, cached.is_some());
        assert!(budget.total_bytes() <= acc.used.load(Ordering::Acquire));
        if active {
            budget.release_for(7 * MIB, crate::io::MemoryPlacement::Host);
        }
        drop((first, cached));
        assert_eq!(acc.used.load(Ordering::Acquire), 0);
    }
}

#[test]
fn bounded_budget_defaults_host_io_reservation_and_surfaces_accountant_rejection() {
    // P0-2: Bounded SegmentBudget defaults `reserves_host_io() == true`; `usize::MAX` stays false.
    assert!(SegmentBudget::new(4 * 1024 * 1024).reserves_host_io());
    assert!(!SegmentBudget::new(usize::MAX).reserves_host_io());

    let acc = Arc::new(CappedAccountant {
        cap: 256 * 1024,
        used: AtomicUsize::new(0),
    });
    let budget = SegmentBudget::new(1024 * 1024).with_accountant(Arc::clone(&acc) as _);

    let permit = budget
        .try_force_acquire(192 * 1024)
        .expect("192 KiB inside 256 KiB accountant must succeed");
    assert_eq!(budget.resident_bytes(), 0);
    assert_eq!(acc.used.load(Ordering::Acquire), 192 * 1024);
    // A blocked driver must sleep until a real grant is returned.
    let waiter = budget.waiter();
    assert!(matches!(
        budget.try_reserve_host_checked(128 * 1024, false),
        Ok(false)
    ));
    assert!(!waiter.has_advanced());
    drop(permit);
    assert!(waiter.has_advanced());
    assert_eq!(budget.active_bytes(), 0);
    assert_eq!(acc.used.load(Ordering::Acquire), 0);

    // Requesting 512 KiB (<= 1 MiB budget, > 256 KiB accountant) with 0 active/cached bytes MUST surface Err!
    assert!(budget.try_reserve_host_checked(512 * 1024, false).is_err());
    assert!(budget.try_force_acquire(512 * 1024).is_err());
    assert_eq!(budget.active_bytes(), 0);
    assert_eq!(acc.used.load(Ordering::Acquire), 0);
}

#[test]
fn quantized_grants_fall_back_to_exact_and_failed_growth_restores_spare() {
    const MIB: usize = 1024 * 1024;
    let acc = Arc::new(CappedAccountant {
        cap: 5 * MIB,
        used: AtomicUsize::new(0),
    });
    let budget = SegmentBudget::new(32 * MIB).with_accountant(Arc::clone(&acc) as _);
    let first = budget.try_force_acquire(MIB).expect("first quantum");
    assert_eq!(acc.used.load(Ordering::Acquire), 4 * MIB);
    assert!(budget.try_force_acquire(5 * MIB).is_err());
    assert_eq!(budget.total_bytes(), MIB);
    let cached = budget
        .try_reserve_resident_bytes(3 * MIB)
        .expect("restored spare");
    assert_eq!(acc.used.load(Ordering::Acquire), 4 * MIB);
    let last = budget.try_force_acquire(MIB).expect("exact last MiB");
    assert_eq!(acc.used.load(Ordering::Acquire), 5 * MIB);
    drop(last);
    assert_eq!(acc.used.load(Ordering::Acquire), 4 * MIB);
    drop((first, cached));
    assert_eq!(acc.used.load(Ordering::Acquire), 0);
}

#[test]
fn host_prefetch_target_counts_live_claims_without_limiting_demand_or_devices() {
    let device = MemoryPlacement::Device(DeviceId(7));
    let budget = SegmentBudget::new(100).with_device_limit(DeviceId(7), 100);
    let controller = budget.clone();
    let cached = budget.try_reserve_resident_bytes(15).expect("cache");
    let active = budget.try_force_acquire(10).expect("active");
    controller.set_prefetch_target(Some(40));
    let rebound = controller
        .clone()
        .with_accountant(Arc::new(CappedAccountant {
            cap: 100,
            used: AtomicUsize::new(0),
        }));
    assert_eq!(budget.prefetch_headroom_bytes(), 15);
    assert!(budget.allows_prefetch(15));
    assert!(!budget.allows_prefetch_for(16, MemoryPlacement::Host));
    assert!(matches!(
        budget.try_acquire(16, BudgetIntent::Speculative),
        BudgetAcquire::Declined
    ));
    let read = budget
        .acquire_transfer(15, MemoryPlacement::Host, TransferPolicy::Speculative)
        .expect("transfer")
        .expect("exact fit");

    controller.set_prefetch_target(Some(0));
    assert_eq!(rebound.prefetch_headroom_bytes(), 40);
    assert_eq!(budget.total_bytes(), 40);
    assert_eq!(budget.prefetch_headroom_bytes(), 0);
    assert!(matches!(
        budget.try_acquire(60, BudgetIntent::UnrankedDemand),
        BudgetAcquire::Granted(_)
    ));
    assert!(matches!(
        budget.try_acquire_for(75, device, BudgetIntent::Speculative),
        BudgetAcquire::Granted(_)
    ));
    drop((read, active, cached));
    assert!(matches!(
        budget.try_acquire(1, BudgetIntent::Speculative),
        BudgetAcquire::Declined
    ));
    controller.set_prefetch_target(None);
    assert_eq!(budget.prefetch_headroom_bytes(), 75);
    controller.set_prefetch_target(Some(90));
    assert!(matches!(
        budget.try_acquire(76, BudgetIntent::Speculative),
        BudgetAcquire::Declined
    ));
}

#[derive(Debug, Default)]
struct LowerTargetOnGrow {
    budget: OnceLock<Weak<SegmentBudget>>,
    refunded: AtomicUsize,
}

impl HostMemoryAccountant for LowerTargetOnGrow {
    fn try_grow(&self, _: usize) -> VortexResult<()> {
        let budget = self.budget.get().and_then(Weak::upgrade).expect("budget");
        budget.set_prefetch_target(Some(0));
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        self.refunded.fetch_add(bytes, Ordering::Relaxed);
    }
}

#[test]
fn speculative_dispatch_rechecks_target_after_external_grant() {
    let accountant = Arc::new(LowerTargetOnGrow::default());
    let budget = Arc::new(SegmentBudget::new(100).with_accountant(accountant.clone()));
    accountant
        .budget
        .set(Arc::downgrade(&budget))
        .expect("bind");
    assert!(
        budget
            .acquire_transfer(40, MemoryPlacement::Host, TransferPolicy::Speculative)
            .expect("transfer")
            .is_none()
    );
    assert_eq!(budget.total_bytes(), 0);
    assert_eq!(accountant.refunded.load(Ordering::Relaxed), 40);
}

#[test]
fn with_accountant_preserves_unset_prefetch_target_across_capacity_changes() {
    #[derive(Debug)]
    struct NoopAccountant;
    impl HostMemoryAccountant for NoopAccountant {
        fn try_grow(&self, _bytes: usize) -> VortexResult<()> {
            Ok(())
        }
        fn shrink(&self, _bytes: usize) {}
    }

    let base = SegmentBudget::new(1024);
    assert_eq!(base.prefetch_headroom_bytes(), 768);
    let bound = base.with_accountant(Arc::new(NoopAccountant));
    assert_eq!(bound.prefetch_headroom_bytes(), 768);
    bound.pools.host.pool.set_capacity_bytes(2048);
    assert_eq!(bound.prefetch_headroom_bytes(), 1536);

    let capped = SegmentBudget::new(1024);
    capped.set_prefetch_target(Some(512));
    let bound_capped = capped.with_accountant(Arc::new(NoopAccountant));
    bound_capped.pools.host.pool.set_capacity_bytes(2048);
    assert_eq!(bound_capped.prefetch_headroom_bytes(), 512);
}
