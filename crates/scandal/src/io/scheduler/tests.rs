//! Unit tests for [`IoScheduler`].

use crate::budget::HostMemoryAccountant;
use parking_lot::Mutex;
use std::fmt;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{RawWaker, RawWakerVTable, Waker};
use std::thread;
use vortex_error::VortexResult;

use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};

use crate::budget::{BudgetAcquire, BudgetIntent, PioneerKey, SegmentBudget};
use crate::io::object::{ObjectId, ObjectIdentity, ObjectSpec};
use crate::io::read_batch::{ReadBatchBuilder, ReadBatchStep};
use crate::io::types::{
    ByteRead, CoalesceConfig, DeviceId, DispatchPriority, FetchPriority, IoIntent, IoLimits,
    MemoryPlacement, PhysicalReadResult, ReadHint, ReadTarget,
};

use super::IoScheduler;

mod cancellation;
mod conservation;
mod gap_slabs;
mod live_cost;
mod placed;
mod subscriptions;
mod terminal;

#[derive(Default)]
pub(in crate::io::scheduler) struct Host {
    pub(in crate::io::scheduler) on_grant: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(in crate::io::scheduler) charged: AtomicUsize,
}

impl fmt::Debug for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Host").finish_non_exhaustive()
    }
}

impl HostMemoryAccountant for Host {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        self.charged.fetch_add(bytes, Ordering::Relaxed);
        let callback = self.on_grant.lock().take();
        if let Some(callback) = callback {
            callback();
        }
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        self.charged.fetch_sub(bytes, Ordering::Relaxed);
    }
}

struct CountWaker;

impl CountWaker {
    fn build(c: &Arc<AtomicUsize>) -> Waker {
        let raw = Arc::into_raw(Arc::clone(c)).cast::<()>();
        unsafe { Waker::from_raw(RawWaker::new(raw, &Self::VTABLE)) }
    }

    const VTABLE: RawWakerVTable = RawWakerVTable::new(
        |p| {
            let a = unsafe { Arc::from_raw(p.cast::<AtomicUsize>()) };
            let c = Arc::clone(&a);
            mem::forget(a);
            RawWaker::new(Arc::into_raw(c).cast::<()>(), &Self::VTABLE)
        },
        |p| {
            let a = unsafe { Arc::from_raw(p.cast::<AtomicUsize>()) };
            a.fetch_add(1, Ordering::SeqCst);
        },
        |p| {
            let a = unsafe { Arc::from_raw(p.cast::<AtomicUsize>()) };
            a.fetch_add(1, Ordering::SeqCst);
            mem::forget(a);
        },
        |p| {
            let _ = unsafe { Arc::from_raw(p.cast::<AtomicUsize>()) };
        },
    );
}

#[test]
fn pioneer_priority_beats_prefetch_and_announce_coalesces_with_detach_on_retain() {
    let budget = SegmentBudget::new(64 * 1024 * 1024);
    let sched = Arc::new(IoScheduler::new(
        IoLimits::new(64 * 1024 * 1024, 16),
        Some(budget.clone()),
    ));

    let obj_a = sched.register(ObjectSpec::new(
        ObjectIdentity::named("s3://bucket/part-a.vortex"),
        1, // Concurrency = 1 on obj_a so seed priority strictly determines which read goes first!
        Some(CoalesceConfig::new(2 * 1024 * 1024, 16 * 1024 * 1024)),
        Some(64 * 1024 * 1024),
    ));

    let scope = sched.scope();
    let mut session = scope.session();

    // 1. Submit low-priority Prefetch first at offset 32 MiB, then sibling Announce at 4 KiB,
    //    then Pioneer Fetch at 0..4 KiB + distant Fetch at 16 MiB - 4 KiB (coalescing 16 MiB span!).
    let _ = session.submit(
        ReadTarget::new(obj_a, ByteRead::range(32 * 1024 * 1024, 4096)),
        IoIntent::Hint(ReadHint::Prefetch),
    );
    let announced_target = ReadTarget::new(
        obj_a,
        ByteRead::range_aligned(4096, 4096, Alignment::new(64)),
    );
    let _ = session.submit(announced_target, IoIntent::Hint(ReadHint::Announce));
    let fetch_pioneer = session.submit(
        ReadTarget::new(obj_a, ByteRead::range(0, 4096)),
        IoIntent::Fetch(FetchPriority::Pioneer),
    );
    // Bridge intermediate ranges within a 1 MiB stripe so the coalesced read is 512 KiB
    // (`slice_len * 4 < parent_len` -> 128x ratio triggers `S9` detach-on-retain).
    for step in 1..=8u64 {
        let _ = session.submit(
            ReadTarget::new(obj_a, ByteRead::range(step * 64 * 1024 - 4096, 4096)),
            IoIntent::Hint(ReadHint::Announce),
        );
    }

    scope.flush(&mut session);

    let queued = sched.resource_snapshot();
    assert_eq!(
        (queued.queued_logical_reads, queued.queued_logical_bytes),
        (2, 8192)
    );
    assert_eq!(queued.in_flight_bytes, 0);
    assert_eq!(queued.reclaimable_host_bytes, 0);

    let mut phys = Vec::new();
    assert_eq!(sched.take_reads(1, &mut phys), 1);
    // Pioneer MUST win over earlier FIFO Prefetch!
    assert_eq!(phys[0].priority, DispatchPriority::Pioneer);
    assert_eq!(phys[0].read.len(), 512 * 1024);

    let dispatched = sched.resource_snapshot();
    assert_eq!(
        (
            dispatched.queued_logical_reads,
            dispatched.queued_logical_bytes
        ),
        (1, 4096)
    );
    assert_eq!(dispatched.in_flight_reads, 1);
    assert_eq!(dispatched.in_flight_bytes, phys[0].read.len());

    // Complete with a giant 14 MiB backing buffer (`slice_len * 4 < parent_len` -> 3,584x ratio!).
    let giant_buf = ByteBuffer::full(0x5A, phys[0].read.len());
    let giant_addr_range = giant_buf.as_ptr().addr()..(giant_buf.as_ptr().addr() + giant_buf.len());
    sched.complete(
        phys[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(giant_buf),
            None,
        )),
    );

    let completed = sched.resource_snapshot();
    assert_eq!(completed.in_flight_bytes, 0);
    // Sparse announcements keep their detached slices without pinning the
    // parent slab as well.
    assert_eq!(completed.reclaimable_host_bytes, 9 * 4096);
    assert_eq!(
        budget.resident_bytes(),
        completed.reclaimable_host_bytes + phys[0].read.len()
    );

    let mut responses = Vec::new();
    assert_eq!(session.poll_completions(&mut responses), 1);
    assert_eq!(responses[0].request_id, fetch_pioneer);
    drop(responses);
    assert_eq!(budget.resident_bytes(), completed.reclaimable_host_bytes);

    // Now Fetch the previously `Announce`d 4 KiB slice -> MUST hit `DemandEntryState::Held` in 0 I/O
    // AND its pointer MUST be detached outside `giant_addr_range` (`S9`!).
    let hit_req = session.submit(announced_target, IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut session);

    let mut hit_out = Vec::new();
    assert_eq!(session.poll_completions(&mut hit_out), 1);
    assert_eq!(hit_out[0].request_id, hit_req);
    let held_slice = hit_out[0]
        .result
        .as_ref()
        .unwrap_or_else(|_| unreachable!())
        .as_host();
    assert_eq!(held_slice.len(), 4096);
    assert!(held_slice.is_aligned(Alignment::new(64)));
    assert!(
        !giant_addr_range.contains(&held_slice.as_ptr().addr()),
        "DemandEntryState::Held pinned coalesced 14 MiB backing instead of detaching!"
    );

    drop(scope);
    assert_eq!(sched.resource_snapshot().reclaimable_host_bytes, 0);
    assert_eq!(budget.resident_bytes(), 4096);
    drop(hit_out);
    assert_eq!(budget.total_bytes(), 0);
}

#[test]
fn s2_read_batch_5000_columns_wakes_exactly_once() {
    // S2 / R12 Gate: 5,000-column wide `ReadBatch` wakes parked waker O(1) (exactly 1 wake total).
    const COLS: u64 = 5_000;

    let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("s3://bucket/wide_5000.vortex"),
        5_000,
        None, // Keep all 5,000 reads distinct to stress 5,000 independent responses!
        Some(COLS * 4096),
    ));

    let scope = sched.scope();
    let mut session = scope.session();

    let mut builder = ReadBatchBuilder::with_capacity(COLS as usize);
    for c in 0..COLS {
        let _ = builder.add_fetch(ReadTarget::new(obj, ByteRead::range(c * 4096, 64)));
    }

    let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);

    let wakes = Arc::new(AtomicUsize::new(0));
    let _subscription = batch
        .waiter()
        .expect("batch pending")
        .register_scoped(CountWaker::build(&wakes))
        .expect("park");

    let mut phys = Vec::with_capacity(COLS as usize);
    assert_eq!(sched.take_reads(COLS as usize, &mut phys), COLS as usize);

    for (i, p) in phys.into_iter().enumerate() {
        let payload = ByteBuffer::full((i & 0xFF) as u8, 64);
        sched.complete(
            p.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(payload),
                None,
            )),
        );
        if (i as u64) + 1 < COLS {
            assert_eq!(
                wakes.load(Ordering::SeqCst),
                0,
                "premature wake on column {i}"
            );
        }
    }

    // Exactly 1 wake across all 5,000 column responses!
    assert_eq!(wakes.load(Ordering::SeqCst), 1);
    match batch.poll() {
        ReadBatchStep::Ready(Ok(buffers)) => {
            assert_eq!(buffers.len(), COLS as usize);
            assert_eq!(buffers[4_999].as_host().as_slice()[0], (4_999 & 0xFF) as u8);
        }
        other => unreachable!("expected Ready(Ok), got {other:?}"),
    }
}

#[test]
fn object_store_overlapping_skipped_right_never_truncates_physical_read() {
    let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("s3://bucket/overlap_skipped.parquet"),
        4,
        Some(CoalesceConfig::object_store()),
        Some(4 * 1024 * 1024),
    ));

    let scope = sched.scope();
    let mut session = scope.session();

    // Case 1: `seed = 0..100_000`, `cand1 = 300_000..380_000` (skipped: 380k > 2 * 180k),
    // `cand2 = 310_000..350_000` (fully contained inside `cand1`, so total useful stays 180k
    // and required end is 380k -> must NOT falsely admit with truncated 0..350k read!).
    let r_seed = session.submit(
        ReadTarget::new(obj, ByteRead::range(0, 100_000)),
        IoIntent::Fetch(FetchPriority::Pioneer),
    );
    let r_c1 = session.submit(
        ReadTarget::new(obj, ByteRead::range(300_000, 80_000)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    let r_c2 = session.submit(
        ReadTarget::new(obj, ByteRead::range(310_000, 40_000)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    scope.flush(&mut session);

    let mut phys = Vec::new();
    assert_eq!(sched.take_reads(4, &mut phys), 2);
    assert_eq!(phys[0].read, ByteRead::range(0, 100_000));
    // Second physical read merges overlapping `cand1` (300k..380k) and `cand2` (310k..350k) into 300k..380k!
    assert_eq!(phys[1].read, ByteRead::range(300_000, 80_000));

    for p in phys.drain(..) {
        let buf = ByteBuffer::full(0xAB, p.read.len());
        sched.complete(
            p.id,
            Ok(PhysicalReadResult::new(BufferHandle::new_host(buf), None)),
        );
    }
    let mut done = Vec::new();
    assert_eq!(session.poll_completions(&mut done), 3);
    assert!(done.iter().all(|c| c.result.is_ok()));
    let _ = (r_seed, r_c1, r_c2);

    // Case 2: When a subsequent dense neighbor (`cand3 = 380_000..500_000`) DOES bring total
    // useful to 300k (`span = 500k <= 600k`), `cand1` (300k..380k) and `cand2` (310k..350k)
    // and `cand3` are all drained AND physical read spans full `0..500_000`!
    let _ = session.submit(
        ReadTarget::new(obj, ByteRead::range(0, 100_000)),
        IoIntent::Fetch(FetchPriority::Pioneer),
    );
    let _ = session.submit(
        ReadTarget::new(obj, ByteRead::range(300_000, 80_000)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    let _ = session.submit(
        ReadTarget::new(obj, ByteRead::range(310_000, 40_000)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    let _ = session.submit(
        ReadTarget::new(obj, ByteRead::range(380_000, 120_000)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    scope.flush(&mut session);

    assert_eq!(sched.take_reads(4, &mut phys), 1);
    assert_eq!(phys[0].read, ByteRead::range(0, 500_000));
    let buf = ByteBuffer::full(0xCD, 500_000);
    sched.complete(
        phys[0].id,
        Ok(PhysicalReadResult::new(BufferHandle::new_host(buf), None)),
    );
    done.clear();
    assert_eq!(session.poll_completions(&mut done), 4);
    assert!(done.iter().all(|c| c.result.is_ok()));
}

#[test]
fn stronger_fetch_after_announcement_realigns_cached_ranges_and_suffixes() {
    let alignment = Alignment::of::<u64>();
    for retained in [false, true] {
        for read in [
            ByteRead::range_aligned(8, 8, alignment),
            ByteRead::suffix(8),
        ] {
            let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj = sched.register(ObjectSpec::nvme("alignment.bin", Some(16)));
            let scope = sched.scope();
            let mut session = scope.session();
            let weak = ReadTarget::new(obj, ByteRead::range(8, 8));
            // Scope retention and one-shot prefetch have different consumers.
            let batch = if retained {
                let mut builder = ReadBatchBuilder::with_capacity(1);
                builder.add_fetch_retained(weak, true);
                Some(builder.submit_into(&mut session, FetchPriority::Normal))
            } else {
                let _ = session.submit(weak, IoIntent::Hint(ReadHint::Prefetch));
                None
            };
            scope.flush(&mut session);
            let mut phys = Vec::new();
            assert_eq!(sched.take_reads(1, &mut phys), 1);
            let bytes = ByteBuffer::copy_from_aligned([42; 9], alignment);
            let parent = BufferHandle::new_host(bytes.slice_unaligned(1..));
            assert!(!parent.is_ptr_aligned(alignment));
            sched.complete(phys[0].id, Ok(PhysicalReadResult::new(parent, None)));
            assert!(batch.is_none_or(|batch| batch.is_ready()));

            let strong = ReadTarget::new(obj, read);
            if !retained {
                let _ = session.submit(strong, IoIntent::Hint(ReadHint::Announce));
                scope.flush(&mut session);
            }
            let _ = session.submit(strong, IoIntent::Fetch(FetchPriority::Normal));
            scope.flush(&mut session);
            let mut done = Vec::new();
            assert_eq!(session.poll_completions(&mut done), 1);
            let handle = done[0].result.as_ref().unwrap_or_else(|_| unreachable!());
            assert!(handle.is_aligned_to(alignment));
            assert!(handle.is_ptr_aligned(alignment));
            assert_eq!(handle.as_host().as_slice(), &[42; 8]);
            phys.clear();
            assert_eq!(sched.take_reads(1, &mut phys), 0);
        }
    }
}

#[test]
fn shared_scope_retains_multi_morsel_segment_across_sibling_sessions_in_zero_extra_reads() {
    let budget = SegmentBudget::new(4 * 1024 * 1024);
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
    let obj = sched.register(ObjectSpec::nvme("shared-seg.vortex", Some(1 << 20)));
    let scope = sched.scope();
    let mut s1 = scope.session();
    let mut s2 = scope.session();
    let mut s3 = scope.session();

    let target = ReadTarget::new(obj, ByteRead::range(4096, 65_536));
    let mut b1 = ReadBatchBuilder::with_capacity(1);
    b1.add_fetch_retained(target, true);
    let batch1 = scope.submit_batch(&mut s1, b1, FetchPriority::Normal);

    let mut phys = Vec::new();
    assert_eq!(sched.take_reads(4, &mut phys), 1);
    sched.complete(
        phys[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::copy_from_aligned(
                vec![0x7A; 65_536],
                Alignment::of::<u64>(),
            )),
            None,
        )),
    );
    assert!(batch1.is_ready());
    assert_eq!(budget.resident_bytes(), 65_536);

    // Sibling workers sharing `scope` hit `DemandEntryState::Held` synchronously with 0 physical reads!
    // Independent exact requests may separate two windows of the same
    // segment. None of these is a gap in a coalesced transfer.
    for wave in 1..=3 {
        let other = ReadTarget::new(obj, ByteRead::range(4096 + wave * 65_536, 65_536));
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch_retained(other, true);
        let batch = scope.submit_batch(&mut s1, builder, FetchPriority::Normal);
        phys.clear();
        assert_eq!(sched.take_reads(4, &mut phys), 1);
        sched.complete(
            phys[0].id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(0x32, 65_536)),
                None,
            )),
        );
        assert!(batch.is_ready());
        assert_eq!(budget.resident_bytes(), (wave as usize + 1) * 65_536);
    }

    let target = target.with_alignment(Alignment::of::<u64>());
    let mut b2 = ReadBatchBuilder::with_capacity(1);
    b2.add_fetch_retained(target, true);
    let batch2 = scope.submit_batch(&mut s2, b2, FetchPriority::Normal);
    assert!(batch2.is_ready());
    phys.clear();
    assert_eq!(sched.take_reads(4, &mut phys), 0);

    let mut b3 = ReadBatchBuilder::with_capacity(1);
    b3.add_fetch_retained(target, true);
    let batch3 = scope.submit_batch(&mut s3, b3, FetchPriority::Normal);
    assert!(batch3.is_ready());
    assert_eq!(sched.take_reads(4, &mut phys), 0);

    drop(scope);
    assert_eq!(sched.resource_snapshot().reclaimable_host_bytes, 0);
    drop((batch1, batch3));
    assert_eq!(budget.resident_bytes(), 65_536);
    drop(batch2);
    assert_eq!(budget.total_bytes(), 0);
}

#[test]
fn device_coalescing_falls_back_to_uncoalesced_seed_under_tight_vram_without_overshoot() {
    let dev = DeviceId(0);
    let budget = SegmentBudget::new(4 * 1024 * 1024).with_device_limit(dev, 16 * 1024);
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("gpu://dev0/tensor.vortex"),
        8,
        Some(CoalesceConfig::new(64 * 1024, 64 * 1024)),
        Some(64 * 1024),
    ));

    let scope = sched.scope();
    let mut session = scope.session();

    // Hold 8 KiB of the 16 KiB Device(0) VRAM pool in use so only 8 KiB headroom remains.
    let held_permit = match budget.try_acquire_for(
        8 * 1024,
        MemoryPlacement::Device(dev),
        BudgetIntent::RankedDemand(PioneerKey::new(0, 0, 0)),
    ) {
        BudgetAcquire::Granted(p) => p,
        other => unreachable!("expected Granted, got {other:?}"),
    };

    // Submit two adjacent 8 KiB Device reads (coalesced 16 KiB would exceed remaining 8 KiB VRAM!).
    let r0 = session.submit_placed(
        ReadTarget::new(obj, ByteRead::range(0, 8 * 1024)),
        IoIntent::Fetch(FetchPriority::Pioneer),
        MemoryPlacement::Device(dev),
    );
    let r1 = session.submit_placed(
        ReadTarget::new(obj, ByteRead::range(8 * 1024, 8 * 1024)),
        IoIntent::Fetch(FetchPriority::Normal),
        MemoryPlacement::Device(dev),
    );
    scope.flush(&mut session);

    let mut phys = Vec::new();
    assert_eq!(sched.take_reads(4, &mut phys), 1);
    assert_eq!(phys[0].read, ByteRead::range(0, 8 * 1024));
    assert_eq!(budget.device_active_bytes(dev), 16 * 1024);

    // Completing the first 8 KiB read frees 8 KiB VRAM so the second 8 KiB read dispatches cleanly!
    sched.complete(
        phys[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(0x11, 8 * 1024)),
            None,
        )),
    );
    phys.clear();
    assert_eq!(sched.take_reads(4, &mut phys), 1);
    assert_eq!(phys[0].read, ByteRead::range(8 * 1024, 8 * 1024));
    assert_eq!(budget.device_active_bytes(dev), 16 * 1024);

    sched.complete(
        phys[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(0x22, 8 * 1024)),
            None,
        )),
    );
    drop(held_permit);
    assert_eq!(budget.device_active_bytes(dev), 0);

    let mut done = Vec::new();
    assert_eq!(session.poll_completions(&mut done), 2);
    let _ = (r0, r1);
}

#[test]
fn take_reads_for_session_isolates_workers_and_coalesces_adjacent_ranges() {
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_a = sched.register(ObjectSpec::new(
        ObjectIdentity::unique("file_a.vortex"),
        8,
        Some(CoalesceConfig::nvme()),
        Some(1024 * 1024),
    ));
    let obj_b = sched.register(ObjectSpec::new(
        ObjectIdentity::unique("file_b.vortex"),
        8,
        Some(CoalesceConfig::nvme()),
        Some(1024 * 1024),
    ));

    let scope = sched.scope();
    let mut session_a = scope.session();
    let mut session_b = scope.session();
    let sid_a = session_a.id();
    let sid_b = session_b.id();

    let intent = IoIntent::Fetch(FetchPriority::Normal);

    // Worker B submits first on obj_b, then Worker A submits two adjacent ranges on obj_a.
    let _ = session_b.submit(ReadTarget::new(obj_b, ByteRead::range(0, 4096)), intent);
    scope.flush(&mut session_b);

    let _ = session_a.submit(ReadTarget::new(obj_a, ByteRead::range(0, 4096)), intent);
    let _ = session_a.submit(ReadTarget::new(obj_a, ByteRead::range(4096, 4096)), intent);
    scope.flush(&mut session_a);

    // Worker A only pulls its own reads on obj_a, coalesced into a single 8 KiB read.
    let mut phys_a = Vec::new();
    assert_eq!(sched.take_reads_for_session(sid_a, 16, &mut phys_a), 1);
    assert_eq!(phys_a[0].object, obj_a);
    assert_eq!(phys_a[0].read, ByteRead::range(0, 8192));

    // Worker B's read on obj_b is still untouched and can be pulled by Worker B.
    let mut phys_b = Vec::new();
    assert_eq!(sched.take_reads_for_session(sid_b, 16, &mut phys_b), 1);
    assert_eq!(phys_b[0].object, obj_b);
    assert_eq!(phys_b[0].read, ByteRead::range(0, 4096));
}

#[test]
fn take_reads_for_session_does_not_coalesce_across_sessions_on_same_object() {
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::unique("shared.vortex"),
        8,
        Some(CoalesceConfig::nvme()),
        Some(1024 * 1024),
    ));

    let scope = sched.scope();
    let mut session_a = scope.session();
    let mut session_b = scope.session();
    let sid_a = session_a.id();
    let sid_b = session_b.id();

    let intent = IoIntent::Fetch(FetchPriority::Normal);
    let _ = session_a.submit(ReadTarget::new(obj, ByteRead::range(0, 4096)), intent);
    scope.flush(&mut session_a);

    let _ = session_b.submit(ReadTarget::new(obj, ByteRead::range(4096, 4096)), intent);
    scope.flush(&mut session_b);

    // Session A must NOT swallow Session B's adjacent range on the same object.
    let mut phys_a = Vec::new();
    assert_eq!(sched.take_reads_for_session(sid_a, 16, &mut phys_a), 1);
    assert_eq!(phys_a[0].read, ByteRead::range(0, 4096));

    // Session B's range remains intact for Session B.
    let mut phys_b = Vec::new();
    assert_eq!(sched.take_reads_for_session(sid_b, 16, &mut phys_b), 1);
    assert_eq!(phys_b[0].read, ByteRead::range(4096, 4096));
}

#[test]
fn bounded_lookahead_admits_smaller_read_behind_oversized_head() {
    let sched = Arc::new(IoScheduler::new(
        IoLimits {
            concurrency: 8,
            in_flight_bytes: 8192,
        },
        None,
    ));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::unique("lookahead.vortex"),
        8,
        None,
        Some(1024 * 1024),
    ));
    let scope = sched.scope();
    let mut session = scope.session();
    let intent = IoIntent::Fetch(FetchPriority::Normal);

    // 4096-byte read + 6144-byte oversized head + 2048-byte small read.
    let _ = session.submit(ReadTarget::new(obj, ByteRead::range(0, 4096)), intent);
    let _ = session.submit(ReadTarget::new(obj, ByteRead::range(10_000, 6144)), intent);
    scope.flush(&mut session);
    // Abandoned work behind a live head cannot occupy the lookahead window.
    for _ in 0..256 {
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(20_000, 1)));
        drop(scope.submit_batch(&mut session, b, FetchPriority::Normal));
    }
    assert_eq!(sched.resource_snapshot().queued_logical_reads, 2);
    let _ = session.submit(ReadTarget::new(obj, ByteRead::range(30_000, 2048)), intent);
    scope.flush(&mut session);

    let mut phys = Vec::new();
    let n = sched.take_reads(8, &mut phys);
    assert_eq!(
        n, 2,
        "expected initial 4KiB + bypassed 2KiB read, got {phys:?}"
    );
    assert_eq!(phys[0].read, ByteRead::range(0, 4096));
    assert_eq!(phys[1].read, ByteRead::range(30_000, 2048));
}

#[test]
fn large_head_read_is_not_starved_under_continuous_small_reads() {
    let sched = Arc::new(IoScheduler::new(
        IoLimits {
            concurrency: 32,
            in_flight_bytes: 8192,
        },
        None,
    ));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::unique("fairness.vortex"),
        32,
        None,
        Some(1024 * 1024),
    ));
    let scope = sched.scope();
    let mut session = scope.session();
    let intent = IoIntent::Fetch(FetchPriority::Normal);

    // Initial 4096-byte read leaves 4096 bytes of credit, then a 6144-byte head read,
    // followed by more small 256-byte reads than `MAX_HEAD_BYPASSES` (8).
    let _ = session.submit(ReadTarget::new(obj, ByteRead::range(0, 4096)), intent);
    let _ = session.submit(ReadTarget::new(obj, ByteRead::range(10_000, 6144)), intent);
    for i in 0..12_u64 {
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(100_000 + i * 4096, 256)),
            intent,
        );
    }
    scope.flush(&mut session);

    let mut phys = Vec::new();
    let n = sched.take_reads(32, &mut phys);
    // 1 initial 4KiB read + at most MAX_HEAD_BYPASSES (8) small reads = 9.
    assert_eq!(n, 1 + super::seeds::SeedQueue::MAX_HEAD_BYPASSES);
    assert_eq!(phys[0].read, ByteRead::range(0, 4096));

    // Complete all in-flight reads so byte credits drain.
    for p in phys.drain(..) {
        sched.complete(
            p.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(vec![0u8; p.read.len()].into()),
                None,
            )),
        );
    }

    // Now the large 6144-byte head read MUST be dispatched next (not starved).
    let n2 = sched.take_reads(1, &mut phys);
    assert_eq!(n2, 1);
    assert_eq!(phys[0].read, ByteRead::range(10_000, 6144));
}

#[test]
fn concurrent_shard_publication_preserves_neighbors_and_pinned_readers() {
    let scheduler = IoScheduler::default();
    let spec = |i: u32| ObjectSpec::nvme(format!("part-{i}"), Some(u64::from(i)));
    for i in 1..=32 {
        assert_eq!(scheduler.register(spec(i)), ObjectId(i));
    }
    let pinned = scheduler.shards.get(ObjectId(16)).map(|slot| slot.load());
    thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..128 {
                for i in [1, 15, 17, 31, 32] {
                    assert_eq!(scheduler.register(spec(i)), ObjectId(i));
                    let len = scheduler
                        .registration(ObjectId(i))
                        .and_then(|s| s.object_len_bytes);
                    assert_eq!(len, Some(u64::from(i)));
                }
            }
        });
        assert!(scheduler.unregister(ObjectId(16)));
        for i in 33..=129 {
            let id = scheduler.register(spec(i));
            assert_eq!(id, ObjectId(i));
            if i % 2 == 0 {
                assert!(scheduler.unregister(id));
            }
        }
    });

    let old = pinned.as_deref().and_then(Option::as_ref);
    assert_eq!(old.map(|s| s.id), Some(ObjectId(16)));
    assert!(scheduler.registration(ObjectId(16)).is_none());
    assert!(scheduler.registration(ObjectId(u32::MAX)).is_none());
    let live: Vec<_> = (1..=129)
        .filter_map(|i| scheduler.shard(ObjectId(i)).map(|s| s.id.0))
        .collect();
    let expected: Vec<_> = (1..=129)
        .filter(|&i| i != 16 && (i <= 32 || i % 2 != 0))
        .collect();
    assert_eq!(live, expected);
}

#[test]
fn release_wakes_a_drain_while_its_only_seed_is_off_queue() {
    let budget = SegmentBudget::new(64).with_host_io_reservation(true);
    let sched = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    for name in ["first", "waiting"] {
        let id = sched.register(ObjectSpec::nvme(name, Some(64)));
        let _ = session.submit(
            ReadTarget::new(id, ByteRead::range(0, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        scope.flush(&mut session);
        if reads.is_empty() {
            assert_eq!(sched.take_reads(1, &mut reads), 1);
        }
    }
    let waiter = sched.driver_waiter();
    // Inspecting a candidate never hides it from an independent driver.
    let (_, (object, index), _) = sched.ready_stripes.candidates().next().unwrap();
    assert!(sched.has_formable_io());
    assert_eq!(budget.active_bytes(), 64);
    sched.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(0, 64)),
            None,
        )),
    );
    sched.revisit(&sched.shard(object).unwrap(), index);
    assert!(waiter.has_advanced());
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    sched.complete(
        reads[1].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(0, 64)),
            None,
        )),
    );
    assert_eq!(budget.active_bytes(), 0);
}

#[test]
fn retirement_retains_physical_credit_until_host_completion() {
    let budget = SegmentBudget::new(64).with_host_io_reservation(true);
    let sched = Arc::new(IoScheduler::new(IoLimits::new(64, 1), Some(budget.clone())));
    let a = sched.register(ObjectSpec::nvme("a", Some(64)));
    let b = sched.register(ObjectSpec::nvme("b", Some(64)));
    let scope = sched.scope();
    let mut session = scope.session();
    let intent = IoIntent::Fetch(FetchPriority::Normal);
    let read = ByteRead::range(0, 64);
    let first = session.submit(ReadTarget::new(a, read), intent);
    scope.flush(&mut session);
    let mut physical = Vec::new();
    assert_eq!(sched.take_reads(1, &mut physical), 1);
    let second = session.submit(ReadTarget::new(b, read), intent);
    scope.flush(&mut session);

    let waiter = sched.driver_waiter();
    assert_eq!(sched.take_reads(1, &mut physical), 0);
    assert!(!waiter.has_advanced());
    assert!(sched.unregister(a));
    let mut done = Vec::new();
    assert_eq!(session.poll_completions(&mut done), 1);
    assert_eq!(done[0].request_id, first);
    assert!(done[0].result.is_err());
    assert!(sched.registration(a).is_none());
    assert_eq!(sched.in_flight_reads(), 1);
    assert_eq!(sched.in_flight_bytes(), 64);
    assert_eq!(budget.active_bytes(), 64);
    assert_eq!(sched.take_reads(1, &mut physical), 0);

    let waiter = sched.driver_waiter();
    let finish = |id| {
        sched.complete(
            id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(42, 64)),
                None,
            )),
        )
    };
    finish(physical[0].id);
    assert!(waiter.has_advanced());
    assert_eq!(budget.active_bytes(), 0);
    assert_eq!(sched.take_reads(1, &mut physical), 1);
    assert_eq!(physical[1].object, b);

    // Duplicate completion of A cannot release B's credit or deliver A twice.
    finish(physical[0].id);
    assert_eq!(sched.in_flight_reads(), 1);
    assert_eq!(budget.active_bytes(), 64);
    finish(physical[1].id);
    assert_eq!(budget.active_bytes(), 0);
    done.clear();
    assert_eq!(session.poll_completions(&mut done), 1);
    assert_eq!(done[0].request_id, second);
    assert!(done[0].result.is_ok());
    assert!(!sched.has_pending_io());
}

#[test]
fn retirement_and_host_cancellation_release_each_stripe_once() {
    let budget = SegmentBudget::new(256).with_host_io_reservation(true);
    let sched = Arc::new(IoScheduler::new(
        IoLimits::new(256, 4),
        Some(budget.clone()),
    ));
    let spec = ObjectSpec::nvme("striped", Some(32 << 20));
    let scope = sched.scope();
    let mut session = scope.session();
    for _ in 0..16 {
        let id = sched.register(spec.clone());
        for stripe in 0..3 {
            let _ = session.submit(
                ReadTarget::new(id, ByteRead::range(stripe << 23, 64)),
                IoIntent::Fetch(FetchPriority::Normal),
            );
        }
        scope.flush(&mut session);
        let mut reads = Vec::new();
        assert_eq!(sched.take_reads(4, &mut reads), 3);
        let cancel =
            |rid| sched.complete(rid, Err(Arc::new(vortex_error::vortex_err!("cancelled"))));
        thread::scope(|threads| {
            threads.spawn(|| cancel(reads[0].id));
            assert!(sched.unregister(id));
        });
        let replacement = sched.register(spec.clone());
        assert_ne!(id, replacement);
        assert_eq!(sched.in_flight_reads(), 2);
        assert_eq!(budget.active_bytes(), 128);
        cancel(reads[2].id);
        cancel(reads[0].id);
        assert_eq!(sched.in_flight_bytes(), 64);
        cancel(reads[1].id);
        assert_eq!(budget.active_bytes(), 0);
        assert!(!sched.has_pending_io());
        let mut done = Vec::new();
        assert_eq!(session.poll_completions(&mut done), 3);
        assert!(done.iter().all(|c| c.result.is_err()));
        assert!(sched.retired_reads.lock().is_empty());
    }
}

#[test]
fn flush_with_a_pinned_retired_shard_rejects_inbox_and_batch_fetches() {
    let sched = Arc::new(IoScheduler::default());
    let id = sched.register(ObjectSpec::nvme("retiring", Some(64)));
    let scope = sched.scope();
    let mut session = scope.session();
    let target = ReadTarget::new(id, ByteRead::range(0, 64));
    let request = session.submit(target, IoIntent::Fetch(FetchPriority::Normal));
    let mut builder = ReadBatchBuilder::with_capacity(1);
    let _ = builder.add_fetch(target);
    let batch = builder.submit_into(&mut session, FetchPriority::Normal);

    // Replay the interleaving where flush already loaded the shard but unregister
    // took the demand lock first. Give only this flush the pinned pre-drain view.
    let pinned = sched.shard(id);
    assert!(pinned.is_some());
    assert!(sched.unregister(id));
    sched.shards.publish(id, pinned);
    scope.flush(&mut session);
    sched.shards.publish(id, None);

    let mut done = Vec::new();
    assert_eq!(session.poll_completions(&mut done), 1);
    assert_eq!(done[0].request_id, request);
    assert!(done[0].result.is_err());
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
    assert!(!sched.has_pending_io());
}

#[test]
fn orphan_retirement_detaches_only_unused_reads_until_acknowledged() {
    let sched = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
    let object = sched.register(ObjectSpec::nvme("cancel", Some(64)));
    let target = ReadTarget::new(object, ByteRead::range(0, 64));
    let intent = IoIntent::Fetch(FetchPriority::Normal);
    let first = sched.scope();
    let mut a = first.session();
    let _ = a.submit(target, intent);
    first.flush(&mut a);
    let mut issued = Vec::new();
    assert_eq!(sched.take_reads(1, &mut issued), 1);
    let old = issued[0].id;
    first.clear();
    assert!(!sched.has_live_io());
    let second = sched.scope();
    let mut b = second.session();
    let _ = b.submit(target, intent);
    second.flush(&mut b);
    assert!(sched.has_live_io());
    assert!(!sched.retire_if_unused(old));
    let epoch = sched.orphan_epoch();
    second.clear();
    assert_ne!(epoch, sched.orphan_epoch());
    assert!(sched.retire_if_unused(old));
    assert!(!sched.has_live_io());
    assert_eq!(sched.in_flight_bytes(), 64);

    let third = sched.scope();
    let mut c = third.session();
    let next = c.submit(target, intent);
    third.flush(&mut c);
    issued.clear();
    assert_eq!(sched.take_reads(1, &mut issued), 0);
    sched.complete(
        old,
        Err(Arc::new(vortex_error::vortex_err!(
            "old generation cancelled"
        ))),
    );
    assert_eq!(sched.take_reads(1, &mut issued), 1);
    let bytes = BufferHandle::new_host(ByteBuffer::from(vec![9; 64]));
    sched.complete(issued[0].id, Ok(PhysicalReadResult::new(bytes, None)));
    let mut done = Vec::new();
    assert_eq!(c.poll_completions(&mut done), 1);
    assert_eq!(done[0].request_id, next);
    assert!(done[0].result.is_ok());
    assert_eq!(sched.in_flight_bytes(), 0);
}
