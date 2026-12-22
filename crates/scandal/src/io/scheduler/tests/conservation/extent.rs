//! Compare backing lifetimes against an independent external ceiling.
use super::retirement::key;
use super::*;
use crate::cache::{
    CacheKey, CacheNamespace, CacheWriteJob, CacheWritePayload, CacheWriteSink, KvCacheStats,
};
use crate::io::ReadBatch;
use crate::plan::IoContext;
use vortex_array::{IntoArray, arrays::PrimitiveArray, validity::Validity};
use vortex_session::VortexSession;

#[test]
fn peer_waits_for_the_filled_slot_while_sibling_withdrawal_is_blocked() {
    let ledger = Ledger::new(8);
    let budget = SegmentBudget::new(32).with_accountant(ledger.clone());
    let scheduler = || Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget.clone())));
    let io = scheduler();
    let peer = scheduler();
    let scope = io.scope();
    let mut session = scope.session();
    let a = key(&io, "a", 8);
    let b = key(&io, "b", 8);
    let mut builder = ReadBatchBuilder::default();
    builder.add_fetch(a);
    builder.add_fetch(b);
    let batch = builder.submit_into(&mut session, FetchPriority::Normal);
    let sink = batch.sink();
    scope.flush(&mut session);
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ledger.read(8)));
    let other = if read.object == a.object { b } else { a };
    let shard = io.shard(other.object).unwrap();
    let mut waiting = ReadBatchBuilder::default();
    waiting.add_fetch(key(&peer, "c", 8));
    let next_scope = peer.scope();
    let next = next_scope.submit_batch(&mut next_scope.session(), waiting, FetchPriority::Normal);
    thread::scope(|threads| {
        let blocked = shard.sub_shards[shard.sub_shard_for_read(other.read)]
            .stripe_demand
            .lock();
        let retire = threads.spawn(move || drop(batch));
        while sink.is_live() {
            assert!(!retire.is_finished());
            thread::yield_now();
        }
        assert_eq!(ledger.charged(), 8);
        assert_eq!(peer.issue_reads(None, 1).len(), 0);
        assert!(!next.is_ready());
        drop(blocked);
    });
    assert_eq!(ledger.charged(), 0);
    let (_, ack) = peer.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ledger.read(8)));
    assert!(matches!(next.poll(), ReadBatchStep::Ready(Ok(_))));
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn short_prefix_still_serves_a_covered_late_join_through_aligned_admission() {
    let ledger = Ledger::new(8);
    let budget = SegmentBudget::new(32).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let scope = io.scope();
    let mut session = scope.session();
    let file = io.register(ObjectSpec::object_storage("prefix", Some(8)));
    let target = ReadTarget::new(file, ByteRead::range(0, 4));
    let _ = session.submit(
        ReadTarget::new(file, ByteRead::range(4, 4)),
        IoIntent::Hint(ReadHint::Announce),
    );
    let original = ReadBatch::subscribe_at(
        &mut session,
        target,
        MemoryPlacement::Host,
        FetchPriority::Normal,
    );
    scope.flush(&mut session);
    let mut cx = IoContext::new(&scope, &mut session);
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read.len(), 8);
    let align = Alignment::new(16);
    let mut late = cx.submit_fetch([target.with_alignment(align)], FetchPriority::Normal);
    let bytes = ByteBuffer::copy_from_preferred_aligned([4; 5], align, None).slice_unaligned(1..);
    ack.complete(Ok(PhysicalReadResult::new(
        BufferHandle::new_host(bytes),
        None,
    )));
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read.len(), 4);
    assert_eq!(read.read.alignment(), align);
    ack.complete(Ok(PhysicalReadResult::new(
        BufferHandle::new_host(ByteBuffer::copy_from_aligned([4; 4], align)),
        None,
    )));
    assert!(matches!(original.poll(), ReadBatchStep::Ready(Ok(_))));
    assert!(matches!(late.poll(), ReadBatchStep::Ready(Ok(v)) if v[0].is_aligned_to(align)));
    drop(late);
    drop(scope);
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn an_inbox_cannot_inherit_inflated_backing_from_a_cache_hit() {
    for slab in [false, true] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(64).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget)));
        let scope = io.scope();
        let obj = io.register(ObjectSpec::nvme("cache", Some(8)));
        let first = ReadTarget::new(obj, ByteRead::range(0, 4));
        let second = ReadTarget::new(obj, ByteRead::range(4, 4));
        let mut session = scope.session();
        let _ = session.submit(second, IoIntent::Hint(ReadHint::Announce));
        let mut b = ReadBatchBuilder::default();
        b.add_fetch_retained(first, slab);
        b.add_fetch_retained(second, true);
        let mut warm = IoContext::new(&scope, &mut session).submit_batch(b, FetchPriority::Normal);
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(read.read.len(), 8);
        ack.complete(Ok(ledger.read(8)));
        assert!(matches!(warm.poll(), ReadBatchStep::Ready(Ok(_))));
        drop(warm);
        assert_eq!(ledger.charged(), 8);
        let client = io.scope();
        let mut inbox = client.session();
        for target in [second, key(&io, "other", 4)] {
            let _ = inbox.submit(target, IoIntent::Fetch(FetchPriority::Normal));
        }
        client.flush(&mut inbox);
        let mut out = Vec::new();
        assert_eq!(inbox.poll_completions(&mut out), 0);
        for _ in 0..2 {
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            assert_eq!(read.read.len(), 4);
            ack.complete(Ok(ledger.read(4)));
        }
        assert_eq!(inbox.poll_completions(&mut out), 2);
        assert!(out.iter().all(|done| done.result.is_ok()));
        drop((out, scope, client));
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn a_direct_batch_pays_for_coverage_even_with_duplicates_and_overlaps() {
    for gap in [false, true] {
        let ledger = Ledger::new(12);
        let budget = SegmentBudget::new(32).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
        let scope = io.scope();
        let file = io.register(ObjectSpec::object_storage("dense", Some(8)));
        let mut reads = ReadBatchBuilder::default();
        for at in [0, 0, if gap { 2 } else { 4 }] {
            reads.add_fetch(ReadTarget::new(file, ByteRead::range(at, 4)));
        }
        reads.add_announce(ReadTarget::new(file, ByteRead::range(6, 2)));
        let batch = scope.submit_batch(&mut scope.session(), reads, FetchPriority::Normal);
        let issued = io.issue_reads(None, 2);
        assert_eq!(issued.len(), 1);
        for (read, ack) in issued {
            assert_eq!(read.read.len(), if gap { 6 } else { 8 });
            ack.complete(Ok(ledger.read(read.read.len())));
        }
        assert!(matches!(batch.poll(),ReadBatchStep::Ready(Ok(v)) if v.len()==3));
        drop(scope);
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn a_format_can_keep_its_first_result_while_reading_the_second() {
    let ledger = Ledger::new(8);
    let budget = SegmentBudget::new(16).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let scope = io.scope();
    let mut session = scope.session();
    let mut cx = IoContext::new(&scope, &mut session);
    let file = io.register(ObjectSpec::object_storage("format", Some(8)));
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(file, ByteRead::range(0, 4)));
    b.add_announce(ReadTarget::new(file, ByteRead::range(4, 4)));
    let mut batch = cx.submit_batch(b, FetchPriority::Normal);
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read.len(), 4);
    ack.complete(Ok(ledger.read(4)));
    let ReadBatchStep::Ready(Ok(first)) = batch.poll() else {
        panic!("first read")
    };
    let mut second = cx.submit_fetch([key(&io, "second", 4)], FetchPriority::Normal);
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read.len(), 4);
    ack.complete(Ok(ledger.read(4)));
    assert_eq!(ledger.charged(), 8);
    assert!(matches!(second.poll(), ReadBatchStep::Ready(Ok(_))));
    drop(first);
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn a_late_optional_alias_cannot_force_reissue_or_export_a_larger_slab() {
    let ledger = Ledger::new(8);
    let budget = SegmentBudget::new(32).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let scope = io.scope();
    let file = io.register(ObjectSpec::object_storage("dense", Some(8)));
    let first = ReadTarget::new(file, ByteRead::range(0, 4));
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(first);
    b.add_fetch(ReadTarget::new(file, ByteRead::range(4, 4)));
    let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read.len(), 8);
    let optional = scope.speculative_child();
    let mut inbox = optional.session();
    let _ = inbox.submit(first, IoIntent::Fetch(FetchPriority::Normal));
    let mut listener = ReadBatchBuilder::default();
    listener.add_fetch_retained(first, true);
    let retained = optional.submit_batch(&mut optional.session(), listener, FetchPriority::Normal);
    optional.flush(&mut inbox);
    ack.complete(Ok(ledger.read(8)));
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
    let mut out = Vec::new();
    assert_eq!(inbox.poll_completions(&mut out), 1);
    assert!(out[0].result.is_err());
    assert!(matches!(retained.poll(), ReadBatchStep::Ready(Err(_))));
    assert_eq!(io.resource_snapshot().reclaimable_host_bytes, 0);
    assert!(!io.has_pending_io());
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn a_queued_cache_write_cannot_pin_the_input_of_another_read() {
    for raw in [false, true] {
        let ledger = Ledger::new(64);
        let budget = SegmentBudget::new(64).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
        let scope = io.scope();
        let sink = CacheWriteSink::new(1, 4096);
        let stats = KvCacheStats::new();
        let get = |name| {
            let mut b = ReadBatchBuilder::default();
            b.add_fetch(key(&io, name, 64));
            let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
            let (_, ack) = io.issue_reads(None, 1).next().unwrap();
            ack.complete(Ok(ledger.read(64)));
            let ReadBatchStep::Ready(Ok(mut parts)) = batch.poll() else {
                panic!("expected input")
            };
            parts.pop().unwrap().unwrap_host()
        };
        let input = get("first").slice_unaligned(0..8);
        let payload = if raw {
            CacheWritePayload::Raw(input)
        } else {
            let session = VortexSession::empty();
            vortex_array::initialize(&session);
            CacheWritePayload::Array {
                array: PrimitiveArray::new(input, Validity::NonNullable).into_array(),
                session,
            }
        };
        assert_eq!(ledger.charged(), 64);
        let job = CacheWriteJob::new(
            CacheKey::new(CacheNamespace::ScanResult, [1; 32]),
            payload,
            None,
            0,
        );
        assert!(sink.try_enqueue(job, &stats));
        assert_eq!(ledger.charged(), 0);
        assert_eq!(get("next").len(), 64);
        assert_eq!(sink.pending_jobs(), 1);
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn a_late_batch_cannot_spend_an_uncovered_slot_twice() {
    let ledger = Ledger::new(8);
    let pool = SegmentBudget::new(32).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool)));
    let obj = io.register(ObjectSpec::object_storage("late", Some(8)));
    let scope = io.scope();
    let mut hints = scope.session();
    let mut b = ReadBatchBuilder::default();
    for at in [0, 4] {
        let target = ReadTarget::new(obj, ByteRead::range(at, 4));
        let _ = hints.submit(target, IoIntent::Hint(ReadHint::Prefetch));
        b.add_fetch(target);
    }
    scope.flush(&mut hints);
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read.len(), 8);
    let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
    ack.complete(Ok(ledger.read(4)));
    assert_eq!(ledger.charged(), 0);
    let reads = io.issue_reads(None, 2);
    assert_eq!(reads.len(), 2);
    for (read, ack) in reads {
        assert_eq!(read.read.len(), 4);
        ack.complete(Ok(ledger.read(4)));
    }
    assert!(matches!(batch.poll(),ReadBatchStep::Ready(Ok(v)) if v.len()==2));
    drop(scope);
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn a_malformed_transfer_cannot_export_its_backing_to_a_weaker_late_join() {
    let ledger = Ledger::new(8);
    let pool = SegmentBudget::new(32).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool)));
    let obj = io.register(ObjectSpec::object_storage("malformed", Some(8)));
    let scope = io.scope();
    let align = Alignment::new(4);
    let mut b = ReadBatchBuilder::default();
    for at in [0, 4] {
        b.add_fetch(ReadTarget::new(obj, ByteRead::range_aligned(at, 4, align)));
    }
    let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read.len(), 8);
    let mut late = scope.session();
    let _ = late.submit(
        ReadTarget::new(obj, ByteRead::range(0, 4)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    scope.flush(&mut late);
    let host = ByteBuffer::copy_from_preferred_aligned([0; 9], align, None).slice_unaligned(1..);
    ack.complete(Ok(PhysicalReadResult::new(
        BufferHandle::new_host(host),
        None,
    )));
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
    let mut out = Vec::new();
    assert_eq!(late.poll_completions(&mut out), 1);
    assert!(out[0].result.is_err());
    assert_eq!(ledger.charged(), 0);
    assert!(!io.has_pending_io());
}

#[test]
fn bounded_host_coalescing_skips_misaligned_and_preserves_dense_prefix() {
    // 1. `reserves_host_io() == true` without an external accountant: a single misaligned
    //    member must be skipped rather than aborting the aligned neighbors back to 1 read.
    let budget = SegmentBudget::new(1 << 20).with_host_io_reservation(true);
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let obj = io.register(ObjectSpec::object_storage("mixed_align", Some(4096)));
    let scope = io.scope();
    let mut sess = scope.session();
    let mut b1 = ReadBatchBuilder::default();
    b1.add_fetch(ReadTarget::new(
        obj,
        ByteRead::range_aligned(0, 64, Alignment::new(8)),
    ));
    let mut b2 = ReadBatchBuilder::default();
    b2.add_fetch(ReadTarget::new(
        obj,
        ByteRead::range_aligned(68, 64, Alignment::new(8)),
    ));
    let mut b3 = ReadBatchBuilder::default();
    b3.add_fetch(ReadTarget::new(
        obj,
        ByteRead::range_aligned(256, 64, Alignment::new(8)),
    ));
    let r1 = scope.submit_batch(&mut sess, b1, FetchPriority::Normal);
    let r2 = scope.submit_batch(&mut sess, b2, FetchPriority::Normal);
    let r3 = scope.submit_batch(&mut sess, b3, FetchPriority::Normal);
    let mut lens = Vec::new();
    for (read, ack) in io.issue_reads(None, 4) {
        lens.push((
            read.read.response_range(None).unwrap(),
            read.read.alignment(),
        ));
        let bytes = ByteBuffer::copy_from_aligned(vec![1; read.read.len()], read.read.alignment());
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(bytes),
            None,
        )));
    }
    // `0..64` and `256..320` coalesce across the gap into `0..320`, while misaligned `68..132`
    // runs separately instead of aborting `0..64` + `256..320` back to 3 uncoalesced reads.
    assert_eq!(
        lens.len(),
        2,
        "expected coalesced aligned pair + isolated misaligned read: {lens:?}"
    );
    assert!(lens.iter().any(|(r, _)| *r == (0..320)));
    assert!(lens.iter().any(|(r, _)| *r == (68..132)));
    for batch in [r1, r2, r3] {
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
    }

    // 2. Hard `HostMemoryAccountant`: a gap after a dense prefix within one `ReadBatch`
    //    preserves coalescing of the dense prefix instead of aborting to 3 reads.
    let ledger = Ledger::new(64 * 1024);
    let pool = SegmentBudget::new(64 * 1024).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool)));
    let obj = io.register(ObjectSpec::object_storage("hard_gap", Some(32 * 1024)));
    let scope = io.scope();
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 4096)));
    b.add_fetch(ReadTarget::new(obj, ByteRead::range(4096, 4096)));
    b.add_fetch(ReadTarget::new(obj, ByteRead::range(16384, 4096)));
    let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
    let mut spans = Vec::new();
    for (read, ack) in io.issue_reads(None, 4) {
        spans.push(read.read.response_range(None).unwrap());
        ack.complete(Ok(ledger.read(read.read.len())));
    }
    assert_eq!(spans, vec![0..8192, 16384..20480]);
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(v)) if v.len() == 3));
    drop(scope);
    assert_eq!(ledger.charged(), 0);
}
