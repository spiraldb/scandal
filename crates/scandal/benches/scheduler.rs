//! Tier-0 Divan microbenchmarks for `IoScheduler`, `ReadBatch`, `SegmentBudget`, and `OrderBuffer`.

use std::alloc::System;
use std::hint::black_box;
use std::sync::Arc;

use divan::AllocProfiler;
use scandal::budget::{BudgetIntent, CacheKey, PioneerKey, SegmentBudget};
use scandal::io::{
    ByteRead, CoalesceConfig, IoIntent, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec,
    Priority, ReadBatchBuilder, ReadResult, ReadTarget,
};
use scandal::kernel::Cursor;
use scandal::SeekGranularity;
use scandal::sync::{FlightAcquire, FlightPoll, FlightTable, OrderBuffer};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

#[global_allocator]
static ALLOC: AllocProfiler<System> = AllocProfiler::system();

fn main() {
    divan::main();
}

#[divan::bench(args = [16, 64, 256], sample_count = 5, sample_size = 16)]
fn io_scheduler_coalesce_and_complete(bencher: divan::Bencher, ranges: usize) {
    let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("s3://bench/data.vortex"),
        64,
        Some(CoalesceConfig::object_store()),
        Some(128 * 1024 * 1024),
    ));
    let scope = sched.scope();
    let mut session = sched.session(&scope);
    let mut phys_buf = Vec::with_capacity(8);
    let mut comp_buf = Vec::with_capacity(ranges);
    let backing = BufferHandle::new_host(ByteBuffer::zeroed(16 * 1024 * 1024));

    bencher.bench_local(|| {
        phys_buf.clear();
        comp_buf.clear();

        for i in 0..ranges {
            let offset = (i as u64) * 32 * 1024;
            let intent = if i % 2 == 0 {
                IoIntent::Fetch(Priority::Demand)
            } else {
                IoIntent::Announce
            };
            let _ = session.submit(
                ReadTarget::new(obj, ByteRead::range(offset, 4096)),
                intent,
            );
        }

        sched.flush(&mut session, Some(&scope));
        let taken = sched.take_reads(8, &mut phys_buf);
        for p in phys_buf.drain(..) {
            let slice = backing.slice(0..p.read.len());
            sched.complete(p.id, Ok(ReadResult::new(slice, None)));
        }
        let delivered = session.poll_completions(&mut comp_buf);
        black_box((taken, delivered))
    });
}

#[divan::bench(args = [64, 512, 5000], sample_count = 5, sample_size = 8)]
fn read_batch_wide_columns_o1_wake(bencher: divan::Bencher, cols: usize) {
    let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("s3://bench/wide.vortex"),
        5_000,
        Some(CoalesceConfig::object_store()),
        Some(512 * 1024 * 1024),
    ));
    let scope = sched.scope();
    let mut session = sched.session(&scope);
    let mut phys_buf = Vec::with_capacity(64);
    let backing = BufferHandle::new_host(ByteBuffer::zeroed(16 * 1024 * 1024));

    bencher.bench_local(|| {
        phys_buf.clear();
        let mut builder = ReadBatchBuilder::with_capacity(cols);
        for c in 0..cols {
            let _ = builder.add_fetch(ReadTarget::new(
                obj,
                ByteRead::range((c as u64) * 4096, 512),
            ));
        }
        let batch = session.submit_batch(builder, Priority::Demand);
        sched.flush(&mut session, Some(&scope));

        let _ = sched.take_reads(64, &mut phys_buf);
        for p in phys_buf.drain(..) {
            let slice = backing.slice(0..p.read.len());
            sched.complete(p.id, Ok(ReadResult::new(slice, None)));
        }

        black_box(batch.poll())
    });
}

#[divan::bench(sample_count = 5, sample_size = 64)]
fn segment_budget_acquire_cache_hit(bencher: divan::Bencher) {
    let budget = SegmentBudget::new(64 * 1024 * 1024);
    let key = CacheKey::segment(1, 0, 4096);
    budget.cache_put(
        key,
        BufferHandle::new_host(ByteBuffer::zeroed(4096)),
        4096,
    );
    let pioneer = PioneerKey::new(0, 0, 0);

    bencher.bench_local(|| {
        let permit = budget.try_acquire(black_box(65_536), BudgetIntent::Demand(pioneer));
        let cached = budget.cache_get(black_box(&key));
        black_box((permit, cached))
    });
}

#[divan::bench(args = [64, 256], sample_count = 5, sample_size = 32)]
fn order_buffer_out_of_order_intervals(bencher: divan::Bencher, spans: u64) {
    bencher.bench_local(|| {
        let buf: OrderBuffer<u64> = OrderBuffer::new(spans * 1024, None);
        let mut guards: Vec<_> = (0..spans)
            .map(|i| buf.guard((i * 1024)..((i + 1) * 1024)))
            .collect();

        // Complete in reverse order with interleaved 0-row pruned drops!
        while let Some(g) = guards.pop() {
            let start = g.range().start;
            if (start / 1024) % 4 == 0 {
                drop(g);
            } else {
                g.emit_batch(1024, start, 0);
            }
        }

        let mut drained = 0u64;
        while let scandal::sync::OrderedStep::Batch { emitted_rows, .. } = buf.pop_next() {
            drained += emitted_rows;
        }
        black_box(drained)
    });
}

#[divan::bench(args = [1, 2, 4, 8, 16], sample_count = 5, sample_size = 16)]
fn multithreaded_scheduler_budget_scaling(bencher: divan::Bencher, threads: usize) {
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, Ordering};

    let budget = SegmentBudget::new(128 * 1024 * 1024);
    let sched = Arc::new(IoScheduler::new(
        IoLimits::new(128 * 1024 * 1024, 256),
        Some(budget.clone()),
    ));
    let mut objects = Vec::with_capacity(threads);
    for t in 0..threads {
        objects.push(sched.register(ObjectSpec::new(
            ObjectIdentity::named(format!("nvme://shard-{t}.vortex")),
            32,
            Some(CoalesceConfig::nvme()),
            Some(64 * 1024 * 1024),
        )));
    }
    let backing = BufferHandle::new_host(ByteBuffer::zeroed(2 * 1024 * 1024));
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let end_barrier = Arc::new(Barrier::new(threads + 1));
    let shutdown = Arc::new(AtomicBool::new(false));
    let flight_table: FlightTable<u32, u64> = FlightTable::new();
    let shared_cursor = Arc::new(Cursor::new(0, 1_000_000, SeekGranularity::Row));

    let mut handles = Vec::with_capacity(threads);
    for (t, &obj) in objects.iter().enumerate() {
        let sched_ref = Arc::clone(&sched);
        let budget_ref = budget.clone();
        let backing_ref = backing.clone();
        let sb = Arc::clone(&start_barrier);
        let eb = Arc::clone(&end_barrier);
        let stop = Arc::clone(&shutdown);
        let flights = flight_table.clone();
        let cursor_ref = Arc::clone(&shared_cursor);

        handles.push(std::thread::spawn(move || {
            let scope = sched_ref.scope();
            let mut session = sched_ref.session(&scope);
            let mut phys = Vec::with_capacity(16);
            let mut comps = Vec::with_capacity(32);
            let pioneer = PioneerKey::new((t as u64) * 10_000, 0, t as u32);
            let mut epoch = 0u32;

            loop {
                sb.wait();
                if stop.load(Ordering::Acquire) {
                    break;
                }
                epoch = epoch.wrapping_add(1);

                // Contend on shared FlightTable + shared single-AtomicU64 Cursor!
                let flight_key = (epoch << 2) | ((t % 4) as u32);
                match flights.acquire(flight_key) {
                    FlightAcquire::Leader(leader) => leader.complete(Ok(42)),
                    FlightAcquire::Joined(mut ticket) => loop {
                        match ticket.poll() {
                            FlightPoll::Ready(_) => break,
                            FlightPoll::Promoted(leader) => {
                                leader.complete(Ok(42));
                                break;
                            }
                            FlightPoll::Pending(_) => std::thread::yield_now(),
                        }
                    },
                    FlightAcquire::Hit(_) => {}
                }

                for step in 0..16u64 {
                    let _ = cursor_ref.claim_next();
                    if step == 8 {
                        let _ = cursor_ref.try_split();
                    }
                    let permit = budget_ref.try_acquire(65_536, BudgetIntent::Demand(pioneer));
                    let _ = session.submit(
                        ReadTarget::new(obj, ByteRead::range(step * 65_536, 4096)),
                        IoIntent::Fetch(Priority::Demand),
                    );
                    let _ = session.submit(
                        ReadTarget::new(obj, ByteRead::range(step * 65_536 + 8192, 4096)),
                        IoIntent::Announce,
                    );
                    sched_ref.flush(&mut session, Some(&scope));
                    let _ = sched_ref.take_reads(8, &mut phys);
                    for p in phys.drain(..) {
                        let slice = backing_ref.slice(0..p.read.len());
                        sched_ref.complete(p.id, Ok(ReadResult::new(slice, None)));
                    }
                    let _ = session.poll_completions(&mut comps);
                    comps.clear();
                    drop(permit);
                }

                eb.wait();
            }
        }));
    }

    bencher.bench_local(|| {
        start_barrier.wait();
        end_barrier.wait();
    });

    shutdown.store(true, Ordering::Release);
    start_barrier.wait();
    for h in handles {
        let _ = h.join();
    }
}
