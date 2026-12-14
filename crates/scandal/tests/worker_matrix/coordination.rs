//! Isolate an idle peer polling and withdrawing a pull on a quiescent scan.
//! Only the cold drain uses the named host. The timed loop is synchronous.
//! scripts/paired.py --prefix park --keys metered,inactive,parked,batches,owners \
//!   --metric ns -- --ignored --exact coordination::park_matrix --nocapture

use std::env;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use scandal::Waiter;
use scandal::budget::{HostMemoryAccountant, SegmentBudget};
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec,
    PhysicalReadResult, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorker, ScanWorkerProgress};
use scandal::plan::{Chunking, Plan};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use super::{DataPage, Host, ID, Rendezvous, collect};

#[derive(Debug, Default)]
struct HostBytes(AtomicUsize);

impl HostMemoryAccountant for HostBytes {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        self.0.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        assert!(self.0.fetch_sub(bytes, Ordering::Relaxed) >= bytes);
    }
}

fn park(worker: &mut ScanWorker) -> VortexResult<Waiter> {
    let ScanWorkerProgress::Blocked(wait) = worker.step()? else {
        panic!("unexpected progress with all reads withheld");
    };
    assert!(!wait.has_advanced(), "cooperative yield during park trial");
    Ok(wait)
}

// Linux per-thread runtime and runnable delay, both in ns. Sampling brackets
// the wall timer, so these deltas also include the cost of reading schedstat.
fn schedstat() -> Option<(u64, u64)> {
    let stats = fs::read_to_string("/proc/thread-self/schedstat").ok()?;
    let mut fields = stats.split_whitespace();
    Some((fields.next()?.parse().ok()?, fields.next()?.parse().ok()?))
}

struct Trial {
    metered: bool,
    inactive: usize,
    parked: usize,
    batches: usize,
    owners: usize,
}

impl Trial {
    fn run(&self, drain: Host, parks: usize) -> VortexResult<()> {
        let Self {
            metered,
            inactive,
            parked,
            batches,
            owners,
        } = *self;
        let bytes = Arc::new(HostBytes::default());
        // With one pending page per owner the 75% speculative ceiling
        // leaves less than one more minimum morsel per worker.
        let limit = if owners > 1 { 4096 * batches } else { 64 << 20 };
        let mut budget = SegmentBudget::new(limit);
        if metered {
            budget = budget.with_accountant(Arc::<HostBytes>::clone(&bytes));
        }
        let io = Arc::new(IoScheduler::new(IoLimits::object_storage(), Some(budget)));
        // Leave a one-byte gap between pages so each issued read has one
        // completion. Allow the owner to admit the full pipeline up front.
        let object = io.register(ObjectSpec::new(
            ObjectIdentity::named("mem://park"),
            128,
            Some(CoalesceConfig::new(0, 1 << 20)),
            Some(2 * batches as u64),
        ));
        let pages = (0..batches)
            .map(|id| {
                let target = ReadTarget::new(object, ByteRead::range(2 * id as u64, 1));
                Arc::new(Plan::Leaf(Arc::new(DataPage(target))))
            })
            .collect();
        let plan = Plan::try_from_partitions(ID.clone(), pages)?;
        let query = ScanRequest::new(None, scandal::plan::Emit::project_all(&ID));
        let scan =
            Scan::builder_with_scheduler(plan, query, Arc::clone(&io), ScanOrder::Unordered)?
                .with_expected_workers(owners)
                .with_chunking(Chunking::Aligned { max_rows: 1 })
                .start();
        let mut workers: Vec<_> = (0..owners).map(|_| scan.worker()).collect();
        let publish_start = Instant::now();
        for worker in &mut workers {
            drop(park(worker)?);
            assert_eq!(worker.dependencies().read_batch_count, batches / owners);
        }
        let publish = publish_start.elapsed().as_nanos();
        // Later publications can wake the first owners. Re-park all owners
        // only after the final deque has its share of pending input.
        let mut live = Vec::new();
        for mut worker in workers {
            worker.pause();
            let wait = park(&mut worker)?;
            live.push((worker, wait));
        }
        let idle: Vec<_> = (0..inactive).map(|_| scan.worker()).collect();
        for _ in 0..parked {
            let mut worker = scan.worker();
            let wait = park(&mut worker)?;
            live.push((worker, wait));
        }
        let mut probe = scan.worker();

        for _ in 0..parks.min(64) {
            drop(park(&mut probe)?);
            probe.pause();
        }
        assert!(live.iter().all(|(_, w)| !w.has_advanced()));
        let before = schedstat();
        let start = Instant::now();
        for _ in 0..parks {
            drop(park(&mut probe)?);
            probe.pause();
        }
        let elapsed = start.elapsed().as_nanos();
        let after = schedstat();
        let (cpu, delay) = match before.zip(after) {
            Some(((c0, d0), (c1, d1))) => ((c1 - c0).to_string(), (d1 - d0).to_string()),
            None => (String::new(), String::new()),
        };

        let wait = park(&mut probe)?;
        live.push((probe, wait));
        assert!(live.iter().all(|(_, w)| !w.has_advanced()));
        assert_eq!(live[0].0.dependencies().read_batch_count, batches / owners);
        let queued = io.resource_snapshot().queued_logical_reads;
        assert_eq!(queued, batches);

        // No new poll until completion wakes an existing wait. Count the
        // fan-out of the first completion separately from the full drain.
        let mut reads = Vec::new();
        let start = Instant::now();
        assert_eq!(io.take_reads(batches, &mut reads), batches);
        let admit = start.elapsed().as_nanos();
        let submitted = io.resource_snapshot().in_flight_reads;
        assert_eq!(submitted, batches);
        let reserved = bytes.0.load(Ordering::Relaxed);
        if metered {
            assert!(reserved >= batches, "host reservations can round up");
        } else {
            assert_eq!(reserved, 0);
        }
        let mut first_wakes = 0;
        let start = Instant::now();
        for (i, read) in reads.into_iter().enumerate() {
            let ByteRead::Range {
                byte_offset: offset,
                len_bytes: 1,
                ..
            } = read.read
            else {
                panic!("expected a single page");
            };
            let id = u8::try_from(offset / 2).expect("page id");
            let buffer = BufferHandle::new_host(ByteBuffer::from(vec![id]));
            io.complete(read.id, Ok(PhysicalReadResult::new(buffer, None)));
            if i == 0 {
                first_wakes = live.iter().filter(|(_, w)| w.has_advanced()).count();
                assert!(first_wakes > 0);
            }
        }
        let settle = start.elapsed().as_nanos();
        let output = drain.drive_tasks(live.into_iter().map(|(worker, wait)| async move {
            wait.wait().await;
            collect(worker, Rendezvous::Solo).await
        }));
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut ids = Vec::new();
        for batch in output {
            ids.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
        }
        ids.sort_unstable();
        assert!(ids.into_iter().eq(0..batches as u64));
        assert!(scan.shared_work_exhausted());
        let end = io.resource_snapshot();
        assert_eq!(
            end.queued_logical_reads + end.in_flight_reads + end.in_flight_bytes,
            0
        );
        drop(idle);
        drop(scan);
        drop(io);
        assert_eq!(bytes.0.load(Ordering::Relaxed), 0);

        let host = match drain {
            Host::Fixed => "fixed",
            Host::Tokio => "tokio",
        };
        println!(
            "park,{metered},{inactive},{parked},{batches},{owners},{host},{parks},{queued},{submitted},{reserved},{first_wakes},{publish},{admit},{settle},{cpu},{delay},{elapsed},{:.3}",
            elapsed as f64 / parks as f64
        );
        Ok(())
    }
}

#[test]
#[ignore = "manual blocked worker coordination control"]
fn park_matrix() -> VortexResult<()> {
    println!(
        "\npark,metered,inactive,parked,batches,owners,drain_host,parks,queued,submitted,reserved_bytes,first_wakes,publish_ns,admit_ns,settle_ns,cpu_ns,runqueue_ns,total_ns,ns"
    );
    let repeats =
        env::var("SCANDAL_REPEATS").map_or(1, |n| n.parse::<usize>().expect("nonnegative count"));
    let parks =
        env::var("SCANDAL_PARKS").map_or(4096, |n| n.parse::<usize>().expect("nonnegative count"));
    assert!(parks > 0);
    for _ in 0..repeats {
        for drain in [Host::Fixed, Host::Tokio] {
            for metered in [false, true] {
                for inactive in [0, 64] {
                    for parked in [0, 8] {
                        for (batches, owners) in [(1, 1), (8, 1), (32, 1), (8, 8)] {
                            Trial {
                                metered,
                                inactive,
                                parked,
                                batches,
                                owners,
                            }
                            .run(drain, parks)?;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "manual simultaneous publication and parking diagnostic"]
fn concurrent_pulls() -> VortexResult<()> {
    println!("\ncycle,host,metered,workers,waves,ns");
    for _ in 0..12 {
        for host in [Host::Fixed, Host::Tokio] {
            let name = match host {
                Host::Fixed => "fixed",
                Host::Tokio => "tokio",
            };
            for metered in [false, true] {
                for workers in [1, 8, 16] {
                    let bytes = Arc::new(HostBytes::default());
                    let mut budget = SegmentBudget::new(64 << 20);
                    if metered {
                        budget = budget
                            .with_accountant(Arc::clone(&bytes) as Arc<dyn HostMemoryAccountant>);
                    }
                    let start = Instant::now();
                    let waves = super::overlap::concurrent(host, workers, budget)?;
                    let ns = start.elapsed().as_nanos();
                    assert_eq!(bytes.0.load(Ordering::Relaxed), 0);
                    println!("cycle,{name},{metered},{workers},{waves},{ns}");
                }
            }
        }
    }
    Ok(())
}
