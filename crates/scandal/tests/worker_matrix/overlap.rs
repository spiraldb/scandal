//! Logical transport diagnostic. Each one-row visit needs exactly one page.
//! Hold completions until every live worker parks, then advance to the next
//! simulated completion. CPU work takes zero simulated time. Host issue and
//! simulated transfer occupancy say nothing about actual device concurrency.

use std::sync::Arc;

use parking_lot::Mutex;
use scandal::Waiter;
use scandal::budget::SegmentBudget;
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
    PhysicalRead, PhysicalReadResult, ReadTarget,
};
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorker, ScanWorkerProgress};
use scandal::plan::{Chunking, Plan};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use super::{DataPage, Host, ID};

const VISITS: u64 = 64;
const PAGE: u64 = 64 << 10;
const LIMITS: IoLimits = IoLimits::new(8 << 20, 8);
const PROFILE: ObjectLatencyProfile = ObjectLatencyProfile::new(30_000_000, 100 << 20);

enum State {
    Running,
    Parked(Waiter),
    Done,
}

impl State {
    fn runnable(&self) -> bool {
        match self {
            Self::Running => true,
            Self::Parked(waiter) => waiter.has_advanced(),
            Self::Done => false,
        }
    }
}

struct Transfer {
    read: PhysicalRead,
    end_ns: u64,
}

#[derive(Default)]
struct Timeline {
    workers: Vec<State>,
    pending: Vec<Transfer>,
    now_ns: u64,
    waves: usize,
    first_wave: usize,
    gets: usize,
    physical_bytes: usize,
    peak_credit: usize,
    peak_reads: usize,
    read_ns: u64,
    morsel_ns: u64,
    first_output_ns: Option<u64>,
}

struct Trial {
    io: Arc<IoScheduler>,
    stride: u64,
    label: String,
    objects: [ObjectId; 2],
    timeline: Mutex<Timeline>,
}

impl Trial {
    async fn drive(self: Arc<Self>, index: usize, mut worker: ScanWorker) -> Vec<ArrayRef> {
        let mut output = Vec::new();
        loop {
            let batch = match worker.step().expect("poll") {
                ScanWorkerProgress::Yield => continue,
                ScanWorkerProgress::Batch(batch) => Some(batch),
                ScanWorkerProgress::Compute(work) => {
                    worker
                        .complete(work.execute().expect("decode"))
                        .expect("publish");
                    continue;
                }
                ScanWorkerProgress::Blocked(waiter) => {
                    self.stop(index, State::Parked(waiter.clone()));
                    waiter.wait().await;
                    self.timeline.lock().workers[index] = State::Running;
                    continue;
                }
                ScanWorkerProgress::Done => {
                    drop(worker);
                    self.stop(index, State::Done);
                    return output;
                }
            };
            if let Some(batch) = batch {
                let mut timeline = self.timeline.lock();
                let now = timeline.now_ns;
                timeline.first_output_ns.get_or_insert(now);
                output.push(batch);
            }
        }
    }

    // A worker stays visibly runnable from wake until its next park. In
    // particular a wake racing waiter registration must not cost an RTT.
    fn stop(&self, index: usize, state: State) {
        let mut t = self.timeline.lock();
        t.workers[index] = state;
        while !t.workers.iter().any(State::runnable) {
            let parked = t
                .workers
                .iter()
                .filter(|s| matches!(s, State::Parked(_)))
                .count();
            if parked == 0 {
                break;
            }
            self.advance(&mut t, parked);
        }
    }

    fn advance(&self, t: &mut Timeline, parked: usize) {
        let mut issued = Vec::new();
        while self.io.take_reads(LIMITS.concurrency, &mut issued) != 0 {}
        if !issued.is_empty() {
            if t.waves == 0 {
                t.first_wave = issued.len();
            }
            t.waves += 1;
        }
        let starts = issued.len();
        t.gets += starts;
        for read in issued {
            let bytes = read.read.len();
            t.physical_bytes += bytes;
            let profile = self
                .io
                .latency_profile(read.object)
                .expect("registered object");
            let duration = profile.rtt_ns
                + (bytes as u64 * 1_000_000_000).div_ceil(profile.bandwidth_bytes_per_sec);
            t.pending.push(Transfer {
                read,
                end_ns: t.now_ns + duration,
            });
        }
        let end = t
            .pending
            .iter()
            .map(|x| x.end_ns)
            .min()
            .expect("parked without I/O");
        let io = self.io.resource_snapshot();
        let reads = io.in_flight_reads;
        let credit = io.in_flight_bytes;
        assert_eq!(t.pending.len(), reads);
        assert!(reads <= LIMITS.concurrency && credit <= LIMITS.in_flight_bytes);
        // No gap can be merged in this fixture. Adjacent physical extents
        // can span several morsels, each with a separate decode.
        let morsels = credit as u64 / PAGE;
        let elapsed = end - t.now_ns;
        t.read_ns += elapsed * reads as u64;
        t.morsel_ns += elapsed * morsels;
        t.peak_reads = t.peak_reads.max(reads);
        t.peak_credit = t.peak_credit.max(credit);
        let finishes = t.pending.iter().filter(|x| x.end_ns == end).count();
        println!(
            "interval,{},{},{end},{parked},{},{starts},{reads},{morsels},{credit},{finishes}",
            self.label, t.now_ns, io.queued_logical_reads
        );
        t.now_ns = end;
        for transfer in t.pending.extract_if(.., |x| x.end_ns == end) {
            let read = transfer.read;
            let ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } = read.read
            else {
                panic!("unexpected suffix");
            };
            assert_eq!(offset % self.stride, 0);
            assert_eq!(u64::from(len) % PAGE, 0);
            if self.stride != PAGE {
                assert_eq!(u64::from(len), PAGE);
            }
            let mut bytes = vec![0; read.read.len()];
            for (i, page) in bytes
                .chunks_mut(usize::try_from(PAGE).expect("page size"))
                .enumerate()
            {
                let id = u8::try_from(offset / self.stride + i as u64).expect("page id");
                assert_eq!(read.object, self.objects[usize::from(id % 2)]);
                page[0] = id;
            }
            let buffer = BufferHandle::new_host(ByteBuffer::from(bytes));
            self.io
                .complete(read.id, Ok(PhysicalReadResult::new(buffer, None)));
        }
    }

    fn scan<const N: u64>(
        io: &Arc<IoScheduler>,
        workers: usize,
        stride: u64,
        max: u64,
        peer_max: Option<u64>,
        limited: bool,
        page_bytes: u64,
    ) -> VortexResult<(Scan, [ObjectId; 2])> {
        let register = |name, limit, profile| {
            let spec = ObjectSpec::new(
                ObjectIdentity::named(name),
                io.limits().concurrency,
                (limit != 0).then_some(CoalesceConfig::new(0, limit)),
                Some(stride * N),
            )
            .with_latency_profile(profile);
            let object = io.register(spec);
            assert_eq!(io.latency_profile(object), Some(profile));
            object
        };
        let primary = register("mem://overlap", max, PROFILE);
        let peer = peer_max.map_or(primary, |limit| {
            register("mem://peer", limit, ObjectLatencyProfile::nvme())
        });
        let pages = (0..N)
            .map(|id| {
                let object = if id % 2 == 0 { primary } else { peer };
                let range =
                    ByteRead::range(id * stride, u32::try_from(page_bytes).expect("page size"));
                Arc::new(Plan::Leaf(Arc::new(DataPage(ReadTarget::new(
                    object, range,
                )))))
            })
            .collect();
        let plan = Plan::try_from_partitions(ID.clone(), pages)?;
        let query = ScanRequest::new(None, scandal::plan::Emit::project_all(&ID));
        let mut builder =
            Scan::builder_with_scheduler(plan, query, Arc::clone(io), ScanOrder::Unordered)?
                .with_expected_workers(workers)
                .with_chunking(Chunking::Aligned { max_rows: 1 });
        if limited {
            builder = builder.with_row_limit(1);
        }
        Ok((builder.start(), [primary, peer]))
    }

    fn run(
        host: Host,
        workers: usize,
        stride: u64,
        max: u64,
        peer_max: Option<u64>,
    ) -> VortexResult<(usize, usize)> {
        Self::run_with(host, workers, stride, max, peer_max, None)
    }

    fn run_with(
        host: Host,
        workers: usize,
        stride: u64,
        max: u64,
        peer_max: Option<u64>,
        budget: Option<SegmentBudget>,
    ) -> VortexResult<(usize, usize)> {
        let io = Arc::new(IoScheduler::new(LIMITS, budget));
        let (scan, objects) =
            Self::scan::<VISITS>(&io, workers, stride, max, peer_max, false, PAGE)?;
        let name = match host {
            Host::Fixed => "fixed",
            Host::Tokio => "tokio",
        };
        let trial = Arc::new(Self {
            io,
            stride,
            objects,
            label: match peer_max {
                Some(limit) => format!("{name},{workers},{stride},{max}+{limit}"),
                None => format!("{name},{workers},{stride},{max}"),
            },
            timeline: Mutex::new(Timeline {
                workers: (0..workers).map(|_| State::Running).collect(),
                ..Timeline::default()
            }),
        });
        let batches =
            host.drive_tasks((0..workers).map(|i| Arc::clone(&trial).drive(i, scan.worker())));
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut ids = Vec::new();
        for batch in batches {
            let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
            assert_eq!(array.as_slice::<u64>().len(), 1);
            ids.extend_from_slice(array.as_slice::<u64>());
        }
        ids.sort_unstable();
        assert!(ids.into_iter().eq(0..VISITS));
        let t = trial.timeline.lock();
        assert!(t.pending.is_empty());
        let drain = trial.io.resource_snapshot();
        assert_eq!(
            drain.queued_logical_reads + drain.in_flight_reads + drain.in_flight_bytes,
            0
        );
        let useful = VISITS * PAGE;
        assert_eq!(t.physical_bytes as u64, useful);
        assert!(max != 0 || t.gets as u64 == VISITS);
        let duration = t.now_ns as f64;
        println!(
            "overlap,{},{},{},{},{},{useful},{},{},{},{:.3},{:.3},{:.3}",
            trial.label,
            t.waves,
            t.first_output_ns.expect("first output"),
            t.now_ns,
            t.gets,
            t.physical_bytes,
            t.peak_credit,
            t.peak_reads,
            t.read_ns as f64 / duration,
            t.morsel_ns as f64 / duration,
            useful as f64 * 1e9 / duration,
        );
        Ok((t.first_wave, t.waves))
    }
}

#[test]
fn completing_tiny_reads_at_each_yield_cannot_delay_compute_until_eof() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::new(8 << 20, 512), None));
    let (scan, _) = Trial::scan::<512>(&io, 1, 1024, 0, None, false, 1)?;
    let mut worker = scan.worker();
    let mut issued = 0;
    for _ in 0..4 {
        match worker.step()? {
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                let mut reads = Vec::new();
                io.take_reads(512, &mut reads);
                issued += reads.len();
                assert!(issued <= 128, "admitted {issued} morsels without computing");
                for read in reads {
                    io.complete(
                        read.id,
                        Ok(PhysicalReadResult::new(
                            BufferHandle::new_host(ByteBuffer::zeroed(1)),
                            None,
                        )),
                    );
                }
            }
            ScanWorkerProgress::Compute(work) => {
                assert!(issued > 0);
                worker.complete(work.execute()?)?;
                return Ok(());
            }
            _ => panic!("expected blocked or compute"),
        }
    }
    panic!("worker did not schedule a ready visit")
}

#[test]
fn the_byte_share_can_cover_multiple_large_morsels() -> VortexResult<()> {
    for max in [0, 16 << 20] {
        let io = Arc::new(IoScheduler::new(LIMITS, None));
        let (scan, _) = Trial::scan::<VISITS>(&io, 1, 32 << 20, max, None, false, 2 << 20)?;
        let mut worker = scan.worker();
        assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
        let issued = io.issue_reads(None, 8);
        assert_eq!(issued.len(), 4);
        assert_eq!(io.in_flight_bytes(), LIMITS.in_flight_bytes);
        drop((worker, scan, issued));
        assert!(!io.needs_driver());
    }
    Ok(())
}

#[test]
fn one_physical_slot_can_merge_multiple_morsels() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::new(8 << 20, 1), None));
    let (scan, _) = Trial::scan::<VISITS>(&io, 1, PAGE, 4 * PAGE, None, false, PAGE)?;
    let mut worker = scan.worker();
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    let (read, ack) = io.issue_reads(None, 1).next().expect("first transfer");
    assert_eq!(read.read, ByteRead::range(0, 4 * 65536));
    drop((worker, scan, ack));
    assert!(!io.needs_driver());
    Ok(())
}

#[test]
fn repolling_a_limited_scan_cannot_stage_a_second_payload() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(LIMITS, None));
    let (scan, _) = Trial::scan::<VISITS>(&io, 1, 32 << 20, 0, None, true, PAGE)?;
    let mut worker = scan.worker();
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    let (read, ack) = io.issue_reads(None, 1).next().expect("first transfer");
    assert_eq!(read.read, ByteRead::range(0, 65536));
    for _ in 0..8 {
        assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
        assert_eq!(worker.dependencies().read_batch_count, 1);
        assert_eq!(io.issue_reads(None, 8).len(), 0);
    }
    drop((worker, scan, ack));
    assert!(!io.needs_driver());
    Ok(())
}

// No range can merge. A second request must reach the host before the
// first completion, even if the first visit has no coalescing policy.
// Swap the policies without changing which object has the shorter RTT.
#[test]
fn separated_morsels_overlap_independently_of_merge_policy() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        let run = |max, peer| Trial::run(host, 1, 32 << 20, max, peer);
        let single = run(0, None)?;
        assert!(single.0 >= 2);
        assert_eq!(single, run(PAGE, None)?);
        assert_eq!(single, run(16 * PAGE, None)?);
        let mixed = run(0, Some(16 * PAGE))?;
        assert!(mixed.0 >= 2);
        assert_eq!(mixed, run(16 * PAGE, Some(0))?);
    }
    Ok(())
}

#[test]
#[ignore = "manual logical I/O overlap diagnostic"]
fn disjoint_reads() -> VortexResult<()> {
    println!(
        "\ninterval,host,workers,stride,max_merge,start_ns,end_ns,parked,queued,issued,in_flight,visits,credit_bytes,completed_at_end"
    );
    println!(
        "overlap,host,workers,stride,max_merge,issue_waves,first_output_ns,drain_ns,gets,useful_bytes,physical_bytes,peak_credit_bytes,peak_reads,mean_reads,mean_visits,useful_Bps"
    );
    for host in [Host::Fixed, Host::Tokio] {
        for workers in [1, 8] {
            for (max, peer) in [(0, 16 * PAGE), (16 * PAGE, 0)] {
                Trial::run(host, workers, 32 << 20, max, Some(peer))?;
            }
            for stride in [32 << 20, PAGE] {
                for max in [0, PAGE, 4 * PAGE, 16 * PAGE, 8 << 20] {
                    Trial::run(host, workers, stride, max, None)?;
                }
            }
        }
    }
    Ok(())
}

pub(super) fn concurrent(host: Host, workers: usize, budget: SegmentBudget) -> VortexResult<usize> {
    let (_, waves) = Trial::run_with(host, workers, 32 << 20, 0, None, Some(budget))?;
    Ok(waves)
}
