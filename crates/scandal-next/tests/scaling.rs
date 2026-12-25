//! A scan over data in memory on real threads, against a loop that decodes the same leaves directly.
//!
//! `MALLOC_MMAP_THRESHOLD_=1000000000 MALLOC_TRIM_THRESHOLD_=100000000000 cargo test --release -p scandal-next --test scaling -- --nocapture --ignored`
//!
//! Without the variables glibc returns large buffers to the system, and both sides mostly measure
//! page faults.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

use parking_lot::{Condvar, Mutex};
use scandal::plan::FieldOrdinal;
use scandal_next::condition::Conditions;
use scandal_next::plan::*;
use scandal_next::scan::*;
use smallvec::smallvec;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_mask::Mask;

const COLUMNS: usize = 4;
const NAMES: [&str; COLUMNS] = ["a", "b", "c", "d"];
const ROWS: u64 = 16 << 20;
const REPEATS: usize = 9;

/// Four-byte offsets from a base. Opening widens them.
struct Packed;

impl Codec for Packed {
    fn open(&self, _: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let values: Vec<i64> = inputs.bytes(0).chunks_exact(4).map(|v| 1_000_000 + i64::from(u32::from_le_bytes(v.try_into().unwrap()))).collect();
        let weight = values.len() * 8;
        Ok(Step::Ready(Arc::new(values), weight))
    }
    fn decode(&self, run: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = Vec::with_capacity(run.iter().map(|piece| piece.mask.true_count()).sum());
        for piece in run {
            let values = &piece.opened.downcast_ref::<Vec<i64>>().unwrap()[piece.rows.start as usize..piece.rows.end as usize];
            assert!(piece.mask.all_true());
            out.extend_from_slice(values);
        }
        Ok(PrimitiveArray::from_iter(out).into_array())
    }
}

fn int() -> DType { DType::Primitive(PType::I64, Nullability::NonNullable) }
fn root() -> DType { DType::Struct(StructFields::new(NAMES.into(), vec![int(); COLUMNS]), Nullability::NonNullable) }

fn ends(rows: u64, size: u64) -> Arc<[u64]> { (1..=rows / size).map(|i| i * size).collect() }

/// Row groups of pages, built when visited.
fn plan(group: u64, page: u64) -> Arc<Plan> {
    let codec: Arc<dyn Codec> = Arc::new(Packed);
    let groups = Children::new(move |g| {
        let codec = Arc::clone(&codec);
        let fields = Children::new(move |field| {
            let codec = Arc::clone(&codec);
            let pages = Children::new(move |p| {
                let row = g as u64 * group + p as u64 * page;
                let span = Span { object: field as u32, offset: row * 4, len: page as u32 * 4 };
                Ok(Arc::new(Plan::leaf(page, int(), Leaf { part: p as u32, inputs: smallvec![Need::Bytes(span)], likely: smallvec![], codec: Arc::clone(&codec) })))
            });
            Ok(Arc::new(Plan::concat(int(), ends(group, page), pages)))
        });
        Ok(Arc::new(Plan::structure(group, root(), fields)))
    });
    Arc::new(Plan::concat(root(), ends(ROWS, group), groups))
}

/// How the scan gets its bytes: with reads that complete at once, the same in order, or without.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Host { Reads, Ordered, Lends }

/// First row and rows of every batch.
type Cuts = Vec<(u64, u64)>;

#[derive(Clone, Copy, Default)]
struct Cost { wall_ns: u64, cpu_ns: u64, switches: u64 }

/// Runs `work` on every thread at once.
fn timed(threads: usize, work: impl Fn(&mut ExecutionCtx) + Sync) -> Cost {
    let session = scandal::session::new_scan_session();
    let (cpu, switches) = (AtomicU64::new(0), AtomicU64::new(0));
    let barrier = std::sync::Barrier::new(threads);
    let times = Mutex::new((None, None));
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                let mut ctx = ExecutionCtx::new(session.clone());
                barrier.wait();
                let started = Instant::now();
                let before = usage();
                work(&mut ctx);
                let ended = Instant::now();
                let after = usage();
                cpu.fetch_add(after.0 - before.0, Relaxed);
                switches.fetch_add(after.1 - before.1, Relaxed);
                let mut times = times.lock();
                times.0 = Some(times.0.map_or(started, |other: Instant| other.min(started)));
                times.1 = Some(times.1.map_or(ended, |other: Instant| other.max(ended)));
            });
        }
    });
    let (started, ended) = times.into_inner();
    Cost { wall_ns: (ended.unwrap() - started.unwrap()).as_nanos() as u64, cpu_ns: cpu.into_inner(), switches: switches.into_inner() }
}

/// CPU nanoseconds and times this thread blocked.
fn usage() -> (u64, u64) {
    let cpu = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap();
    let status = std::fs::read_to_string("/proc/thread-self/status").unwrap();
    let blocked = status.lines().find_map(|line| line.strip_prefix("voluntary_ctxt_switches:")).unwrap();
    (cpu.split(' ').next().unwrap().parse().unwrap(), blocked.trim().parse().unwrap())
}

fn scan(plan: &Arc<Plan>, data: &Arc<Vec<ByteBuffer>>, threads: usize, host: Host) -> (Cost, Cuts) {
    let session = scandal::session::new_scan_session();
    let start = Instant::now();
    let config = Config {
        workers: threads,
        memory: 1 << 30,
        lookahead: Lookahead::Adaptive,
        clock: Arc::new(move || start.elapsed().as_nanos() as u64),
        link: LinkEstimate::LOCAL_DISK,
    };
    let query = Query {
        conditions: Arc::new(Conditions::compile(&root(), None, &session).unwrap()),
        projection: (0..COLUMNS).map(FieldOrdinal).collect(),
        ordered: host == Host::Ordered,
        limit: None,
    };
    let scan = Scan::open(Arc::clone(plan), query, config).unwrap();
    if host == Host::Lends {
        let data = Arc::clone(data);
        scan.set_resident(Arc::new(move |span| {
            let from = span.offset as usize;
            Some(data[span.object as usize].slice(from..from + span.len as usize))
        }));
    }
    let signal = Arc::new((Mutex::new(0_usize), Condvar::new()));
    let notify = Arc::clone(&signal);
    scan.set_wake(Arc::new(move |_| {
        *notify.0.lock() += 1;
        notify.1.notify_one();
    }));
    let cuts = Mutex::new(vec![]);
    let cost = timed(threads, |ctx| {
        let mut mine = vec![];
        loop {
            let progress = scan.step(ctx).unwrap();
            for read in scan.take_reads(16) {
                let from = read.span.offset as usize;
                scan.complete(read.id, Ok(data[read.span.object as usize].slice(from..from + read.span.len as usize)));
            }
            match progress {
                Progress::Batch(batch) => mine.push((batch.start, batch.array.len() as u64)),
                Progress::Continue => {}
                Progress::Done => break,
                Progress::Idle => {
                    let mut now = signal.0.lock();
                    while *now == 0 {
                        signal.1.wait(&mut now);
                    }
                    *now -= 1;
                }
            }
        }
        cuts.lock().append(&mut mine);
    });
    let mut cuts = cuts.into_inner();
    cuts.sort_unstable();
    assert_eq!(cuts.iter().map(|cut| cut.1).sum::<u64>(), ROWS);
    (cost, cuts)
}

/// What the notifications of one scan come to: calls into the host, times a thread left its sleep, steps,
/// and steps that found nothing to do.
#[derive(Clone, Copy, Debug, Default)]
struct Wakes { notified: u64, woken: u64, steps: u64, empty: u64 }

/// Reads take a while, on threads of their own, so workers sleep.
fn wakes(plan: &Arc<Plan>, data: &Arc<Vec<ByteBuffer>>, threads: usize) -> Wakes {
    let session = scandal::session::new_scan_session();
    let start = Instant::now();
    let clock = Arc::new(move || start.elapsed().as_nanos() as u64);
    let config = Config { workers: threads, memory: 1 << 30, lookahead: Lookahead::Adaptive, clock, link: LinkEstimate::LOCAL_DISK };
    let query = Query {
        conditions: Arc::new(Conditions::compile(&root(), None, &session).unwrap()),
        projection: (0..COLUMNS).map(FieldOrdinal).collect(),
        ordered: false,
        limit: None,
    };
    let scan = Scan::open(Arc::clone(plan), query, config).unwrap();
    let [notified, woken, steps, empty] = std::array::from_fn(|_| Arc::new(AtomicU64::new(0)));
    let signal = Arc::new((Mutex::new(0_usize), Condvar::new()));
    let (notify, count) = (Arc::clone(&signal), Arc::clone(&notified));
    scan.set_wake(Arc::new(move |_| {
        count.fetch_add(1, Relaxed);
        *notify.0.lock() += 1;
        notify.1.notify_one();
    }));
    let (send, queue) = std::sync::mpsc::channel::<Read>();
    let queue = Mutex::new(queue);
    std::thread::scope(|scope| {
        for _ in 0..16 {
            scope.spawn(|| loop {
                let Ok(read) = queue.lock().recv() else { break };
                std::thread::sleep(std::time::Duration::from_micros(100));
                let from = read.span.offset as usize;
                scan.complete(read.id, Ok(data[read.span.object as usize].slice(from..from + read.span.len as usize)));
            });
        }
        for _ in 0..threads {
            let (send, mut ctx) = (send.clone(), ExecutionCtx::new(session.clone()));
            let (scan, signal, woken, steps, empty) = (&scan, &signal, &woken, &steps, &empty);
            scope.spawn(move || loop {
                let progress = scan.step(&mut ctx).unwrap();
                steps.fetch_add(1, Relaxed);
                scan.take_reads(16).into_iter().for_each(|read| send.send(read).unwrap());
                match progress {
                    Progress::Done => break,
                    Progress::Idle => {
                        empty.fetch_add(1, Relaxed);
                        let mut now = signal.0.lock();
                        while *now == 0 {
                            signal.1.wait(&mut now);
                            woken.fetch_add(1, Relaxed);
                        }
                        *now -= 1;
                    }
                    _ => {}
                }
            });
        }
        drop(send);
    });
    let [notified, woken, steps, empty] = [notified, woken, steps, empty].map(|count| count.load(Relaxed));
    Wakes { notified, woken, steps, empty }
}

#[test]
#[ignore = "prints a table"]
fn what_notifications_cost() {
    let data: Arc<Vec<_>> = Arc::new((0..COLUMNS).map(|_| ByteBuffer::zeroed(ROWS as usize * 4)).collect());
    for (name, group, page) in [("128K, 16K", 128 << 10, 16 << 10), ("8K, 8K", 8 << 10, 8 << 10)] {
        for threads in [1, 8, 32] {
            let runs: Vec<_> = (0..3).map(|_| wakes(&plan(group, page), &data, threads)).collect();
            println!("{name:<10} {threads:>2} workers {runs:?}");
        }
    }
}

/// Opens and decodes the pages of the same batches and builds the same output.
fn direct(data: &[ByteBuffer], page: u64, threads: usize, cuts: &Cuts) -> Cost {
    let next = AtomicUsize::new(0);
    let names: FieldNames = NAMES.into();
    timed(threads, |ctx| {
        while let Some(&(start, rows)) = cuts.get(next.fetch_add(1, Relaxed)) {
            let columns = (0..COLUMNS).map(|field| {
                let run: Vec<_> = (start / page..(start + rows) / page).map(|p| {
                    let bytes = data[field].slice((p * page * 4) as usize..((p + 1) * page * 4) as usize);
                    let Step::Ready(opened, _) = Packed.open(0, &Inputs(&[Input::Bytes(bytes)])).unwrap() else { unreachable!() };
                    Piece { opened, rows: 0..page, mask: Mask::new_true(page as usize) }
                }).collect();
                Packed.decode(&run, ctx).unwrap()
            }).collect::<Vec<_>>();
            drop(StructArray::try_new(names.clone(), columns, rows as usize, Validity::NonNullable).unwrap().into_array());
        }
    })
}

fn load() -> String { std::fs::read_to_string("/proc/loadavg").unwrap().split(' ').next().unwrap().to_string() }

#[test]
#[ignore = "prints a table"]
fn resident_scaling() {
    let data: Arc<Vec<_>> = Arc::new((0..COLUMNS).map(|field| {
        ByteBuffer::from((0..ROWS as u32).flat_map(|row| (row.wrapping_mul(2_654_435_761) >> field).to_le_bytes()).collect::<Vec<u8>>())
    }).collect());
    println!("load {}", load());
    println!(
        "{:<24} {:>7} {:>7} {:>8} | {:>7} {:>15} | {:>7} {:>15} | {:>5} {:>11} | {:>5} {:>9} {:>10}",
        "rows in group, page", "threads", "batches", "rows", "scan ms", "(least, most)", "direct", "(least, most)", "ratio", "(paired)", "cpu", "us/batch", "blocked/b"
    );
    let threads: Vec<usize> = std::env::var("THREADS").map_or(vec![1, 8, 32], |v| v.split(',').map(|n| n.parse().unwrap()).collect());
    for (name, group, page) in [("128K, 16K", 128 << 10, 16 << 10), ("128K, 1K", 128 << 10, 1 << 10), ("8K, 8K", 8 << 10, 8 << 10), ("1K, 1K", 1 << 10, 1 << 10)] {
        let plan = plan(group, page);
        for &threads in &threads {
            for host in [Host::Reads, Host::Ordered, Host::Lends] {
                let _ = scan(&plan, &data, threads, host);
                let runs: Vec<_> = (0..REPEATS).map(|_| {
                    let (scan, cuts) = scan(&plan, &data, threads, host);
                    (scan, direct(&data, page, threads, &cuts), cuts.len())
                }).collect();
                let sorted = |value: &dyn Fn(&(Cost, Cost, usize)) -> f64| {
                    let mut values: Vec<_> = runs.iter().map(value).collect();
                    values.sort_by(f64::total_cmp);
                    (values[REPEATS / 2], values[0], values[REPEATS - 1])
                };
                let a = sorted(&|run| run.0.wall_ns as f64 / 1e6);
                let b = sorted(&|run| run.1.wall_ns as f64 / 1e6);
                let ratio = sorted(&|run| run.0.wall_ns as f64 / run.1.wall_ns as f64);
                let cpu = sorted(&|run| run.0.cpu_ns as f64 / run.1.cpu_ns as f64);
                let extra = sorted(&|run| (run.0.cpu_ns as f64 - run.1.cpu_ns as f64) / 1e3 / run.2 as f64);
                let blocked = sorted(&|run| run.0.switches as f64 / run.2 as f64);
                let batches = runs[REPEATS / 2].2;
                println!(
                    "{:<24} {:>7} {:>7} {:>8} | {:>7.1} {:>15} | {:>7.1} {:>15} | {:>5.2} {:>11} | {:>5.2} {:>9.1} {:>10.2}",
                    format!("{name} {host:?}"), threads, batches, ROWS / batches as u64, a.0, format!("({:.1}, {:.1})", a.1, a.2),
                    b.0, format!("({:.1}, {:.1})", b.1, b.2), ratio.0, format!("({:.2}, {:.2})", ratio.1, ratio.2), cpu.0, extra.0, blocked.0
                );
            }
        }
    }
    println!("load {}", load());
}
