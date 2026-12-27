//! A scan over data in memory on real threads, against a loop that decodes the same leaves directly.
//!
//! `MALLOC_MMAP_THRESHOLD_=1000000000 MALLOC_TRIM_THRESHOLD_=100000000000 cargo test --release -p scandal-next --test scaling -- --nocapture --ignored`
//!
//! `THREADS=2,8` and `ONLY='128K, 1K Reads;8K, 8K Lends'` select cases. Without the variables glibc returns large buffers to the system, and both sides mostly measure
//! page faults.

#[cfg(feature = "counters")]
use scandal_next::counters::{self, Counters};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

use parking_lot::{Condvar, Mutex};
use scandal::plan::FieldOrdinal;
use scandal_next::plan::*;
use scandal_next::scan::*;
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
    type Inputs = Span;
    type Opened = Vec<i64>;
    fn dtype(&self) -> DType {
        int()
    }
    fn open(&self, _: u32, bytes: &ByteBuffer) -> VortexResult<Opening<Self>> {
        let values: Vec<i64> = bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|v| 1_000_000 + i64::from(u32::from_le_bytes(*v)))
            .collect();
        let weight = values.len() * 8;
        Ok(Step::Ready(values, weight))
    }
    fn decode(&self, run: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = Vec::with_capacity(run.iter().map(|piece| piece.mask.true_count()).sum());
        for piece in run.iter() {
            let values = &piece.opened[piece.rows.start as usize..piece.rows.end as usize];
            assert!(piece.mask.all_true());
            out.extend_from_slice(values);
        }
        Ok(PrimitiveArray::from_iter(out).into_array())
    }
}

fn int() -> DType {
    DType::Primitive(PType::I64, Nullability::NonNullable)
}
fn root() -> DType {
    DType::Struct(
        StructFields::new(NAMES.into(), vec![int(); COLUMNS]),
        Nullability::NonNullable,
    )
}

fn ends(rows: u64, size: u64) -> Arc<[u64]> {
    (1..=rows / size).map(|i| i * size).collect()
}

/// Row groups of pages, built when visited.
fn plan(group: u64, page: u64) -> Arc<Plan> {
    let codec = Arc::new(Packed);
    let groups = move |g| {
        let codec = Arc::clone(&codec);
        let fields = Children::new(move |field| {
            let codec = Arc::clone(&codec);
            let pages = move |p| {
                let row = g as u64 * group + p as u64 * page;
                let span = Span {
                    object: field as u32,
                    offset: row * 4,
                    len: page as u32 * 4,
                };
                Ok(Arc::new(Plan::leaf(page, codec.leaf(p as u32, span))))
            };
            Ok(Arc::new(
                Plan::lazy(int(), ends(group, page), pages).unwrap(),
            ))
        });
        Ok(Arc::new(
            Plan::structure(group, root(), fields, None).unwrap(),
        ))
    };
    Arc::new(Plan::lazy(root(), ends(ROWS, group), groups).unwrap())
}

/// How the scan gets its bytes: with reads that complete at once, the same in order, or without.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Host {
    Reads,
    Ordered,
    Lends,
}

/// First row and rows of every batch.
type Cuts = Vec<(u64, u64)>;

#[derive(Clone, Copy, Default)]
struct Cost {
    wall_ns: u64,
    cpu_ns: u64,
    switches: u64,
}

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
    Cost {
        wall_ns: (ended.unwrap() - started.unwrap()).as_nanos() as u64,
        cpu_ns: cpu.into_inner(),
        switches: switches.into_inner(),
    }
}

/// CPU nanoseconds and times this thread blocked.
fn usage() -> (u64, u64) {
    let cpu = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap();
    let status = std::fs::read_to_string("/proc/thread-self/status").unwrap();
    let blocked = status
        .lines()
        .find_map(|line| line.strip_prefix("voluntary_ctxt_switches:"))
        .unwrap();
    (
        cpu.split(' ').next().unwrap().parse().unwrap(),
        blocked.trim().parse().unwrap(),
    )
}

/// Wakes everybody.
#[derive(Default)]
struct Bell {
    rings: Mutex<u64>,
    heard: Condvar,
    notified: AtomicU64,
    woken: AtomicU64,
}

impl Bell {
    fn ring(&self) {
        self.notified.fetch_add(1, Relaxed);
        *self.rings.lock() += 1;
        self.heard.notify_all();
    }
    /// Until rung since `seen`.
    fn wait(&self, seen: u64) {
        let mut rings = self.rings.lock();
        while *rings == seen {
            self.heard.wait(&mut rings);
            self.woken.fetch_add(1, Relaxed);
        }
    }
    /// Steps until there is nothing more, sleeping in between, and hands the rest to `done`. Returns the
    /// steps, and those that found nothing.
    fn drive(
        &self,
        worker: &mut Worker,
        now: impl Fn() -> u64,
        mut done: impl FnMut(Progress),
    ) -> (u64, u64) {
        let (mut steps, mut empty) = (0, 0);
        loop {
            let seen = *self.rings.lock();
            let progress = worker.step(&now, 16).unwrap();
            steps += 1;
            if matches!(progress, Progress::Idle) {
                empty += 1;
                self.wait(seen);
                continue;
            }
            if matches!(progress, Progress::Done) {
                return (steps, empty);
            }
            done(progress);
        }
    }
}

fn open(
    plan: &Arc<Plan>,
    ordered: bool,
    bell: &Arc<Bell>,
    resident: Option<Arc<Vec<ByteBuffer>>>,
) -> Scan {
    let bell = Arc::clone(bell);
    let resident = resident.map(|data| Arc::new(move |span| Some(bytes(&data, span))) as _);
    let config = Config {
        resident,
        notify: Arc::new(move || bell.ring()),
        ..Config::new(scandal::session::new_scan_session())
    };
    let query = Query {
        rows: None,
        filter: None,
        emit: scandal_next::fields::Path::project(
            plan.dtype(),
            (0..COLUMNS)
                .map(|field| FieldOrdinal(field).into())
                .collect(),
        )
        .unwrap(),
        ordered,
        wanted: Wanted::All,
    };
    Scan::open(Arc::clone(plan), query, config).unwrap()
}

fn bytes(data: &[ByteBuffer], span: Span) -> ByteBuffer {
    let from = span.offset as usize;
    data[span.object as usize].slice(from..from + span.len as usize)
}

fn scan(plan: &Arc<Plan>, data: &Arc<Vec<ByteBuffer>>, threads: usize, host: Host) -> (Cost, Cuts) {
    let start = Instant::now();
    let now = || u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
    let bell = Arc::new(Bell::default());
    let scan = open(
        plan,
        host == Host::Ordered,
        &bell,
        (host == Host::Lends).then(|| Arc::clone(data)),
    );
    let workers = Mutex::new((0..threads).map(|_| scan.worker()).collect::<Vec<_>>());
    #[cfg(feature = "counters")]
    let total = Mutex::new(Counters::default());
    let cuts = Mutex::new(vec![]);
    let cost = timed(threads, |_| {
        let mut worker = workers.lock().pop().unwrap();
        #[cfg(feature = "counters")]
        counters::start(|| {
            static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
            START.get_or_init(Instant::now).elapsed().as_nanos() as u64
        });
        let mut mine = vec![];
        bell.drive(&mut worker, now, |progress| match progress {
            Progress::Reads(reads) => {
                for read in reads {
                    let bytes = bytes(data, read.span());
                    read.complete(now(), Ok(bytes))
                }
            }
            Progress::Output(batch) => mine.push((batch.start, batch.array.len() as u64)),
            _ => {}
        });
        #[cfg(feature = "counters")]
        total.lock().merge(counters::take());
        cuts.lock().append(&mut mine);
    });
    let mut cuts = cuts.into_inner();
    cuts.sort_unstable();
    assert_eq!(cuts.iter().map(|cut| cut.1).sum::<u64>(), ROWS);
    #[cfg(feature = "counters")]
    {
        let Counters {
            locks,
            decisions,
            idle,
            ..
        } = total.into_inner();
        let stats = scan.stats();
        println!(
            "{host:?} {threads} {} {} {} {} {} {} {decisions:?} {idle:?} {locks:?}",
            cost.cpu_ns,
            cost.wall_ns,
            cuts.len(),
            stats.explorers,
            stats.reads,
            stats.bytes_read
        );
    }
    (cost, cuts)
}

/// What the notifications of one scan come to: calls into the host, times a thread left its sleep, steps,
/// and steps that found nothing to do. The processor time is that of all threads, and for comparison only.
struct Wakes {
    notified: u64,
    woken: u64,
    steps: u64,
    empty: u64,
    reads: u64,
    cpu_ms: u64,
}

/// Reads take a while, on threads of their own, so workers sleep.
fn wakes(plan: &Arc<Plan>, data: &Arc<Vec<ByteBuffer>>, threads: usize) -> Wakes {
    let start = Instant::now();
    let now = || u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
    let bell = Arc::new(Bell::default());
    let scan = open(plan, false, &bell, None);
    let (steps, empty) = (AtomicU64::new(0), AtomicU64::new(0));
    let (send, queue) = std::sync::mpsc::channel::<Read>();
    let queue = Mutex::new(queue);
    let workers = Mutex::new(
        (0..threads)
            .map(|_| (scan.worker(), send.clone()))
            .collect::<Vec<_>>(),
    );
    drop(send);
    let cost = std::thread::scope(|scope| {
        for _ in 0..16 {
            scope.spawn(|| {
                while let Ok(read) = { queue.lock().recv() } {
                    std::thread::sleep(std::time::Duration::from_micros(100));
                    let bytes = bytes(data, read.span());
                    read.complete(now(), Ok(bytes));
                }
            });
        }
        timed(threads, |_| {
            let (mut worker, send) = workers.lock().pop().unwrap();
            let mine = bell.drive(&mut worker, now, |progress| {
                if let Progress::Reads(reads) = progress {
                    reads.into_iter().for_each(|read| send.send(read).unwrap())
                }
            });
            steps.fetch_add(mine.0, Relaxed);
            empty.fetch_add(mine.1, Relaxed);
        })
    });
    let count = |count: &AtomicU64| count.load(Relaxed);
    Wakes {
        notified: count(&bell.notified),
        woken: count(&bell.woken),
        steps: count(&steps),
        empty: count(&empty),
        reads: scan.stats().reads,
        cpu_ms: cost.cpu_ns / 1_000_000,
    }
}

#[test]
#[ignore = "prints a table"]
fn what_notifications_cost() {
    let data: Arc<Vec<_>> = Arc::new(
        (0..COLUMNS)
            .map(|_| ByteBuffer::zeroed(ROWS as usize * 4))
            .collect(),
    );
    for (name, group, page) in [
        ("128K, 16K", 128 << 10, 16 << 10),
        ("8K, 8K", 8 << 10, 8 << 10),
    ] {
        for threads in [1, 8, 32] {
            for _ in 0..3 {
                let Wakes {
                    notified,
                    woken,
                    steps,
                    empty,
                    reads,
                    cpu_ms,
                } = wakes(&plan(group, page), &data, threads);
                println!(
                    "{name:<10} {threads:>2} workers, {notified:>5} notifications, {woken:>5} wakes, {steps:>5} steps, {empty:>5} of them empty, {reads:>5} reads, {cpu_ms:>4} ms of processor time"
                );
            }
        }
    }
}

/// Opens and decodes the pages of the same batches and builds the same output.
fn direct(data: &[ByteBuffer], page: u64, threads: usize, cuts: &Cuts) -> Cost {
    let next = AtomicUsize::new(0);
    let names: FieldNames = NAMES.into();
    timed(threads, |ctx| {
        while let Some(&(start, rows)) = cuts.get(next.fetch_add(1, Relaxed)) {
            let columns = (0..COLUMNS)
                .map(|field| {
                    let run: Vec<_> = (start / page..(start + rows) / page)
                        .map(|p| {
                            let bytes = data[field]
                                .slice((p * page * 4) as usize..((p + 1) * page * 4) as usize);
                            let Step::Ready(opened, _) = Packed
                                .open_erased(0, 0, &Inputs(&[Input::Bytes(bytes)]))
                                .unwrap()
                            else {
                                unreachable!()
                            };
                            Piece {
                                opened,
                                rows: 0..page,
                                mask: Mask::new_true(page as usize),
                            }
                        })
                        .collect();
                    Packed.decode_erased(&run, ctx).unwrap()
                })
                .collect::<Vec<_>>();
            drop(
                StructArray::try_new(names.clone(), columns, rows as usize, Validity::NonNullable)
                    .unwrap()
                    .into_array(),
            );
        }
    })
}

fn load() -> String {
    std::fs::read_to_string("/proc/loadavg")
        .unwrap()
        .split(' ')
        .next()
        .unwrap()
        .to_string()
}

#[test]
#[ignore = "prints a table"]
fn resident_scaling() {
    let data: Arc<Vec<_>> = Arc::new(
        (0..COLUMNS)
            .map(|field| {
                ByteBuffer::from(
                    (0..ROWS as u32)
                        .flat_map(|row| (row.wrapping_mul(2_654_435_761) >> field).to_le_bytes())
                        .collect::<Vec<u8>>(),
                )
            })
            .collect(),
    );
    println!("load {}", load());
    println!(
        "{:<24} {:>7} {:>7} {:>8} | {:>7} {:>15} | {:>7} {:>15} | {:>5} {:>11} | {:>5} {:>9} {:>10}",
        "rows in group, page",
        "threads",
        "batches",
        "rows",
        "scan ms",
        "(least, most)",
        "direct",
        "(least, most)",
        "ratio",
        "(paired)",
        "cpu",
        "us/batch",
        "blocked/b"
    );
    let threads: Vec<usize> = std::env::var("THREADS").map_or(vec![1, 8, 32], |v| {
        v.split(',').map(|n| n.parse().unwrap()).collect()
    });
    for (name, group, page) in [
        ("128K, 16K", 128 << 10, 16 << 10),
        ("128K, 1K", 128 << 10, 1 << 10),
        ("8K, 8K", 8 << 10, 8 << 10),
        ("1K, 1K", 1 << 10, 1 << 10),
    ] {
        let plan = plan(group, page);
        for &threads in &threads {
            for host in [Host::Reads, Host::Ordered, Host::Lends] {
                if std::env::var("ONLY").is_ok_and(|only| {
                    !only
                        .split(';')
                        .any(|case| case == format!("{name} {host:?}"))
                }) {
                    continue;
                }
                let _ = scan(&plan, &data, threads, host);
                let runs: Vec<_> = (0..REPEATS)
                    .map(|_| {
                        let (scan, cuts) = scan(&plan, &data, threads, host);
                        (scan, direct(&data, page, threads, &cuts), cuts.len())
                    })
                    .collect();
                let sorted = |value: &dyn Fn(&(Cost, Cost, usize)) -> f64| {
                    let mut values: Vec<_> = runs.iter().map(value).collect();
                    values.sort_by(f64::total_cmp);
                    (values[REPEATS / 2], values[0], values[REPEATS - 1])
                };
                let a = sorted(&|run| run.0.wall_ns as f64 / 1e6);
                let b = sorted(&|run| run.1.wall_ns as f64 / 1e6);
                let ratio = sorted(&|run| run.0.wall_ns as f64 / run.1.wall_ns as f64);
                let cpu = sorted(&|run| run.0.cpu_ns as f64 / run.1.cpu_ns as f64);
                let extra =
                    sorted(&|run| (run.0.cpu_ns as f64 - run.1.cpu_ns as f64) / 1e3 / run.2 as f64);
                let blocked = sorted(&|run| run.0.switches as f64 / run.2 as f64);
                let batches = runs[REPEATS / 2].2;
                println!(
                    "{:<24} {:>7} {:>7} {:>8} | {:>7.1} {:>15} | {:>7.1} {:>15} | {:>5.2} {:>11} | {:>5.2} {:>9.1} {:>10.2}",
                    format!("{name} {host:?}"),
                    threads,
                    batches,
                    ROWS / batches as u64,
                    a.0,
                    format!("({:.1}, {:.1})", a.1, a.2),
                    b.0,
                    format!("({:.1}, {:.1})", b.1, b.2),
                    ratio.0,
                    format!("({:.2}, {:.2})", ratio.1, ratio.2),
                    cpu.0,
                    extra.0,
                    blocked.0
                );
            }
        }
    }
    println!("load {}", load());
}

#[cfg(feature = "counters")]
#[test]
#[ignore = "prints per-scan lock and admission totals"]
fn group_counters() {
    let data = Arc::new(
        (0..COLUMNS)
            .map(|_| ByteBuffer::zeroed(ROWS as usize * 4))
            .collect(),
    );
    println!(
        "host threads cpu_ns wall_ns batches peak_explorers reads bytes decisions idle locks (see Counters)"
    );
    for (group, page) in [(128, 1), (8, 8), (1, 1)] {
        println!("group {group}K page {page}K");
        let plan = plan(group << 10, page << 10);
        for threads in [1, 2, 8, 16] {
            for host in [Host::Lends, Host::Reads] {
                for _ in 0..3 {
                    scan(&plan, &data, threads, host);
                }
            }
        }
    }
}

/// After the first resident group, hold the next explorer inside the host. Another worker
/// should be able to take the following prefix even with a one-byte link window.
#[test]
fn lent_prefix_leaves_work_for_another_explorer() {
    let (entered, waiting) = std::sync::mpsc::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let paused = Mutex::new(paused);
    let resident = Arc::new(move |span: Span| {
        if span.object == 0 && span.offset == 4096 {
            entered.send(()).unwrap();
            paused.lock().recv().unwrap();
        }
        Some(ByteBuffer::zeroed(span.len as usize))
    });
    let config = Config {
        resident: Some(resident),
        lookahead: Lookahead::Fixed(1),
        ..Config::new(scandal::session::new_scan_session())
    };
    let plan = plan(1024, 1024);
    let query = Query {
        rows: None,
        filter: None,
        emit: scandal_next::fields::Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])
            .unwrap(),
        ordered: false,
        wanted: Wanted::All,
    };
    let scan = Scan::open(plan, query, config).unwrap();
    let (mut first, mut second) = (scan.worker(), scan.worker());
    assert!(matches!(first.step(|| 0, 1).unwrap(), Progress::Output(_)));
    std::thread::scope(|scope| {
        scope.spawn(move || first.step(|| 0, 1).unwrap());
        waiting.recv().unwrap();
        let progress = second.step(|| 0, 1);
        resume.send(()).unwrap();
        assert!(matches!(progress.unwrap(), Progress::Output(batch) if batch.start == 33 * 1024));
    });
}
