//! Paired scans after footer discovery. Run with vortex-io/tokio enabled.
#[path = "qualify/matrix.rs"]
mod matrix;
#[path = "qualify/store.rs"]
mod store;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures::{Stream, TryStreamExt};
use scandal::host::VortexReadAtDriver;
use scandal::io::{IoLimits, IoScheduler};
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest};
use scandal::plan::{Emit, Plan, and, col, gt_eq, lit, lt, or};
use scandal::{HostMemoryAccountant, SegmentBudget};
use scandal_tokio::{ScanArrayStream, SharedIoPump};
use scandal_vortex::{VortexLazyTableFile, VortexSharedState};
use tokio::runtime::Builder;
use tokio::task::JoinSet;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_err};
use vortex_file::{Footer, OpenOptionsSessionExt};
use vortex_io::VortexReadAt;
use vortex_session::VortexSession;

use self::matrix::Run;
use self::store::{Store, Tier, Zones};
use super::{ROWS, Reads, b};

#[derive(Debug, Default)]
struct Reservations {
    capacity: usize,
    current: AtomicUsize,
    peak: AtomicUsize,
}

impl HostMemoryAccountant for Reservations {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        let before = self
            .current
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes)
                    .filter(|&next| next <= self.capacity)
            })
            .map_err(|used| vortex_err!("host reservation exceeded ({used} + {bytes})"))?;
        let next = before + bytes;
        self.peak.fetch_max(next, Ordering::Relaxed);
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        assert!(self.current.fetch_sub(bytes, Ordering::Relaxed) >= bytes);
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Reader {
    Native,
    Uncapped,
    Scandal,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    Default,
    Tight,
    HardCeiling,
    Target256,
    Unbatched,
    ZoneCut,
}

#[derive(Default)]
struct Output {
    rows: Vec<i64>,
    batches: usize,
    first: Option<Duration>,
    wall: Duration,
}

async fn consume(
    session: VortexSession,
    mut stream: impl Stream<Item = VortexResult<ArrayRef>> + Unpin,
    start: Instant,
) -> VortexResult<Output> {
    let mut ctx = session.create_execution_ctx();
    let mut out = Output::default();
    while let Some(array) = stream.try_next().await? {
        let values = array.execute::<PrimitiveArray>(&mut ctx)?;
        out.rows.extend_from_slice(values.as_slice::<i64>());
        if !out.rows.is_empty() {
            out.first.get_or_insert_with(|| start.elapsed());
        }
        out.batches += 1;
    }
    out.wall = start.elapsed();
    Ok(out)
}

struct Fixture {
    session: VortexSession,
    footer: Footer,
    zones: Arc<Zones>,
    cuts: [usize; 2],
    source: Arc<dyn VortexReadAt>,
    size: u64,
    tier: Tier,
    workers: usize,
}

impl Fixture {
    async fn run(&self, case: Case, reader: Reader, trial: usize) -> VortexResult<()> {
        let Self {
            session,
            footer,
            zones,
            tier,
            workers,
            ..
        } = self;
        let source = Arc::new(Store {
            inner: Arc::clone(&self.source),
            tier: *tier,
            stats: Arc::default(),
        });
        let mut reads = Reads::from_footer(footer, self.cuts)?;
        let filter = and(
            gt_eq(col("a"), lit(21_017_i64)),
            or(
                lt(col("b"), lit(19_001_i64)),
                gt_eq(col("b"), lit(35_000_i64)),
            ),
        )
        .bind(footer.dtype())?;
        let project = col("a").bind(footer.dtype())?;
        let mut tasks = JoinSet::new();
        let mut resources = None;
        // The segment target permits pioneer overshoot. The host enforces the hard cap.
        let capacity = match (reader, case) {
            (Reader::Native | Reader::Uncapped, _) => 0,
            (_, Case::HardCeiling) => 512 << 10,
            (_, Case::Tight) => 1 << 20,
            _ => 64 << 20,
        };
        let reservations = Arc::new(Reservations {
            capacity,
            ..Default::default()
        });
        let cpu = cpu_ns()?;
        let start = Instant::now();
        match reader {
            Reader::Native | Reader::Uncapped => {
                let file = session
                    .open_options()
                    .with_footer(footer.clone())
                    .with_segment_cache(Arc::clone(zones) as _)
                    .open(Arc::clone(&source) as _)
                    .await?;
                let builder = file
                    .scan()?
                    .with_filter(filter)
                    .with_projection(project)
                    .with_ordered(false);
                let builder = if reader == Reader::Native {
                    builder.with_some_max_splits_in_flight(NonZeroUsize::new(*workers))
                } else {
                    assert_eq!(builder.max_splits_in_flight(), None);
                    builder
                };
                let stream = builder.into_array_stream()?;
                tasks.spawn(consume(session.clone(), stream, start));
            }
            Reader::Scandal => {
                let budget = SegmentBudget::new(if case == Case::Tight {
                    512 << 10
                } else {
                    capacity
                })
                .with_accountant(Arc::clone(&reservations) as _);
                let scheduler = Arc::new(IoScheduler::new(
                    IoLimits::unlimited(),
                    Some(budget.clone()),
                ));
                let driver = Arc::new(VortexReadAtDriver::new());
                let object = driver.register_with_profile(
                    &scheduler,
                    "zones",
                    Arc::clone(&source) as _,
                    Some(self.size),
                    tier.profile(),
                );
                let state = VortexSharedState::with_preloaded_segments(zones.0.clone())
                    .with_expected_workers(*workers)
                    .with_defer_canonical(true)
                    .with_max_morsel_rows((case == Case::Target256).then_some(256));
                let lazy =
                    VortexLazyTableFile::new(object, footer.dtype().clone(), session.clone())
                        .with_cached_footer(footer.clone())
                        .with_shared_state(Arc::new(state));
                let dtype = project.dtype().clone();
                let request = ScanRequest::new(Some(filter), Emit::Project(project));
                let builder = Scan::builder_with_scheduler(
                    Arc::new(Plan::Lazy(Arc::new(lazy))),
                    request,
                    Arc::clone(&scheduler),
                    ScanOrder::Unordered,
                )?
                .with_session(session.clone())
                .with_expected_workers(*workers);
                let scan = Arc::new(builder.start());
                let pump = SharedIoPump::new(scheduler, driver);
                // Register every participant before polling any worker.
                let streams = (0..*workers)
                    .map(|_| {
                        let stream = ScanArrayStream::new(
                            Arc::clone(&scan),
                            Arc::clone(&pump),
                            dtype.clone(),
                        );
                        if case == Case::Unbatched {
                            stream.with_target_batch_rows(1)
                        } else {
                            stream
                        }
                    })
                    .collect::<Vec<_>>();
                for stream in streams {
                    tasks.spawn(consume(session.clone(), stream, start));
                }
                resources = Some((scan, pump, budget));
            }
        }
        let mut outputs = Vec::new();
        while let Some(result) = tasks.join_next().await {
            outputs.push(result.map_err(|e| vortex_err!("reader failed: {e}"))?);
        }
        let elapsed_cpu: u64 = cpu_ns()?
            .into_iter()
            .map(|(id, end)| end.saturating_sub(*cpu.get(&id).unwrap_or(&0)))
            .sum();
        let mut lag = 0;
        if let Some((scan, pump, budget)) = resources {
            if outputs.iter().all(Result::is_ok) {
                assert!(!scan.telemetry().cancelled_early);
            }
            drop(scan);
            pump.wait_for_idle().await;
            assert_eq!(pump.active_partitions(), 0);
            lag = pump.metrics().wake_to_dispatch_ns_max;
            drop(pump);
            assert_eq!(budget.total_bytes(), 0);
        }
        assert_eq!(reservations.current.load(Ordering::Relaxed), 0);
        let peak = reservations.peak.load(Ordering::Relaxed);
        assert!(
            peak <= capacity,
            "{reader:?} {tier:?} {workers} {case:?} {peak} > {capacity}"
        );

        assert_eq!(source.stats.lock().active, 0);
        // Defer any worker error until after the final transfer and host charge.
        let outputs = outputs.into_iter().collect::<VortexResult<Vec<_>>>();
        if case == Case::HardCeiling
            && let Err(ref error) = outputs
        {
            assert!(
                error.to_string().contains("host reservation exceeded"),
                "{error}"
            );
            eprintln!("512 KiB rejection drained, peak={peak}, {error}");
            return Ok(());
        }
        let outputs = outputs?;
        let mut rows = outputs
            .iter()
            .flat_map(|o| o.rows.iter().copied())
            .collect::<Vec<_>>();
        rows.sort_unstable();
        let expected =
            (21_017..i64::try_from(ROWS)?).filter(|&i| !(19_001..35_000).contains(&b(i)));
        assert!(
            rows.iter().copied().eq(expected),
            "{reader:?} {tier:?} {workers} {case:?}"
        );
        let active = outputs.iter().filter(|o| !o.rows.is_empty()).count();
        let batches: usize = outputs.iter().map(|o| o.batches).sum();
        let first = outputs
            .iter()
            .filter_map(|o| o.first)
            .min()
            .ok_or_else(|| vortex_err!("no output"))?;
        let wall = outputs.iter().map(|o| o.wall).max().unwrap_or_default();
        let mut stats = source.stats.lock();
        reads.requests = std::mem::take(&mut stats.ranges);
        let bytes: u64 = reads.requests.iter().map(|r| r.end - r.start).sum();
        let (unique, repeats) = reads.counts(&reads.payload);
        let (meta, more) = reads.counts(&reads.metadata);
        let warm = !zones.0.is_empty();
        if warm {
            assert_eq!(meta, 0);
        }
        println!(
            "vortex,{case:?},{tier:?},{workers},{warm},{trial},{reader:?},{},{active},{batches},{},{bytes},{unique},{repeats},{},{},{},{capacity},{peak},{},{},{elapsed_cpu},{},{lag}",
            rows.len(),
            reads.requests.len(),
            meta + more,
            stats.peak,
            stats.cancelled_bytes,
            first.as_nanos(),
            wall.as_nanos(),
            stats.busy.as_nanos()
        );
        Ok(())
    }
}

// Approximate process CPU across Tokio workers and the local file blocking pool.
fn cpu_ns() -> VortexResult<BTreeMap<OsString, u64>> {
    let mut ticks = BTreeMap::new();
    for entry in std::fs::read_dir("/proc/self/task")? {
        let entry = entry?;
        let stats = match std::fs::read_to_string(entry.path().join("schedstat")) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            result => result?,
        };
        let value = stats
            .split_whitespace()
            .next()
            .ok_or_else(|| vortex_err!("schedstat"))?
            .parse::<u64>()
            .map_err(|_| vortex_err!("invalid schedstat"))?;
        ticks.insert(entry.file_name(), value);
    }
    Ok(ticks)
}

#[test]
#[ignore = "paired Vortex physical scans, requires Linux and --features vortex-io/tokio"]
fn physical() -> VortexResult<()> {
    measure(Run::Physical)
}

#[test]
#[ignore = "delayed native split policy comparison, requires Linux and --features vortex-io/tokio"]
fn native_splits() -> VortexResult<()> {
    measure(Run::NativeSplits)
}

#[test]
#[ignore = "512 KiB error path, requires Linux and --features vortex-io/tokio"]
fn hard_ceiling() -> VortexResult<()> {
    measure(Run::HardCeiling)
}

fn measure(run: Run) -> VortexResult<()> {
    let trials = std::env::var("SCANDAL_TRIALS")
        .map_or(Ok(6), |s| s.parse::<usize>())
        .map_err(|_| vortex_err!("invalid SCANDAL_TRIALS"))?;
    assert!(trials > 0);
    println!(
        "vortex,case,tier,workers,warm,trial,reader,rows,output_streams,batches,reads,bytes,data_segments,repeats,zone_hits,peak_reads,cancelled_bytes,budget,peak_reserved,first_ns,wall_ns,cpu_ns,busy_ns,max_dispatch_lag_ns"
    );
    for workers in [1, 2, 4, 8] {
        if run == Run::HardCeiling && workers > 1 {
            break;
        }
        Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_keep_alive(Duration::from_secs(300))
            .enable_time()
            .build()?
            .block_on(run.matrix(workers, trials))?;
    }
    Ok(())
}
