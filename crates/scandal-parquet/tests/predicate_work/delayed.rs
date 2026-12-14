//! Cold payload reads with cold or resident page indexes. Start after scan open and
//! worker registration. Stop at the last worker's Done, before sorting.
//! Use SCANDAL_CASES, SCANDAL_TARGETS, SCANDAL_WORKERS, SCANDAL_VARIANTS
//! for a subset. One 30 ms RTT per request, sharing one rate-limited link.
#[path = "delayed/limits.rs"]
mod limits;
#[path = "delayed/transport.rs"]
mod transport;

use std::sync::atomic::AtomicBool;
use std::sync::{Barrier, OnceLock};
use std::task::Wake;
use std::thread;
use std::time::Duration;

use scandal::operator::scan::ScanWorker;

use super::*;
use transport::pump;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Variant {
    Base,
    Cold,
    Tight,
    Chunk,
}

impl Variant {
    fn budget(self) -> usize {
        if self == Self::Tight {
            256 << 10
        } else {
            64 << 20
        }
    }
}

struct Unpark(thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

struct Run {
    ready: Barrier,
    start: OnceLock<Instant>,
    finished: AtomicBool,
}

impl Run {
    fn begin(&self) -> Instant {
        self.ready.wait();
        *self.start.get_or_init(Instant::now)
    }
}

fn elapsed_cpu(before: Option<u64>) -> Option<u64> {
    thread_cpu_ns()?.checked_sub(before?)
}

#[derive(Default)]
struct Output {
    rows: Vec<u64>,
    batches: usize,
    largest_batch: usize,
    first: Option<Duration>,
    wall: Duration,
    cpu: Option<u64>,
    chunks: usize,
    parked: Duration,
    #[cfg(feature = "page-trace")]
    pauses: Vec<Range<Duration>>,
    #[cfg(feature = "page-trace")]
    pages: Vec<scandal_parquet::page_trace::PageDecode>,
}

// On a failed worker or pump, release all peers before waiting for joins.
fn guarded<T>(scan: &Scan, run: impl FnOnce() -> VortexResult<T>) -> VortexResult<T> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run));
    if !matches!(result, Ok(Ok(_))) {
        scan.cancel();
    }
    result.unwrap_or_else(|error| std::panic::resume_unwind(error))
}

fn consume(
    run: &Run,
    scan: &Scan,
    mut worker: ScanWorker,
    variant: Variant,
) -> VortexResult<Output> {
    let mut ctx = scan.session().create_execution_ctx();
    let mut out = Output::default();
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let start = run.begin();
    let cpu = thread_cpu_ns();
    let deadline = start + Duration::from_secs(120);
    loop {
        if Instant::now() >= deadline {
            scan.cancel();
            vortex_bail!("scan stalled")
        }
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                #[cfg(feature = "page-trace")]
                let result = {
                    let (result, pages) =
                        scandal_parquet::page_trace::capture(|| work.execute_with(&mut ctx));
                    out.pages.extend(pages);
                    result
                };
                #[cfg(not(feature = "page-trace"))]
                let result = work.execute_with(&mut ctx);
                worker.complete(result?)?;
            }
            ScanWorkerProgress::Batch(batch) => {
                // Host chunking deliberately leaves the scan target unchanged.
                let chunk = if variant == Variant::Chunk {
                    128
                } else {
                    batch.len().max(1)
                };
                for begin in (0..batch.len()).step_by(chunk) {
                    let end = (begin + chunk).min(batch.len());
                    let slice = if begin == 0 && end == batch.len() {
                        batch.clone()
                    } else {
                        batch.slice(begin..end)?
                    };
                    let fields = slice.execute::<StructArray>(&mut ctx)?;
                    assert_eq!(fields.names().len(), 1);
                    assert!(fields.all_valid(&mut ctx)?);
                    let values = fields
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    assert!(values.all_valid(&mut ctx)?);
                    assert_eq!(values.len(), end - begin);
                    out.rows.extend_from_slice(values.as_slice::<u64>());
                    out.first.get_or_insert_with(|| start.elapsed());
                    out.chunks += 1;
                }
                out.batches += 1;
                out.largest_batch = out.largest_batch.max(batch.len());
            }
            ScanWorkerProgress::Blocked(waiter) => {
                if let Some(_registration) = waiter.register_scoped(waker.clone()) {
                    let before = Instant::now();
                    thread::park_timeout(deadline.saturating_duration_since(before));
                    let elapsed = before.elapsed();
                    out.parked += elapsed;
                    #[cfg(feature = "page-trace")]
                    out.pauses
                        .push((before - start)..(before - start + elapsed));
                }
            }
            ScanWorkerProgress::Yield => thread::yield_now(),
            ScanWorkerProgress::Done => {
                out.wall = start.elapsed();
                out.cpu = elapsed_cpu(cpu);
                return Ok(out);
            }
        }
    }
}

fn drive(
    scan: &Scan,
    driver: &MemoryObjectDriver,
    budget: &SegmentBudget,
    workers: usize,
    variant: Variant,
) -> VortexResult<(Vec<Output>, transport::Transfers)> {
    let run = Run {
        ready: Barrier::new(workers + 1),
        start: OnceLock::new(),
        finished: AtomicBool::new(false),
    };
    thread::scope(|scope| -> VortexResult<_> {
        let run = &run;
        let pump =
            scope.spawn(move || guarded(scan, || pump(run, scan.scheduler(), driver, budget)));
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let worker = scan.worker();
                scope.spawn(move || guarded(scan, || consume(run, scan, worker, variant)))
            })
            .collect();
        let outputs = handles
            .into_iter()
            .map(thread::ScopedJoinHandle::join)
            .collect::<Vec<_>>()
            .into_iter()
            .map(|result| result.map_err(|_| vortex_err!("worker panicked"))?)
            .collect::<VortexResult<Vec<_>>>();
        run.finished.store(true, Ordering::Release);
        scan.scheduler().notify_driver();
        let io = pump.join().map_err(|_| vortex_err!("pump panicked"))??;
        Ok((outputs?, io))
    })
}

fn object_spec(bytes: &Bytes) -> VortexResult<ObjectSpec> {
    let profile = ObjectLatencyProfile::new(
        u64::try_from(transport::RTT.as_nanos())?,
        transport::BYTES_PER_SEC,
    );
    Ok(ObjectSpec::new(
        ObjectIdentity::unique("delayed.parquet"),
        16,
        None,
        Some(u64::try_from(bytes.len())?),
    )
    .with_latency_profile(profile))
}

fn measure(
    case: Case,
    bytes: &Bytes,
    target: Option<u64>,
    workers: usize,
    variant: Variant,
) -> VortexResult<()> {
    let spec = object_spec(bytes)?;
    let file = open(&spec, bytes, true)?;
    case.check_layout(&file)?;
    let meta = Arc::clone(file.metadata());
    let file = if variant == Variant::Cold {
        drop(file);
        let cold = open(&spec, bytes, false)?;
        assert!(cold.metadata().page_index().is_none());
        cold
    } else {
        file
    };
    let request = case.request(&file)?.with_hints(ScanHints {
        target_morsel_rows: target,
        ..ScanHints::default()
    });
    let plan = Arc::new(Plan::Lazy(Arc::new(file)));
    let reservations = Arc::new(Reservations::default());
    let budget =
        SegmentBudget::new(variant.budget()).with_accountant(Arc::clone(&reservations) as _);
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let driver = MemoryObjectDriver::new();
    driver.insert(scheduler.register(spec), bytes.clone());
    let scan = Scan::open_with_scheduler(plan, request, scheduler, ScanOrder::Unordered)?;
    let (outputs, io) = drive(&scan, &driver, &budget, workers, variant)?;
    drop(scan);
    assert_eq!(budget.total_bytes(), 0);
    drop(budget);
    assert_eq!(reservations.current.load(Ordering::Relaxed), 0);
    let mut rows: Vec<_> = outputs
        .iter()
        .flat_map(|o| o.rows.iter().copied())
        .collect();
    rows.sort_unstable();
    let expected = (0..ROWS).filter(|&r| case.a(r) > 0 && case.b(r) > 0);
    assert!(rows.iter().copied().eq(expected), "{case:?}");

    // Repeated intersections count transferred data pages, never decoder invocations.
    let hits = |offset: u64, len: u64| {
        io.ranges
            .iter()
            .filter(|r| r.start < offset + len && offset < r.end)
            .count()
    };
    let (offset, len) = meta.row_group(0).column(3).byte_range();
    assert_eq!(hits(offset, len), 0);
    let index_reads = io.ranges.iter().filter(|r| r.start >= offset + len).count();
    assert_eq!(index_reads > 0, variant == Variant::Cold);
    let pages = meta
        .page_index()
        .ok_or_else(|| vortex_err!("missing indexes"))?;
    let mut touches = 0;
    let mut distinct = 0;
    for col in 0..3 {
        let index = pages
            .offset_index(0, col)
            .ok_or_else(|| vortex_err!("missing offsets"))?;
        for page in index.page_locations() {
            let n = hits(
                u64::try_from(page.offset)?,
                u64::try_from(page.compressed_page_size)?,
            );
            touches += n;
            distinct += usize::from(n > 0);
        }
    }
    let active = outputs.iter().filter(|o| !o.rows.is_empty()).count();
    let batches = outputs
        .iter()
        .map(|o| o.batches.to_string())
        .collect::<Vec<_>>()
        .join("|");
    let first = outputs
        .iter()
        .filter_map(|o| o.first)
        .min()
        .ok_or_else(|| vortex_err!("no rows"))?;
    let wall = outputs.iter().map(|o| o.wall).max().unwrap_or_default();
    // Acknowledgements can outlive the final consumer. Report the full drain
    // separately and count occupancy only while at least one worker was live.
    let busy: Duration = io
        .busy
        .iter()
        .map(|r| r.end.min(wall).saturating_sub(r.start))
        .sum();
    assert!(busy <= wall);
    let cpu = |ns: Option<u64>| ns.map_or_else(|| "NA".to_owned(), |n| n.to_string());
    let transferred: u64 = io.ranges.iter().map(|r| r.end - r.start).sum();
    let service_ns = (transferred * 1_000_000_000).div_ceil(transport::BYTES_PER_SEC);
    assert!(io.last >= transport::RTT + Duration::from_nanos(service_ns));
    let chunks: usize = outputs.iter().map(|o| o.chunks).sum();
    let parked: Duration = outputs.iter().map(|o| o.parked).sum();
    let late: u64 = io
        .ranges
        .iter()
        .zip(&io.completed)
        .filter(|(_, at)| **at > wall)
        .map(|(r, _)| r.end - r.start)
        .sum();
    let label = target.map_or_else(|| "default".to_owned(), |n| n.to_string());
    let key = format!("{case:?},{label},{workers},{variant:?}");
    #[cfg(feature = "page-trace")]
    {
        transport::decoded(&key, &outputs)?;
        if std::env::var_os("SCANDAL_TIMELINE").is_some() {
            io.timeline(&key, &outputs, &meta);
        }
    }
    println!(
        "delayed,{key},{active},{batches},{chunks},{},{},{},{},{index_reads},{transferred},{touches},{distinct},{},{},{},{},{},{},{},{},{},{late},{},{},{}",
        transport::RTT.as_millis(),
        transport::BYTES_PER_SEC,
        rows.len(),
        io.ranges.len(),
        io.peak,
        variant.budget(),
        reservations.peak.load(Ordering::Relaxed),
        io.sampled_segment,
        first.as_nanos(),
        wall.as_nanos(),
        busy.as_nanos(),
        io.last.as_nanos(),
        io.pending_time.as_nanos(),
        parked.as_nanos(),
        cpu(outputs.iter().map(|o| o.cpu).sum()),
        cpu(io.cpu)
    );
    Ok(())
}

fn selected(key: &str, value: &str) -> bool {
    std::env::var(key).map_or(true, |list| list.split(',').any(|v| v.trim() == value))
}

#[test]
#[ignore = "concurrent predicate scan with overlapping physical reads"]
fn delayed_predicate_work() -> VortexResult<()> {
    println!(
        "delayed,case,target,workers,variant,output_workers,batches_by_worker,chunks,delay_ms,bytes_per_sec,rows,reads,index_reads,bytes,data_page_hits,distinct_pages,peak_outstanding,segment_target_bytes,peak_reserved_bytes,sampled_segment_bytes,first_ns,wall_ns,io_busy_ns,last_io_ns,pending_ns,late_bytes,parked_ns,workers_cpu_ns,pump_cpu_ns"
    );
    #[cfg(feature = "page-trace")]
    println!(
        "decoded,case,target,workers,variant,decodes,unique,within_worker,extra_workers,repeated_stored_bytes,codec_calls,repeated_codec_calls"
    );
    let mut ran = false;
    for case in [
        Case::Misaligned,
        Case::Aligned,
        Case::AlignedA,
        Case::Wide,
        Case::Dictionary,
        Case::Satisfied,
    ] {
        if !selected("SCANDAL_CASES", &format!("{case:?}")) {
            continue;
        }
        let bytes = case.write(true)?;
        for (label, target) in [
            ("default", None),
            ("256", Some(256)),
            ("1024", Some(1024)),
            ("4096", Some(4096)),
        ] {
            for workers in [1, 2, 4, 8] {
                for variant in [Variant::Base, Variant::Cold, Variant::Tight, Variant::Chunk] {
                    if selected("SCANDAL_TARGETS", label)
                        && selected("SCANDAL_WORKERS", &workers.to_string())
                        && selected("SCANDAL_VARIANTS", &format!("{variant:?}"))
                        && selected("SCANDAL_DELAY_MS", "30")
                    {
                        measure(case, &bytes, target, workers, variant)?;
                        ran = true;
                    }
                }
            }
        }
    }
    assert!(ran, "empty experiment selection");
    Ok(())
}
