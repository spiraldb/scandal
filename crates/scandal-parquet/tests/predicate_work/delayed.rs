//! Cold payload reads with resident page indexes. Start after scan open and
//! worker registration. Stop at the last worker's Done, before sorting.
//! SCANDAL_CASES=Misaligned,Wide SCANDAL_TARGETS=256 SCANDAL_WORKERS=4
//! SCANDAL_DELAY_MS=30 selects a subset. Omit all four for the full matrix.

use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;
use std::sync::{Barrier, OnceLock};
use std::task::Wake;
use std::thread;
use std::time::Duration;

use scandal::operator::scan::ScanWorker;

use super::*;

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
struct Transfers {
    ranges: Vec<Range<u64>>,
    peak: usize,
    busy: Vec<Range<Duration>>,
    last: Duration,
    cpu: Option<u64>,
}

// Each read has its own deadline. New demand wakes the pump even while
// earlier reads are outstanding. Equal delays preserve submission order.
fn pump(
    run: &Run,
    scheduler: &IoScheduler,
    driver: &MemoryObjectDriver,
    delay: Duration,
) -> VortexResult<Transfers> {
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut pending = VecDeque::new();
    let mut stats = Transfers::default();
    let start = run.begin();
    let cpu = thread_cpu_ns();
    let mut busy_since = start;
    loop {
        let waiter = scheduler.driver_waiter();
        let finished = run.finished.load(Ordering::Acquire);
        if !finished {
            for (read, ack) in scheduler.issue_reads(None, usize::MAX) {
                let ByteRead::Range {
                    byte_offset,
                    len_bytes,
                    ..
                } = read.read
                else {
                    vortex_bail!("unexpected suffix after open")
                };
                stats
                    .ranges
                    .push(byte_offset..byte_offset + u64::from(len_bytes));
                let now = Instant::now();
                if pending.is_empty() {
                    busy_since = now;
                }
                pending.push_back((now + delay, read, ack));
            }
            stats.peak = stats.peak.max(pending.len());
        }
        while let Some((_, read, ack)) = pending.pop_front_if(|(due, ..)| *due <= Instant::now()) {
            let result = driver
                .execute_read_sync(read)
                .ok_or_else(|| vortex_err!("missing object"))?;
            if pending.is_empty() {
                let now = Instant::now();
                stats.busy.push((busy_since - start)..(now - start));
                stats.last = now - start;
            }
            ack.complete(result);
        }
        if finished && pending.is_empty() {
            stats.cpu = elapsed_cpu(cpu);
            return Ok(stats);
        }
        if let Some(_registration) = waiter.register_scoped(waker.clone()) {
            match pending.front() {
                Some((due, ..)) => {
                    thread::park_timeout(due.saturating_duration_since(Instant::now()))
                }
                None => thread::park(),
            }
        }
    }
}

#[derive(Default)]
struct Output {
    rows: Vec<u64>,
    batches: usize,
    first: Option<Duration>,
    wall: Duration,
    cpu: Option<u64>,
}

// On a failed worker or pump, release all peers before waiting for joins.
fn guarded<T>(scan: &Scan, run: impl FnOnce() -> VortexResult<T>) -> VortexResult<T> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run));
    if !matches!(result, Ok(Ok(_))) {
        scan.cancel();
    }
    result.unwrap_or_else(|error| std::panic::resume_unwind(error))
}

fn consume(run: &Run, scan: &Scan, mut worker: ScanWorker) -> VortexResult<Output> {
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
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute_with(&mut ctx)?)?,
            ScanWorkerProgress::Batch(batch) => {
                let fields = batch.execute::<StructArray>(&mut ctx)?;
                let values = fields
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                out.rows.extend_from_slice(values.as_slice::<u64>());
                if !out.rows.is_empty() {
                    out.first.get_or_insert_with(|| start.elapsed());
                }
                out.batches += 1;
            }
            ScanWorkerProgress::Blocked(waiter) => {
                if let Some(_registration) = waiter.register_scoped(waker.clone()) {
                    thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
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

fn measure(
    case: Case,
    bytes: &Bytes,
    target: Option<u64>,
    workers: usize,
    delay_ms: u64,
) -> VortexResult<()> {
    let delay = Duration::from_millis(delay_ms);
    let profile = if delay.is_zero() {
        ObjectLatencyProfile::in_memory()
    } else {
        ObjectLatencyProfile {
            rtt_ns: u64::try_from(delay.as_nanos())?,
            ..ObjectLatencyProfile::object_store()
        }
    };
    let spec = ObjectSpec::new(
        ObjectIdentity::unique("delayed.parquet"),
        16,
        None,
        Some(u64::try_from(bytes.len())?),
    )
    .with_latency_profile(profile);
    let file = open(&spec, bytes)?;
    case.check_layout(&file)?;
    let meta = Arc::clone(file.metadata());
    let request = case.request(&file)?.with_hints(ScanHints {
        target_morsel_rows: target,
        ..ScanHints::default()
    });
    let plan = Arc::new(Plan::Lazy(Arc::new(file)));
    let reservations = Arc::new(Reservations::default());
    let budget = SegmentBudget::new(64 << 20).with_accountant(Arc::clone(&reservations) as _);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let driver = MemoryObjectDriver::new();
    driver.insert(scheduler.register(spec), bytes.clone());
    let scan = Scan::open_with_scheduler(plan, request, scheduler, ScanOrder::Unordered)?;
    let run = Run {
        ready: Barrier::new(workers + 1),
        start: OnceLock::new(),
        finished: AtomicBool::new(false),
    };
    let (outputs, io) = thread::scope(|scope| -> VortexResult<_> {
        let run = &run;
        let scan = &scan;
        let driver = &driver;
        let pump =
            scope.spawn(move || guarded(scan, || pump(run, scan.scheduler(), driver, delay)));
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let worker = scan.worker();
                scope.spawn(move || guarded(scan, || consume(run, scan, worker)))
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
    })?;
    drop(scan);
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
    println!(
        "delayed,{case:?},{},{workers},{active},{batches},{delay_ms},{},{},{transferred},{touches},{distinct},{},{},{},{},{},{},{},{}",
        target.map_or_else(|| "default".to_owned(), |n| n.to_string()),
        rows.len(),
        io.ranges.len(),
        io.peak,
        reservations.peak.load(Ordering::Relaxed),
        first.as_nanos(),
        wall.as_nanos(),
        busy.as_nanos(),
        io.last.as_nanos(),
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
        "delayed,case,target,workers,output_workers,batches_by_worker,delay_ms,rows,reads,bytes,data_page_hits,distinct_pages,peak_outstanding,peak_reserved_bytes,first_ns,wall_ns,io_busy_ns,last_io_ns,workers_cpu_ns,pump_cpu_ns"
    );
    let mut ran = false;
    for case in [
        Case::Misaligned,
        Case::Aligned,
        Case::Wide,
        Case::Dictionary,
    ] {
        if !selected("SCANDAL_CASES", &format!("{case:?}")) {
            continue;
        }
        let bytes = case.write()?;
        for (label, target) in [
            ("default", None),
            ("256", Some(256)),
            ("1024", Some(1024)),
            ("4096", Some(4096)),
        ] {
            for workers in [1, 4] {
                for delay in [0, 30] {
                    if selected("SCANDAL_TARGETS", label)
                        && selected("SCANDAL_WORKERS", &workers.to_string())
                        && selected("SCANDAL_DELAY_MS", &delay.to_string())
                    {
                        measure(case, &bytes, target, workers, delay)?;
                        ran = true;
                    }
                }
            }
        }
    }
    assert!(ran, "empty experiment selection");
    Ok(())
}
