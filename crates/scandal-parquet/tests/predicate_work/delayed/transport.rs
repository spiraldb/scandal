use std::collections::VecDeque;

#[cfg(feature = "page-trace")]
use parquet::file::metadata::ParquetMetaData;
#[cfg(feature = "page-trace")]
use rustc_hash::FxHashSet;
#[cfg(feature = "page-trace")]
use scandal_parquet::page_trace::PageDecode;

use super::*;

pub(super) const RTT: Duration = Duration::from_millis(30);
pub(super) const BYTES_PER_SEC: u64 = 16 << 20;

#[derive(Default)]
pub(super) struct Transfers {
    pub(super) ranges: Vec<Range<u64>>,
    #[cfg(feature = "page-trace")]
    issued: Vec<Duration>,
    pub(super) peak: usize,
    pub(super) busy: Vec<Range<Duration>>,
    pub(super) last: Duration,
    pub(super) pending_time: Duration,
    pub(super) completed: Vec<Duration>,
    pub(super) sampled_segment: usize,
    pub(super) cpu: Option<u64>,
}

// Each read has its own deadline. New demand wakes the pump even while
// earlier reads are outstanding. Equal delays preserve submission order.
pub(super) fn pump(
    run: &Run,
    scheduler: &IoScheduler,
    driver: &MemoryObjectDriver,
    budget: &SegmentBudget,
) -> VortexResult<Transfers> {
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut pending = VecDeque::new();
    let mut stats = Transfers::default();
    let start = run.begin();
    let cpu = thread_cpu_ns();
    let mut busy_since = start;
    let mut link_free = start;
    loop {
        // Snapshot both epochs before dispatch. A worker ending its turn can
        // unblock a hard-limit decision without submitting another read.
        let waiter = scheduler.driver_waiter();
        let memory = budget.waiter();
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
                #[cfg(feature = "page-trace")]
                stats.issued.push(now - start);
                if pending.is_empty() {
                    busy_since = now;
                }
                // RTTs overlap. Serialize only transmission after each RTT,
                // even when a burst of requests becomes eligible together.
                let ns = (u64::from(len_bytes) * 1_000_000_000).div_ceil(BYTES_PER_SEC);
                link_free = link_free.max(now + RTT) + Duration::from_nanos(ns);
                pending.push_back((link_free, now, read, ack));
            }
            stats.sampled_segment = stats.sampled_segment.max(budget.total_bytes());
            stats.peak = stats.peak.max(pending.len());
        }
        while let Some((_, issued, read, ack)) =
            pending.pop_front_if(|(due, ..)| *due <= Instant::now())
        {
            let result = driver
                .execute_read_sync(&read)
                .ok_or_else(|| vortex_err!("missing object"))?;
            let now = Instant::now();
            stats.completed.push(now - start);
            stats.pending_time += now - issued;
            if pending.is_empty() {
                stats.busy.push((busy_since - start)..(now - start));
                stats.last = now - start;
            }
            ack.complete(result);
        }
        if finished && pending.is_empty() {
            assert_eq!(stats.completed.len(), stats.ranges.len());
            assert_eq!(scheduler.in_flight_reads(), 0);
            assert_eq!(scheduler.in_flight_bytes(), 0);
            assert_eq!(scheduler.resource_snapshot().queued_logical_reads, 0);
            stats.cpu = elapsed_cpu(cpu);
            return Ok(stats);
        }
        if let Some(_registration) = waiter.register_scoped(waker.clone())
            && let Some(_memory) = memory.register_scoped(waker.clone())
        {
            match pending.front() {
                Some((due, ..)) => {
                    thread::park_timeout(due.saturating_duration_since(Instant::now()))
                }
                None => thread::park(),
            }
        }
    }
}

// Count extra (worker,page) pairs independently of execution order.
// Same-worker repeats remain even with perfect affinity.
#[cfg(feature = "page-trace")]
pub(super) fn decoded(key: &str, outputs: &[Output]) -> VortexResult<()> {
    let mut pages = FxHashSet::default();
    let mut pairs = FxHashSet::default();
    let (mut decodes, mut bytes, mut calls, mut repeated_calls) = (0usize, 0usize, 0usize, 0usize);
    for (worker, output) in outputs.iter().enumerate() {
        for &page in &output.pages {
            let PageDecode::Indexed {
                offset,
                stored_bytes,
                codec_bytes,
                ..
            } = page
            else {
                vortex_bail!("unattributed sequential decode")
            };
            decodes += 1;
            pairs.insert((worker, offset));
            calls += usize::from(codec_bytes.is_some());
            if !pages.insert(offset) {
                bytes += stored_bytes;
                repeated_calls += usize::from(codec_bytes.is_some());
            }
        }
    }
    assert!(!pages.is_empty());
    println!(
        "decoded,{key},{decodes},{},{},{},{bytes},{calls},{repeated_calls}",
        pages.len(),
        decodes - pairs.len(),
        pairs.len() - pages.len()
    );
    Ok(())
}

#[cfg(feature = "page-trace")]
impl Transfers {
    // Print after quiescence. Thread parking includes any run-queue delay
    // before returning from park, and a wake may be spurious.
    pub(super) fn timeline(&self, key: &str, outputs: &[Output], meta: &ParquetMetaData) {
        for ((range, issued), complete) in self.ranges.iter().zip(&self.issued).zip(&self.completed)
        {
            let field = ["row", "a", "b"]
                .into_iter()
                .enumerate()
                .find_map(|(i, name)| {
                    let (offset, len) = meta.row_group(0).column(i).byte_range();
                    (range.start >= offset && range.end <= offset + len).then_some(name)
                })
                .unwrap_or("other");
            println!(
                "transfer,{key},{field},{},{},{},{}",
                range.start,
                range.end,
                issued.as_nanos(),
                complete.as_nanos()
            );
        }
        for (worker, output) in outputs.iter().enumerate() {
            for pause in &output.pauses {
                println!(
                    "park,{key},{worker},{},{}",
                    pause.start.as_nanos(),
                    pause.end.as_nanos()
                );
            }
            if let Some(first) = output.first {
                println!("first,{key},{worker},{}", first.as_nanos());
            }
        }
    }
}
