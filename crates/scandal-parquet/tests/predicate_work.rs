//! Run with --ignored --nocapture. Time one ordered worker from scan open
//! through materializing all batches, with resident indexes and cold data.
//! Physical reads can include repeated pages. A round is a nonempty drain
//! of the scheduler. The RTT estimate assumes serial rounds with no overlap.
#![allow(clippy::tests_outside_test_module)]
#[cfg(feature = "page-trace")]
#[path = "predicate_work/repeats.rs"]
mod repeats;
#[cfg(feature = "page-trace")]
#[path = "predicate_work/trace.rs"]
mod trace;

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt32Array, UInt64Array};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::format::ScanHints;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext, LazyNode, Plan, bound};
use scandal::{HostMemoryAccountant, SegmentBudget};
use scandal_parquet::pages::trim_thread_local_page_caches;
use scandal_parquet::{ParquetFile, ParquetIoPump, ParquetSession};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

const ROWS: u64 = 30_720;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Case {
    Aligned,
    AlignedA,
    Misaligned,
    Satisfied,
    Clustered,
    Scattered,
    Shared,
    Dictionary,
    Asymmetric,
    Wide,
}

impl Case {
    // WHERE a > 0 AND b > 0. Each nonzero value identifies its source
    // within the cycle, so the shared projection checks actual values.
    fn a(self, row: u64) -> u32 {
        let keep = match self {
            Self::Satisfied => (row / 384).is_multiple_of(2),
            Self::Clustered => row < ROWS / 16,
            Self::Scattered => row.is_multiple_of(16),
            Self::Asymmetric | Self::Wide => row % 128 == 1,
            _ => row % 16 != 15,
        };
        if keep { (row % 251) as u32 + 1 } else { 0 }
    }

    fn b(self, row: u64) -> u32 {
        match self {
            Self::Satisfied | Self::Clustered | Self::Scattered => 1,
            _ => (row % 32) as u32,
        }
    }

    fn write(self, pad_footer: bool) -> VortexResult<Bytes> {
        let rows = 0..ROWS;
        let wide = "x".repeat(96);
        let b: ArrayRef = if self == Self::Wide {
            let low = "a".repeat(96);
            Arc::new(StringArray::from_iter_values(
                rows.clone()
                    .map(|r| if self.b(r) == 0 { &low } else { &wide }),
            ))
        } else {
            Arc::new(UInt32Array::from_iter_values(
                rows.clone().map(|r| self.b(r)),
            ))
        };
        let batch = RecordBatch::try_from_iter([
            (
                "row",
                Arc::new(UInt64Array::from_iter_values(rows.clone())) as ArrayRef,
            ),
            (
                "a",
                Arc::new(UInt32Array::from_iter_values(
                    rows.clone().map(|r| self.a(r)),
                )) as ArrayRef,
            ),
            ("b", b),
            (
                "unused",
                Arc::new(StringArray::from_iter_values(rows.map(|_| &wide))) as ArrayRef,
            ),
        ])
        .map_err(|e| vortex_err!("{e}"))?;
        let mut props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(512)
            .set_write_batch_size(64);
        // Keep page indexes out of the speculative footer tail so opening
        // without resident indexes requires a real read in the delayed test.
        if pad_footer {
            props = props.set_key_value_metadata(Some(vec![KeyValue::new(
                "padding".into(),
                "x".repeat(64 << 10),
            )]));
        }
        if self != Self::Aligned {
            if self != Self::AlignedA {
                props = props.set_column_data_page_size_limit(ColumnPath::from("a"), 1_500);
            }
            props = props.set_column_data_page_size_limit(ColumnPath::from("unused"), 31_000);
            if self == Self::Dictionary {
                props = props
                    .set_column_dictionary_enabled(ColumnPath::from("b"), true)
                    .set_column_compression(
                        ColumnPath::from("b"),
                        Compression::ZSTD(Default::default()),
                    );
            } else {
                props = props.set_column_data_page_size_limit(
                    ColumnPath::from("b"),
                    if self == Self::Wide { 25_000 } else { 1_000 },
                );
            }
        }
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props.build()))
            .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
        writer.close().map_err(|e| vortex_err!("{e}"))?;
        Ok(Bytes::from(out))
    }

    fn check_layout(self, file: &ParquetFile) -> VortexResult<()> {
        let meta = file.metadata();
        assert_eq!(meta.num_row_groups(), 1);
        let pages = meta
            .page_index()
            .ok_or_else(|| vortex_err!("missing indexes"))?;
        let steps = match self {
            Self::Aligned => [512; 4],
            Self::AlignedA => [512, 512, 256, 320],
            Self::Dictionary => [512, 384, 512, 320],
            _ => [512, 384, 256, 320],
        };
        for (column, step) in steps.into_iter().enumerate() {
            let index = pages
                .offset_index(0, column)
                .ok_or_else(|| vortex_err!("missing offsets"))?;
            let starts = index
                .page_locations()
                .iter()
                .map(|page| page.first_row_index);
            assert!(
                starts.eq((0..i64::try_from(ROWS)?).step_by(step)),
                "{self:?} column {column}"
            );
        }
        assert_eq!(
            meta.row_group(0)
                .column(2)
                .dictionary_page_offset()
                .is_some(),
            self == Self::Dictionary
        );
        Ok(())
    }

    fn request(self, file: &ParquetFile) -> VortexResult<ScanRequest> {
        let positive = |name| bound::gt(bound::col(name, file.dtype().clone()), bound::lit(0_u32));
        let b = if self == Self::Wide {
            bound::gt(bound::col("b", file.dtype().clone()), bound::lit("m"))
        } else {
            positive("b")
        };
        let filter = bound::and(positive("a"), b);
        let mut projection = vec![FieldOrdinal(0)];
        if self == Self::Shared {
            projection.push(FieldOrdinal(1));
        }
        Ok(ScanRequest::project_columns(
            file.dtype(),
            Some(filter),
            ColumnSelection::from_indices(projection),
        )?
        .with_hints(ScanHints {
            target_morsel_rows: Some(256),
            ..ScanHints::default()
        }))
    }
}

#[derive(Default, Debug)]
struct Reservations {
    current: AtomicUsize,
    peak: AtomicUsize,
}

impl HostMemoryAccountant for Reservations {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        let next = self.current.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.peak.fetch_max(next, Ordering::Relaxed);
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        self.current.fetch_sub(bytes, Ordering::Relaxed);
    }
}

fn open(spec: &ObjectSpec, bytes: &Bytes, resident: bool) -> VortexResult<ParquetFile> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let mut future = std::pin::pin!(async {
        if resident {
            ParquetFile::open_with_page_indexes(spec, ParquetSession::new(), &mut io).await
        } else {
            ParquetFile::open(spec, ParquetSession::new(), &mut io).await
        }
    });
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..1024 {
        if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
            return result;
        }
        ParquetIoPump::pump_in_memory(&scheduler, bytes);
    }
    vortex_bail!("open stalled")
}

fn thread_cpu_ns() -> Option<u64> {
    std::fs::read_to_string("/proc/thread-self/schedstat")
        .ok()?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

fn trial(case: Case, bytes: &Bytes, profile: ObjectLatencyProfile) -> VortexResult<()> {
    let spec = ObjectSpec::new(
        ObjectIdentity::unique("work.parquet"),
        16,
        None,
        Some(u64::try_from(bytes.len())?),
    )
    .with_latency_profile(profile);
    let file = open(&spec, bytes, true)?;
    case.check_layout(&file)?;
    let meta = Arc::clone(file.metadata());
    let request = case.request(&file)?;
    let plan = Arc::new(Plan::Lazy(Arc::new(file)));
    let reservations = Arc::new(Reservations::default());
    let budget = SegmentBudget::new(64 << 20).with_accountant(Arc::clone(&reservations) as _);
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let driver = MemoryObjectDriver::new();
    driver.insert(scheduler.register(spec), bytes.clone());
    let mut rows = Vec::with_capacity(usize::try_from(ROWS)?);
    let mut shared = Vec::with_capacity(rows.capacity());
    let mut ranges = Vec::<Range<u64>>::new();
    let mut reads = Vec::new();
    let mut rounds = 0_u64;
    let mut batches = 0;
    let mut sampled = 0;
    let mut first = 0;
    let mut first_rounds = 0;
    trim_thread_local_page_caches();
    let cpu = thread_cpu_ns();
    let start = Instant::now();
    #[cfg(feature = "page-trace")]
    let (mut trace, builder) = trace::Trace::attach(
        Scan::builder_with_scheduler(plan, request, scheduler, ScanOrder::RowOrdered)?,
        |_| {},
    );
    #[cfg(feature = "page-trace")]
    let scan = builder.start();
    #[cfg(feature = "page-trace")]
    let mut decodes = repeats::Decodes::default();
    #[cfg(not(feature = "page-trace"))]
    let scan = Scan::open_with_scheduler(plan, request, scheduler, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut ctx = scan.session().create_execution_ctx();
    for step in 0..100_000 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                #[cfg(feature = "page-trace")]
                let result = {
                    let start = work.delivery_row_start();
                    let first = trace.pages.len();
                    let result = trace.compute(|| work.execute_with(&mut ctx));
                    decodes.record(start, &trace.pages[first..])?;
                    result
                };
                #[cfg(not(feature = "page-trace"))]
                let result = work.execute_with(&mut ctx);
                worker.complete(result)?;
            }
            ScanWorkerProgress::Batch(batch) => {
                batches += 1;
                let fields = batch.execute::<StructArray>(&mut ctx)?;
                let values = fields
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                rows.extend_from_slice(values.as_slice::<u64>());
                if case == Case::Shared {
                    let a = fields
                        .unmasked_field(1)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    shared.extend_from_slice(a.as_slice::<u32>());
                }
                if batches == 1 {
                    first = start.elapsed().as_nanos();
                    first_rounds = rounds;
                }
            }
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {}
        }
        assert!(step < 99_999, "scan stalled");
        scan.scheduler().take_reads(usize::MAX, &mut reads);
        sampled = sampled.max(budget.total_bytes());
        rounds += u64::from(!reads.is_empty());
        for read in reads.drain(..) {
            let ByteRead::Range {
                byte_offset,
                len_bytes,
                ..
            } = read.read
            else {
                vortex_bail!("unexpected suffix after open")
            };
            ranges.push(byte_offset..byte_offset + u64::from(len_bytes));
            let id = read.id;
            #[cfg(feature = "page-trace")]
            trace.dispatch(id.0, byte_offset..byte_offset + u64::from(len_bytes));
            let result = driver
                .execute_read_sync(&read)
                .ok_or_else(|| vortex_err!("missing object"))?;
            scan.scheduler().complete(id, result);
            #[cfg(feature = "page-trace")]
            trace.completed(id.0);
        }
        #[cfg(feature = "page-trace")]
        trace.end_wave();
    }
    let wall = start.elapsed().as_nanos();
    let cpu = thread_cpu_ns()
        .zip(cpu)
        .map_or_else(|| "NA".to_owned(), |(end, start)| (end - start).to_string());
    drop(worker);
    #[cfg(feature = "page-trace")]
    {
        trace.report(case, profile.rtt_ns, rows.len());
        if profile.rtt_ns == 30_000_000 {
            decodes.report(case, &meta, &ranges)?;
        }
    }
    drop(scan);
    drop(budget);
    assert_eq!(reservations.current.load(Ordering::Relaxed), 0);
    let expected = (0..ROWS).filter(|&r| case.a(r) > 0 && case.b(r) > 0);
    assert!(rows.iter().copied().eq(expected.clone()), "{case:?}");
    if case == Case::Shared {
        assert!(shared.into_iter().eq(expected.map(|r| case.a(r))));
    }
    let transferred: u64 = ranges.iter().map(|r| r.end - r.start).sum();
    let hits = |col| {
        let (offset, len) = meta.row_group(0).column(col).byte_range();
        ranges
            .iter()
            .filter(|r| r.start < offset + len && offset < r.end)
            .count()
    };
    assert_eq!(hits(3), 0);
    // Intersections with indexed data pages count repeated transfers.
    // They exclude dictionary pages and cannot establish decode counts.
    let pages = meta
        .page_index()
        .ok_or_else(|| vortex_err!("missing indexes"))?;
    let mut touches = 0_usize;
    let mut distinct = 0_usize;
    for col in 0..3 {
        let index = pages
            .offset_index(0, col)
            .ok_or_else(|| vortex_err!("missing offsets"))?;
        for page in index.page_locations() {
            let offset = u64::try_from(page.offset)?;
            let end = offset + u64::try_from(page.compressed_page_size)?;
            let n = ranges
                .iter()
                .filter(|r| r.start < end && offset < r.end)
                .count();
            touches += n;
            distinct += usize::from(n > 0);
        }
    }
    let peak = reservations.peak.load(Ordering::Relaxed);
    let estimate = wall + u128::from(rounds * profile.rtt_ns);
    println!(
        "work,{case:?},{},{},{batches},{},{transferred},{rounds},{},{},{},{touches},{distinct},{peak},{sampled},{first},{first_rounds},{wall},{cpu},{estimate}",
        profile.rtt_ns,
        rows.len(),
        ranges.len(),
        hits(0),
        hits(1),
        hits(2)
    );
    Ok(())
}

#[test]
#[ignore = "physical scan work and timing comparison"]
fn predicate_work() -> VortexResult<()> {
    println!(
        "work,case,rtt_ns,rows,batches,reads,bytes,rounds,row_reads,a_reads,b_reads,data_page_hits,distinct_pages,peak_reserved_bytes,sampled_segment_bytes,first_ns,first_rounds,wall_ns,cpu_ns,wall_plus_rtt_ns"
    );
    #[cfg(feature = "page-trace")]
    println!(
        "decode,case,rtt_ns,data_pages,dictionary_pages,page_body_bytes,codec_calls,codec_output_bytes,repeat_pages,repeat_codec_calls,repeated_stored_bytes,scope_rejected,scope_proven,expired,exact_rows,output_rows,cold_bytes,linked_decisions,ambiguous_decodes,unsettled_reads"
    );
    #[cfg(feature = "page-trace")]
    println!(
        "repeat,case,worker,anchor,field,page,offset,first_row,end_row,previous_window,window,reason,stored_bytes,body_bytes,codec_bytes,covering_transfers"
    );
    for case in [
        Case::Aligned,
        Case::Misaligned,
        Case::Satisfied,
        Case::Clustered,
        Case::Scattered,
        Case::Shared,
        Case::Dictionary,
        Case::Asymmetric,
        Case::Wide,
    ] {
        let bytes = case.write(false)?;
        for profile in [
            ObjectLatencyProfile::in_memory(),
            ObjectLatencyProfile::object_store(),
        ] {
            if std::env::var("SCANDAL_DELAY_MS").map_or(true, |list| {
                list.split(',')
                    .any(|d| d.trim().parse::<u64>() == Ok(profile.rtt_ns / 1_000_000))
            }) {
                trial(case, &bytes, profile)?;
            }
        }
    }
    Ok(())
}

#[path = "predicate_work/delayed.rs"]
mod delayed;
