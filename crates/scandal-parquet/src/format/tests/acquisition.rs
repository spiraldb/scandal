//! Distinguish Bloom, page-index and data reads at the scheduler's physical dispatch boundary.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use bytes::Bytes;
use parking_lot::Mutex;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::format::{IndexProbeCounters, IndexProbeSnapshot, ScanRequirements};
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{EvidencePolicy, Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    ColumnSelection, CompareOperator, FieldOrdinal, IoContext, LazyNode, Plan, bound, col, dynamic,
};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::scalar::{Scalar, ScalarValue};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::Open;
use crate::format::{PageIndexes, ParquetFile};
use crate::metadata::pq_err;
use crate::tests::run_sans_io;
use crate::{ParquetMetadataLoader, ParquetSession};

mod deletes;
mod dispatch;
mod frontier;
mod native;
mod ordered;
mod refinement;
mod windows;

const PROBE: u64 = (1 << 63) + 10_005;

/// Even keys in both groups, except for one odd key at file row 67. The first page in
/// each group brackets the probe, so neither footer nor page statistics can rule it out.
fn write_file() -> VortexResult<Bytes> {
    let keys = UInt64Array::from_iter_values((0..128_u64).map(|row| match row {
        67 => PROBE,
        _ => match row % 64 {
            0 => 2,
            63 => u64::MAX - 1,
            i => PROBE - 5 + 2 * i,
        },
    }));
    write_keys(keys, 64)
}

fn write_keys(keys: UInt64Array, group_rows: usize) -> VortexResult<Bytes> {
    write_keys_with_stats(keys, group_rows, EnabledStatistics::Page)
}

fn write_keys_with_stats(
    keys: UInt64Array,
    group_rows: usize,
    stats: EnabledStatistics,
) -> VortexResult<Bytes> {
    let rows = u64::try_from(keys.len())?;
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(keys) as ArrayRef),
        (
            "payload",
            Arc::new(UInt64Array::from_iter_values(0..rows)) as ArrayRef,
        ),
    ])
    .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(group_rows))
        .set_data_page_row_count_limit(16)
        .set_write_batch_size(16)
        .set_dictionary_enabled(false)
        .set_column_bloom_filter_fpp(ColumnPath::from("id"), 1e-6)
        .set_column_bloom_filter_max_ndv(ColumnPath::from("id"), 64)
        .set_statistics_enabled(stats)
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    Ok(Bytes::from(out))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Timing {
    Immediate,
    Delayed,
    PageFirst,
    Handoff,
}

#[derive(Default)]
struct Trace {
    payload: Vec<u64>,
    reads: Vec<Range<u64>>,
    compute_turns: usize,
    rounds: usize,
    before_first_completion: usize,
}

impl Trace {
    fn drive(
        scan: &Scan,
        object: ObjectId,
        bytes: Bytes,
        dispatched: impl FnMut(Range<u64>),
    ) -> VortexResult<Self> {
        Self::drive_timed(scan, object, bytes, Timing::Immediate, dispatched)
    }

    fn drive_timed(
        scan: &Scan,
        object: ObjectId,
        bytes: Bytes,
        timing: Timing,
        mut dispatched: impl FnMut(Range<u64>),
    ) -> VortexResult<Self> {
        let driver = MemoryObjectDriver::new();
        driver.insert(object, bytes);
        let mut worker = scan.worker();
        let mut ctx = scan.session().create_execution_ctx();
        let mut trace = Self::default();
        let mut held = None;
        let mut reads = Vec::new();
        for _ in 0..1024 {
            let mut repoll = match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    trace.compute_turns += 1;
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(batch) => {
                    let fields = batch.execute::<StructArray>(&mut ctx)?;
                    let values = fields
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    if timing == Timing::Handoff && trace.payload.is_empty() {
                        let successor = scan.worker();
                        worker = successor;
                    }
                    trace.payload.extend_from_slice(values.as_slice::<u64>());
                    true
                }
                ScanWorkerProgress::Done => {
                    if timing == Timing::PageFirst {
                        let (id, result) =
                            held.ok_or_else(|| vortex_err!("missing pending Bloom read"))?;
                        let io = scan.scheduler();
                        assert!(io.retire_if_unused(id));
                        assert_eq!(io.resource_snapshot().in_flight_reads, 1);
                        let bloom = &trace.reads[0];
                        assert_eq!(
                            io.in_flight_bytes(),
                            usize::try_from(bloom.end - bloom.start)?
                        );
                        io.complete(id, result);
                        assert_eq!(io.in_flight_bytes(), 0);
                        assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
                        assert_eq!(io.take_reads(32, &mut reads), 0);
                    }
                    return Ok(trace);
                }
                ScanWorkerProgress::Blocked(waiter) => waiter.has_advanced(),
                ScanWorkerProgress::Yield => true,
            };
            scan.scheduler().take_reads(32, &mut reads);
            trace.rounds += usize::from(!reads.is_empty());
            if trace.reads.is_empty() && !reads.is_empty() {
                if matches!(timing, Timing::Delayed | Timing::PageFirst) {
                    // Allow an idle turn to arm speculation and one to issue it.
                    for _ in 0..2 {
                        if !repoll {
                            break;
                        }
                        repoll = match worker.step()? {
                            ScanWorkerProgress::Compute(work) => {
                                trace.compute_turns += 1;
                                worker.complete(work.execute())?;
                                continue;
                            }
                            ScanWorkerProgress::Blocked(waiter) => waiter.has_advanced(),
                            ScanWorkerProgress::Yield => true,
                            _ => vortex_bail!("unexpected output before completing the first read"),
                        };
                        let extra = scan.scheduler().take_reads(32, &mut reads);
                        trace.rounds += usize::from(extra > 0);
                    }
                }
                trace.before_first_completion = reads.len();
            }
            for read in reads.drain(..) {
                assert_eq!(read.object, object);
                let ByteRead::Range {
                    byte_offset: offset,
                    len_bytes: len,
                    ..
                } = read.read
                else {
                    vortex_bail!("unexpected suffix read after loading the footer")
                };
                let range = offset..offset + u64::from(len);
                dispatched(range.clone());
                trace.reads.push(range);
                let id = read.id;
                let result = driver
                    .execute_read_sync(&read)
                    .ok_or_else(|| vortex_err!("missing Parquet object"))?;
                if timing == Timing::PageFirst && trace.reads.len() == 1 {
                    // Hold the first physical read through Done, including payload I/O.
                    held = Some((id, result));
                } else {
                    scan.scheduler().complete(id, result);
                }
            }
        }
        vortex_bail!("worker stalled while scanning cold Parquet metadata")
    }

    fn touches(&self, range: Range<u64>) -> bool {
        self.reads
            .iter()
            .any(|r| r.start < range.end && range.start < r.end)
    }

    fn bytes(&self) -> u64 {
        self.reads.iter().map(|r| r.end - r.start).sum()
    }

    fn check_reads(
        &self,
        metadata: &ParquetMetaData,
        wait: bool,
        refine: bool,
    ) -> VortexResult<()> {
        for (group, rg) in metadata.row_groups().iter().enumerate() {
            let key = rg.column(0);
            let bloom = u64::try_from(
                key.bloom_filter_offset()
                    .ok_or_else(|| vortex_err!("missing Bloom filter"))?,
            )?;
            let length = u64::try_from(
                key.bloom_filter_length()
                    .ok_or_else(|| vortex_err!("missing Bloom length"))?,
            )?;
            assert_eq!(
                self.touches(bloom..bloom + length),
                wait,
                "Bloom group {group}"
            );
            let survives = !wait || group == 1;
            for index in [key.column_index_range(), key.offset_index_range()] {
                let range = index.ok_or_else(|| vortex_err!("missing key page index"))?;
                assert_eq!(
                    self.touches(range),
                    survives && refine,
                    "page index group {group}"
                );
            }
            let (start, size) = key.byte_range();
            assert_eq!(
                self.touches(start..start + size),
                survives,
                "key group {group}"
            );
            if !survives {
                let payload = rg.column(1);
                let (start, size) = payload.byte_range();
                assert!(!self.touches(start..start + size));
                for index in [payload.column_index_range(), payload.offset_index_range()]
                    .into_iter()
                    .flatten()
                {
                    assert!(!self.touches(index));
                }
            }
        }
        Ok(())
    }
}

fn cold_file(
    bytes: &Bytes,
    profile: ObjectLatencyProfile,
) -> VortexResult<(Arc<IoScheduler>, ObjectId, ParquetFile)> {
    open_file(bytes, profile, false)
}

fn open_file(
    bytes: &Bytes,
    profile: ObjectLatencyProfile,
    resident: bool,
) -> VortexResult<(Arc<IoScheduler>, ObjectId, ParquetFile)> {
    let len = u64::try_from(bytes.len())?;
    let spec = ObjectSpec::new(ObjectIdentity::unique("cold.parquet"), 16, None, Some(len))
        .with_latency_profile(profile);
    open_spec(bytes, spec, resident)
}

fn open_spec(
    bytes: &Bytes,
    spec: ObjectSpec,
    resident: bool,
) -> VortexResult<(Arc<IoScheduler>, ObjectId, ParquetFile)> {
    open_columns(
        bytes,
        spec,
        if resident {
            Open::All
        } else {
            Open::FooterOnly
        },
    )
}

fn open_columns(
    bytes: &Bytes,
    spec: ObjectSpec,
    how: Open,
) -> VortexResult<(Arc<IoScheduler>, ObjectId, ParquetFile)> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let len = u64::try_from(bytes.len())?;
    let object = scheduler.register(spec.clone());
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let loader = ParquetMetadataLoader::new(object, len).with_tail_prefetch(0);
    let (metadata, _, _) = run_sans_io(&scheduler, bytes, loader.load_footer(&mut io))?;
    assert!(metadata.page_index().is_none());
    let (metadata, indexes) = if matches!(how, Open::FooterOnly) {
        (
            metadata,
            PageIndexes::Leaves {
                resident: Vec::new(),
                tail: None,
            },
        )
    } else {
        let groups = (0..metadata.num_row_groups()).collect::<Vec<_>>();
        let columns = if matches!(how, Open::Key) {
            vec![0]
        } else {
            (0..metadata.file_metadata().schema_descr().num_columns()).collect()
        };
        let load = loader.load_page_indexes(metadata, &groups, &columns, &columns, &mut io);
        let (loaded, _, _) = run_sans_io(&scheduler, bytes, load)?;
        assert!(loaded.page_index().is_some());
        let indexes = if matches!(how, Open::Key) {
            PageIndexes::Leaves {
                resident: columns,
                tail: None,
            }
        } else {
            PageIndexes::All
        };
        (loaded, indexes)
    };
    let file = ParquetFile::new(spec, metadata, len, ParquetSession::new(), indexes)?;
    Ok((scheduler, object, file))
}

fn trial(bytes: &Bytes, policy: EvidencePolicy, count: bool) -> VortexResult<Trace> {
    let (scheduler, object, file) = cold_file(bytes, ObjectLatencyProfile::in_memory())?;
    let metadata = file.metadata();
    assert_eq!(metadata.num_row_groups(), 2);
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let filter = bound::eq(bound::col("id", file.dtype().clone()), bound::lit(PROBE));
    let base_request = ScanRequest::project_columns(
        file.dtype(),
        Some(filter),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let mut request = base_request.for_expansion(&ParquetSession::new());
    let counters = Arc::new(IndexProbeCounters::default());
    if count {
        request = request.with_index_probes(Arc::clone(&counters));
    }
    let (plan, gets, _) = run_sans_io(&scheduler, bytes, file.plan_file(&request, &mut io))?;
    assert_eq!(gets, 0, "planning must leave both index tiers cold");
    assert_eq!(
        scheduler.resource_snapshot().queued_logical_reads,
        0,
        "plan queued a read"
    );
    assert_eq!(plan.plan.row_domain().estimated_rows(), 128);
    let scan = Scan::builder_with_scheduler(
        plan.plan,
        base_request,
        Arc::clone(&scheduler),
        ScanOrder::RowOrdered,
    )?
    .with_options(ScanOptions::new().with_evidence_policy(policy))
    .with_session(ParquetSession::new())
    .start();
    let trace = Trace::drive(&scan, object, bytes.clone(), |_| {})?;
    assert_eq!(trace.payload, [67], "{policy:?} counters={count}");

    eprintln!(
        "{policy:?} counters={count} dispatches={} requests={} bytes={}",
        trace.rounds,
        trace.reads.len(),
        trace.bytes()
    );
    let wait = policy == EvidencePolicy::WaitForEvidence;
    trace.check_reads(
        metadata,
        wait,
        policy != EvidencePolicy::SkipOptionalEvidence,
    )?;
    let expected = if count && wait {
        IndexProbeSnapshot {
            probes: 2,
            zones_pruned: 1,
        }
    } else {
        IndexProbeSnapshot::default()
    };
    assert_eq!(counters.snapshot(), expected);
    Ok(trace)
}

#[test]
fn waiting_for_high_bit_u64_bloom_skips_rejected_group_page_indexes() -> VortexResult<()> {
    let bytes = write_file()?;
    let plain = trial(&bytes, EvidencePolicy::WaitForEvidence, false)?;
    let counted = trial(&bytes, EvidencePolicy::WaitForEvidence, true)?;
    // A telemetry-only suspension can let a racing payload overtake the proof.
    assert_eq!(plain.compute_turns, counted.compute_turns);
    assert_eq!(plain.reads, counted.reads);
    Ok(())
}

#[test]
fn bypassing_bloom_reads_both_groups_and_keeps_the_residual() -> VortexResult<()> {
    let bytes = write_file()?;
    for count in [false, true] {
        trial(&bytes, EvidencePolicy::SkipOptionalEvidence, count)?;
    }
    Ok(())
}

#[test]
fn adaptive_probe_prices_the_extra_round_trip_for_an_isolated_group() -> VortexResult<()> {
    // Repeat 64 distinct even keys so the Bloom is cheap relative to the
    // uncompressed chunk. A single group leaves no other work to hide latency.
    let keys = UInt64Array::from_iter_values((0..1024_u64).map(|i| PROBE - 5 + 2 * (i % 64)));
    let bytes = write_keys(keys, 1024)?;
    for (profile, probe) in [
        (ObjectLatencyProfile::in_memory(), true),
        (ObjectLatencyProfile::object_store(), false),
    ] {
        let (scheduler, object, file) = cold_file(&bytes, profile)?;
        let metadata = Arc::clone(file.metadata());
        assert_eq!(metadata.num_row_groups(), 1);
        let filter = bound::eq(bound::col("id", file.dtype().clone()), bound::lit(PROBE));
        let request = ScanRequest::project_columns(
            file.dtype(),
            Some(filter),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?;
        let scan = Scan::builder_with_scheduler(
            Arc::new(Plan::Lazy(Arc::new(file))),
            request,
            scheduler,
            ScanOrder::RowOrdered,
        )?
        .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::Adaptive))
        .with_session(ParquetSession::new())
        .start();
        let trace = Trace::drive(&scan, object, bytes.clone(), |_| {})?;
        assert!(trace.payload.is_empty());
        trace.check_reads(&metadata, probe, probe)?;
    }
    Ok(())
}

#[test]
fn membership_arriving_during_page_index_io_revisits_the_selected_group() -> VortexResult<()> {
    let bytes = write_file()?;
    let (scheduler, object, file) = cold_file(&bytes, ObjectLatencyProfile::in_memory())?;
    let metadata = Arc::clone(file.metadata());
    let key = metadata.row_group(0).column(0);
    let index = key
        .column_index_range()
        .ok_or_else(|| vortex_err!("missing page index"))?;
    let bloom = u64::try_from(
        key.bloom_filter_offset()
            .ok_or_else(|| vortex_err!("missing Bloom"))?,
    )?;
    let rhs = Arc::new(Mutex::new(None::<ScalarValue>));
    let reader = Arc::clone(&rhs);
    let probe = Scalar::from(PROBE);
    let filter = dynamic(
        CompareOperator::Eq,
        move || reader.lock().clone(),
        probe.dtype().clone(),
        true,
        col("id"),
    )
    .bind(file.dtype())?;
    let request = ScanRequest::project_columns(
        file.dtype(),
        Some(filter),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?
    .with_requirements(ScanRequirements {
        dynamic_zone_cols: vec![FieldOrdinal(0)],
        ..Default::default()
    });
    let counters = Arc::new(IndexProbeCounters::default());
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file))),
        request,
        scheduler,
        ScanOrder::RowOrdered,
    )?
    .with_index_probes(Arc::clone(&counters))
    .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::WaitForEvidence))
    .with_session(ParquetSession::new())
    .start();

    let trace = Trace::drive(&scan, object, bytes, |range| {
        if range.contains(&index.start) {
            *rhs.lock() = probe.clone().into_value();
        }
        if range.contains(&bloom) {
            assert!(rhs.lock().is_some(), "Bloom read before membership arrived");
        }
    })?;
    assert!(
        rhs.lock().is_some(),
        "never dispatched the first page index"
    );
    assert!(
        trace.touches(bloom..bloom + 1),
        "missed the first group Bloom"
    );
    // The predicate arrived after the key's four 16-row pages became resident.
    assert_eq!(counters.snapshot().zones_pruned, 4);
    for column in metadata.row_group(0).columns() {
        let (start, size) = column.byte_range();
        assert!(!trace.touches(start..start + size), "read rejected group");
    }
    assert_eq!(trace.payload, [67]);
    Ok(())
}

#[test]
fn range_predicate_defers_indexes_until_execution_without_membership() -> VortexResult<()> {
    let bytes = write_file()?;
    let (scheduler, object, file) = cold_file(&bytes, ObjectLatencyProfile::in_memory())?;
    let request = ScanRequest::project_columns(
        file.dtype(),
        Some(bound::gt(
            bound::col("id", file.dtype().clone()),
            bound::lit(PROBE),
        )),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let expansion = request.for_expansion(&ParquetSession::new());
    let (plan, gets, transferred) =
        run_sans_io(&scheduler, &bytes, file.plan_file(&expansion, &mut io))?;
    eprintln!("range planning: {gets} reads, {transferred} bytes");
    assert_eq!((gets, transferred), (0, 0));
    let scan = Scan::open_with_scheduler(plan.plan, request, scheduler, ScanOrder::RowOrdered)?;
    let trace = Trace::drive(&scan, object, bytes, |_| {})?;
    let expected = (0..128)
        .filter(|row| row % 64 >= 3 && *row != 67)
        .collect::<Vec<_>>();
    assert_eq!(trace.payload, expected);
    for group in file.metadata().row_groups() {
        assert!(
            trace.touches(
                group
                    .column(0)
                    .column_index_range()
                    .ok_or_else(|| vortex_err!("missing column index"))?
            )
        );
    }
    Ok(())
}

#[test]
fn schema_evolved_range_predicate_defers_page_indexes_until_execution() -> VortexResult<()> {
    use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};

    let bytes = write_file()?;
    let (scheduler, object, file) = cold_file(&bytes, ObjectLatencyProfile::in_memory())?;
    let phys_fields = file
        .dtype()
        .as_struct_fields_opt()
        .ok_or_else(|| vortex_err!("expected struct dtype"))?;
    let id_dt = phys_fields
        .field("id")
        .ok_or_else(|| vortex_err!("missing id field"))?;
    let payload_dt = phys_fields
        .field("payload")
        .ok_or_else(|| vortex_err!("missing payload field"))?;
    let table = DType::Struct(
        StructFields::new(
            FieldNames::from(["payload", "id", "extra"]),
            vec![payload_dt, id_dt, DType::Utf8(Nullability::Nullable)],
        ),
        Nullability::NonNullable,
    );
    let request = ScanRequest::project_columns(
        &table,
        Some(bound::gt(
            bound::col("id", table.clone()),
            bound::lit(PROBE),
        )),
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let expansion = request.for_expansion(&ParquetSession::new());
    let lazy: Arc<dyn LazyNode> = Arc::new(file.clone());
    let (plan, gets, transferred) = run_sans_io(
        &scheduler,
        &bytes,
        expansion.expand_table_file(&table, &lazy, &mut io),
    )?;
    // Decoupling `require_exact_schema` from `requires_field_sources()` keeps
    // `PageIndexPlan::OnDemand`, so zero page-index I/O happens at file open.
    assert_eq!((gets, transferred), (0, 0));
    let scan = Scan::open_with_scheduler(plan, request, scheduler, ScanOrder::RowOrdered)?;
    let trace = Trace::drive(&scan, object, bytes, |_| {})?;
    let expected = (0..128)
        .filter(|row| row % 64 >= 3 && *row != 67)
        .collect::<Vec<_>>();
    assert_eq!(trace.payload, expected);
    for (idx, group) in file.metadata().row_groups().iter().enumerate() {
        let range = group
            .column(0)
            .column_index_range()
            .ok_or_else(|| vortex_err!("missing column index"))?;
        assert!(
            trace.touches(range.clone()),
            "group {idx} did not touch col_index {range:?}; reads={:?}",
            trace.reads
        );
    }
    Ok(())
}
