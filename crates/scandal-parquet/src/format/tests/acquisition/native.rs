//! Cross-check native field cuts against the original rows, including
//! requests that retain physical positions until after splitting.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use bytes::Bytes;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::format::{ScanRequirements, ZoneRankingHint};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::{
    EvidencePolicy, Scan, ScanOptions, ScanOrder, ScanRequest, ScanWorkerProgress,
};
use scandal::plan::{
    AggRequest, BoundExpression, ColumnSelection, CompareOperator, DeleteSource, Emit,
    FieldMapping, FieldMask, FieldOrdinal, FieldSource, IoContext, MetadataRequest, Plan,
    RemapFieldSource, RowSet, ValueBound, ZoneSource, bound, col, dynamic,
};
use scandal::split::WindowedPlan;
use scandal::{LazyNode, Splitter, SplitterProgress};
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::DType;
use vortex_array::scalar::{Scalar, ScalarValue};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{Trace, cold_file, open_file, write_keys};
use crate::metadata::pq_err;
use crate::{ParquetIoPump, ParquetPlanBuilder, ParquetSession};

struct Fixture {
    scheduler: Arc<IoScheduler>,
    object: ObjectId,
    bytes: Bytes,
    meta: Arc<ParquetMetaData>,
}

fn a(row: u64) -> u64 {
    row / 40
}

fn b(row: u64) -> u64 {
    [0, 2, 1, 3][(row / 30) as usize]
}

impl Fixture {
    fn new() -> VortexResult<Self> {
        let column = |f: fn(u64) -> u64| {
            Arc::new(UInt64Array::from_iter_values((0..120).map(f))) as ArrayRef
        };
        let batch = RecordBatch::try_from_iter([
            ("a", column(a)),
            ("b", column(b)),
            ("row", column(|r| r)),
        ])
        .map_err(|e| vortex_err!("{e}"))?;
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(40)
            .set_column_data_page_size_limit(ColumnPath::from("b"), 220)
            .set_write_batch_size(10)
            .build();
        let mut out = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(pq_err)?;
        writer.write(&batch).map_err(pq_err)?;
        writer.close().map_err(pq_err)?;
        let bytes = Bytes::from(out);
        let meta = Arc::new(
            ParquetMetaDataReader::new()
                .with_page_index_policy(PageIndexPolicy::Required)
                .parse_and_finish(&bytes)
                .map_err(pq_err)?,
        );
        let indexes = meta
            .page_index()
            .ok_or_else(|| vortex_err!("missing page indexes"))?;
        for (col, step) in [(0, 40), (1, 30)] {
            let starts = indexes
                .offset_index(0, col)
                .ok_or_else(|| vortex_err!("missing offset index"))?
                .page_locations()
                .iter()
                .map(|p| p.first_row_index)
                .collect::<Vec<_>>();
            assert_eq!(starts, (0..120).step_by(step).collect::<Vec<_>>());
        }
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let object = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("native-fields"),
            8,
            None,
            Some(bytes.len() as u64),
        ));
        Ok(Self {
            scheduler,
            object,
            bytes,
            meta,
        })
    }

    fn builder(&self) -> ParquetPlanBuilder {
        ParquetPlanBuilder::new(ParquetSession::new(), self.object)
            .with_file_len(self.bytes.len() as u64)
            .with_target_morsel_rows(None)
    }

    fn trace(&self, plan: Arc<Plan>, request: ScanRequest) -> VortexResult<Trace> {
        let scan = Scan::open_with_scheduler(
            plan,
            request,
            Arc::clone(&self.scheduler),
            ScanOrder::RowOrdered,
        )?;
        Trace::drive(&scan, self.object, self.bytes.clone(), |_| {})
    }
}

#[test]
fn unequal_cuts_filter_before_windows_at_runtime_and_when_split() -> VortexResult<()> {
    let file = Fixture::new()?;
    let plan = file.builder().build(Arc::clone(&file.meta))?;
    let dtype = plan.dtype();
    let left = bound::col("a", dtype.clone());
    let right = bound::col("b", dtype.clone());
    let payload = ColumnSelection::from_indices(vec![FieldOrdinal(2)]);
    let only_rows = ScanRequest::project_columns(dtype, None, payload.clone())?;
    let projection = file.trace(Arc::clone(&plan), only_rows)?;
    assert_eq!(projection.payload, (0..120).collect::<Vec<_>>());
    for col in 0..2 {
        let (start, len) = file.meta.row_group(0).column(col).byte_range();
        assert!(!projection.touches(start..start + len));
    }
    for (predicate, expected) in [
        (
            bound::lt(left.clone(), right.clone()),
            (0..120).filter(|&r| a(r) < b(r)).collect::<Vec<_>>(),
        ),
        (
            bound::and(
                bound::gt_eq(left, bound::lit(1_u64)),
                bound::eq(right, bound::lit(2_u64)),
            ),
            (0..120).filter(|&r| a(r) >= 1 && b(r) == 2).collect(),
        ),
    ] {
        let request = ScanRequest::project_columns(dtype, Some(predicate), payload.clone())?;
        let compacted = file
            .builder()
            .with_page_filters(
                request
                    .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
                    .open_conjuncts(),
                true,
            )
            .build(Arc::clone(&file.meta))?;
        assert_eq!(
            compacted.row_domain().estimated_rows(),
            expected.len() as u64
        );
        assert_eq!(file.trace(compacted, request.clone())?.payload, expected);
        let trace = file.trace(Arc::clone(&plan), request.clone())?;
        assert_eq!(trace.payload, expected);

        // Identical data without page indexes must fall back to decoding.
        let footer = file
            .meta
            .as_ref()
            .clone()
            .into_builder()
            .set_page_index(None)
            .build();
        let direct = file.trace(file.builder().build(Arc::new(footer))?, request.clone())?;
        assert_eq!(trace.payload, direct.payload);
        let bytes = |trace: &Trace| trace.reads.iter().map(|r| r.end - r.start).sum::<u64>();
        assert!(bytes(&trace) < bytes(&direct));
        eprintln!(
            "{} survivors, native {} bytes vs direct {} bytes",
            expected.len(),
            bytes(&trace),
            bytes(&direct)
        );
        for col in 0..2 {
            let (start, len) = file.meta.row_group(0).column(col).byte_range();
            assert!(
                !trace.touches(start..start + len),
                "read proven filter field {col}"
            );
        }
        let mut splitter = Splitter::builder(Arc::clone(&plan), 3)
            .with_scheduler(Arc::clone(&file.scheduler))
            .with_request(request.clone())
            .start()?;
        let SplitterProgress::Done(splits) = splitter.step()? else {
            vortex_bail!("resident split blocked")
        };
        assert_eq!(splitter.stats().pruned_rows, 120 - expected.len() as u64);
        let mut split_rows = Vec::new();
        for split in splits {
            let trace = file.trace(split.plan, request.clone())?;
            for col in 0..2 {
                let (start, len) = file.meta.row_group(0).column(col).byte_range();
                assert!(
                    !trace.touches(start..start + len),
                    "lost clipped filter facts"
                );
            }
            split_rows.extend(trace.payload);
        }
        assert_eq!(split_rows, expected);
    }
    Ok(())
}

#[test]
fn unequal_pages_keep_scalar_and_grouped_partials_in_their_own_domains() -> VortexResult<()> {
    let file = Fixture::new()?;
    let plan = file.builder().build(Arc::clone(&file.meta))?;
    let dtype = plan.dtype();
    let max = |name| {
        AggRequest::expr(
            bound::col(name, dtype.clone()),
            Max.bind(NumericalAggregateOpts::default()),
        )
    };
    let input = Arc::new(Plan::selected(
        Arc::clone(&plan),
        scandal::plan::RowRestriction::Include(RowSet::from_range(0..80)),
    ));
    for grouped in [true, false] {
        let emit = if grouped {
            Emit::grouped_aggregate(vec![bound::col("a", dtype.clone())], vec![max("b")])?
        } else {
            Emit::scalar_aggregate(vec![max("a"), max("b")])
        };
        let request = ScanRequest::new(None, emit).with_reorderable_aggregates(|_| true);
        let scan = Scan::open_with_scheduler(
            Arc::clone(&input),
            request,
            Arc::clone(&file.scheduler),
            ScanOrder::Unordered,
        )?;
        let mut worker = scan.worker();
        let mut ctx = scan.session().create_execution_ctx();
        let mut groups = [0_u64; 2];
        let mut done = false;
        for _ in 0..128 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute_with(&mut ctx))?
                }
                ScanWorkerProgress::Batch(batch) => {
                    let batch = batch.execute::<StructArray>(&mut ctx)?;
                    let keys = batch
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    let maxima = batch
                        .unmasked_field(1)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    for (&key, &value) in
                        keys.as_slice::<u64>().iter().zip(maxima.as_slice::<u64>())
                    {
                        let slot = &mut groups[usize::try_from(key)?];
                        *slot = (*slot).max(value);
                    }
                }
                ScanWorkerProgress::Blocked(_) => {
                    ParquetIoPump::pump_in_memory(&file.scheduler, &file.bytes);
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Done => {
                    done = true;
                    break;
                }
            }
        }
        assert!(done);
        if grouped {
            assert_eq!(groups, [2, 2]);
        } else {
            let results = worker.finish_aggregates()?;
            assert_eq!(u64::try_from(&results[0])?, 1);
            assert_eq!(u64::try_from(&results[1])?, 2);
        }
    }
    Ok(())
}

#[test]
fn undecoded_tail_excludes_rows_before_a_cold_filter() -> VortexResult<()> {
    let f = Fixture::new()?;
    let (scheduler, object, mut file) = cold_file(&f.bytes, ObjectLatencyProfile::in_memory())?;
    let group = file.metadata().row_group(0);
    let start = group
        .column(1)
        .column_index_range()
        .ok_or_else(|| vortex_err!("missing page stats"))?
        .start;
    assert!(
        group
            .column(0)
            .column_index_range()
            .is_some_and(|r| r.end <= start)
    );
    file.page_indexes = super::PageIndexes::Leaves {
        resident: Vec::new(),
        tail: Some((
            start..file.file_len(),
            f.bytes.slice(usize::try_from(start)?..),
        )),
    };
    let dtype = file.dtype();
    let b = || bound::col("b", dtype.clone());
    let filter = bound::and(
        bound::gt(bound::col("a", dtype.clone()), bound::lit(0_u64)),
        bound::and(
            bound::gt(b(), bound::lit(1_u64)),
            bound::lt(b(), bound::lit(2_u64)),
        ),
    );
    let request = ScanRequest::project_columns(
        dtype,
        Some(filter),
        ColumnSelection::from_indices(vec![FieldOrdinal(2)]),
    )?;
    let scan = Scan::open_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file))),
        request,
        scheduler,
        ScanOrder::RowOrdered,
    )?;
    let trace = Trace::drive(&scan, object, f.bytes, |_| {})?;
    assert!(trace.payload.is_empty());
    assert!(trace.reads.is_empty(), "{:?}", trace.reads);
    assert_eq!(scan.telemetry().static_zones_pruned, 4);
    Ok(())
}

#[test]
fn resident_exclusions_precede_cold_fields_and_dynamic_credit() -> VortexResult<()> {
    let file = Fixture::new()?;
    for how in [super::Open::Key, super::Open::FooterOnly, super::Open::All] {
        let spec = ObjectSpec::new(
            ObjectIdentity::unique("native-fields"),
            8,
            None,
            Some(file.bytes.len() as u64),
        );
        let (scheduler, object, cold) = super::open_columns(&file.bytes, spec, how)?;
        let dtype = cold.dtype();
        let threshold = Scalar::from(2_u64);
        let filter = dynamic(
            CompareOperator::Gte,
            move || Scalar::from(2_u64).into_value(),
            threshold.dtype().clone(),
            true,
            col("a"),
        )
        .bind(dtype)?;
        let a = || bound::col("a", dtype.clone());
        let filter = bound::and(
            filter,
            bound::and(
                bound::gt(a(), bound::lit(0_u64)),
                bound::lt(a(), bound::lit(1_u64)),
            ),
        );
        let filter = bound::and(
            filter,
            bound::gt(bound::col("b", dtype.clone()), bound::lit(1_u64)),
        );
        let request = ScanRequest::project_columns(
            dtype,
            Some(filter),
            ColumnSelection::from_indices(vec![FieldOrdinal(2)]),
        )?
        .with_requirements(ScanRequirements {
            dynamic_zone_cols: vec![FieldOrdinal(0)],
            ..Default::default()
        });
        let scan = Scan::open_with_scheduler(
            Arc::new(Plan::Lazy(Arc::new(cold))),
            request,
            scheduler,
            ScanOrder::RowOrdered,
        )?;
        let trace = Trace::drive(&scan, object, file.bytes.clone(), |_| {})?;
        assert!(trace.payload.is_empty());
        if !matches!(how, super::Open::FooterOnly) {
            assert!(trace.reads.is_empty(), "{how:?}: {:?}", trace.reads);
        }
        assert_eq!(scan.telemetry().static_zones_pruned, 3, "{how:?}");
        assert_eq!(scan.telemetry().dynamic_zones_pruned, 0, "{how:?}");
    }
    Ok(())
}

#[test]
fn dynamic_rebind_and_ranking_use_only_the_decoded_key_partition() -> VortexResult<()> {
    let file = Fixture::new()?;
    let plan = file.builder().build(Arc::clone(&file.meta))?;
    let dtype = plan.dtype();
    let rhs = Arc::new(Mutex::new(None::<ScalarValue>));
    let reader = Arc::clone(&rhs);
    let filter = dynamic(
        CompareOperator::Gte,
        move || reader.lock().clone(),
        Scalar::from(1_u64).dtype().clone(),
        true,
        col("a"),
    )
    .bind(dtype)?;
    let payload = ColumnSelection::from_indices(vec![FieldOrdinal(2)]);
    let request = ScanRequest::project_columns(dtype, Some(filter), payload.clone())?;
    // The open snapshot sees no threshold. Publish it while the column
    // index is pending and require the worker to bind the new generation.
    let (scheduler, object, cold) = cold_file(&file.bytes, ObjectLatencyProfile::in_memory())?;
    let index = cold
        .metadata()
        .row_group(0)
        .column(0)
        .column_index_range()
        .ok_or_else(|| vortex_err!("missing key index"))?;
    let scan = Scan::open_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(cold))),
        request.clone().with_requirements(ScanRequirements {
            dynamic_zone_cols: vec![FieldOrdinal(0)],
            ..Default::default()
        }),
        scheduler,
        ScanOrder::RowOrdered,
    )?;
    let trace = Trace::drive(&scan, object, file.bytes.clone(), |read| {
        if read.contains(&index.start) {
            *rhs.lock() = Scalar::from(1_u64).into_value();
        }
    })?;
    assert_eq!(trace.payload, (40..120).collect::<Vec<_>>());
    assert_eq!(scan.telemetry().dynamic_zones_pruned, 1);

    for value in [1_u64, 2] {
        *rhs.lock() = Scalar::from(value).into_value();
        let scan = Scan::open_with_scheduler(
            Arc::clone(&plan),
            request.clone(),
            Arc::clone(&file.scheduler),
            ScanOrder::RowOrdered,
        )?;
        let trace = Trace::drive(&scan, file.object, file.bytes.clone(), |_| {})?;
        assert_eq!(trace.payload, (value * 40..120).collect::<Vec<_>>());
        assert_eq!(scan.telemetry().dynamic_zones_pruned, value);
    }
    let key = bound::col("a", dtype.clone());
    let _upper = MetadataRequest::Bound(ValueBound {
        input: key,
        upper: true,
    });
    let mut rank_req = ScanRequest::project_columns(dtype, None, payload)?;
    rank_req.hints.zone_order = Some(ZoneRankingHint {
        column: FieldOrdinal(0),
        descending: true,
        nulls_first: false,
    });
    let scan = Scan::builder_with_scheduler(
        Arc::clone(&plan),
        rank_req,
        Arc::clone(&file.scheduler),
        ScanOrder::Unordered,
    )?
    .start();
    let trace = Trace::drive(&scan, file.object, file.bytes, |_| {})?;
    assert_eq!(
        trace.payload,
        (80..120).chain(40..80).chain(0..40).collect::<Vec<_>>()
    );
    Ok(())
}

#[derive(Debug)]
struct UnexpectedDeletes;

impl DeleteSource for UnexpectedDeletes {
    fn fetch_deleted<'a>(
        &'a self,
        _live: &'a RowSet,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async { vortex_bail!("resident pages should reject before delete fetch") })
    }
}

#[test]
fn resident_pages_precede_cold_bloom_and_lazy_deletes() -> VortexResult<()> {
    let bytes = write_keys(UInt64Array::from_iter_values((0..16).chain(100..116)), 32)?;
    for (bloom, deletes) in [(true, false), (false, true), (true, true)] {
        let (scheduler, object, file) = open_file(&bytes, ObjectLatencyProfile::in_memory(), true)?;
        let plan = ParquetPlanBuilder::new(ParquetSession::new(), object)
            .with_file_len(bytes.len() as u64)
            .with_target_morsel_rows(None)
            .with_membership_leaves(if bloom { vec![0] } else { vec![] })
            .with_file_deletes(deletes.then_some(Arc::new(UnexpectedDeletes)))
            .build(Arc::clone(file.metadata()))?;
        let predicate = bound::eq(bound::col("id", plan.dtype().clone()), bound::lit(50_u64));
        let request = ScanRequest::project_columns(
            plan.dtype(),
            Some(predicate),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?;
        let scan = Scan::builder_with_scheduler(plan, request, scheduler, ScanOrder::RowOrdered)?
            .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::WaitForEvidence))
            .start();
        let trace = Trace::drive(&scan, object, bytes.clone(), |_| {})?;
        assert!(trace.payload.is_empty());
        assert!(trace.reads.is_empty(), "{:?}", trace.reads);
        assert_eq!(scan.telemetry().static_zones_pruned, 2);
    }
    Ok(())
}

#[test]
fn proven_surviving_pages_skip_bloom_and_key_payload() -> VortexResult<()> {
    // A third, mixed page leaves a residual even though the second
    // page is proven true. The lookup must remain eligible in that case.
    for mixed in [false, true] {
        let mut keys = vec![0; 16];
        keys.extend([50; 16]);
        if mixed {
            keys.extend([50; 16]);
            keys[32] = 0;
        }
        let bytes = write_keys(UInt64Array::from(keys), 48)?;
        let (scheduler, object, file) = open_file(&bytes, ObjectLatencyProfile::in_memory(), true)?;
        let key = file.metadata().row_group(0).column(0);
        let bloom = u64::try_from(
            key.bloom_filter_offset()
                .ok_or_else(|| vortex_err!("missing Bloom"))?,
        )?;
        let (start, len) = key.byte_range();
        let plan = ParquetPlanBuilder::new(ParquetSession::new(), object)
            .with_file_len(bytes.len() as u64)
            .with_target_morsel_rows(None)
            .with_membership_leaves(vec![0])
            .build(Arc::clone(file.metadata()))?;
        let predicate = bound::eq(bound::col("id", plan.dtype().clone()), bound::lit(50_u64));
        let request = ScanRequest::project_columns(
            plan.dtype(),
            Some(predicate),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?;
        let scan = Scan::builder_with_scheduler(plan, request, scheduler, ScanOrder::RowOrdered)?
            .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::WaitForEvidence))
            .start();
        let trace = Trace::drive(&scan, object, bytes, |_| {})?;
        let end = if mixed { 48 } else { 32 };
        assert_eq!(
            trace.payload,
            (16..end).filter(|&i| i != 32).collect::<Vec<_>>()
        );
        assert_eq!(trace.touches(bloom..bloom + 1), mixed, "{:?}", trace.reads);
        assert_eq!(
            trace.touches(start..start + len),
            mixed,
            "{:?}",
            trace.reads
        );
        assert_eq!(scan.telemetry().static_zones_pruned, 1);
    }
    Ok(())
}

#[derive(Debug)]
struct RankingFields {
    fields: Arc<dyn FieldSource>,
    requests: AtomicUsize,
}

impl FieldSource for RankingFields {
    fn dtype(&self) -> &DType {
        self.fields.dtype()
    }
    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        self.fields.field_plans(masks)
    }
    fn field_zones(&self, input: &BoundExpression, rows: u64) -> Option<Arc<dyn ZoneSource>> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.fields.field_zones(input, rows)
    }
}

#[test]
fn rank_clipped_pages_from_open_without_materializing_key() -> VortexResult<()> {
    let file = Fixture::new()?;
    let schema = file.builder().build(Arc::clone(&file.meta))?;
    let dtype = schema.dtype();
    let key = bound::col("a", dtype.clone());
    let payload = ColumnSelection::from_indices(vec![FieldOrdinal(2)]);
    let request = ScanRequest::project_columns(
        dtype,
        Some(bound::lt(key.clone(), bound::lit(3_u64))),
        payload.clone(),
    )?;
    let plan = file
        .builder()
        .with_page_filters(
            request
                .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
                .open_conjuncts(),
            true,
        )
        .build(Arc::clone(&file.meta))?;
    // Deliberately stack windows. Each layer should translate its own
    // coordinates without probing the same ranking source recursively.
    let mut clipped = plan;
    for i in 0..20 {
        clipped = WindowedPlan::slice(&clipped, 1..(119 - 2 * i))?;
    }
    let Plan::Struct { fields, row_count } = clipped.as_ref() else {
        vortex_bail!("expected a clipped struct")
    };
    assert!(fields.resident_field_plan(FieldOrdinal(0)).is_none());
    let zones = fields
        .field_zones(&key, *row_count)
        .ok_or_else(|| vortex_err!("missing key zones"))?;
    let upper = MetadataRequest::Bound(ValueBound {
        input: BoundExpression::new_root(key.dtype().clone()),
        upper: true,
    });
    let hints = zones
        .zone_ranking_hints(&upper, &[0, 2, 3, usize::MAX])
        .ok_or_else(|| vortex_err!("missing warmed hints"))?;
    assert!(hints[0].is_some() && hints[1].is_some());
    assert!(hints[2..].iter().all(Option::is_none));

    // An unchanged field can still have a different physical ordinal.
    let _remapped = Plan::Struct {
        row_count: *row_count,
        fields: Arc::new(RemapFieldSource::new(
            Arc::clone(fields),
            *row_count,
            dtype.clone(),
            [1, 0, 2]
                .map(|i| FieldMapping::Physical(FieldOrdinal(i)))
                .to_vec(),
        )?),
    };
    let observed = Arc::new(RankingFields {
        fields: Arc::clone(fields),
        requests: AtomicUsize::new(0),
    });
    let mut rank_req = ScanRequest::project_columns(dtype, None, payload)?;
    rank_req.hints.zone_order = Some(ZoneRankingHint {
        column: FieldOrdinal(0),
        descending: true,
        nulls_first: false,
    });
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Struct {
            row_count: *row_count,
            fields: Arc::<RankingFields>::clone(&observed),
        }),
        rank_req,
        Arc::clone(&file.scheduler),
        ScanOrder::Unordered,
    )?
    .start();
    let trace = Trace::drive(&scan, file.object, file.bytes, |_| {})?;
    assert_eq!(
        trace.payload,
        (80..100).chain(40..80).chain(20..40).collect::<Vec<_>>()
    );
    assert_eq!(observed.requests.load(Ordering::Relaxed), 1);
    assert!(fields.resident_field_plan(FieldOrdinal(0)).is_none());
    Ok(())
}

#[test]
fn independent_pages_and_whole_group_facts_share_one_proof() -> VortexResult<()> {
    let column =
        |f: fn(u64) -> u64| Arc::new(UInt64Array::from_iter_values((0..128).map(f))) as ArrayRef;
    let batch = RecordBatch::try_from_iter([
        ("a", column(|i| (i / 32 % 2) * 100)),
        ("b", column(|_| 50)),
        ("row", column(|i| i)),
    ])
    .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_column_statistics_enabled(ColumnPath::from("b"), EnabledStatistics::Chunk)
        .set_dictionary_enabled(false)
        .set_data_page_row_count_limit(32)
        .set_write_batch_size(32)
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(out);
    for resident in [false, true] {
        let (scheduler, object, file) =
            open_file(&bytes, ObjectLatencyProfile::in_memory(), resident)?;
        let plan = Arc::new(Plan::Lazy(Arc::new(file.clone())));
        let dtype = plan.dtype();
        let request = ScanRequest::project_columns(
            dtype,
            Some(bound::lt(
                bound::col("a", dtype.clone()),
                bound::col("b", dtype.clone()),
            )),
            ColumnSelection::from_indices(vec![FieldOrdinal(2)]),
        )?;
        let scan = Scan::open_with_scheduler(plan, request, scheduler, ScanOrder::RowOrdered)?;
        let trace = Trace::drive(&scan, object, bytes.clone(), |_| {})?;
        assert_eq!(trace.payload, (0..32).chain(64..96).collect::<Vec<_>>());
        for col in 0..2 {
            let (start, len) = file.metadata().row_group(0).column(col).byte_range();
            assert!(
                !trace.touches(start..start + len),
                "read key {col} resident={resident}"
            );
        }
    }
    Ok(())
}
