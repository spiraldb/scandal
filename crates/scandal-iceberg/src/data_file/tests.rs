use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Waker};

use futures::future::BoxFuture;
use roaring::RoaringTreemap;
use scandal::compile::EvidenceEvaluator;
use scandal::compile::ZoneStats;
use scandal::format::FileFormat;
use scandal::io::{IoLimits, IoScheduler, ObjectSpec, PhysicalReadResult};
use scandal::operator::scan::ScanRequest;
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, ConstantLeaf, DeleteSource, Emit, FieldOrdinal, IoContext,
    LazyNode, NumericalAggregateOpts, Plan, PreloadedDeletes, RowSet, bound, col, dynamic, lit, lt,
};
use vortex_array::aggregate_fn::EmptyOptions;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{IcebergDataFile, IcebergDeletes, IcebergManifestEntry, PuffinDvLocation};
use crate::{IcebergTable, PuffinDv};

#[derive(Debug)]
struct UnopenedFormat;

impl FileFormat for UnopenedFormat {
    fn name(&self) -> &'static str {
        "unopened"
    }

    fn open<'a>(
        &'a self,
        _object: &'a ObjectSpec,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        Box::pin(async { vortex_bail!("data file must not be opened for manifest aggregates") })
    }
}

#[derive(Debug)]
struct ReusableFlagDeletes(bool);

impl DeleteSource for ReusableFlagDeletes {
    fn is_reusable_metadata(&self) -> bool {
        self.0
    }

    fn fetch_deleted<'a>(
        &'a self,
        _surviving: &'a RowSet,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async { Ok(RowSet::empty()) })
    }
}

#[test]
fn cancelling_a_puffin_read_releases_its_only_slot_on_acknowledgement() {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
    let source = IcebergDeletes::PuffinDv(PuffinDvLocation {
        object: ObjectSpec::nvme("deletes.puffin", Some(64)),
        offset: 0,
        length: 64,
    })
    .source(&Arc::new(OnceLock::new()), 100, None);
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    {
        let mut io = IoContext::new(&scope, &mut session);
        let rows = scandal::plan::RowSet::from_range(0..100);
        let mut future = source.fetch_deleted(&rows, &mut io);
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        assert!(!scheduler.retire_if_unused(reads[0].id));
    }
    drop(scope);
    let id = reads[0].id;
    assert!(scheduler.retire_if_unused(id));
    assert_eq!(scheduler.in_flight_reads(), 1);
    scheduler.complete(id, Err(Arc::new(vortex_err!("cancelled"))));
    assert_eq!(scheduler.in_flight_reads(), 0);
}

#[test]
fn manifest_exact_summary_answers_count_null_count_and_nan_count_without_deletes()
-> VortexResult<()> {
    let dtype = DType::struct_(
        [("val", DType::Primitive(PType::F64, Nullability::Nullable))],
        Nullability::NonNullable,
    );
    let col = bound::get_item(
        FieldNames::from(["val"])[0].clone(),
        bound::root(dtype.clone()),
    );
    let entry_clean = IcebergManifestEntry::new(100).with_column_bounds(
        FieldOrdinal(0),
        ZoneStats::from_raw_bounds(None, None, Some(15), Some(5), false, col.dtype()),
    );
    let entry_deleted = entry_clean
        .clone()
        .with_deletes(IcebergDeletes::Positional(Arc::new(ReusableFlagDeletes(
            true,
        ))));

    let f_clean = Arc::new(IcebergDataFile::new(
        ObjectSpec::nvme("clean.parquet", Some(10)),
        entry_clean,
        dtype.clone(),
        Arc::new(UnopenedFormat),
    ));
    let f_deleted = Arc::new(IcebergDataFile::new(
        ObjectSpec::nvme("deleted.parquet", Some(10)),
        entry_deleted,
        dtype.clone(),
        Arc::new(UnopenedFormat),
    ));

    let count_all = AggRequest::top_field(
        &dtype,
        FieldOrdinal(0),
        Count.bind(NumericalAggregateOpts { skip_nans: false }),
    )?;
    let count_no_nan = AggRequest::top_field(
        &dtype,
        FieldOrdinal(0),
        Count.bind(NumericalAggregateOpts { skip_nans: true }),
    )?;
    let null_count = AggRequest::top_field(&dtype, FieldOrdinal(0), NullCount.bind(EmptyOptions))?;
    let nan_count = AggRequest::top_field(&dtype, FieldOrdinal(0), NanCount.bind(EmptyOptions))?;

    let clean_lazy: &dyn LazyNode = f_clean.as_ref();
    assert_eq!(
        clean_lazy.exact_summary(&count_all),
        Some(Scalar::from(85_u64))
    );
    assert_eq!(
        clean_lazy.exact_summary(&count_no_nan),
        Some(Scalar::from(80_u64))
    );
    assert_eq!(
        clean_lazy.exact_summary(&null_count),
        Some(Scalar::from(15_u64))
    );
    assert_eq!(
        clean_lazy.exact_summary(&nan_count),
        Some(Scalar::from(5_u64))
    );

    // Files with deletes must decline exact manifest summaries.
    let deleted_lazy: &dyn LazyNode = f_deleted.as_ref();
    assert!(deleted_lazy.exact_summary(&count_all).is_none());
    assert!(deleted_lazy.exact_summary(&null_count).is_none());
    assert!(deleted_lazy.exact_summary(&nan_count).is_none());

    // IcebergTable combines clean files' manifest counts without opening any files.
    let table = IcebergTable::try_new(dtype, vec![Arc::clone(&f_clean), Arc::clone(&f_clean)])?;
    let table_lazy: &dyn LazyNode = &table;
    assert_eq!(
        table_lazy.exact_summary(&count_all),
        Some(Scalar::from(170_u64))
    );
    // O(1) row count (`COUNT(*)`) succeeds under any positive summary budget (`>= 1`),
    // declines `0`, and non-row-count summaries still decline under a finite budget.
    let row_count = AggRequest::row_count();
    assert_eq!(
        table_lazy.exact_summary_with_budget(&row_count, 1),
        Some(Scalar::from(200_u64))
    );
    assert_eq!(table_lazy.exact_summary_with_budget(&row_count, 0), None);
    assert_eq!(table_lazy.exact_summary_with_budget(&count_all, 1), None);
    assert_eq!(table_lazy.exact_summary_with_budget(&null_count, 1), None);
    assert_eq!(
        table_lazy.exact_summary(&count_no_nan),
        Some(Scalar::from(160_u64))
    );
    assert_eq!(
        table_lazy.exact_summary(&null_count),
        Some(Scalar::from(30_u64))
    );
    assert_eq!(
        table_lazy.exact_summary(&nan_count),
        Some(Scalar::from(10_u64))
    );
    Ok(())
}

#[test]
fn data_file_reusable_metadata_forwards_positional_delete_contract() {
    let dtype = DType::struct_(
        [("id", DType::Primitive(PType::I64, Nullability::NonNullable))],
        Nullability::NonNullable,
    );
    let make = |reusable: bool| {
        IcebergDataFile::new(
            ObjectSpec::nvme("f.parquet", Some(10)),
            IcebergManifestEntry::new(10).with_deletes(IcebergDeletes::Positional(Arc::new(
                ReusableFlagDeletes(reusable),
            ))),
            dtype.clone(),
            Arc::new(UnopenedFormat),
        )
    };
    assert!(make(true).is_reusable_metadata());
    assert!(!make(false).is_reusable_metadata());
}

#[derive(Debug)]
struct CountingFormat {
    opens: Arc<AtomicUsize>,
    dtype: DType,
    rows: u64,
}

impl FileFormat for CountingFormat {
    fn name(&self) -> &'static str {
        "counting"
    }

    fn open<'a>(
        &'a self,
        _object: &'a ObjectSpec,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        self.opens.fetch_add(1, Ordering::Relaxed);
        let Some(col_dt) = self
            .dtype
            .as_struct_fields_opt()
            .and_then(|sf| sf.field_by_index(0))
        else {
            return Box::pin(async { Err(vortex_err!("expected struct field")) });
        };
        let plan = ConstantLeaf::new(
            Scalar::struct_(self.dtype.clone(), vec![Scalar::null(col_dt)]),
            self.rows,
        )
        .into_plan();
        let dtype = self.dtype.clone();
        let rows = self.rows;
        Box::pin(async move { Ok(Arc::new(StaticNode { plan, dtype, rows }) as Arc<dyn LazyNode>) })
    }
}

#[derive(Debug)]
struct StaticNode {
    plan: Arc<Plan>,
    dtype: DType,
    rows: u64,
}

impl LazyNode for StaticNode {
    fn is_reusable_metadata(&self) -> bool {
        true
    }
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.rows)
    }
    fn expand<'a>(
        &'a self,
        _request: &'a scandal::format::ExpansionRequest,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let plan = Arc::clone(&self.plan);
        Box::pin(async move { Ok(plan) })
    }
}

#[tokio::test]
async fn lazy_puffin_dv_single_flight_and_preloaded_reuse() -> VortexResult<()> {
    let blob = PuffinDv::encode(&RoaringTreemap::from_iter([2_u64, 15, 99]))?;
    let blob_len = u32::try_from(blob.len())?;
    let shared_dv = Arc::new(OnceLock::new());
    let deletes = IcebergDeletes::PuffinDv(PuffinDvLocation {
        object: ObjectSpec::nvme("deletes.puffin", Some(u64::from(blob_len))),
        offset: 0,
        length: blob_len,
    });
    let source = deletes.source(&shared_dv, 100, Some(3));
    assert!(source.is_reusable_metadata());
    assert_eq!(source.preloaded(), PreloadedDeletes::Lazy);

    // 4 concurrent `fetch_deleted` callers on the same cold `LazyPuffinDv` must deduplicate
    // into exactly 1 physical Puffin GET via `tokio::sync::OnceCell`.
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope1 = scheduler.scope();
    let scope2 = scheduler.scope();
    let scope3 = scheduler.scope();
    let scope4 = scheduler.scope();
    let mut s1 = scope1.session();
    let mut s2 = scope2.session();
    let mut s3 = scope3.session();
    let mut s4 = scope4.session();
    let mut io1 = IoContext::new(&scope1, &mut s1);
    let mut io2 = IoContext::new(&scope2, &mut s2);
    let mut io3 = IoContext::new(&scope3, &mut s3);
    let mut io4 = IoContext::new(&scope4, &mut s4);

    let surviving = RowSet::from_range(0..100);
    let mut f1 = source.fetch_deleted(&surviving, &mut io1);
    let mut f2 = source.fetch_deleted(&surviving, &mut io2);
    let mut f3 = source.fetch_deleted(&surviving, &mut io3);
    let mut f4 = source.fetch_deleted(&surviving, &mut io4);

    let mut cx = Context::from_waker(Waker::noop());
    assert!(f1.as_mut().poll(&mut cx).is_pending());
    assert!(f2.as_mut().poll(&mut cx).is_pending());
    assert!(f3.as_mut().poll(&mut cx).is_pending());
    assert!(f4.as_mut().poll(&mut cx).is_pending());

    let mut reads = Vec::new();
    assert_eq!(
        scheduler.take_reads(8, &mut reads),
        1,
        "single-flight OnceCell must issue exactly 1 Puffin read across 4 concurrent callers"
    );
    let handle = BufferHandle::new_host(ByteBuffer::copy_from(&blob));
    scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(handle, None)));

    let expected = RowSet::from_indices(vec![2, 15, 99])?;
    assert_eq!(f1.await?, expected);
    assert_eq!(f2.await?, expected);
    assert_eq!(f3.await?, expected);
    assert_eq!(f4.await?, expected);

    // Both the existing source and a fresh warm-scan source now report `PreloadedDeletes::Excluded`.
    assert_eq!(source.preloaded(), PreloadedDeletes::Excluded(&expected));
    let warm_source = deletes.source(&shared_dv, 100, Some(3));
    assert_eq!(
        warm_source.preloaded(),
        PreloadedDeletes::Excluded(&expected)
    );
    Ok(())
}

#[tokio::test]
async fn iceberg_table_batches_manifest_pruning_and_preserves_expand_parts_ranges()
-> VortexResult<()> {
    let dtype = DType::struct_(
        [("id", DType::Primitive(PType::I64, Nullability::Nullable))],
        Nullability::NonNullable,
    );
    let col_dt = DType::Primitive(PType::I64, Nullability::Nullable);
    let opens = Arc::new(AtomicUsize::new(0));
    let format = Arc::new(CountingFormat {
        opens: Arc::clone(&opens),
        dtype: dtype.clone(),
        rows: 100,
    });

    let mut files = Vec::new();
    for i in 0_i64..16 {
        let stats = ZoneStats::from_raw_bounds(
            Some(Scalar::from(i * 100)),
            Some(Scalar::from(i * 100 + 99)),
            Some(0),
            Some(0),
            false,
            &col_dt,
        );
        let entry = IcebergManifestEntry::new(100).with_column_bounds(FieldOrdinal(0), stats);
        files.push(Arc::new(IcebergDataFile::new(
            ObjectSpec::nvme(format!("file-{i}.parquet"), Some(1024)),
            entry,
            dtype.clone(),
            Arc::clone(&format) as Arc<dyn FileFormat>,
        )));
    }
    let table = IcebergTable::try_new(dtype.clone(), files)?;

    let filter = lt(col("id"), lit(50_i64)).bind(&dtype)?;
    let request = ScanRequest::new(Some(filter), Emit::project_all(&dtype))
        .for_expansion(EvidenceEvaluator::default_session());

    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);

    // 1. `expand` runs batched manifest pruning and publishes only the 1 surviving lazy file
    // without opening any file yet.
    let expanded = table.expand(&request, &mut io).await?;
    assert_eq!(opens.load(Ordering::Relaxed), 0);
    assert_eq!(expanded.row_domain().exact_rows(), Some(100));

    // 2. `expand_parts` preserves all 16 prefix-sum ranges while opening ONLY the 1 surviving file.
    let parts = table
        .expand_parts(&request, &mut io)
        .ok_or_else(|| vortex_err!("expected expand_parts"))?
        .await?;
    assert_eq!(parts.len(), 16);
    assert_eq!(opens.load(Ordering::Relaxed), 1);
    for (i, part) in parts.iter().enumerate() {
        let start = (i as u64) * 100;
        assert_eq!(part.parent_row_range, start..start + 100);
        if i == 0 {
            assert!(!matches!(part.plan.as_ref(), Plan::Empty { .. }));
        } else {
            assert!(matches!(part.plan.as_ref(), Plan::Empty { .. }));
        }
    }
    Ok(())
}

#[tokio::test]
async fn iceberg_table_retains_manifest_pruning_for_dynamic_filters_tightened_after_expand()
-> VortexResult<()> {
    let col_dt = DType::Primitive(PType::I64, Nullability::Nullable);
    let dtype = DType::struct_([("k", col_dt.clone())], Nullability::NonNullable);
    let opens = Arc::new(AtomicUsize::new(0));
    let format: Arc<dyn FileFormat> = Arc::new(CountingFormat {
        opens: Arc::clone(&opens),
        dtype: dtype.clone(),
        rows: 100,
    });
    let mut files = Vec::new();
    for i in 0..4_i64 {
        let stats = ZoneStats::from_raw_bounds(
            Some(Scalar::from(i * 100)),
            Some(Scalar::from(i * 100 + 99)),
            Some(0),
            Some(0),
            false,
            &col_dt,
        );
        let entry = IcebergManifestEntry::new(100).with_column_bounds(FieldOrdinal(0), stats);
        files.push(Arc::new(IcebergDataFile::new(
            ObjectSpec::nvme(format!("dyn-{i}.parquet"), Some(1024)),
            entry,
            dtype.clone(),
            Arc::clone(&format),
        )));
    }
    let table = IcebergTable::try_new(dtype.clone(), files)?;

    let cutoff = Arc::new(AtomicI64::new(250));
    let cutoff_r = Arc::clone(&cutoff);
    let dyn_pred = dynamic(
        CompareOperator::Lt,
        move || Scalar::from(cutoff_r.load(Ordering::Relaxed)).into_value(),
        col_dt,
        true,
        col("k"),
    )
    .bind(&dtype)?;

    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let scope = sched.scope();
    let mut sess = scope.session();
    let mut io = IoContext::new(&scope, &mut sess);

    let base_req = ScanRequest::new(Some(dyn_pred), Emit::project_all(&dtype));
    let open_req = base_req.for_expansion(EvidenceEvaluator::default_session());
    // Table-level open pass runs with cutoff=250 -> file 3 (300..399) is pruned at table level,
    // leaving files 0, 1, 2 (300 rows) with 0 file opens.
    let expanded = table.expand(&open_req, &mut io).await?;
    assert_eq!(opens.load(Ordering::Relaxed), 0);
    assert_eq!(expanded.row_domain().exact_rows(), Some(300));

    // Tighten the dynamic cutoff to 50 AFTER `IcebergTable::expand` returned.
    cutoff.store(50, Ordering::Relaxed);
    let tighter_req = base_req.for_expansion(EvidenceEvaluator::default_session());
    let materialized = expanded.expand_files(&tighter_req, &mut io, 4).await?;
    // Files 1 (100..199) and 2 (200..299) must be pruned by manifest bounds at 0 opens!
    assert_eq!(
        opens.load(Ordering::Relaxed),
        1,
        "only file 0 should open after dynamic cutoff tightens to 50"
    );
    assert_eq!(materialized.row_domain().exact_rows(), Some(100));
    Ok(())
}
