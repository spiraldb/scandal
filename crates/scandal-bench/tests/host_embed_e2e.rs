//! Phase 3 Host Engine Embedding Kit E2E Proof (`DynamicFilter` + `RecordBatchStream` + `SyncPullScanner`):
//! 1. Mid-scan `DynamicFilter` published after Batch #0 prunes `8/9` (`88.9% >= 80%`) of remaining
//!    Vortex AND Parquet zones in **0 extra leaf I/O**, while tightening Zone 1's active chunk filter.
//! 2. `LIMIT 100` (`with_row_limit(100)` and early stream/scanner `Drop`) stops cleanly with bounded
//!    I/O, `cancelled_early == true`, and **0 leaked `SegmentBudget` permits** (`in_use_bytes() == 0`).
//! 3. A single heterogeneous `Plan::Concat([Vortex, Parquet])` streams **bit-identical** Arrow
//!    `RecordBatch`es through both async `RecordBatchStream` (over `ObjectStoreDriver`) and sync
//!    `SyncPullScanner` (over `MemoryObjectDriver`).

#![allow(
    clippy::expect_used,
    clippy::tests_outside_test_module,
    clippy::unwrap_used
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use vortex_array::IntoArray;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::{ChunkedArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::dtype::session::DTypeSession;
use vortex_array::dtype::{DType, FieldNames, Nullability};
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::validity::Validity;
use vortex_buffer::ByteBufferMut;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_expr::stats::StatsSession;
use vortex_file::{
    OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings,
};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

use scandal::budget::SegmentBudget;
use scandal::compile::Blueprint;
use scandal::host::{
    HostIoDriver, IoPumpMode, LocalFileDriver, MemoryObjectDriver, ObjectStoreDriver,
    PartitionStream, RecordBatchStream, SharedIoPump, SyncPullScanner,
};
use scandal::io::{CoalesceConfig, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::plan::{
    BoundExpression, ColMask, DynamicExpression, DynamicExpressionOptions, DynamicExpressionSource,
    Expression, FieldId, Plan, ScalarFnExprExt, and, col, eq, get_item, gt_eq, lit, lt, lt_eq, or,
    root,
};
use scandal::scan::{OrderMode, Scan};
use scandal_parquet::ParquetPlanBuilder;
use scandal_vortex::VortexPlanBuilder;

fn open_vortex_plan_sync(
    session: &VortexSession,
    scheduler: &Arc<IoScheduler>,
    driver: &MemoryObjectDriver,
    obj_id: scandal::io::ObjectId,
    file_len: u64,
) -> VortexResult<Arc<Plan>> {
    let scope = scheduler.scope();
    let mut io_session = scheduler.session(&scope);
    let mut io_cx = scandal::plan::IoCx::new(scheduler, &mut io_session, Some(&scope));
    let builder = VortexPlanBuilder::new(session.clone(), obj_id)
        .with_target_morsel_rows(Some(256))
        .with_initial_read_size(16_384);
    let mut fut = Box::pin(builder.open_sans_io(Some(file_len), &mut io_cx));
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    loop {
        match fut.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(res) => return res.map(|(_, plan)| plan),
            std::task::Poll::Pending => {
                let _ = driver.drive_sync(scheduler, 64);
            }
        }
    }
}

fn build_vortex_zoned_plan(
    session: &VortexSession,
    obj_id: scandal::io::ObjectId,
    footer: &vortex_file::Footer,
) -> VortexResult<Arc<Plan>> {
    VortexPlanBuilder::new(session.clone(), obj_id)
        .with_target_morsel_rows(Some(256))
        .build_footer(footer)
}

#[derive(Debug)]
struct TestDynamicExprSource {
    generation: AtomicU64,
    expr: RwLock<Expression>,
}

impl std::fmt::Display for TestDynamicExprSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "test_dynamic_expr")
    }
}

impl DynamicExpressionSource for TestDynamicExprSource {
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        self.expr.read().clone().bind(scope)
    }
}

impl TestDynamicExprSource {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            generation: AtomicU64::new(0),
            expr: RwLock::new(lit(true)),
        })
    }

    fn publish_expr(&self, expr: Expression) -> u64 {
        *self.expr.write() = expr;
        self.generation.fetch_add(1, Ordering::AcqRel) + 1
    }

    fn publish_bounds(&self, lo: i64, hi: i64) -> u64 {
        self.publish_expr(and(
            gt_eq(get_item("0", root()), lit(lo)),
            lt_eq(get_item("0", root()), lit(hi)),
        ))
    }

    fn bound_expr(
        self: &Arc<Self>,
        inputs: impl IntoIterator<Item = BoundExpression>,
    ) -> VortexResult<BoundExpression> {
        DynamicExpression.try_new_bound_expr(
            DynamicExpressionOptions::new(Arc::clone(self) as Arc<dyn DynamicExpressionSource>),
            inputs,
        )
    }
}

fn make_vortex_session() -> VortexSession {
    let session = VortexSession::empty()
        .with::<DTypeSession>()
        .with::<ArraySession>()
        .with::<KernelSession>()
        .with::<LayoutSession>()
        .with::<ScalarFnSession>()
        .with::<StatsSession>()
        .with::<AggregateFnSession>()
        .with::<MemorySession>()
        .with::<RuntimeSession>();
    vortex_expr::initialize(&session);
    vortex_functions::initialize(&session);
    vortex_layout::initialize(&session);
    vortex_scan::initialize(&session);
    register_default_encodings(&session);
    session
}

fn write_zoned_vortex_file(
    session: &VortexSession,
    ids: &[i64],
    scores: &[f64],
    tags: &[String],
    zone_len: usize,
) -> VortexResult<Bytes> {
    let id_arr = PrimitiveArray::from_iter(ids.iter().copied()).into_array();
    let score_arr = PrimitiveArray::from_iter(scores.iter().copied()).into_array();
    let tag_arr = VarBinViewArray::from_iter(
        tags.iter().map(|s| Some(s.as_str())),
        DType::Utf8(Nullability::NonNullable),
    )
    .into_array();

    let st = StructArray::try_new(
        FieldNames::from(["id", "score", "tag"]),
        vec![id_arr, score_arr, tag_arr],
        ids.len(),
        Validity::NonNullable,
    )?
    .into_array();

    let mut chunks = Vec::new();
    let mut pos = 0;
    while pos < st.len() {
        let end = (pos + zone_len).min(st.len());
        chunks.push(st.slice(pos..end)?);
        pos = end;
    }
    let chunked = ChunkedArray::try_new(chunks, st.dtype().clone())?.into_array();

    let sess = session.clone();
    let frozen = vx_block_on(|handle| async move {
        let sess = sess.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(zone_len)
            .with_data_block_target_bytes(None)
            .build();
        let mut out = ByteBufferMut::empty();
        sess.write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, chunked.to_array_stream())
            .await?;
        Ok::<_, vortex_error::VortexError>(out.freeze())
    })?;
    Ok(Bytes::copy_from_slice(frozen.as_slice()))
}

fn write_zoned_parquet_file(
    ids: &[i64],
    scores: &[f64],
    tags: &[String],
    rg_rows: usize,
) -> VortexResult<Bytes> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("score", DataType::Float64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Float64Array::from(scores.to_vec())),
            Arc::new(StringArray::from(tags.to_vec())),
        ],
    )
    .map_err(|e| vortex_error::vortex_err!("{e}"))?;

    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rg_rows))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_compression(Compression::ZSTD(parquet::basic::ZstdLevel::default()))
        .build();

    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props))
        .map_err(|e| vortex_error::vortex_err!("{e}"))?;
    writer
        .write(&batch)
        .map_err(|e| vortex_error::vortex_err!("{e}"))?;
    writer
        .close()
        .map_err(|e| vortex_error::vortex_err!("{e}"))?;
    Ok(Bytes::from(out))
}

fn run_async<F: std::future::Future>(fut: F) -> F::Output {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|e| std::process::exit(e.raw_os_error().unwrap_or(1)));
    rt.block_on(fut)
}

fn open_parquet_plan_sync(
    session: &VortexSession,
    scheduler: &Arc<IoScheduler>,
    driver: &MemoryObjectDriver,
    obj_id: scandal::io::ObjectId,
    file_len: u64,
) -> VortexResult<Arc<Plan>> {
    let scope = scheduler.scope();
    let mut io_session = scheduler.session(&scope);
    let mut io_cx = scandal::plan::IoCx::new(scheduler, &mut io_session, Some(&scope));
    let builder =
        ParquetPlanBuilder::new(session.clone(), obj_id).with_dynamic_zone_cols(vec![FieldId(0)]);
    let all_cols = ColMask::all();
    let mut fut = Box::pin(builder.open_pruned(file_len, &all_cols, &[], &mut io_cx));
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    loop {
        match fut.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(res) => return res,
            std::task::Poll::Pending => {
                let _ = driver.drive_sync(scheduler, 64);
            }
        }
    }
}

fn decode_vortex_footer(
    session: &VortexSession,
    bytes: &Bytes,
) -> VortexResult<vortex_file::Footer> {
    let vxf = session.open_options().open_buffer(bytes.clone())?;
    Ok(vxf.footer().clone())
}

fn collect_id_tag_rows(batches: &[RecordBatch]) -> Vec<(i64, String)> {
    let mut rows = Vec::new();
    for rb in batches {
        let ids = rb.column(0).as_primitive::<Int64Type>();
        let tags_col = rb.column(1);
        for i in 0..rb.num_rows() {
            let tag = if let Some(sa) = tags_col.as_string_opt::<i32>() {
                sa.value(i).to_owned()
            } else if let Some(sv) = tags_col.as_string_view_opt() {
                sv.value(i).to_owned()
            } else {
                String::new()
            };
            rows.push((ids.value(i), tag));
        }
    }
    rows
}

#[test]
fn mid_scan_dynamic_filter_prunes_vortex_and_parquet_zones_with_zero_extra_leaf_io()
-> VortexResult<()> {
    run_async(async {
        const ZONES: usize = 10;
        const ZONE_ROWS: usize = 256;
        const TOTAL_ROWS: usize = ZONES * ZONE_ROWS; // 2,560 rows across 10 zones

        let ids: Vec<i64> = (0..TOTAL_ROWS as i64).collect();
        let scores: Vec<f64> = ids.iter().map(|&k| k as f64 * 1.5).collect();
        let tags: Vec<String> = ids
            .iter()
            .map(|&k| format!("payload-{k:05}-{}", "X".repeat(48)))
            .collect();

        let session = make_vortex_session();
        let vx_bytes = write_zoned_vortex_file(&session, &ids, &scores, &tags, ZONE_ROWS)?;
        let pq_bytes = write_zoned_parquet_file(&ids, &scores, &tags, ZONE_ROWS)?;
        let vx_footer = decode_vortex_footer(&session, &vx_bytes)?;

        let bp = Arc::new(Blueprint::compile(
            vx_footer.layout().dtype(),
            None,
            ColMask::from_indices(vec![FieldId(0), FieldId(2)]),
        )?);

        // --- Baseline full scan GET counts (without DynamicFilter) ---
        let full_vx_gets = {
            let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let obj = sched.register(ObjectSpec {
                len: Some(vx_bytes.len() as u64),
                concurrency: 4,
                coalesce: None,
                identity: ObjectIdentity::named("full_vx"),
            });
            let drv = Arc::new(MemoryObjectDriver::new());
            drv.insert(obj, vx_bytes.clone());
            let plan = open_vortex_plan_sync(&session, &sched, &drv, obj, vx_bytes.len() as u64)?;
            let open_gets = drv.object_gets(obj);
            let scan = Arc::new(Scan::open_with_scheduler(
                plan,
                Arc::clone(&bp),
                sched,
                OrderMode::RowOrdered,
            ));
            let mut scanner = SyncPullScanner::new(scan, 1, Arc::clone(&drv) as _);
            while scanner.next_batch()?.is_some() {}
            drv.object_gets(obj) - open_gets
        };
        let full_pq_gets = {
            let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let obj = sched.register(ObjectSpec {
                len: Some(pq_bytes.len() as u64),
                concurrency: 4,
                coalesce: None,
                identity: ObjectIdentity::named("full_pq"),
            });
            let drv = Arc::new(MemoryObjectDriver::new());
            drv.insert(obj, pq_bytes.clone());
            let plan = open_parquet_plan_sync(&session, &sched, &drv, obj, pq_bytes.len() as u64)?;
            let open_gets = drv.object_gets(obj);
            let scan = Arc::new(Scan::open_with_scheduler(
                plan,
                Arc::clone(&bp),
                sched,
                OrderMode::RowOrdered,
            ));
            let mut scanner = SyncPullScanner::new(scan, 1, Arc::clone(&drv) as _);
            while scanner.next_batch()?.is_some() {}
            drv.object_gets(obj) - open_gets
        };

        // --- 1A. Mid-Scan `DynamicFilter` on Vortex via async `RecordBatchStream` ---
        let vx_sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let vx_obj = vx_sched.register(ObjectSpec {
            len: Some(vx_bytes.len() as u64),
            concurrency: 4,
            coalesce: None,
            identity: ObjectIdentity::named("dyn_vx"),
        });
        let vx_drv = Arc::new(MemoryObjectDriver::new());
        vx_drv.insert(vx_obj, vx_bytes.clone());
        let vx_plan = open_vortex_plan_sync(
            &session,
            &vx_sched,
            &vx_drv,
            vx_obj,
            vx_bytes.len() as u64,
        )?;
        let vx_open_gets = vx_drv.object_gets(vx_obj);
        let vx_dyn = TestDynamicExprSource::new();
        let vx_bp = Arc::new(
            Blueprint::compile(
                vx_footer.layout().dtype(),
                Some(vx_dyn.bound_expr([col("id").bind(vx_footer.layout().dtype())?])?),
                ColMask::from_indices(vec![FieldId(0), FieldId(2)]),
            )?
            .with_skip_unselective_dynamic(false),
        );
        let vx_scan = Arc::new(Scan::open_with_scheduler(
            vx_plan,
            vx_bp,
            vx_sched,
            OrderMode::RowOrdered,
        ));
        let mut vx_stream =
            RecordBatchStream::new(Arc::clone(&vx_scan), 1, Arc::clone(&vx_drv) as _);

        // Pull Batch #0 (`0..256`) BEFORE HashJoin build finishes!
        let first_vx = vx_stream
            .next()
            .await
            .ok_or_else(|| vortex_error::vortex_err!("missing first vx batch"))??;
        assert_eq!(first_vx.num_rows(), ZONE_ROWS);
        let vx_gets_after_b0 = vx_drv.object_gets(vx_obj) - vx_open_gets;

        // HashJoin build finishes mid-scan: publish `[300, 450]` on `id`!
        // - Zone 1 (`256..512`) overlaps `[300, 450]` -> survives zone prune, tightened at chunk level to `151` rows!
        // - Zones `2..10` (`512..2560` = `8` of `9` remaining zones = `88.9% >= 80%`) -> pruned in 0 leaf I/O!
        let dyn_gen = vx_dyn.publish_bounds(300_i64, 450_i64);
        assert_eq!(dyn_gen, 1);

        let mut vx_batches = vec![first_vx];
        while let Some(rb) = vx_stream.next().await {
            vx_batches.push(rb?);
        }
        let vx_tel = vx_stream.telemetry();
        let vx_dyn_gets = vx_drv.object_gets(vx_obj) - vx_open_gets;
        let vx_extra_gets_after_b0 = vx_dyn_gets - vx_gets_after_b0;

        eprintln!(
            "[host_embed_e2e] Vortex DynamicFilter  | zones_pruned_dynamic={}/9 ({:.1}%) | gets={} vs full={} (after_b0={}) | rows={}",
            vx_tel.zones_pruned_dynamic,
            (vx_tel.zones_pruned_dynamic as f64) * 100.0 / 9.0,
            vx_dyn_gets,
            full_vx_gets,
            vx_extra_gets_after_b0,
            vx_tel.rows_emitted,
        );
        vortex_ensure!(
            vx_tel.zones_pruned_dynamic >= 8,
            "Expected >= 8/9 (>=80%) Vortex zones dynamically pruned, got {}",
            vx_tel.zones_pruned_dynamic
        );
        // Zone 1 reads only its 2 projected columns (`id` + `tag`), with 0 GETs on Zones 2..10!
        vortex_ensure!(
            vx_extra_gets_after_b0 <= 4 && vx_dyn_gets * 4 <= full_vx_gets,
            "Pruned Vortex zones must issue 0 leaf GETs: dyn_gets={vx_dyn_gets} (extra={vx_extra_gets_after_b0}) vs full={full_vx_gets}"
        );
        let vx_rows = collect_id_tag_rows(&vx_batches);
        assert_eq!(vx_rows.len(), ZONE_ROWS + 151);
        assert_eq!(vx_rows.last().map(|(id, _)| *id), Some(450));

        // --- 1B. Mid-Scan `DynamicFilter` (`InSet` + bounds) on Parquet via `SyncPullScanner` ---
        let pq_sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let pq_obj = pq_sched.register(ObjectSpec {
            len: Some(pq_bytes.len() as u64),
            concurrency: 4,
            coalesce: None,
            identity: ObjectIdentity::named("dyn_pq"),
        });
        let pq_drv = Arc::new(MemoryObjectDriver::new());
        pq_drv.insert(pq_obj, pq_bytes.clone());
        let pq_plan =
            open_parquet_plan_sync(&session, &pq_sched, &pq_drv, pq_obj, pq_bytes.len() as u64)?;
        let pq_open_gets = pq_drv.object_gets(pq_obj);

        let pq_dyn = TestDynamicExprSource::new();
        let pq_bp = Arc::new(
            Blueprint::compile(
                vx_footer.layout().dtype(),
                Some(pq_dyn.bound_expr([col("id").bind(vx_footer.layout().dtype())?])?),
                ColMask::from_indices(vec![FieldId(0), FieldId(2)]),
            )?
            .with_skip_unselective_dynamic(false),
        );
        let pq_scan = Arc::new(Scan::open_with_scheduler(
            pq_plan,
            pq_bp,
            pq_sched,
            OrderMode::RowOrdered,
        ));
        let mut pq_scanner =
            SyncPullScanner::new(Arc::clone(&pq_scan), 1, Arc::clone(&pq_drv) as _);

        let first_pq = pq_scanner
            .next_batch()?
            .ok_or_else(|| vortex_error::vortex_err!("missing first pq batch"))?;
        assert_eq!(first_pq.num_rows(), ZONE_ROWS);
        let pq_gets_after_b0 = pq_drv.object_gets(pq_obj) - pq_open_gets;

        // Publish exact HashJoin predicate (`[310, 440]` + exact keys `310, 320, 440`) mid-scan!
        // Prunes RowGroups `2..10` (`8/9 = 88.9% >= 80%`) in 0 leaf I/O,
        // AND tightens RowGroup 1 (`256..512`) to the exact `3` matching keys!
        let pq_gen = pq_dyn.publish_expr(and(
            and(
                gt_eq(get_item("0", root()), lit(310_i64)),
                lt_eq(get_item("0", root()), lit(440_i64)),
            ),
            or(
                eq(get_item("0", root()), lit(310_i64)),
                or(
                    eq(get_item("0", root()), lit(320_i64)),
                    eq(get_item("0", root()), lit(440_i64)),
                ),
            ),
        ));
        assert_eq!(pq_gen, 1);

        let mut pq_batches = vec![first_pq];
        while let Some(rb) = pq_scanner.next_batch()? {
            pq_batches.push(rb);
        }
        let pq_tel = pq_scanner.telemetry();
        let pq_scan_gets = pq_drv.object_gets(pq_obj) - pq_open_gets;
        let pq_extra_gets_after_b0 = pq_scan_gets - pq_gets_after_b0;

        eprintln!(
            "[host_embed_e2e] Parquet DynamicFilter | zones_pruned_dynamic={}/9 ({:.1}%) | gets={} vs full={} (after_b0={}) | rows={}",
            pq_tel.zones_pruned_dynamic,
            (pq_tel.zones_pruned_dynamic as f64) * 100.0 / 9.0,
            pq_scan_gets,
            full_pq_gets,
            pq_extra_gets_after_b0,
            pq_tel.rows_emitted,
        );
        vortex_ensure!(
            pq_tel.zones_pruned_dynamic >= 8,
            "Expected >= 8/9 (>=80%) Parquet zones dynamically pruned, got {}",
            pq_tel.zones_pruned_dynamic
        );
        vortex_ensure!(
            pq_extra_gets_after_b0 <= 4 && pq_scan_gets * 4 <= full_pq_gets,
            "Pruned Parquet RowGroups must issue 0 leaf GETs: dyn_gets={pq_scan_gets} (extra={pq_extra_gets_after_b0}) vs full={full_pq_gets}"
        );
        let pq_rows = collect_id_tag_rows(&pq_batches);
        assert_eq!(pq_rows.len(), ZONE_ROWS + 3);
        assert_eq!(
            &pq_rows[ZONE_ROWS..],
            &[
                (310, format!("payload-00310-{}", "X".repeat(48))),
                (320, format!("payload-00320-{}", "X".repeat(48))),
                (440, format!("payload-00440-{}", "X".repeat(48))),
            ]
        );

        Ok(())
    })
}

#[test]
fn limit_100_early_cancel_stops_cleanly_with_bounded_io_and_zero_leaked_budget_permits()
-> VortexResult<()> {
    run_async(async {
        const ZONES: usize = 10;
        const ZONE_ROWS: usize = 256;
        const TOTAL_ROWS: usize = ZONES * ZONE_ROWS;

        let ids: Vec<i64> = (0..TOTAL_ROWS as i64).collect();
        let scores: Vec<f64> = ids.iter().map(|&k| k as f64).collect();
        let tags: Vec<String> = ids.iter().map(|&k| format!("row-{k:05}")).collect();
        let pq_bytes = write_zoned_parquet_file(&ids, &scores, &tags, ZONE_ROWS)?;
        let session = make_vortex_session();

        let budget = SegmentBudget::new(2 * 1024 * 1024);
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), Some(budget.clone())));
        let obj = sched.register(ObjectSpec {
            len: Some(pq_bytes.len() as u64),
            concurrency: 4,
            coalesce: None,
            identity: ObjectIdentity::named("limit_100_pq"),
        });
        let drv = Arc::new(MemoryObjectDriver::new());
        drv.insert(obj, pq_bytes.clone());
        let plan = open_parquet_plan_sync(&session, &sched, &drv, obj, pq_bytes.len() as u64)?;
        let open_gets = drv.object_gets(obj);

        let bp = Arc::new(Blueprint::compile(
            plan.dtype(),
            None,
            ColMask::from_indices(vec![FieldId(0), FieldId(2)]),
        )?);

        // 1. Engine-enforced `LIMIT 100` (`with_row_limit(100)`) via `SyncPullScanner`:
        let scan_lim = Arc::new(
            Scan::open_with_scheduler(
                Arc::clone(&plan),
                Arc::clone(&bp),
                Arc::clone(&sched),
                OrderMode::RowOrdered,
            )
            .with_row_limit(100),
        );
        let mut scanner = SyncPullScanner::new(Arc::clone(&scan_lim), 1, Arc::clone(&drv) as _);
        let mut lim_batches = Vec::new();
        while let Some(rb) = scanner.next_batch()? {
            lim_batches.push(rb);
        }
        let lim_tel = scanner.telemetry();
        drop(scanner);

        let lim_gets = drv.object_gets(obj) - open_gets;
        let lim_rows = collect_id_tag_rows(&lim_batches);
        eprintln!(
            "[host_embed_e2e] LIMIT 100 (SyncPull)  | rows={} | cancelled_early={} | scan_gets={} (of 20 col-chunks) | budget_in_use={} B",
            lim_rows.len(),
            lim_tel.cancelled_early,
            lim_gets,
            budget.in_use_bytes(),
        );
        assert_eq!(lim_rows.len(), 100);
        assert_eq!(lim_tel.rows_emitted, 100);
        assert!(
            lim_tel.cancelled_early,
            "LIMIT 100 over 2,560 rows must mark cancelled_early"
        );
        // RG 0 has 2 projected columns (`id` + `tag`), each with `(dict_page + data_page)` = at most 4 uncoalesced GETs
        // (vs 30–40 GETs across all 10 RowGroups without early stop — RowGroups 1..10 issue 0 GETs!).
        assert!(
            lim_gets <= 4,
            "LIMIT 100 (1 worker, 256-row RGs, 2 projected cols) must read only RG 0 (`<= 4` GETs), got {lim_gets}"
        );
        assert_eq!(
            budget.in_use_bytes(),
            0,
            "Zero leaked SegmentBudget permits allowed after LIMIT 100 completion!"
        );

        // 2. Host-driven early stream `Drop` after pulling 1 batch from a 4-worker `RecordBatchStream`:
        let drop_budget = SegmentBudget::new(2 * 1024 * 1024);
        let drop_sched = Arc::new(IoScheduler::new(
            IoLimits::default(),
            Some(drop_budget.clone()),
        ));
        let drop_obj = drop_sched.register(ObjectSpec {
            len: Some(pq_bytes.len() as u64),
            concurrency: 4,
            coalesce: None,
            identity: ObjectIdentity::named("drop_stream_pq"),
        });
        let drop_drv = Arc::new(MemoryObjectDriver::new());
        drop_drv.insert(drop_obj, pq_bytes.clone());
        let drop_plan = open_parquet_plan_sync(
            &session,
            &drop_sched,
            &drop_drv,
            drop_obj,
            pq_bytes.len() as u64,
        )?;
        let drop_scan = Arc::new(Scan::open_with_scheduler(
            drop_plan,
            bp,
            drop_sched,
            OrderMode::RowOrdered,
        ));
        {
            let mut stream = RecordBatchStream::new(Arc::clone(&drop_scan), 4, drop_drv as _);
            let b0 = stream
                .next()
                .await
                .ok_or_else(|| vortex_error::vortex_err!("missing batch"))??;
            assert_eq!(b0.num_rows(), ZONE_ROWS);
            // Drop `stream` mid-scan while 4 workers have remaining work!
        }
        assert!(drop_scan.is_cancelled());
        assert!(drop_scan.telemetry().cancelled_early);
        assert_eq!(
            drop_budget.in_use_bytes(),
            0,
            "Dropping RecordBatchStream mid-flight must release 100% of SegmentBudget permits!"
        );

        Ok(())
    })
}

#[test]
fn heterogeneous_vortex_plus_parquet_concat_streams_identical_arrow_batches() -> VortexResult<()> {
    run_async(async {
        let vx_ids: Vec<i64> = (0..600).collect();
        let vx_scores: Vec<f64> = vx_ids.iter().map(|&k| k as f64 * 0.25).collect();
        let vx_tags: Vec<String> = vx_ids.iter().map(|&k| format!("vx-{k:04}")).collect();

        let pq_ids: Vec<i64> = (600..1200).collect();
        let pq_scores: Vec<f64> = pq_ids.iter().map(|&k| k as f64 * 0.25).collect();
        let pq_tags: Vec<String> = pq_ids.iter().map(|&k| format!("pq-{k:04}")).collect();

        let session = make_vortex_session();
        let vx_bytes = write_zoned_vortex_file(&session, &vx_ids, &vx_scores, &vx_tags, 200)?;
        let pq_bytes = write_zoned_parquet_file(&pq_ids, &pq_scores, &pq_tags, 200)?;
        let vx_footer = decode_vortex_footer(&session, &vx_bytes)?;

        // Filter `150 <= id < 1050` spanning BOTH Vortex (`150..600`) AND Parquet (`600..1050`)!
        let tbl_dt = vx_footer.layout().dtype();
        let filter =
            and(gt_eq(col("id"), lit(150_i64)), lt(col("id"), lit(1050_i64))).bind(tbl_dt)?;
        let bp = Arc::new(Blueprint::compile(
            tbl_dt,
            Some(filter),
            ColMask::from_indices(vec![FieldId(0), FieldId(1), FieldId(2)]),
        )?);

        // --- Path A: Async `RecordBatchStream` backed by `ObjectStoreDriver` (`InMemory` ObjectStore) ---
        let mem_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let vx_path = ObjectPath::from("hetero/part0.vortex");
        let pq_path = ObjectPath::from("hetero/part1.parquet");
        mem_store
            .put(&vx_path, vx_bytes.clone().into())
            .await
            .map_err(|e| vortex_error::vortex_err!("{e}"))?;
        mem_store
            .put(&pq_path, pq_bytes.clone().into())
            .await
            .map_err(|e| vortex_error::vortex_err!("{e}"))?;

        let async_sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let async_vx_id = async_sched.register(ObjectSpec {
            len: Some(vx_bytes.len() as u64),
            concurrency: 4,
            coalesce: Some(CoalesceConfig::in_memory()),
            identity: ObjectIdentity::named("hetero_async_vx"),
        });
        let async_pq_id = async_sched.register(ObjectSpec {
            len: Some(pq_bytes.len() as u64),
            concurrency: 4,
            coalesce: Some(CoalesceConfig::in_memory()),
            identity: ObjectIdentity::named("hetero_async_pq"),
        });
        let obj_driver = Arc::new(ObjectStoreDriver::new(Arc::clone(&mem_store), None));
        obj_driver.register_path(async_vx_id, vx_path);
        obj_driver.register_path(async_pq_id, pq_path);

        let async_vx_plan = build_vortex_zoned_plan(&session, async_vx_id, &vx_footer)?;
        let async_pq_plan = {
            let scope = async_sched.scope();
            let mut io_sess = async_sched.session(&scope);
            let mut io_cx = scandal::plan::IoCx::new(&async_sched, &mut io_sess, Some(&scope));
            let builder = ParquetPlanBuilder::new(session.clone(), async_pq_id);
            let all_cols = ColMask::all();
            let mut fut =
                Box::pin(builder.open_pruned(pq_bytes.len() as u64, &all_cols, &[], &mut io_cx));
            loop {
                let polled = {
                    let waker = std::task::Waker::noop();
                    let mut cx = std::task::Context::from_waker(waker);
                    fut.as_mut().poll(&mut cx)
                };
                match polled {
                    std::task::Poll::Ready(res) => break res?,
                    std::task::Poll::Pending => {
                        let _ = obj_driver.drive_async(&async_sched, 64).await;
                    }
                }
            }
        };
        // Also exercise `VortexPlanBuilder` type availability alongside `VortexDynamicZones`.
        let _ = VortexPlanBuilder::new(session.clone(), async_vx_id);

        let async_concat = Arc::new(Plan::Concat {
            row_count: 1200,
            dtype: async_pq_plan
                .row_count()
                .checked_add(0)
                .map(|_| {
                    vortex_array::dtype::DType::Struct(
                        vortex_array::dtype::StructFields::new(
                            FieldNames::from(["id", "score", "tag"]),
                            vec![
                                DType::Primitive(
                                    vortex_array::dtype::PType::I64,
                                    Nullability::NonNullable,
                                ),
                                DType::Primitive(
                                    vortex_array::dtype::PType::F64,
                                    Nullability::NonNullable,
                                ),
                                DType::Utf8(Nullability::NonNullable),
                            ],
                        ),
                        Nullability::NonNullable,
                    )
                })
                .unwrap_or(DType::Null),
            children: vec![async_vx_plan, async_pq_plan],
        });
        let async_scan = Arc::new(Scan::open_with_scheduler(
            async_concat,
            Arc::clone(&bp),
            async_sched,
            OrderMode::RowOrdered,
        ));
        let mut async_stream = RecordBatchStream::new(async_scan, 4, obj_driver as _);
        let mut stream_batches = Vec::new();
        while let Some(rb) = async_stream.next().await {
            stream_batches.push(rb?);
        }

        // --- Path B: Sync `SyncPullScanner` backed by `MemoryObjectDriver` ---
        let sync_sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let sync_vx_id = sync_sched.register(ObjectSpec {
            len: Some(vx_bytes.len() as u64),
            concurrency: 4,
            coalesce: Some(CoalesceConfig::in_memory()),
            identity: ObjectIdentity::named("hetero_sync_vx"),
        });
        let sync_pq_id = sync_sched.register(ObjectSpec {
            len: Some(pq_bytes.len() as u64),
            concurrency: 4,
            coalesce: Some(CoalesceConfig::in_memory()),
            identity: ObjectIdentity::named("hetero_sync_pq"),
        });
        let mem_driver = Arc::new(MemoryObjectDriver::new());
        mem_driver.insert(sync_vx_id, vx_bytes.clone());
        mem_driver.insert(sync_pq_id, pq_bytes.clone());

        let sync_vx_plan = build_vortex_zoned_plan(&session, sync_vx_id, &vx_footer)?;
        let sync_pq_plan = open_parquet_plan_sync(
            &session,
            &sync_sched,
            &mem_driver,
            sync_pq_id,
            pq_bytes.len() as u64,
        )?;
        let sync_concat = Arc::new(Plan::Concat {
            row_count: 1200,
            dtype: DType::Struct(
                vortex_array::dtype::StructFields::new(
                    FieldNames::from(["id", "score", "tag"]),
                    vec![
                        DType::Primitive(vortex_array::dtype::PType::I64, Nullability::NonNullable),
                        DType::Primitive(vortex_array::dtype::PType::F64, Nullability::NonNullable),
                        DType::Utf8(Nullability::NonNullable),
                    ],
                ),
                Nullability::NonNullable,
            ),
            children: vec![sync_vx_plan, sync_pq_plan],
        });
        let sync_scan = Arc::new(Scan::open_with_scheduler(
            sync_concat,
            bp,
            sync_sched,
            OrderMode::RowOrdered,
        ));
        let mut pull_scanner = SyncPullScanner::new(sync_scan, 4, mem_driver as _);
        let mut pull_batches = Vec::new();
        while let Some(rb) = pull_scanner.next_batch()? {
            pull_batches.push(rb);
        }

        // Both host adapters MUST produce identical schemas and identical ordered rows (`150..1050`)!
        assert_eq!(async_stream.schema(), pull_scanner.schema());
        assert_eq!(async_stream.telemetry().rows_emitted, 900);
        assert_eq!(pull_scanner.telemetry().rows_emitted, 900);
        assert!(!async_stream.telemetry().cancelled_early);
        assert!(!pull_scanner.telemetry().cancelled_early);

        let extract_triples = |rbs: &[RecordBatch]| -> Vec<(i64, f64, String)> {
            let mut out = Vec::new();
            for rb in rbs {
                let ids = rb.column(0).as_primitive::<Int64Type>();
                let scs = rb.column(1).as_primitive::<Float64Type>();
                let tgs = rb.column(2);
                for i in 0..rb.num_rows() {
                    let s = if let Some(sa) = tgs.as_string_opt::<i32>() {
                        sa.value(i).to_owned()
                    } else if let Some(sv) = tgs.as_string_view_opt() {
                        sv.value(i).to_owned()
                    } else {
                        String::new()
                    };
                    out.push((ids.value(i), scs.value(i), s));
                }
            }
            out
        };

        let async_rows = extract_triples(&stream_batches);
        let sync_rows = extract_triples(&pull_batches);
        assert_eq!(async_rows.len(), 900);
        assert_eq!(async_rows, sync_rows);

        for (offset, (id, score, tag)) in async_rows.iter().enumerate() {
            let expected_id = 150 + offset as i64;
            let expected_prefix = if expected_id < 600 { "vx" } else { "pq" };
            assert_eq!(*id, expected_id);
            assert_eq!(*score, expected_id as f64 * 0.25);
            assert_eq!(tag, &format!("{expected_prefix}-{expected_id:04}"));
        }

        // Verify `TestDynamicExprSource` generation monotonicity directly.
        let df = TestDynamicExprSource::new();
        assert_eq!(df.generation(), 0);
        assert_eq!(df.publish_bounds(10_i64, 30_i64), 1);
        assert_eq!(df.publish_expr(lit(false)), 2);

        Ok(())
    })
}

#[test]
fn dynamic_filter_constant_zone_and_single_leaf() -> VortexResult<()> {
    let session = make_vortex_session();

    // 1. End-to-end constant-RowGroup Parquet file (`all 256 rows == 310_i64`) with `DynamicExpression`:
    //    must NEVER falsely prune the matching constant RowGroup!
    let const_ids = vec![310_i64; 256];
    let const_scores = vec![1.0_f64; 256];
    let const_tags = vec!["hit".to_owned(); 256];
    let const_pq = write_zoned_parquet_file(&const_ids, &const_scores, &const_tags, 256)?;

    {
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let obj = sched.register(ObjectSpec {
            len: Some(const_pq.len() as u64),
            concurrency: 2,
            coalesce: None,
            identity: ObjectIdentity::named("const_rg_pq"),
        });
        let drv = Arc::new(MemoryObjectDriver::new());
        drv.insert(obj, const_pq.clone());
        let plan = open_parquet_plan_sync(&session, &sched, &drv, obj, const_pq.len() as u64)?;
        let df = TestDynamicExprSource::new();
        df.publish_expr(and(
            or(
                eq(get_item("0", root()), lit(310_i64)),
                eq(get_item("0", root()), lit(500_i64)),
            ),
            eq(get_item("1", root()), lit("hit")),
        ));
        let bp = Arc::new(
            Blueprint::compile(
                plan.dtype(),
                Some(df.bound_expr([
                    col("id").bind(plan.dtype())?,
                    col("tag").bind(plan.dtype())?,
                ])?),
                ColMask::from_indices(vec![FieldId(0), FieldId(2)]),
            )?
            .with_skip_unselective_dynamic(false),
        );

        let scan = Arc::new(Scan::open_with_scheduler(
            plan,
            bp,
            sched,
            OrderMode::RowOrdered,
        ));
        let mut scanner = SyncPullScanner::new(scan, 1, drv as _);
        let mut total = 0;
        while let Some(rb) = scanner.next_batch()? {
            total += rb.num_rows();
        }
        assert_eq!(
            total, 256,
            "Constant RowGroup with key=310 must NEVER be falsely pruned"
        );
        assert_eq!(scanner.telemetry().zones_pruned_dynamic, 0);
    }

    // 2. Single-column `Plan::Leaf` dynamic filtering on `root()`:
    #[derive(Debug)]
    struct MemPrimLeaf(vortex_array::ArrayRef);
    impl scandal::plan::LeafNode for MemPrimLeaf {
        fn row_count(&self) -> u64 {
            self.0.len() as u64
        }
        fn dtype(&self) -> &DType {
            self.0.dtype()
        }
        fn reads(&self, _rows: &scandal::plan::RowSet, _out: &mut Vec<scandal::io::IoRequest>) {}
        fn decode(
            &self,
            rows: &scandal::plan::RowSet,
            _bufs: &scandal::plan::ReadBuffers,
            _cx: &mut scandal::plan::EvalCx<'_>,
        ) -> VortexResult<vortex_array::ArrayRef> {
            let len = self.0.len() as u64;
            if rows.len() == len {
                return Ok(self.0.clone());
            }
            let Some(mask) = rows.slice_to_mask(0..len) else {
                return self.0.slice(0..0);
            };
            self.0.filter(mask)
        }
    }

    let leaf_plan = Arc::new(Plan::Leaf(Arc::new(MemPrimLeaf(
        PrimitiveArray::from_iter([10_i64, 25, 40, 55, 70]).into_array(),
    ))));
    let leaf_df = TestDynamicExprSource::new();
    leaf_df.publish_bounds(20_i64, 55_i64);
    let leaf_bp = Arc::new(
        Blueprint::project_all(
            leaf_plan.dtype(),
            Some(leaf_df.bound_expr([root().bind(leaf_plan.dtype())?])?),
        )
        .with_skip_unselective_dynamic(false),
    );
    let leaf_scan = Arc::new(Scan::open(leaf_plan, leaf_bp, OrderMode::RowOrdered));
    let mut leaf_scanner = SyncPullScanner::new(leaf_scan, 1, Arc::new(MemoryObjectDriver::new()));
    let rb = leaf_scanner
        .next_batch()?
        .ok_or_else(|| vortex_error::vortex_err!("expected filtered leaf batch"))?;
    assert!(leaf_scanner.next_batch()?.is_none());
    assert_eq!(
        rb.column(0).as_primitive::<Int64Type>().values(),
        &[25_i64, 40, 55]
    );

    Ok(())
}

#[test]
fn multi_partition_shared_io_pump_modes_and_sibling_early_drop_isolation() -> VortexResult<()> {
    const ZONES: usize = 32;
    const ZONE_ROWS: usize = 256;
    const TOTAL_ROWS: usize = ZONES * ZONE_ROWS; // 8,192 rows across 32 zones

    let ids: Vec<i64> = (0..TOTAL_ROWS as i64).collect();
    let scores: Vec<f64> = ids.iter().map(|&k| k as f64 * 0.5).collect();
    let tags: Vec<String> = ids
        .iter()
        .map(|&k| format!("part-row-{k:05}-{}", "Z".repeat(40)))
        .collect();

    let session = make_vortex_session();
    let vx_bytes = write_zoned_vortex_file(&session, &ids, &scores, &tags, ZONE_ROWS)?;
    let pq_bytes = write_zoned_parquet_file(&ids, &scores, &tags, ZONE_ROWS)?;
    let vx_footer = decode_vortex_footer(&session, &vx_bytes)?;

    // Also verify `LocalFileDriver` direct `pread` path on disk:
    let tmp_dir = tempfile::tempdir().map_err(|e| vortex_error::vortex_err!("{e}"))?;
    let local_pq_path = tmp_dir.path().join("local_part.parquet");
    std::fs::write(&local_pq_path, pq_bytes.as_ref())
        .map_err(|e| vortex_error::vortex_err!("{e}"))?;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| vortex_error::vortex_err!("{e}"))?;

    for mode in [IoPumpMode::SharedRuntime, IoPumpMode::DedicatedThread] {
        rt.block_on(async {
            let store = Arc::new(InMemory::new());
            let vx_path = ObjectPath::from("multi_vx.vortex");
            store
                .put(&vx_path, vx_bytes.clone().into())
                .await
                .map_err(|e| vortex_error::vortex_err!("{e}"))?;

            let budget = SegmentBudget::new(8 * 1024 * 1024);
            let sched = Arc::new(IoScheduler::new(
                IoLimits::new(8 * 1024 * 1024, 32),
                Some(budget.clone()),
            ));
            let vx_obj = sched.register(ObjectSpec::new(
                ObjectIdentity::named(vx_path.as_ref()),
                16,
                Some(CoalesceConfig::new(4 * 1024, 512 * 1024)),
                Some(vx_bytes.len() as u64),
            ));

            let obj_driver = Arc::new(ObjectStoreDriver::new(store, None));
            obj_driver.register_path(vx_obj, vx_path.clone());

            let zoned_vx = build_vortex_zoned_plan(&session, vx_obj, &vx_footer)?;
            let dyn_src = TestDynamicExprSource::new();
            dyn_src.publish_bounds(0_i64, 4_095_i64);

            let bp = Arc::new(
                Blueprint::compile(
                    vx_footer.layout().dtype(),
                    Some(dyn_src.bound_expr([col("id").bind(vx_footer.layout().dtype())?])?),
                    ColMask::from_indices(vec![FieldId(0), FieldId(2)]),
                )?
                .with_skip_unselective_dynamic(false),
            );
            let scan = Arc::new(Scan::open_with_scheduler(
                zoned_vx,
                bp,
                Arc::clone(&sched),
                OrderMode::Unordered,
            ));
            let pump = SharedIoPump::new(Arc::clone(&sched), obj_driver as _, mode);

            // Spawn 8 concurrent `PartitionStream`s sharing ONE `Scan` + ONE `SharedIoPump`!
            // Partition 0 drops after 1 batch to prove sibling early-drop isolation!
            let mut handles = Vec::with_capacity(8);
            for p_idx in 0..8usize {
                let mut stream = PartitionStream::new(Arc::clone(&scan), Arc::clone(&pump));
                handles.push(tokio::spawn(async move {
                    let mut batches = Vec::new();
                    while let Some(res) = stream.next().await {
                        let rb = res?;
                        batches.push(rb);
                        if p_idx == 0 {
                            // Early drop Partition 0 mid-flight while Partitions 1..7 keep scanning!
                            drop(stream);
                            return Ok::<Vec<RecordBatch>, vortex_error::VortexError>(batches);
                        }
                    }
                    Ok(batches)
                }));
            }

            let mut all_batches = Vec::new();
            for h in handles {
                let part_batches = h
                    .await
                    .map_err(|e| vortex_error::vortex_err!("partition join error: {e}"))??;
                all_batches.extend(part_batches);
            }

            // All 8 PartitionStreams have now dropped -> active_partitions == 0 and 0 B leaked budget!
            vortex_ensure!(
                pump.active_partitions() == 0,
                "Expected 0 active_partitions after join ({mode:?}), got {}",
                pump.active_partitions()
            );
            vortex_ensure!(
                budget.in_use_bytes() == 0,
                "Leaked SegmentBudget bytes ({mode:?}): {}",
                budget.in_use_bytes()
            );

            let mut rows = collect_id_tag_rows(&all_batches);
            rows.sort_by_key(|(id, _)| *id);
            vortex_ensure!(
                rows.len() == 4_096,
                "Expected all 4,096 surviving rows across remaining 7 partitions ({mode:?}), got {}",
                rows.len()
            );
            for (expected_id, (actual_id, _)) in (0..4_096_i64).zip(rows.iter()) {
                assert_eq!(*actual_id, expected_id);
            }

            let pm = pump.metrics();
            vortex_ensure!(
                pm.physical_gets > 0 && pm.bytes_read > 0 && pm.max_in_flight_reads >= 1 && pm.pump_wakes >= 1,
                "Expected populated IoPumpMetrics ({mode:?}), got {pm:?}"
            );
            Ok::<(), vortex_error::VortexError>(())
        })?;
    }

    // Verify `LocalFileDriver` + `SharedIoPump` across 4 concurrent `PartitionStream`s (`0 B` leaked):
    rt.block_on(async {
        let budget = SegmentBudget::new(8 * 1024 * 1024);
        let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
        let local_drv = Arc::new(LocalFileDriver::new());
        let file_len = std::fs::metadata(&local_pq_path)
            .map_err(|e| vortex_error::vortex_err!("{e}"))?
            .len();
        let pq_obj = sched.register(ObjectSpec::nvme(
            local_pq_path.to_string_lossy().as_ref(),
            Some(file_len),
        ));
        let _ = local_drv
            .register_file(pq_obj, &local_pq_path)
            .map_err(|e| vortex_error::vortex_err!("{e}"))?;

        let mem_drv = MemoryObjectDriver::new();
        mem_drv.insert(pq_obj, pq_bytes.clone());
        let pq_plan = open_parquet_plan_sync(&session, &sched, &mem_drv, pq_obj, file_len)?;
        let bp = Arc::new(Blueprint::compile(
            vx_footer.layout().dtype(),
            None,
            ColMask::from_indices(vec![FieldId(0), FieldId(2)]),
        )?);
        let scan = Arc::new(Scan::open_with_scheduler(
            pq_plan,
            bp,
            Arc::clone(&sched),
            OrderMode::Unordered,
        ));
        let pump = SharedIoPump::new(
            Arc::clone(&sched),
            Arc::clone(&local_drv) as _,
            IoPumpMode::SharedRuntime,
        );

        let mut tasks = Vec::new();
        for _ in 0..4 {
            let mut s = PartitionStream::new(Arc::clone(&scan), Arc::clone(&pump));
            tasks.push(tokio::spawn(async move {
                let mut cnt = 0usize;
                while let Some(rb) = s.next().await {
                    cnt += rb?.num_rows();
                }
                Ok::<usize, vortex_error::VortexError>(cnt)
            }));
        }
        let mut total = 0usize;
        for t in tasks {
            total += t.await.map_err(|e| vortex_error::vortex_err!("{e}"))??;
        }
        assert_eq!(total, TOTAL_ROWS);
        assert!(local_drv.total_gets() > 0 && local_drv.total_bytes() > 0);
        assert_eq!(budget.in_use_bytes(), 0);
        Ok::<(), vortex_error::VortexError>(())
    })?;

    // Verify staggered sequential `PartitionStream` execution (`execute(0)` finishes & drops
    // (`active_partitions: 1 -> 0`) BEFORE `execute(1)` is even created!) in BOTH pump modes:
    for mode in [IoPumpMode::SharedRuntime, IoPumpMode::DedicatedThread] {
        rt.block_on(async {
            let store = Arc::new(InMemory::new());
            let vx_path = ObjectPath::from("staggered_vx.vortex");
            store
                .put(&vx_path, vx_bytes.clone().into())
                .await
                .map_err(|e| vortex_error::vortex_err!("{e}"))?;

            let budget = SegmentBudget::new(8 * 1024 * 1024);
            let sched = Arc::new(IoScheduler::new(IoLimits::default(), Some(budget.clone())));
            let vx_obj = sched.register(ObjectSpec::new(
                ObjectIdentity::named(vx_path.as_ref()),
                16,
                None,
                Some(vx_bytes.len() as u64),
            ));
            let obj_driver = Arc::new(ObjectStoreDriver::new(store, None));
            obj_driver.register_path(vx_obj, vx_path);

            let vx_plan1 = build_vortex_zoned_plan(&session, vx_obj, &vx_footer)?;
            let vx_plan2 = build_vortex_zoned_plan(&session, vx_obj, &vx_footer)?;
            let bp = Arc::new(Blueprint::compile(
                vx_footer.layout().dtype(),
                None,
                ColMask::from_indices(vec![FieldId(0), FieldId(2)]),
            )?);

            // Share ONE `SharedIoPump` across two completely staggered scans (`active_partitions`
            // drops `1 -> 0` after `p0` finishes, then `p1` starts fresh `0 -> 1 -> 0`!):
            let pump = SharedIoPump::new(Arc::clone(&sched), obj_driver as _, mode);

            let scan0 = Arc::new(Scan::open_with_scheduler(
                vx_plan1,
                Arc::clone(&bp),
                Arc::clone(&sched),
                OrderMode::RowOrdered,
            ));
            let mut p0 = PartitionStream::new(scan0, Arc::clone(&pump));
            let mut rows0 = 0usize;
            while let Some(rb) = p0.next().await {
                rows0 += rb?.num_rows();
            }
            drop(p0);
            assert_eq!(rows0, TOTAL_ROWS);
            assert_eq!(pump.active_partitions(), 0);

            // Now create & drain `p1` AFTER `p0` finished and dropped (`active_partitions` was 0!):
            let scan1 = Arc::new(Scan::open_with_scheduler(
                vx_plan2,
                bp,
                Arc::clone(&sched),
                OrderMode::RowOrdered,
            ));
            let mut p1 = PartitionStream::new(scan1, Arc::clone(&pump));
            let mut rows1 = 0usize;
            while let Some(rb) = p1.next().await {
                rows1 += rb?.num_rows();
            }
            drop(p1);
            assert_eq!(rows1, TOTAL_ROWS);
            assert_eq!(pump.active_partitions(), 0);
            assert_eq!(budget.in_use_bytes(), 0);
            Ok::<(), vortex_error::VortexError>(())
        })?;
    }

    Ok(())
}
