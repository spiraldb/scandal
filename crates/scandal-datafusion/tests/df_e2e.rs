//! End-to-end DataFusion 56 SQL integration tests for `scandal-datafusion`:
//! 1. Full SQL query suite (`SELECT`, `WHERE` range + `BETWEEN` + `IN` + `NOT IN` + `IS NULL` +
//!    `IS NOT NULL` + `LIKE '%needle%'` + `NOT LIKE '%needle%'` + anchored `LIKE 'prefix%'`,
//!    `GROUP BY`, `ORDER BY ... LIMIT`, and `COUNT(*)` 0-column projection) over both **Vortex**
//!    and **Parquet**, asserting exact row/value parity against DataFusion's built-in `ParquetExec`!
//! 2. Multi-partition `INNER JOIN` (`HashJoinExec` `DynamicFilterPhysicalExpr` pushdown) over both
//!    **Vortex** and **Parquet**, proving `zones_pruned_dynamic > 0`, `ExecutionPlan::metrics()`
//!    telemetry population, and exact SQL parity across both `IoPumpMode::SharedRuntime` and
//!    `IoPumpMode::DedicatedThread`!
//! 3. Multi-file tables + `ObjectStoreDriver` (`InMemory`) + `LIMIT` early-stop + `SegmentBudget`
//!    enforcement + explicit `Utf8` schema override reconciliation + `ExecutionPlan::reset_state`!

use std::fmt;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int32Type, Int64Type};
use arrow_array::{
    Array as ArrowArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::common::ScalarValue;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::MemTable;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
#[cfg(feature = "probe")]
use scandal::plan::SortOrder;
#[cfg(feature = "probe")]
use scandal_datafusion::ScandalSortedProbeExec;
use scandal_datafusion::{
    IoPumpMode, ScandalAggExec, ScandalExec, ScandalFormat, ScandalObjectEntry, ScandalTableConfig,
    ScandalTableProvider, register_scandal_rules,
};
use tempfile::TempDir;
use vortex_array::IntoArray;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::ChunkedArray;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBufferMut;
use vortex_error::{VortexError, VortexResult, vortex_ensure, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

fn make_vortex_writer_session() -> VortexSession {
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

fn build_fact_batch(start_id: i64, count: usize) -> VortexResult<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region_id", DataType::Int32, false),
        Field::new("amount", DataType::Float64, false),
        Field::new("pname", DataType::Utf8, false),
        Field::new("note", DataType::Utf8, true),
        Field::new("active", DataType::Boolean, false),
    ]));

    let mut ids = Vec::with_capacity(count);
    let mut regions = Vec::with_capacity(count);
    let mut amounts = Vec::with_capacity(count);
    let mut pnames = Vec::with_capacity(count);
    let mut notes = Vec::with_capacity(count);
    let mut actives = Vec::with_capacity(count);

    for offset in 0..count {
        let id = start_id + (offset as i64);
        ids.push(id);
        let reg = i32::try_from(id % 10).unwrap_or(0);
        regions.push(reg);
        amounts.push((id % 200) as f64 * 1.25);

        let color = match id % 5 {
            0 => "forest_green_bolt",
            1 => "ocean_blue_gear",
            2 => "crimson_red_valve",
            3 => "emerald_green_pipe",
            _ => "bad_defective_hinge",
        };
        pnames.push(format!("item_{}_{}", id % 20, color));

        if id % 7 == 0 {
            notes.push(None);
        } else {
            notes.push(Some(format!("note_bucket_{}", id % 4)));
        }
        actives.push(id % 3 != 0);
    }

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int32Array::from(regions)),
            Arc::new(Float64Array::from(amounts)),
            Arc::new(StringArray::from(pnames)),
            Arc::new(StringArray::from(notes)),
            Arc::new(BooleanArray::from(actives)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))
}

fn build_dim_batch() -> VortexResult<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("d_id", DataType::Int64, false),
        Field::new("d_tier", DataType::Utf8, false),
        Field::new("d_weight", DataType::Float64, false),
    ]));

    // Keys clustered purely in the final zone `[26_000 .. 26_040)` plus an unmatched `[90_000]`
    // tier so selective `WHERE d_tier = 'GOLD'` prunes 100% of earlier zones (`0 .. 24_576`)!
    let mut d_ids = Vec::new();
    let mut d_tiers = Vec::new();
    let mut d_weights = Vec::new();

    for k in 26_000_i64..26_032_i64 {
        d_ids.push(k);
        d_tiers.push("GOLD".to_string());
        d_weights.push(2.0);
    }
    for k in 1_000_i64..1_016_i64 {
        d_ids.push(k);
        d_tiers.push("BRONZE".to_string());
        d_weights.push(0.5);
    }
    for k in 90_000_i64..90_008_i64 {
        d_ids.push(k);
        d_tiers.push("EMPTY_MATCH".to_string());
        d_weights.push(9.0);
    }

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(d_ids)),
            Arc::new(StringArray::from(d_tiers)),
            Arc::new(Float64Array::from(d_weights)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))
}

fn write_parquet_bytes(batch: &RecordBatch, max_rg_rows: usize) -> VortexResult<Bytes> {
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(max_rg_rows))
        .set_data_page_row_count_limit(2_048)
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))
        .map_err(|e| vortex_err!("{e}"))?;
    let mut offset = 0usize;
    while offset < batch.num_rows() {
        let len = (batch.num_rows() - offset).min(max_rg_rows);
        writer
            .write(&batch.slice(offset, len))
            .map_err(|e| vortex_err!("{e}"))?;
        offset += len;
    }
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    Ok(Bytes::from(buf))
}

fn write_vortex_bytes(
    session: &VortexSession,
    batch: &RecordBatch,
    zone_rows: usize,
) -> VortexResult<Bytes> {
    let struct_field = Field::new_struct("root", batch.schema().fields().clone(), false);
    let struct_arrow: arrow_array::ArrayRef =
        Arc::new(arrow_array::StructArray::from(batch.clone()));
    let st = session
        .arrow()
        .from_arrow_array(struct_arrow, &struct_field)?;

    let mut chunks = Vec::new();
    let mut pos = 0usize;
    while pos < st.len() {
        let end = (pos + zone_rows).min(st.len());
        chunks.push(st.slice(pos..end)?);
        pos = end;
    }
    let chunked = ChunkedArray::try_new(chunks, st.dtype().clone())?.into_array();

    let sess = session.clone();
    let frozen = vx_block_on(|handle| async move {
        let sess = sess.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(zone_rows)
            .with_data_block_target_bytes(None)
            .build();
        let mut out = ByteBufferMut::empty();
        sess.write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, chunked.to_array_stream())
            .await?;
        Ok::<_, VortexError>(out.freeze())
    })?;
    Ok(Bytes::copy_from_slice(frozen.as_slice()))
}

async fn register_native_parquet(
    ctx: &SessionContext,
    table_name: &str,
    parquet_path: &Path,
) -> VortexResult<()> {
    let url_str = parquet_path.to_string_lossy();
    let table_url = ListingTableUrl::parse(url_str.as_ref()).map_err(|e| vortex_err!("{e}"))?;
    let opts = ListingOptions::new(Arc::new(ParquetFormat::default()));
    let resolved_schema = opts
        .infer_schema(&ctx.state(), &table_url)
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    let cfg = ListingTableConfig::new(table_url)
        .with_listing_options(opts)
        .with_schema(resolved_schema);
    let table = ListingTable::try_new(cfg).map_err(|e| vortex_err!("{e}"))?;
    ctx.register_table(table_name, Arc::new(table))
        .map_err(|e| vortex_err!("{e}"))?;
    Ok(())
}

fn format_batches_canonical(batches: &[RecordBatch]) -> VortexResult<Vec<String>> {
    let mut rows = Vec::new();
    for batch in batches {
        for r in 0..batch.num_rows() {
            let mut cols = Vec::with_capacity(batch.num_columns());
            for c in 0..batch.num_columns() {
                let col = batch.column(c);
                let s = arrow_cast::display::array_value_to_string(col.as_ref(), r)
                    .map_err(|e| vortex_err!("{e}"))?;
                cols.push(s);
            }
            rows.push(cols.join("|"));
        }
    }
    Ok(rows)
}

async fn assert_sql_parity(
    oracle_ctx: &SessionContext,
    scandal_ctx: &SessionContext,
    sql: &str,
    ordered: bool,
) -> VortexResult<()> {
    let expected_batches = oracle_ctx
        .sql(sql)
        .await
        .map_err(|e| vortex_err!("oracle plan failed on `{sql}`: {e}"))?
        .collect()
        .await
        .map_err(|e| vortex_err!("oracle exec failed on `{sql}`: {e}"))?;
    let actual_batches = scandal_ctx
        .sql(sql)
        .await
        .map_err(|e| vortex_err!("scandal plan failed on `{sql}`: {e}"))?
        .collect()
        .await
        .map_err(|e| vortex_err!("scandal exec failed on `{sql}`: {e}"))?;

    let mut expected = format_batches_canonical(&expected_batches)?;
    let mut actual = format_batches_canonical(&actual_batches)?;
    if !ordered {
        expected.sort();
        actual.sort();
    }
    vortex_ensure!(
        expected == actual,
        "SQL parity mismatch on `{sql}`:\nexpected ({} rows): {:?}\nactual   ({} rows): {:?}",
        expected.len(),
        &expected[..expected.len().min(8)],
        actual.len(),
        &actual[..actual.len().min(8)],
    );
    Ok(())
}

fn collect_scandal_execs(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<ScandalExec>> {
    let mut out = Vec::new();
    let _ = plan.apply(|node| {
        if let Some(exec) = (node.as_ref() as &dyn std::any::Any).downcast_ref::<ScandalExec>() {
            // Re-wrap a handle sharing the exact `OnceCell` & metrics via `ExecutionPlan` clone/downcast:
            // inspect directly via `node`!
            let _ = exec;
        }
        Ok(TreeNodeRecursion::Continue)
    });
    fn walk(node: &Arc<dyn ExecutionPlan>, acc: &mut Vec<Arc<dyn ExecutionPlan>>) {
        if (node.as_ref() as &dyn std::any::Any).is::<ScandalExec>() {
            acc.push(Arc::clone(node));
        }
        for child in node.children() {
            walk(child, acc);
        }
    }
    let mut raw = Vec::new();
    walk(plan, &mut raw);
    for r in raw {
        if let Ok(down) = Arc::downcast::<ScandalExec>(r as Arc<dyn std::any::Any + Send + Sync>) {
            out.push(down);
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_parity_vortex_and_parquet_across_pump_modes() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    let fact_batch = build_fact_batch(0, 32_768)?;
    let fact_pq_bytes = write_parquet_bytes(&fact_batch, 8_192)?;
    let fact_vx_bytes = write_vortex_bytes(&vx_session, &fact_batch, 8_192)?;

    let pq_path = tmp.path().join("fact.parquet");
    let vx_path = tmp.path().join("fact.vortex");
    std::fs::write(&pq_path, &fact_pq_bytes).map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&vx_path, &fact_vx_bytes).map_err(|e| vortex_err!("{e}"))?;

    let df_cfg = SessionConfig::new().with_target_partitions(8);
    let oracle_ctx = SessionContext::new_with_config(df_cfg.clone());
    register_native_parquet(&oracle_ctx, "fact", &pq_path).await?;

    let queries: &[(&str, bool)] = &[
        // 0-column COUNT(*) (`CB-Q0` / `CB-Q1` shape)
        ("SELECT COUNT(*) FROM fact", true),
        (
            "SELECT COUNT(*) FROM fact WHERE active = true AND region_id >= 5",
            true,
        ),
        // Range + BETWEEN + Float64 + Boolean
        (
            "SELECT id, region_id, amount FROM fact WHERE id BETWEEN 8100 AND 8250 AND amount > 50.0 ORDER BY id",
            true,
        ),
        // IN + NOT IN
        (
            "SELECT region_id, COUNT(*), SUM(amount) FROM fact WHERE region_id IN (1, 3, 7) AND id NOT IN (1, 3, 13, 17) GROUP BY region_id ORDER BY region_id",
            true,
        ),
        // IS NULL + IS NOT NULL
        ("SELECT COUNT(*) FROM fact WHERE note IS NULL", true),
        (
            "SELECT note, COUNT(*) FROM fact WHERE note IS NOT NULL AND id < 5000 GROUP BY note ORDER BY note",
            true,
        ),
        // Exact `%needle%` LIKE, `NOT LIKE '%needle%'`, and inexact anchored `LIKE 'item_3_%'`
        (
            "SELECT COUNT(*), MIN(id), MAX(id) FROM fact WHERE pname LIKE '%green%'",
            true,
        ),
        (
            "SELECT COUNT(*) FROM fact WHERE pname NOT LIKE '%bad%' AND note NOT LIKE '%bucket_2%'",
            true,
        ),
        (
            "SELECT id, pname FROM fact WHERE pname LIKE 'item_3_%green%' AND id < 2000 ORDER BY id",
            true,
        ),
        // TopK ORDER BY ... LIMIT + pure unordered LIMIT count check
        (
            "SELECT id, amount, pname FROM fact WHERE region_id = 4 ORDER BY amount DESC, id ASC LIMIT 15",
            true,
        ),
    ];

    for (format, path) in [
        (ScandalFormat::Parquet, &pq_path),
        (ScandalFormat::Vortex, &vx_path),
    ] {
        for pump_mode in [IoPumpMode::SharedRuntime, IoPumpMode::DedicatedThread] {
            let cfg = ScandalTableConfig::new()
                .with_io_pump_mode(pump_mode)
                .with_segment_budget_bytes(16 * 1024 * 1024);
            let provider = ScandalTableProvider::try_from_local_path(format, path, cfg)
                .await
                .map_err(|e| vortex_err!("{e}"))?;

            let ctx = SessionContext::new_with_config(df_cfg.clone());
            ctx.register_table("fact", Arc::new(provider))
                .map_err(|e| vortex_err!("{e}"))?;

            for &(sql, ordered) in queries {
                assert_sql_parity(&oracle_ctx, &ctx, sql, ordered).await?;
            }

            // Unordered `LIMIT 25` early-termination row count check
            let lim_batches = ctx
                .sql("SELECT id, pname FROM fact LIMIT 25")
                .await
                .map_err(|e| vortex_err!("{e}"))?
                .collect()
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            let lim_rows: usize = lim_batches.iter().map(RecordBatch::num_rows).sum();
            vortex_ensure!(
                lim_rows == 25,
                "Expected 25 rows from LIMIT 25 on {format:?}/{pump_mode:?}, got {lim_rows}"
            );
        }
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_join_dynamic_filter_prunes_zones_on_vortex_and_parquet() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    // 4 zones / row groups of 8,192 rows (`[0..8192)`, `[8192..16384)`, `[16384..24576)`, `[24576..32768)`).
    let fact_batch = build_fact_batch(0, 32_768)?;
    let dim_batch = build_dim_batch()?;

    let fact_pq_path = tmp.path().join("fact.parquet");
    let dim_pq_path = tmp.path().join("dim.parquet");
    let fact_vx_path = tmp.path().join("fact.vortex");
    let dim_vx_path = tmp.path().join("dim.vortex");

    std::fs::write(&fact_pq_path, write_parquet_bytes(&fact_batch, 8_192)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&dim_pq_path, write_parquet_bytes(&dim_batch, 8_192)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(
        &fact_vx_path,
        write_vortex_bytes(&vx_session, &fact_batch, 8_192)?,
    )
    .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(
        &dim_vx_path,
        write_vortex_bytes(&vx_session, &dim_batch, 8_192)?,
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let df_cfg = SessionConfig::new().with_target_partitions(4);
    let oracle_ctx = SessionContext::new_with_config(df_cfg.clone());
    register_native_parquet(&oracle_ctx, "fact", &fact_pq_path).await?;
    register_native_parquet(&oracle_ctx, "dim", &dim_pq_path).await?;

    let join_sql = "SELECT f.id, f.amount * d.d_weight AS weighted, d.d_tier \
                    FROM fact f INNER JOIN dim d ON f.id = d.d_id \
                    WHERE d.d_tier = 'GOLD' \
                    ORDER BY f.id";
    let empty_join_sql = "SELECT COUNT(*) \
                          FROM fact f INNER JOIN dim d ON f.id = d.d_id \
                          WHERE d.d_tier = 'NON_EXISTENT_TIER'";

    for (format, f_path, d_path) in [
        (ScandalFormat::Parquet, &fact_pq_path, &dim_pq_path),
        (ScandalFormat::Vortex, &fact_vx_path, &dim_vx_path),
    ] {
        for pump_mode in [IoPumpMode::SharedRuntime, IoPumpMode::DedicatedThread] {
            // Use `target_partitions = 1` first to verify deterministic single-worker `zones_pruned_dynamic >= 2`
            // (where build completes before probe claims zones 0..2), AND `target_partitions = 4` for parallel parity!
            for partitions in [1_usize, 4_usize] {
                let run_cfg = SessionConfig::new().with_target_partitions(partitions);
                let ctx = SessionContext::new_with_config(run_cfg);

                let t_cfg = ScandalTableConfig::new()
                    .with_io_pump_mode(pump_mode)
                    .with_target_morsel_rows(8_192);
                let fact_prov =
                    ScandalTableProvider::try_from_local_path(format, f_path, t_cfg.clone())
                        .await
                        .map_err(|e| vortex_err!("{e}"))?;
                let dim_prov = ScandalTableProvider::try_from_local_path(format, d_path, t_cfg)
                    .await
                    .map_err(|e| vortex_err!("{e}"))?;

                ctx.register_table("fact", Arc::new(fact_prov))
                    .map_err(|e| vortex_err!("{e}"))?;
                ctx.register_table("dim", Arc::new(dim_prov))
                    .map_err(|e| vortex_err!("{e}"))?;

                assert_sql_parity(&oracle_ctx, &ctx, join_sql, true).await?;
                assert_sql_parity(&oracle_ctx, &ctx, empty_join_sql, true).await?;

                // Execute physical plan directly to inspect `ScandalExec` telemetry & DataFusion metrics!
                let df = ctx.sql(join_sql).await.map_err(|e| vortex_err!("{e}"))?;
                let phys_plan = df
                    .create_physical_plan()
                    .await
                    .map_err(|e| vortex_err!("{e}"))?;
                let out_batches = collect(Arc::clone(&phys_plan), ctx.task_ctx())
                    .await
                    .map_err(|e| vortex_err!("{e}"))?;
                let total_rows: usize = out_batches.iter().map(RecordBatch::num_rows).sum();
                vortex_ensure!(
                    total_rows == 32,
                    "Expected 32 joined rows, got {total_rows}"
                );

                // Locate the probe-side `fact` ScandalExec (`total_rows == 32_768`) in `phys_plan`.
                let mut probe_dyn_pruned = None;
                let mut probe_has_dyn_expr = false;
                let mut probe_metrics_ok = false;
                let _ = phys_plan.apply(|node| {
                    if let Some(exec) =
                        (node.as_ref() as &dyn std::any::Any).downcast_ref::<ScandalExec>()
                        && !exec.dynamic_filters().is_empty()
                    {
                        probe_has_dyn_expr = true;
                        let telem = exec.telemetry();
                        probe_dyn_pruned = Some(telem.scan.zones_pruned_dynamic);
                        if let Some(mset) = exec.metrics() {
                            let s = mset.to_string();
                            probe_metrics_ok = s.contains("zones_pruned_dynamic")
                                && s.contains("physical_gets")
                                && s.contains("bytes_read")
                                && s.contains("cpu_work_ns");
                        }
                    }
                    Ok(TreeNodeRecursion::Continue)
                });

                vortex_ensure!(
                    probe_has_dyn_expr,
                    "Expected HashJoinExec to push DynamicFilterPhysicalExpr into probe ScandalExec ({format:?})"
                );
                vortex_ensure!(
                    probe_metrics_ok,
                    "Expected ScandalExec::metrics() to expose scandal counters ({format:?})"
                );
                if partitions == 1 {
                    let pruned = probe_dyn_pruned.unwrap_or(0);
                    vortex_ensure!(
                        pruned >= 3,
                        "Expected >= 3/4 zones dynamically pruned on {format:?}/{pump_mode:?}, got {pruned}"
                    );
                }

                // Verify `ExecutionPlan::reset_state` allows clean re-execution of the same plan!
                let reset_plan = phys_plan
                    .transform_up(|n| {
                        Ok(datafusion::common::tree_node::Transformed::yes(
                            n.reset_state()?,
                        ))
                    })
                    .map_err(|e| vortex_err!("{e}"))?
                    .data;
                let replay_batches = collect(reset_plan, ctx.task_ctx())
                    .await
                    .map_err(|e| vortex_err!("{e}"))?;
                let replay_rows: usize = replay_batches.iter().map(RecordBatch::num_rows).sum();
                vortex_ensure!(
                    replay_rows == 32,
                    "Expected 32 rows after reset_state replay"
                );
            }
        }
    }

    let _ = collect_scandal_execs;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_file_object_store_and_explicit_utf8_schema_reconciliation() -> VortexResult<()> {
    let vx_session = make_vortex_writer_session();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    let part0 = build_fact_batch(0, 4_096)?;
    let part1 = build_fact_batch(4_096, 4_096)?;
    let explicit_utf8_schema: SchemaRef = part0.schema();

    for (idx, part) in [(0_usize, &part0), (1_usize, &part1)] {
        let pq_bytes = write_parquet_bytes(part, 2_048)?;
        let vx_bytes = write_vortex_bytes(&vx_session, part, 2_048)?;
        store
            .put(
                &ObjectPath::from(format!("tables/pq/part_{idx}.parquet")),
                pq_bytes.into(),
            )
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        store
            .put(
                &ObjectPath::from(format!("tables/vx/part_{idx}.vortex")),
                vx_bytes.into(),
            )
            .await
            .map_err(|e| vortex_err!("{e}"))?;
    }

    for (format, prefix) in [
        (ScandalFormat::Parquet, ObjectPath::from("tables/pq")),
        (ScandalFormat::Vortex, ObjectPath::from("tables/vx")),
    ] {
        // Test both cached metadata (`true`) and cold metadata (`false`), plus explicit `Utf8` schema override!
        for cache_meta in [true, false] {
            let cfg = ScandalTableConfig::new()
                .with_arrow_schema(Arc::clone(&explicit_utf8_schema))
                .with_cache_metadata(cache_meta)
                .with_io_pump_mode(IoPumpMode::SharedRuntime);
            let provider = ScandalTableProvider::try_from_object_store_prefix(
                format,
                Arc::clone(&store),
                Some(&prefix),
                cfg,
            )
            .await
            .map_err(|e| vortex_err!("{e}"))?;
            vortex_ensure!(provider.total_rows() == 8_192, "Expected 8,192 total rows");

            let ctx =
                SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
            ctx.register_table("multi_fact", Arc::new(provider))
                .map_err(|e| vortex_err!("{e}"))?;

            let batches = ctx
                .sql("SELECT COUNT(*) AS cnt, SUM(amount) AS total FROM multi_fact WHERE id >= 2000 AND id < 6000")
                .await
                .map_err(|e| vortex_err!("{e}"))?
                .collect()
                .await
                .map_err(|e| vortex_err!("{e}"))?;

            vortex_ensure!(
                batches.len() == 1 && batches[0].num_rows() == 1,
                "Expected 1 agg row"
            );
            let cnt = batches[0].column(0).as_primitive::<Int64Type>().value(0);
            let total = batches[0].column(1).as_primitive::<Float64Type>().value(0);
            vortex_ensure!(
                cnt == 4_000,
                "Expected 4,000 filtered rows across 2 files, got {cnt}"
            );
            vortex_ensure!(total > 0.0, "Expected positive sum");

            // Verify explicit `DataType::Utf8` column output schema reconciliation
            let str_batches = ctx
                .sql("SELECT pname FROM multi_fact WHERE id = 4096")
                .await
                .map_err(|e| vortex_err!("{e}"))?
                .collect()
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            vortex_ensure!(
                str_batches[0].schema().field(0).data_type() == &DataType::Utf8,
                "Expected reconciled DataType::Utf8"
            );
        }
    }

    let _ = ScandalObjectEntry::from("unused.parquet");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tpch_three_way_join_and_date32_decimal_predicates_vortex_and_parquet() -> VortexResult<()>
{
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    // `customer` (200 rows)
    let cust_schema = Arc::new(Schema::new(vec![
        Field::new("c_custkey", DataType::Int64, false),
        Field::new("c_mktsegment", DataType::Utf8, false),
    ]));
    let c_keys: Vec<i64> = (1..=200).collect();
    let c_segs: Vec<&str> = c_keys
        .iter()
        .map(|k| if k % 5 == 0 { "BUILDING" } else { "AUTOMOBILE" })
        .collect();
    let cust_batch = RecordBatch::try_new(
        cust_schema,
        vec![
            Arc::new(Int64Array::from(c_keys)),
            Arc::new(StringArray::from(c_segs)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    // `orders` (12,000 rows in a SINGLE RowGroup with sorted `o_orderdate` across 6 pages of 2,000
    // rows so `Q5`'s static `o_orderdate` filter prunes RowGroup 0 down to middle pages
    // `[4_000..8_000)` (`32k`->compacted `4,000` rows) BEFORE runtime `DynamicFilter` evaluates!)
    let ord_schema = Arc::new(Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_custkey", DataType::Int64, false),
        Field::new("o_orderdate", DataType::Date32, false),
        Field::new("o_shippriority", DataType::Int32, false),
    ]));
    let o_keys: Vec<i64> = (1..=12_000).collect();
    let o_custs: Vec<i64> = o_keys.iter().map(|k| (k % 200) + 1).collect();
    let o_dates: Vec<i32> = o_keys
        .iter()
        .map(|k| 9_150 + i32::try_from((k - 1) / 100).unwrap_or(0))
        .collect();
    let o_prio: Vec<i32> = o_keys
        .iter()
        .map(|k| i32::try_from(k % 3).unwrap_or(0))
        .collect();
    let ord_batch = RecordBatch::try_new(
        ord_schema,
        vec![
            Arc::new(Int64Array::from(o_keys)),
            Arc::new(Int64Array::from(o_custs)),
            Arc::new(Date32Array::from(o_dates)),
            Arc::new(Int32Array::from(o_prio)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    // `lineitem` (8,000 rows with Date32 + Decimal128(12, 2) + `l_suppkey` at table index 2 so
    // `Q5`-style join on `(l_orderkey, l_suppkey)` projecting `[0, 2, 3, 4]` maps `col.index() == 1`
    // -> `table_idx == 2` instead of `table_idx == 1`!)
    let dec_type = DataType::Decimal128(12, 2);
    let li_schema = Arc::new(Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("l_partkey", DataType::Int64, false),
        Field::new("l_suppkey", DataType::Int64, false),
        Field::new("l_extendedprice", dec_type.clone(), false),
        Field::new("l_discount", dec_type, false),
        Field::new("l_shipdate", DataType::Date32, false),
        Field::new("l_shipmode", DataType::Utf8, false),
    ]));
    let l_okeys: Vec<i64> = (0..8_000_i64).map(|i| ((i * 3) % 12_000) + 1).collect();
    let l_pkeys: Vec<i64> = (0..8_000_i64).map(|i| 500_000 + i).collect();
    let l_skeys: Vec<i64> = (0..8_000_i64).map(|i| (i % 20) + 1).collect();
    let l_prices: Vec<i128> = (0..8_000_i128).map(|i| 10_000 + (i % 500) * 100).collect();
    let l_discs: Vec<i128> = (0..8_000_i128).map(|i| (i % 10) + 1).collect();
    let l_ships: Vec<i32> = (0..8_000_i32).map(|i| 9_180 + (i % 90)).collect();
    let l_modes: Vec<&str> = (0..8_000_i32)
        .map(|i| match i % 4 {
            0 => "MAIL",
            1 => "SHIP",
            2 => "AIR",
            _ => "TRUCK",
        })
        .collect();
    let price_arr = Decimal128Array::from(l_prices)
        .with_precision_and_scale(12, 2)
        .map_err(|e| vortex_err!("{e}"))?;
    let disc_arr = Decimal128Array::from(l_discs)
        .with_precision_and_scale(12, 2)
        .map_err(|e| vortex_err!("{e}"))?;
    let li_batch = RecordBatch::try_new(
        li_schema,
        vec![
            Arc::new(Int64Array::from(l_okeys)),
            Arc::new(Int64Array::from(l_pkeys)),
            Arc::new(Int64Array::from(l_skeys)),
            Arc::new(price_arr),
            Arc::new(disc_arr),
            Arc::new(Date32Array::from(l_ships)),
            Arc::new(StringArray::from(l_modes)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    // `supplier` (20 rows) for Q5-style non-leading projected column `l_suppkey` (`projection = [0, 2, 3, 4]`)!
    let sup_schema = Arc::new(Schema::new(vec![
        Field::new("s_suppkey", DataType::Int64, false),
        Field::new("s_region", DataType::Utf8, false),
    ]));
    let s_keys: Vec<i64> = (1..=20).collect();
    let s_regs: Vec<&str> = s_keys
        .iter()
        .map(|k| if k % 4 == 0 { "ASIA" } else { "EUROPE" })
        .collect();
    let sup_batch = RecordBatch::try_new(
        sup_schema,
        vec![
            Arc::new(Int64Array::from(s_keys)),
            Arc::new(StringArray::from(s_regs)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let c_pq = tmp.path().join("customer.parquet");
    let o_pq = tmp.path().join("orders.parquet");
    let l_pq = tmp.path().join("lineitem.parquet");
    let s_pq = tmp.path().join("supplier.parquet");
    std::fs::write(&c_pq, write_parquet_bytes(&cust_batch, 200)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&o_pq, write_parquet_bytes(&ord_batch, 12_000)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&l_pq, write_parquet_bytes(&li_batch, 8_000)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&s_pq, write_parquet_bytes(&sup_batch, 20)?).map_err(|e| vortex_err!("{e}"))?;

    let c_vx = tmp.path().join("customer.vortex");
    let o_vx = tmp.path().join("orders.vortex");
    let l_vx = tmp.path().join("lineitem.vortex");
    let s_vx = tmp.path().join("supplier.vortex");
    std::fs::write(&c_vx, write_vortex_bytes(&vx_session, &cust_batch, 200)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&o_vx, write_vortex_bytes(&vx_session, &ord_batch, 500)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&l_vx, write_vortex_bytes(&vx_session, &li_batch, 2_000)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&s_vx, write_vortex_bytes(&vx_session, &sup_batch, 20)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let df_cfg = SessionConfig::new().with_target_partitions(4);
    let oracle_ctx = SessionContext::new_with_config(df_cfg.clone());
    register_native_parquet(&oracle_ctx, "customer", &c_pq).await?;
    register_native_parquet(&oracle_ctx, "orders", &o_pq).await?;
    register_native_parquet(&oracle_ctx, "lineitem", &l_pq).await?;
    register_native_parquet(&oracle_ctx, "supplier", &s_pq).await?;

    let q3_sql = "SELECT l_orderkey, \
                         SUM(l_extendedprice * (1 - l_discount)) AS revenue, \
                         o_orderdate, \
                         o_shippriority \
                  FROM customer, orders, lineitem \
                  WHERE c_mktsegment = 'BUILDING' \
                    AND c_custkey = o_custkey \
                    AND l_orderkey = o_orderkey \
                    AND o_orderdate < DATE '1995-03-15' \
                    AND l_shipdate > DATE '1995-03-15' \
                  GROUP BY l_orderkey, o_orderdate, o_shippriority \
                  ORDER BY revenue DESC, o_orderdate ASC, l_orderkey ASC \
                  LIMIT 10";

    // Q5-style 4-table join where `l_partkey` (table col 1, range 500,000+) is omitted from
    // `lineitem`'s projection `[0, 2, 3, 4]` so `l_suppkey` sits at `col.index() == 1 -> table_idx == 2`!
    let q5_sql = "SELECT s_region, \
                         SUM(l_extendedprice * (1 - l_discount)) AS revenue \
                  FROM customer, orders, lineitem, supplier \
                  WHERE c_custkey = o_custkey \
                    AND l_orderkey = o_orderkey \
                    AND l_suppkey = s_suppkey \
                    AND s_region = 'ASIA' \
                    AND o_orderdate >= DATE '1995-02-01' \
                    AND o_orderdate < DATE '1995-05-01' \
                  GROUP BY s_region";

    let q6_dec_sql = "SELECT SUM(l_extendedprice * l_discount) AS revenue \
                      FROM lineitem \
                      WHERE l_shipdate >= DATE '1995-02-25' \
                        AND l_shipdate < DATE '1995-04-15' \
                        AND l_discount BETWEEN 0.04 AND 0.08 \
                        AND l_shipmode IN ('MAIL', 'SHIP')";

    for morsel_rows in [None, Some(3_000_u64)] {
        for (fmt, c_p, o_p, l_p, s_p) in [
            (ScandalFormat::Parquet, &c_pq, &o_pq, &l_pq, &s_pq),
            (ScandalFormat::Vortex, &c_vx, &o_vx, &l_vx, &s_vx),
        ] {
            let ctx = SessionContext::new_with_config(df_cfg.clone());
            for (name, path) in [
                ("customer", c_p),
                ("orders", o_p),
                ("lineitem", l_p),
                ("supplier", s_p),
            ] {
                let mut tbl_cfg = ScandalTableConfig::new();
                if let Some(m) = morsel_rows {
                    tbl_cfg = tbl_cfg.with_target_morsel_rows(m);
                }
                let prov = ScandalTableProvider::try_from_local_path(fmt, path, tbl_cfg)
                    .await
                    .map_err(|e| vortex_err!("{e}"))?;
                ctx.register_table(name, Arc::new(prov))
                    .map_err(|e| vortex_err!("{e}"))?;
            }
            assert_sql_parity(&oracle_ctx, &ctx, q3_sql, true).await?;
            assert_sql_parity(&oracle_ctx, &ctx, q5_sql, true).await?;
            assert_sql_parity(&oracle_ctx, &ctx, q6_dec_sql, true).await?;
        }
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reverse_and_duplicate_projection_and_float_nan_parity() -> VortexResult<()> {
    use datafusion::catalog::TableProvider;

    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("f", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50, 60])),
            Arc::new(Int64Array::from(vec![100, 200, 300, 400, 500, 600])),
            Arc::new(Float64Array::from(vec![
                -0.0,
                0.0,
                5.0,
                10.0,
                f64::NAN,
                -f64::NAN,
            ])),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let pq_path = tmp.path().join("edge.parquet");
    let vx_path = tmp.path().join("edge.vortex");
    std::fs::write(&pq_path, write_parquet_bytes(&batch, 3)?).map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&vx_path, write_vortex_bytes(&vx_session, &batch, 3)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let df_cfg = SessionConfig::new().with_target_partitions(2);
    // Use DataFusion `MemTable` (`FilterExec` -> `arrow_ord::cmp`) as the ground-truth Arrow/DataFusion
    // SQL oracle so `ParquetExec`'s own `-NaN` PruningPredicate bug cannot corrupt expected rows!
    let oracle_ctx = SessionContext::new_with_config(df_cfg.clone());
    let mem_table =
        datafusion::datasource::MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])
            .map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table("edge", Arc::new(mem_table))
        .map_err(|e| vortex_err!("{e}"))?;

    let queries: &[&str] = &[
        // Reverse projection on two identical-type (`Int64`) columns!
        "SELECT b, a FROM edge ORDER BY a",
        "SELECT f, b, a FROM edge WHERE a >= 20 ORDER BY a",
        // Float `NaN` & `±0.0` comparisons vs `ParquetExec`!
        "SELECT a, b FROM edge WHERE f > 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f >= 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f < 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f <= 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f = 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f != 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f = 0.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f != 0.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f < 0.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f <= 0.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f > 0.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f >= 0.0 ORDER BY a",
    ];

    for (fmt, path) in [
        (ScandalFormat::Parquet, &pq_path),
        (ScandalFormat::Vortex, &vx_path),
    ] {
        let prov = ScandalTableProvider::try_from_local_path(fmt, path, ScandalTableConfig::new())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let ctx = SessionContext::new_with_config(df_cfg.clone());
        ctx.register_table("edge", Arc::new(prov.clone()))
            .map_err(|e| vortex_err!("{e}"))?;

        for &sql in queries {
            assert_sql_parity(&oracle_ctx, &ctx, sql, true).await?;
        }

        // Direct physical `TableProvider::scan` with non-ascending + duplicate projection `[1, 0, 1]`!
        let dup_plan = prov
            .scan(&ctx.state(), Some(&[1, 0, 1]), &[], None)
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let dup_batches = collect(dup_plan, ctx.task_ctx())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let mut triples = Vec::new();
        for rb in &dup_batches {
            let c0 = rb.column(0).as_primitive::<Int64Type>();
            let c1 = rb.column(1).as_primitive::<Int64Type>();
            let c2 = rb.column(2).as_primitive::<Int64Type>();
            for r in 0..rb.num_rows() {
                triples.push((c0.value(r), c1.value(r), c2.value(r)));
            }
        }
        triples.sort_unstable();
        vortex_ensure!(
            triples
                == vec![
                    (100, 10, 100),
                    (200, 20, 200),
                    (300, 30, 300),
                    (400, 40, 400),
                    (500, 50, 500),
                    (600, 60, 600),
                ],
            "Unexpected `[1, 0, 1]` duplicate/reverse projection rows on {fmt:?}: {triples:?}"
        );
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sparse_hash_join_bloom_pushdown_filters_probe_rows() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    // Build `part` (10,000 keys `[1..=10000]` where 500 keys (`p_key % 20 == 1`, spanning
    // `1..=9981` — >256 keys so DataFusion emits `HashTableLookupExpr` and `scandal` publishes
    // `DynamicBloom`, while min/max bounds `1..=9981` CANNOT prune unsorted zones!) and `line`
    // (40,000 unsorted rows cycling `1..=10000` with `NOT NULL` sibling columns).
    let part_schema = Arc::new(Schema::new(vec![
        Field::new("p_partkey", DataType::Int64, false),
        Field::new("p_name", DataType::Utf8, false),
    ]));
    let mut p_keys = Vec::with_capacity(10_000);
    let mut p_names = Vec::with_capacity(10_000);
    for k in 1_i64..=10_000 {
        p_keys.push(k);
        if k % 20 == 1 {
            p_names.push(format!("forest green item {k}"));
        } else {
            p_names.push(format!("almond brass item {k}"));
        }
    }
    let part_batch = RecordBatch::try_new(
        part_schema,
        vec![
            Arc::new(Int64Array::from(p_keys)),
            Arc::new(StringArray::from(p_names)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let line_schema = Arc::new(Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("l_partkey", DataType::Int64, false),
        Field::new("l_price", DataType::Float64, false),
    ]));
    let mut l_ok = Vec::with_capacity(40_000);
    let mut l_pk = Vec::with_capacity(40_000);
    let mut l_pr = Vec::with_capacity(40_000);
    for i in 0_i64..40_000 {
        l_ok.push(i + 1);
        l_pk.push((i % 10_000) + 1);
        l_pr.push((i % 100) as f64 + 0.5);
    }
    let line_batch = RecordBatch::try_new(
        line_schema,
        vec![
            Arc::new(Int64Array::from(l_ok)),
            Arc::new(Int64Array::from(l_pk)),
            Arc::new(Float64Array::from(l_pr)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let p_pq = tmp.path().join("part.parquet");
    let l_pq = tmp.path().join("line.parquet");
    let p_vx = tmp.path().join("part.vortex");
    let l_vx = tmp.path().join("line.vortex");
    std::fs::write(&p_pq, write_parquet_bytes(&part_batch, 2_500)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&l_pq, write_parquet_bytes(&line_batch, 10_000)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&p_vx, write_vortex_bytes(&vx_session, &part_batch, 2_500)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&l_vx, write_vortex_bytes(&vx_session, &line_batch, 10_000)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let df_cfg = SessionConfig::new().with_target_partitions(4);
    let oracle_ctx = SessionContext::new_with_config(df_cfg.clone());
    register_native_parquet(&oracle_ctx, "part", &p_pq).await?;
    register_native_parquet(&oracle_ctx, "line", &l_pq).await?;

    let sql = "SELECT COUNT(*), SUM(l_orderkey), SUM(l_price) \
               FROM part, line \
               WHERE p_partkey = l_partkey AND p_name LIKE '%green%'";

    for (fmt, p_path, l_path) in [
        (ScandalFormat::Parquet, &p_pq, &l_pq),
        (ScandalFormat::Vortex, &p_vx, &l_vx),
    ] {
        let ctx = SessionContext::new_with_config(df_cfg.clone());
        let p_prov =
            ScandalTableProvider::try_from_local_path(fmt, p_path, ScandalTableConfig::new())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
        let l_prov =
            ScandalTableProvider::try_from_local_path(fmt, l_path, ScandalTableConfig::new())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("part", Arc::new(p_prov))
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("line", Arc::new(l_prov))
            .map_err(|e| vortex_err!("{e}"))?;

        assert_sql_parity(&oracle_ctx, &ctx, sql, true).await?;

        let phys = ctx
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let _ = collect(Arc::clone(&phys), ctx.task_ctx())
            .await
            .map_err(|e| vortex_err!("{e}"))?;

        let mut probe_output_rows = None;
        let _ = phys.apply(|node| {
            if let Some(exec) = (node.as_ref() as &dyn std::any::Any).downcast_ref::<ScandalExec>()
                && !exec.dynamic_filters().is_empty()
                && let Some(mset) = exec.metrics()
            {
                probe_output_rows = mset.output_rows();
            }
            Ok(TreeNodeRecursion::Continue)
        });
        let emitted = probe_output_rows.unwrap_or(usize::MAX);
        vortex_ensure!(
            emitted <= 2_200,
            "Expected runtime HashTableLookupExpr DynamicBloom pushdown on {fmt:?} to filter 40,000 probe rows down to ~2,000, but ScandalExec emitted {emitted} rows!"
        );
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_column_int_utf8_hash_join_preserves_exact_rows() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    // 2-column `(Int64, Utf8)` join with 300 matching build rows (> 128 so DataFusion emits
    // a multi-column `HashTableLookupExpr` alongside `[k_int >= .. AND k_int <= ..]`): verifies
    // `try_extract_opaque_lookup_filter` NEVER probes a multi-column lookup with NULL sibling
    // keys or calls `publish_empty`!
    let a_schema = Arc::new(Schema::new(vec![
        Field::new("k_int", DataType::Int64, false),
        Field::new("k_str", DataType::Utf8, false),
        Field::new("a_tag", DataType::Int64, false),
    ]));
    let mut a_ints = Vec::with_capacity(600);
    let mut a_strs = Vec::with_capacity(600);
    let mut a_tags = Vec::with_capacity(600);
    for i in 1_i64..=600 {
        a_ints.push(i);
        a_strs.push(format!("bucket_{}", i % 7));
        a_tags.push(i % 2);
    }
    let a_batch = RecordBatch::try_new(
        a_schema,
        vec![
            Arc::new(Int64Array::from(a_ints)),
            Arc::new(StringArray::from(a_strs)),
            Arc::new(Int64Array::from(a_tags)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k_int", DataType::Int64, false),
        Field::new("k_str", DataType::Utf8, false),
        Field::new("b_val", DataType::Int64, false),
    ]));
    let mut b_ints = Vec::with_capacity(6_000);
    let mut b_strs = Vec::with_capacity(6_000);
    let mut b_vals = Vec::with_capacity(6_000);
    for r in 0_i64..6_000 {
        let k = (r % 600) + 1;
        b_ints.push(k);
        b_strs.push(format!("bucket_{}", k % 7));
        b_vals.push(r + 10);
    }
    let b_batch = RecordBatch::try_new(
        b_schema,
        vec![
            Arc::new(Int64Array::from(b_ints)),
            Arc::new(StringArray::from(b_strs)),
            Arc::new(Int64Array::from(b_vals)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let a_pq = tmp.path().join("a.parquet");
    let b_pq = tmp.path().join("b.parquet");
    let a_vx = tmp.path().join("a.vortex");
    let b_vx = tmp.path().join("b.vortex");
    std::fs::write(&a_pq, write_parquet_bytes(&a_batch, 300)?).map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&b_pq, write_parquet_bytes(&b_batch, 2_000)?).map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&a_vx, write_vortex_bytes(&vx_session, &a_batch, 300)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&b_vx, write_vortex_bytes(&vx_session, &b_batch, 2_000)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let df_cfg = SessionConfig::new().with_target_partitions(4);
    let oracle_ctx = SessionContext::new_with_config(df_cfg.clone());
    register_native_parquet(&oracle_ctx, "a", &a_pq).await?;
    register_native_parquet(&oracle_ctx, "b", &b_pq).await?;

    let sql = "SELECT COUNT(*), SUM(b.b_val) \
               FROM a JOIN b ON a.k_int = b.k_int AND a.k_str = b.k_str \
               WHERE a.a_tag = 1";

    for (fmt, ap, bp) in [
        (ScandalFormat::Parquet, &a_pq, &b_pq),
        (ScandalFormat::Vortex, &a_vx, &b_vx),
    ] {
        let ctx = SessionContext::new_with_config(df_cfg.clone());
        let a_prov = ScandalTableProvider::try_from_local_path(fmt, ap, ScandalTableConfig::new())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let b_prov = ScandalTableProvider::try_from_local_path(fmt, bp, ScandalTableConfig::new())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("a", Arc::new(a_prov))
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("b", Arc::new(b_prov))
            .map_err(|e| vortex_err!("{e}"))?;

        assert_sql_parity(&oracle_ctx, &ctx, sql, true).await?;

        let out = ctx
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .collect()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let cnt = out[0].column(0).as_primitive::<Int64Type>().value(0);
        vortex_ensure!(
            cnt == 3_000,
            "Expected 3,000 joined rows on 2-column (Int64, Utf8) join ({fmt:?}), got {cnt}"
        );
    }

    Ok(())
}

#[cfg(all(feature = "iceberg", feature = "orc"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn iceberg_puffin_dv_sql_and_zero_delete_gets_on_pruned_files() -> VortexResult<()> {
    use roaring::RoaringTreemap;
    use scandal::compile::ZoneStats;
    use scandal::plan::FieldId;
    use scandal_datafusion::{IcebergDataFormat, IcebergPartitionEntry, IcebergPuffinLocation};
    use scandal_iceberg::PuffinDv;
    use vortex_array::scalar::Scalar;

    let vx_session = make_vortex_writer_session();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    // 3 disjoint partitions by `region_id`:
    //   - Part 0 (Parquet): rows 0..1000, fixed `region_id = 1`, Puffin DV deletes every 10th row
    //   - Part 1 (Vortex):  rows 1000..2000, fixed `region_id = 3`, Puffin DV deletes every 5th row
    //   - Part 2 (Parquet): rows 2000..3000, fixed `region_id = 5`, Puffin DV deletes every 4th row
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region_id", DataType::Int64, false),
        Field::new("amount", DataType::Float64, false),
        Field::new("pname", DataType::Utf8, false),
    ]));

    let mut oracle_batches: Vec<RecordBatch> = Vec::new();
    let mut entries: Vec<IcebergPartitionEntry> = Vec::new();
    let mut dv_locs: Vec<IcebergPuffinLocation> = Vec::new();

    for (part_idx, (reg_val, del_mod, data_fmt)) in [
        (1_i64, 10_u64, IcebergDataFormat::Parquet),
        (3_i64, 5_u64, IcebergDataFormat::Vortex),
        (5_i64, 4_u64, IcebergDataFormat::Parquet),
    ]
    .into_iter()
    .enumerate()
    {
        let base_id = (part_idx as i64) * 1_000;
        let mut ids = Vec::with_capacity(1_000);
        let mut regs = Vec::with_capacity(1_000);
        let mut amts = Vec::with_capacity(1_000);
        let mut names = Vec::with_capacity(1_000);

        let mut surv_ids = Vec::new();
        let mut surv_regs = Vec::new();
        let mut surv_amts = Vec::new();
        let mut surv_names = Vec::new();
        let mut dv_map = RoaringTreemap::new();

        for r in 0_u64..1_000 {
            let id = base_id + (r as i64);
            let amt = ((r % 50) as f64) + 1.25;
            let nm = format!("item_{reg_val}_{r}");
            ids.push(id);
            regs.push(reg_val);
            amts.push(amt);
            names.push(nm.clone());
            if r % del_mod == 0 {
                dv_map.insert(r);
            } else {
                surv_ids.push(id);
                surv_regs.push(reg_val);
                surv_amts.push(amt);
                surv_names.push(nm);
            }
        }

        let full_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(regs)),
                Arc::new(Float64Array::from(amts)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;

        let surv_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(surv_ids)),
                Arc::new(Int64Array::from(surv_regs)),
                Arc::new(Float64Array::from(surv_amts)),
                Arc::new(StringArray::from(surv_names)),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        oracle_batches.push(surv_batch);

        let (data_path, data_bytes) = match data_fmt {
            IcebergDataFormat::Parquet => (
                ObjectPath::from(format!("iceberg/data/part_{part_idx}.parquet")),
                write_parquet_bytes(&full_batch, 500)?,
            ),
            IcebergDataFormat::Vortex => (
                ObjectPath::from(format!("iceberg/data/part_{part_idx}.vortex")),
                write_vortex_bytes(&vx_session, &full_batch, 500)?,
            ),
        };
        let data_len = u64::try_from(data_bytes.len()).unwrap_or(0);
        store
            .put(&data_path, data_bytes.into())
            .await
            .map_err(|e| vortex_err!("{e}"))?;

        let dv_vec = PuffinDv::encode(&dv_map)?;
        let dv_len = u32::try_from(dv_vec.len()).unwrap_or(0);
        let dv_path = ObjectPath::from(format!("iceberg/deletes/part_{part_idx}.puffin"));
        store
            .put(&dv_path, Bytes::from(dv_vec).into())
            .await
            .map_err(|e| vortex_err!("{e}"))?;

        let dv_loc = IcebergPuffinLocation::whole_object(dv_path, dv_len);
        dv_locs.push(dv_loc.clone());

        let reg_bounds = ZoneStats {
            min: Some(Scalar::from(reg_val)),
            max: Some(Scalar::from(reg_val)),
            null_count: Some(0),
            nan_count: None,
            is_exact: true,
        };
        entries.push(
            IcebergPartitionEntry::new(
                data_fmt,
                ScandalObjectEntry::with_size(data_path, data_len),
                1_000,
            )
            .with_puffin_dv(dv_loc)
            .with_column_bounds(FieldId(1), reg_bounds),
        );
    }

    let dim_batch = build_dim_batch()?;
    let df_cfg = SessionConfig::new().with_target_partitions(4);

    let oracle_ctx = SessionContext::new_with_config(df_cfg.clone());
    let mem_fact =
        datafusion::datasource::MemTable::try_new(Arc::clone(&schema), vec![oracle_batches])
            .map_err(|e| vortex_err!("{e}"))?;
    let mem_dim = datafusion::datasource::MemTable::try_new(
        dim_batch.schema(),
        vec![vec![dim_batch.clone()]],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table("ice_fact", Arc::new(mem_fact))
        .map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table("dim", Arc::new(mem_dim))
        .map_err(|e| vortex_err!("{e}"))?;

    let ice_prov = ScandalTableProvider::try_from_iceberg_partitions(
        Arc::clone(&store),
        entries,
        ScandalTableConfig::new(),
    )
    .await
    .map_err(|e| vortex_err!("{e}"))?;

    let ctx = SessionContext::new_with_config(df_cfg);
    ctx.register_table("ice_fact", Arc::new(ice_prov))
        .map_err(|e| vortex_err!("{e}"))?;
    let mem_dim2 =
        datafusion::datasource::MemTable::try_new(dim_batch.schema(), vec![vec![dim_batch]])
            .map_err(|e| vortex_err!("{e}"))?;
    ctx.register_table("dim", Arc::new(mem_dim2))
        .map_err(|e| vortex_err!("{e}"))?;

    // 1. Pruned query (`WHERE region_id = 3`): Partitions 0 and 2 MUST be pruned by R7 manifest
    //    bounds with ZERO Puffin DV GETs!
    let pruned_sql = "SELECT COUNT(*), SUM(id), ROUND(SUM(amount), 2) \
                      FROM ice_fact WHERE region_id = 3";
    assert_sql_parity(&oracle_ctx, &ctx, pruned_sql, true).await?;
    vortex_ensure!(
        dv_locs[0].fetches() == 0 && dv_locs[2].fetches() == 0 && dv_locs[1].fetches() == 1,
        "R7 violated! Expected Puffin DV fetches [0, 1, 0], got [{}, {}, {}]",
        dv_locs[0].fetches(),
        dv_locs[1].fetches(),
        dv_locs[2].fetches(),
    );

    // 2. Unfiltered `SELECT COUNT(*)` MUST NOT short-circuit via pre-delete manifest `total_rows`,
    //    plus full SQL `GROUP BY` and `INNER JOIN` across all 3 Iceberg + Puffin DV partitions!
    assert_sql_parity(&oracle_ctx, &ctx, "SELECT COUNT(*) FROM ice_fact", true).await?;
    assert_sql_parity(
        &oracle_ctx,
        &ctx,
        "SELECT region_id, COUNT(*), ROUND(SUM(amount), 2) FROM ice_fact GROUP BY region_id ORDER BY region_id",
        true,
    )
    .await?;
    assert_sql_parity(
        &oracle_ctx,
        &ctx,
        "SELECT d.d_tier, COUNT(*), ROUND(SUM(f.amount * d.d_weight), 2) \
         FROM ice_fact f INNER JOIN dim d ON f.region_id = d.d_id \
         GROUP BY d.d_tier ORDER BY d.d_tier",
        true,
    )
    .await?;

    Ok(())
}

#[cfg(all(feature = "iceberg", feature = "orc"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heterogeneous_four_format_table_sql_single_scandal_exec() -> VortexResult<()> {
    use roaring::RoaringTreemap;
    use scandal_datafusion::{
        IcebergDataFormat, IcebergPartitionEntry, IcebergPuffinLocation, ScandalPartition,
        encode_orc_stripe_bytes,
    };
    use scandal_iceberg::PuffinDv;

    let vx_session = make_vortex_writer_session();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    // Build 4 partitions (500 rows each = 2,000 raw rows, 1,900 live rows after Iceberg Puffin DV):
    //   0. Vortex  (`0..500`)
    //   1. Parquet (`500..1000`)
    //   2. Iceberg (`1000..1500` over Parquet + Puffin DV deleting every 5th row = 100 deleted -> 400 live)
    //   3. ORC     (`1500..2000` encoded via `encode_orc_stripe_bytes`, 1-RTT `StripeFooter + IndexStreams`)
    let p0_vx_batch = build_fact_batch(0, 500)?;
    let p1_pq_batch = build_fact_batch(500, 500)?;
    let p2_ice_raw = build_fact_batch(1_000, 500)?;
    let p3_orc_batch = build_fact_batch(1_500, 500)?;

    // Build surviving oracle batch for Partition 2 (`r % 5 != 0`)
    let mut dv_map = RoaringTreemap::new();
    let mut keep_mask = Vec::with_capacity(500);
    for r in 0_u64..500 {
        if r % 5 == 0 {
            dv_map.insert(r);
            keep_mask.push(false);
        } else {
            keep_mask.push(true);
        }
    }
    let p2_ice_live = arrow_select::filter::filter_record_batch(
        &p2_ice_raw,
        &arrow_array::BooleanArray::from(keep_mask),
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let vx_bytes = write_vortex_bytes(&vx_session, &p0_vx_batch, 250)?;
    let pq_bytes = write_parquet_bytes(&p1_pq_batch, 250)?;
    let ice_bytes = write_parquet_bytes(&p2_ice_raw, 250)?;
    let dv_bytes = Bytes::from(PuffinDv::encode(&dv_map)?);
    let orc_bytes = encode_orc_stripe_bytes(&p3_orc_batch).map_err(|e| vortex_err!("{e}"))?;

    let vx_path = ObjectPath::from("mixed/p0.vortex");
    let pq_path = ObjectPath::from("mixed/p1.parquet");
    let ice_path = ObjectPath::from("mixed/p2_ice.parquet");
    let dv_path = ObjectPath::from("mixed/p2_ice.puffin");
    let orc_path = ObjectPath::from("mixed/p3.orc");

    let vx_len = u64::try_from(vx_bytes.len()).unwrap_or(0);
    let pq_len = u64::try_from(pq_bytes.len()).unwrap_or(0);
    let ice_len = u64::try_from(ice_bytes.len()).unwrap_or(0);
    let dv_len = u32::try_from(dv_bytes.len()).unwrap_or(0);
    let orc_len = u64::try_from(orc_bytes.len()).unwrap_or(0);

    for (p, b) in [
        (&vx_path, vx_bytes),
        (&pq_path, pq_bytes),
        (&ice_path, ice_bytes),
        (&dv_path, dv_bytes),
        (&orc_path, orc_bytes),
    ] {
        store
            .put(p, b.into())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
    }

    let mixed_prov = ScandalTableProvider::try_from_mixed(
        Arc::clone(&store),
        [
            ScandalPartition::Vortex(ScandalObjectEntry::with_size(vx_path, vx_len)),
            ScandalPartition::Parquet(ScandalObjectEntry::with_size(pq_path, pq_len)),
            ScandalPartition::Iceberg(
                IcebergPartitionEntry::new(
                    IcebergDataFormat::Parquet,
                    ScandalObjectEntry::with_size(ice_path, ice_len),
                    500,
                )
                .with_puffin_dv(IcebergPuffinLocation::whole_object(dv_path, dv_len)),
            ),
            ScandalPartition::Orc(ScandalObjectEntry::with_size(orc_path, orc_len)),
        ],
        ScandalTableConfig::new(),
    )
    .await
    .map_err(|e| vortex_err!("{e}"))?;

    let dim_batch = build_dim_batch()?;
    let df_cfg = SessionConfig::new().with_target_partitions(4);

    // Normalize oracle `Utf8` -> `Utf8View` via `MemTable`? `format_batches_canonical` is string-canonical!
    let oracle_ctx = SessionContext::new_with_config(df_cfg.clone());
    let mem_mixed = datafusion::datasource::MemTable::try_new(
        p0_vx_batch.schema(),
        vec![vec![p0_vx_batch, p1_pq_batch, p2_ice_live, p3_orc_batch]],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let mem_dim = datafusion::datasource::MemTable::try_new(
        dim_batch.schema(),
        vec![vec![dim_batch.clone()]],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table("mixed_fact", Arc::new(mem_mixed))
        .map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table("dim", Arc::new(mem_dim))
        .map_err(|e| vortex_err!("{e}"))?;

    let ctx = SessionContext::new_with_config(df_cfg);
    ctx.register_table("mixed_fact", Arc::new(mixed_prov))
        .map_err(|e| vortex_err!("{e}"))?;
    let mem_dim2 =
        datafusion::datasource::MemTable::try_new(dim_batch.schema(), vec![vec![dim_batch]])
            .map_err(|e| vortex_err!("{e}"))?;
    ctx.register_table("dim", Arc::new(mem_dim2))
        .map_err(|e| vortex_err!("{e}"))?;

    // Verify physical plan uses strictly ONE `ScandalExec` across all 4 formats!
    let total_sql = "SELECT COUNT(*), SUM(id), MIN(id), MAX(id) FROM mixed_fact";
    let phys = ctx
        .sql(total_sql)
        .await
        .map_err(|e| vortex_err!("{e}"))?
        .create_physical_plan()
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    let execs = collect_scandal_execs(&phys);
    vortex_ensure!(
        execs.len() == 1 && execs[0].format() == ScandalFormat::Mixed,
        "Expected strictly 1 ScandalExec(Mixed) for 4-format table, found {}",
        execs.len()
    );

    let queries: &[(&str, bool)] = &[
        ("SELECT COUNT(*) FROM mixed_fact", true),
        (total_sql, true),
        (
            "SELECT region_id, COUNT(*), ROUND(SUM(amount), 2) \
             FROM mixed_fact WHERE amount > 20.0 GROUP BY region_id ORDER BY region_id",
            true,
        ),
        (
            "SELECT id, pname FROM mixed_fact WHERE pname LIKE '%item_14%' ORDER BY id",
            true,
        ),
        (
            "SELECT d.d_tier, COUNT(*), ROUND(SUM(f.amount * d.d_weight), 2) \
             FROM mixed_fact f INNER JOIN dim d ON f.region_id = d.d_id \
             WHERE d.d_tier = 'gold' GROUP BY d.d_tier",
            true,
        ),
    ];

    for &(sql, ordered) in queries {
        assert_sql_parity(&oracle_ctx, &ctx, sql, ordered).await?;
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn optimizer_column_bounds_and_partitioned_multi_join_plan() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    // Highly compressible `fact_a` & `fact_b` (80,000 rows each: compressed file is ~30 KiB, well
    // below DataFusion's 1 MiB `hash_join_single_partition_threshold`, while uncompressed fixed-width
    // Arrow memory for `(Int64, Int64)` is `80,000 * 16 = 1,280,000` bytes > 1 MiB!).
    // Without uncompressed `total_byte_size` + `[min_value, max_value]` column bounds on join keys,
    // `dim(20) ⋈ fact_a(80,000)` underestimates cardinality as `20` rows and collapses the downstream
    // `(dim ⋈ fact_a) ⋈ fact_b` join into single-threaded `JoinMode::CollectLeft`!
    let n_rows = 80_000_i64;
    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("k_order", DataType::Int64, false),
        Field::new("k_supp", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let k_orders: Vec<i64> = (1..=n_rows).collect();
    let k_supps: Vec<i64> = (0..n_rows).map(|i| (i % 20) + 1).collect();
    let vals: Vec<i64> = (0..n_rows).map(|i| (i % 7) + 10).collect();
    let tags: Vec<&str> = (0..n_rows)
        .map(|i| if i % 2 == 0 { "A" } else { "B" })
        .collect();
    let fact_batch = RecordBatch::try_new(
        fact_schema,
        vec![
            Arc::new(Int64Array::from(k_orders)),
            Arc::new(Int64Array::from(k_supps)),
            Arc::new(Int64Array::from(vals)),
            Arc::new(StringArray::from(tags)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let dim_schema = Arc::new(Schema::new(vec![
        Field::new("s_key", DataType::Int64, false),
        Field::new("s_grp", DataType::Int64, false),
    ]));
    let s_keys: Vec<i64> = (1..=20).collect();
    let s_grps: Vec<i64> = s_keys.iter().map(|k| k % 2).collect();
    let dim_batch = RecordBatch::try_new(
        dim_schema,
        vec![
            Arc::new(Int64Array::from(s_keys)),
            Arc::new(Int64Array::from(s_grps)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let fa_pq = tmp.path().join("fact_a.parquet");
    let fb_pq = tmp.path().join("fact_b.parquet");
    let dm_pq = tmp.path().join("dim.parquet");
    std::fs::write(&fa_pq, write_parquet_bytes(&fact_batch, 20_000)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&fb_pq, write_parquet_bytes(&fact_batch, 20_000)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&dm_pq, write_parquet_bytes(&dim_batch, 20)?).map_err(|e| vortex_err!("{e}"))?;

    let fa_vx = tmp.path().join("fact_a.vortex");
    let fb_vx = tmp.path().join("fact_b.vortex");
    let dm_vx = tmp.path().join("dim.vortex");
    std::fs::write(
        &fa_vx,
        write_vortex_bytes(&vx_session, &fact_batch, 10_000)?,
    )
    .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(
        &fb_vx,
        write_vortex_bytes(&vx_session, &fact_batch, 10_000)?,
    )
    .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&dm_vx, write_vortex_bytes(&vx_session, &dim_batch, 20)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let mut df_cfg = SessionConfig::new().with_target_partitions(4);
    df_cfg
        .options_mut()
        .optimizer
        .hash_join_single_partition_threshold = 512 * 1024;
    df_cfg
        .options_mut()
        .optimizer
        .hash_join_single_partition_threshold_rows = 50_000;
    let oracle_ctx = SessionContext::new_with_config(df_cfg.clone());
    register_native_parquet(&oracle_ctx, "fact_a", &fa_pq).await?;
    register_native_parquet(&oracle_ctx, "fact_b", &fb_pq).await?;
    register_native_parquet(&oracle_ctx, "dim", &dm_pq).await?;

    let join_sql = "SELECT d.s_grp, SUM(a.val + b.val) AS total_val \
                    FROM dim d \
                    INNER JOIN fact_a a ON d.s_key = a.k_supp \
                    INNER JOIN fact_b b ON a.k_order = b.k_order \
                    GROUP BY d.s_grp \
                    ORDER BY d.s_grp";

    for (fmt, fa, fb, dm) in [
        (ScandalFormat::Parquet, &fa_pq, &fb_pq, &dm_pq),
        (ScandalFormat::Vortex, &fa_vx, &fb_vx, &dm_vx),
    ] {
        let ctx = SessionContext::new_with_config(df_cfg.clone());
        for (name, p) in [("fact_a", fa), ("fact_b", fb), ("dim", dm)] {
            let prov = ScandalTableProvider::try_from_local_path(fmt, p, ScandalTableConfig::new())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            ctx.register_table(name, Arc::new(prov))
                .map_err(|e| vortex_err!("{e}"))?;
        }

        // 1. Fixed-width projection `(k_order, k_supp)` reports exact uncompressed `total_byte_size`
        //    (`80,000 * 16 = 1,280,000`) and exact `[min_value, max_value]` + `null_count = 0`.
        let fw_plan = ctx
            .sql("SELECT k_order, k_supp FROM fact_a")
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let fw_exec = collect_scandal_execs(&fw_plan);
        vortex_ensure!(fw_exec.len() == 1, "Expected 1 ScandalExec");
        let fw_stats = fw_exec[0]
            .statistics_from_inputs(&[], &StatisticsArgs::new())
            .map_err(|e| vortex_err!("{e}"))?;
        vortex_ensure!(
            fw_stats.num_rows == Precision::Exact(80_000)
                && fw_stats.total_byte_size == Precision::Exact(1_280_000),
            "Expected exact uncompressed fixed-width byte stats for {fmt:?}, got {fw_stats:?}"
        );
        vortex_ensure!(
            fw_stats.column_statistics[0].min_value
                == Precision::Exact(ScalarValue::Int64(Some(1)))
                && fw_stats.column_statistics[0].max_value
                    == Precision::Exact(ScalarValue::Int64(Some(80_000)))
                && fw_stats.column_statistics[0].null_count == Precision::Exact(0)
                && fw_stats.column_statistics[0].byte_size == Precision::Absent,
            "Expected exact [1, 80000] bounds + Absent col byte_size on k_order for {fmt:?}, got {:?}",
            fw_stats.column_statistics[0]
        );

        // 2. Projecting variable-width `tag` (`Utf8`) marks `total_byte_size` as `Precision::Absent`.
        let vw_plan = ctx
            .sql("SELECT k_order, tag FROM fact_a")
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let vw_stats = collect_scandal_execs(&vw_plan)[0]
            .statistics_from_inputs(&[], &StatisticsArgs::new())
            .map_err(|e| vortex_err!("{e}"))?;
        vortex_ensure!(
            vw_stats.total_byte_size == Precision::Absent,
            "Expected Absent total_byte_size when variable-width Utf8 is projected, got {:?}",
            vw_stats.total_byte_size
        );

        // 3. Multi-way join `(dim ⋈ fact_a) ⋈ fact_b` must choose `PartitionMode::Partitioned` on
        //    the 80K ⋈ 80K join (never collapsing all joins to single-threaded `CollectLeft`)!
        let join_plan = ctx
            .sql(join_sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let mut partitioned_joins = 0_usize;
        let _ = join_plan.apply(|node| {
            if let Some(hj) = (node.as_ref() as &dyn std::any::Any).downcast_ref::<HashJoinExec>()
                && hj.mode == PartitionMode::Partitioned
            {
                partitioned_joins += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        });
        vortex_ensure!(
            partitioned_joins >= 1,
            "Expected at least 1 Partitioned HashJoinExec on (dim ⋈ fact_a) ⋈ fact_b for {fmt:?}:\n{}",
            datafusion::physical_plan::displayable(join_plan.as_ref()).indent(true)
        );

        assert_sql_parity(&oracle_ctx, &ctx, join_sql, true).await?;
    }

    Ok(())
}

#[derive(Debug)]
struct CountingObjectStore {
    inner: InMemory,
    gets: AtomicUsize,
}

impl CountingObjectStore {
    fn new() -> Self {
        Self {
            inner: InMemory::new(),
            gets: AtomicUsize::new(0),
        }
    }

    fn get_count(&self) -> usize {
        self.gets.load(Ordering::Acquire)
    }
}

impl fmt::Display for CountingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingObjectStore")
    }
}

#[async_trait]
impl ObjectStore for CountingObjectStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.gets.fetch_add(1, Ordering::AcqRel);
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &ObjectPath,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.gets.fetch_add(ranges.len(), Ordering::AcqRel);
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn make_scandal_ctx(partitions: usize) -> SessionContext {
    let cfg = SessionConfig::new().with_target_partitions(partitions);
    let state = register_scandal_rules(
        SessionStateBuilder::new()
            .with_config(cfg)
            .with_default_features(),
    )
    .build();
    SessionContext::new_with_state(state)
}

fn collect_scandal_agg_execs(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<ScandalAggExec>> {
    fn walk(node: &Arc<dyn ExecutionPlan>, acc: &mut Vec<Arc<dyn ExecutionPlan>>) {
        if (node.as_ref() as &dyn std::any::Any).is::<ScandalAggExec>() {
            acc.push(Arc::clone(node));
        }
        for child in node.children() {
            walk(child, acc);
        }
    }
    let mut raw = Vec::new();
    walk(plan, &mut raw);
    let mut out = Vec::new();
    for r in raw {
        if let Ok(down) = Arc::downcast::<ScandalAggExec>(r as Arc<dyn std::any::Any + Send + Sync>)
        {
            out.push(down);
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregate_pushdown_rule_folds_satisfied_zones_in_zero_leaf_io() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    // 10 zones of 1,000 rows each (`k = 0..10_000`):
    // - `v`: non-constant integer `(k * 3) + 7`
    // - `c_const`: zone-constant integer `(k / 1_000) * 10` (so Parquet also folds `SUM(c_const)` in 0 I/O!)
    // - `w`: nullable float (`NULL` every 8th row) for `COUNT(w)` + `MIN(w)` + `MAX(w)` + `SUM(w)`
    let n = 10_000_i64;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("c_const", DataType::Int64, false),
        Field::new("w", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, false),
        Field::new("big_u64", DataType::UInt64, false),
    ]));
    let ks: Vec<i64> = (0..n).collect();
    let vs: Vec<i64> = ks.iter().map(|&k| k * 3 + 7).collect();
    let cs: Vec<i64> = ks.iter().map(|&k| (k / 1_000) * 10).collect();
    let ws: Vec<Option<f64>> = ks
        .iter()
        .map(|&k| {
            if k % 8 == 0 {
                None
            } else {
                Some((k as f64) * 0.5)
            }
        })
        .collect();
    let flags: Vec<bool> = ks.iter().map(|&k| k % 3 == 0).collect();
    let big_u64s: Vec<u64> = ks
        .iter()
        .map(|&k| {
            if k == 5_000 {
                (i64::MAX as u64) + 100
            } else {
                1
            }
        })
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ks)),
            Arc::new(Int64Array::from(vs)),
            Arc::new(Int64Array::from(cs)),
            Arc::new(Float64Array::from(ws)),
            Arc::new(BooleanArray::from(flags)),
            Arc::new(UInt64Array::from(big_u64s)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let pq_path = tmp.path().join("agg.parquet");
    let vx_path = tmp.path().join("agg.vortex");
    std::fs::write(&pq_path, write_parquet_bytes(&batch, 1_000)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&vx_path, write_vortex_bytes(&vx_session, &batch, 1_000)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let oracle_ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    let mem_tbl = MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
        .map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table("tbl", Arc::new(mem_tbl))
        .map_err(|e| vortex_err!("{e}"))?;

    // Zone-aligned predicate `WHERE k >= 4000`: zones 0..4 falsified, zones 4..10 100% satisfied!
    let zero_io_sql =
        "SELECT COUNT(*), COUNT(w), MIN(v), MAX(v), SUM(c_const) FROM tbl WHERE k >= 4000";
    // Boundary-straddling predicate `WHERE k >= 4500`: zone 4 (`[4000..4999]`) is uncertain,
    // zones 5..10 (`[5000..9999]`) are 100% satisfied!
    let boundary_sql = "SELECT COUNT(*), COUNT(w), MIN(v), MAX(v), SUM(v), ROUND(SUM(w), 2) FROM tbl WHERE k >= 4500";
    let empty_match_sql = "SELECT COUNT(*), MIN(v), MAX(v), SUM(v) FROM tbl WHERE k >= 99999";

    for (fmt, path) in [
        (ScandalFormat::Vortex, &vx_path),
        (ScandalFormat::Parquet, &pq_path),
    ] {
        let ctx = make_scandal_ctx(4);
        let prov = ScandalTableProvider::try_from_local_path(fmt, path, ScandalTableConfig::new())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("tbl", Arc::new(prov))
            .map_err(|e| vortex_err!("{e}"))?;

        // 1. Verify `EXPLAIN` contains `ScandalAggExec`!
        let explain_batches = ctx
            .sql(&format!("EXPLAIN {zero_io_sql}"))
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .collect()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let explain_txt = format_batches_canonical(&explain_batches)?.join("\n");
        vortex_ensure!(
            explain_txt.contains("ScandalAggExec"),
            "Expected ScandalAggExec in EXPLAIN for {fmt:?}, got:\n{explain_txt}"
        );

        // 2. Execute `zero_io_sql` and assert **0 leaf I/O** (`physical_gets == 0`, `zones_scanned_fallback == 0`)!
        let phys = ctx
            .sql(zero_io_sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let agg_nodes = collect_scandal_agg_execs(&phys);
        vortex_ensure!(
            agg_nodes.len() == 1,
            "Expected 1 ScandalAggExec for {fmt:?}, found {}",
            agg_nodes.len()
        );
        let _ = collect(Arc::clone(&phys), ctx.task_ctx())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let tel = agg_nodes[0].telemetry();
        vortex_ensure!(
            tel.physical_gets == 0
                && tel.zones_scanned_fallback == 0
                && tel.zones_folded_zero_io > 0,
            "Expected 0 leaf I/O GETs on satisfied zones for {fmt:?}, got {tel:?}"
        );

        // 3. Verify exact SQL parity vs `MemTable` across zone-aligned, boundary-straddling,
        // empty, Boolean (`WHERE flag = true`), and large `UInt64` (`> i64::MAX`) queries!
        assert_sql_parity(&oracle_ctx, &ctx, zero_io_sql, true).await?;
        assert_sql_parity(&oracle_ctx, &ctx, boundary_sql, true).await?;
        assert_sql_parity(&oracle_ctx, &ctx, empty_match_sql, true).await?;
        assert_sql_parity(
            &oracle_ctx,
            &ctx,
            "SELECT COUNT(*), SUM(v) FROM tbl WHERE flag = true",
            true,
        )
        .await?;
        assert_sql_parity(
            &oracle_ctx,
            &ctx,
            "SELECT SUM(big_u64) FROM tbl WHERE k >= 4000",
            true,
        )
        .await?;

        // On `boundary_zero_io_sql` (`WHERE k >= 4500` over zone-foldable aggs), verify ONLY the
        // 1 uncertain zone `[4000..4999]` falls back while all 5 satisfied zones `[5000..9999]`
        // fold in 0 leaf I/O on BOTH Vortex and Parquet!
        let boundary_zero_io_sql =
            "SELECT COUNT(*), COUNT(w), MIN(v), MAX(v), SUM(c_const) FROM tbl WHERE k >= 4500";
        assert_sql_parity(&oracle_ctx, &ctx, boundary_zero_io_sql, true).await?;
        let b_phys = ctx
            .sql(boundary_zero_io_sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let b_agg = collect_scandal_agg_execs(&b_phys);
        let _ = collect(Arc::clone(&b_phys), ctx.task_ctx())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let b_tel = b_agg[0].telemetry();
        vortex_ensure!(
            b_tel.zones_folded_zero_io >= 5 && b_tel.zones_scanned_fallback == 1,
            "Expected >= 5 zero-I/O folded zones and strictly 1 fallback boundary zone on {fmt:?}, got {b_tel:?}"
        );
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn topk_zone_order_rule_prunes_over_80_pct_of_zones() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    // 20 zones of 500 rows each (`10,000` rows), with zone order deliberately shuffled so the
    // highest keys (`[9500..9999]`) sit in zone 17 and the lowest keys (`[0..499]`) sit in zone 14!
    // Without `TopKZoneOrderRule`, scanning sequentially reads 18/20 zones before reaching the top 10.
    // With `TopKZoneOrderRule`, zone 17 is promoted to position 0, tightening `SortExec`'s TopK
    // `DynamicFilter` on the very first batch and pruning 19/20 (95% >= 80%) of zones in 0 leaf I/O!
    let zone_perm: [i64; 20] = [
        6, 11, 3, 15, 8, 1, 13, 4, 18, 9, 2, 16, 7, 12, 0, 10, 5, 19, 14, 17,
    ];
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let mut ks = Vec::with_capacity(10_000);
    let mut payloads = Vec::with_capacity(10_000);
    for &z_rank in &zone_perm {
        let base = z_rank * 500;
        for off in 0..500_i64 {
            let k = base + off;
            ks.push(k);
            payloads.push(format!("row_{k:05}"));
        }
    }
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ks)),
            Arc::new(StringArray::from(payloads)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let pq_path = tmp.path().join("topk.parquet");
    let vx_path = tmp.path().join("topk.vortex");
    std::fs::write(&pq_path, write_parquet_bytes(&batch, 500)?).map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&vx_path, write_vortex_bytes(&vx_session, &batch, 500)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let oracle_ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    let mem_tbl = MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
        .map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table("topk_tbl", Arc::new(mem_tbl))
        .map_err(|e| vortex_err!("{e}"))?;

    let desc_sql = "SELECT k, payload FROM topk_tbl ORDER BY k DESC LIMIT 10";
    let asc_sql = "SELECT k, payload FROM topk_tbl ORDER BY k ASC LIMIT 10";

    for (fmt, path) in [
        (ScandalFormat::Vortex, &vx_path),
        (ScandalFormat::Parquet, &pq_path),
    ] {
        let ctx = make_scandal_ctx(4);
        let prov = ScandalTableProvider::try_from_local_path(fmt, path, ScandalTableConfig::new())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("topk_tbl", Arc::new(prov))
            .map_err(|e| vortex_err!("{e}"))?;

        for sql in [desc_sql, asc_sql] {
            let phys = ctx
                .sql(sql)
                .await
                .map_err(|e| vortex_err!("{e}"))?
                .create_physical_plan()
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            let execs = collect_scandal_execs(&phys);
            vortex_ensure!(execs.len() == 1, "Expected 1 ScandalExec");
            vortex_ensure!(
                execs[0].zone_sort_order().is_some(),
                "Expected TopKZoneOrderRule to attach zone_sort_order for {fmt:?}"
            );

            let out = collect(Arc::clone(&phys), ctx.task_ctx())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            let oracle_out = oracle_ctx
                .sql(sql)
                .await
                .map_err(|e| vortex_err!("{e}"))?
                .collect()
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            vortex_ensure!(
                format_batches_canonical(&out)? == format_batches_canonical(&oracle_out)?,
                "TopK output mismatch for {fmt:?} on {sql}"
            );

            let pruned_dyn = execs[0].telemetry().scan.zones_pruned_dynamic;
            vortex_ensure!(
                pruned_dyn >= 16,
                "Expected TopKZoneOrderRule to prune >= 80% (>= 16/20) of zones on {fmt:?} ({sql}), pruned {pruned_dyn}"
            );
        }
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lazy_small_files_registers_200_files_in_zero_gets_and_scans_exact() -> VortexResult<()> {
    let vx_session = make_vortex_writer_session();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));

    for fmt in [ScandalFormat::Parquet, ScandalFormat::Vortex] {
        let counting_store = Arc::new(CountingObjectStore::new());
        let dyn_store: Arc<dyn ObjectStore> = Arc::clone(&counting_store) as Arc<dyn ObjectStore>;

        let mut entries = Vec::with_capacity(200);
        let mut oracle_batches = Vec::with_capacity(200);

        for file_idx in 0..200_i64 {
            let base = file_idx * 10;
            let ks: Vec<i64> = (base..base + 10).collect();
            let vs: Vec<i64> = ks.iter().map(|&k| k * 2 + 1).collect();
            let b = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ks)),
                    Arc::new(Int64Array::from(vs)),
                ],
            )
            .map_err(|e| vortex_err!("{e}"))?;

            let (obj_path, raw_bytes) = match fmt {
                ScandalFormat::Parquet => (
                    ObjectPath::from(format!("lazy_pq/part_{file_idx:04}.parquet")),
                    write_parquet_bytes(&b, 10)?,
                ),
                ScandalFormat::Vortex => (
                    ObjectPath::from(format!("lazy_vx/part_{file_idx:04}.vortex")),
                    write_vortex_bytes(&vx_session, &b, 10)?,
                ),
                other => return Err(vortex_err!("unexpected {other:?}")),
            };
            let byte_len = u64::try_from(raw_bytes.len()).unwrap_or(0);
            dyn_store
                .put(&obj_path, raw_bytes.into())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            entries.push(ScandalObjectEntry::with_size(obj_path, byte_len));
            oracle_batches.push(b);
        }

        // Assert strictly **0 GETs at registration time** across all 200 files!
        vortex_ensure!(
            counting_store.get_count() == 0,
            "Expected 0 GETs after PUTs, got {}",
            counting_store.get_count()
        );
        let cfg = ScandalTableConfig::new().with_lazy_footer_concurrency(16);
        let lazy_prov = ScandalTableProvider::try_from_lazy_files(
            fmt,
            Arc::clone(&schema),
            Arc::clone(&dyn_store),
            entries,
            cfg,
        )
        .map_err(|e| vortex_err!("{e}"))?;

        let ctx = make_scandal_ctx(4);
        ctx.register_table("lazy_tbl", Arc::new(lazy_prov))
            .map_err(|e| vortex_err!("{e}"))?;
        vortex_ensure!(
            counting_store.get_count() == 0,
            "Expected 0 GETs after try_from_lazy_files + register_table ({fmt:?}), got {}",
            counting_store.get_count()
        );

        let oracle_ctx =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
        let mem_tbl = MemTable::try_new(Arc::clone(&schema), vec![oracle_batches])
            .map_err(|e| vortex_err!("{e}"))?;
        oracle_ctx
            .register_table("lazy_tbl", Arc::new(mem_tbl))
            .map_err(|e| vortex_err!("{e}"))?;

        assert_sql_parity(
            &oracle_ctx,
            &ctx,
            "SELECT COUNT(*), MIN(v), MAX(v), SUM(v) FROM lazy_tbl WHERE k >= 1500",
            true,
        )
        .await?;
        assert_sql_parity(
            &oracle_ctx,
            &ctx,
            "SELECT k, v FROM lazy_tbl WHERE k BETWEEN 25 AND 55 ORDER BY k",
            true,
        )
        .await?;
        vortex_ensure!(
            counting_store.get_count() > 0,
            "Expected lazy footer GETs during query execution ({fmt:?})"
        );
    }

    Ok(())
}

#[cfg(feature = "probe")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorted_probe_join_rule_semi_and_anti_join_parity() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    // 20 sorted zones of 500 rows (`k = 0..10_000`)
    let n = 10_000_i64;
    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ]));
    let ks: Vec<i64> = (0..n).collect();
    let vs: Vec<i64> = ks.iter().map(|&k| k * 10 + 3).collect();
    let labels: Vec<String> = ks.iter().map(|&k| format!("lbl_{k}")).collect();
    let fact_batch = RecordBatch::try_new(
        Arc::clone(&fact_schema),
        vec![
            Arc::new(Int64Array::from(ks)),
            Arc::new(Int64Array::from(vs)),
            Arc::new(StringArray::from(labels)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    // Sparse probe keys touching only 2 of the 20 zones (`k in {1005, 1010, 8200, 99999}`)!
    let dim_schema = Arc::new(Schema::new(vec![Field::new(
        "b_key",
        DataType::Int64,
        true,
    )]));
    let dim_batch = RecordBatch::try_new(
        Arc::clone(&dim_schema),
        vec![Arc::new(Int64Array::from(vec![
            Some(8_200),
            Some(1_005),
            Some(1_005),
            Some(99_999),
            Some(1_010),
        ]))],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let dim_with_null = RecordBatch::try_new(
        Arc::clone(&dim_schema),
        vec![Arc::new(Int64Array::from(vec![Some(1_005), None]))],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let pq_path = tmp.path().join("sorted_fact.parquet");
    let vx_path = tmp.path().join("sorted_fact.vortex");
    std::fs::write(&pq_path, write_parquet_bytes(&fact_batch, 500)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&vx_path, write_vortex_bytes(&vx_session, &fact_batch, 500)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let oracle_ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    oracle_ctx
        .register_table(
            "sorted_fact",
            Arc::new(
                MemTable::try_new(Arc::clone(&fact_schema), vec![vec![fact_batch]])
                    .map_err(|e| vortex_err!("{e}"))?,
            ),
        )
        .map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table(
            "probe_dim",
            Arc::new(
                MemTable::try_new(Arc::clone(&dim_schema), vec![vec![dim_batch.clone()]])
                    .map_err(|e| vortex_err!("{e}"))?,
            ),
        )
        .map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table(
            "probe_dim_null",
            Arc::new(
                MemTable::try_new(Arc::clone(&dim_schema), vec![vec![dim_with_null.clone()]])
                    .map_err(|e| vortex_err!("{e}"))?,
            ),
        )
        .map_err(|e| vortex_err!("{e}"))?;

    let semi_sql =
        "SELECT v, label FROM sorted_fact WHERE k IN (SELECT b_key FROM probe_dim) ORDER BY v";
    let anti_exists_sql = "SELECT COUNT(*), SUM(v) FROM sorted_fact WHERE NOT EXISTS (SELECT 1 FROM probe_dim WHERE b_key = k)";
    let anti_not_in_null_sql =
        "SELECT COUNT(*) FROM sorted_fact WHERE k NOT IN (SELECT b_key FROM probe_dim_null)";

    for (fmt, path) in [
        (ScandalFormat::Vortex, &vx_path),
        (ScandalFormat::Parquet, &pq_path),
    ] {
        let ctx = make_scandal_ctx(4);
        let cfg = ScandalTableConfig::new().with_sort_order("k", SortOrder::ascending_sql());
        let prov = ScandalTableProvider::try_from_local_path(fmt, path, cfg)
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("sorted_fact", Arc::new(prov))
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table(
            "probe_dim",
            Arc::new(
                MemTable::try_new(Arc::clone(&dim_schema), vec![vec![dim_batch.clone()]])
                    .map_err(|e| vortex_err!("{e}"))?,
            ),
        )
        .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table(
            "probe_dim_null",
            Arc::new(
                MemTable::try_new(Arc::clone(&dim_schema), vec![vec![dim_with_null.clone()]])
                    .map_err(|e| vortex_err!("{e}"))?,
            ),
        )
        .map_err(|e| vortex_err!("{e}"))?;

        let phys = ctx
            .sql(semi_sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;

        let mut probe_nodes: Vec<Arc<ScandalSortedProbeExec>> = Vec::new();
        let _ = phys.apply(|node| {
            if (node.as_ref() as &dyn std::any::Any).is::<ScandalSortedProbeExec>() {
                let raw: Arc<dyn std::any::Any + Send + Sync> =
                    Arc::clone(node) as Arc<dyn std::any::Any + Send + Sync>;
                if let Ok(p) = Arc::downcast::<ScandalSortedProbeExec>(raw) {
                    probe_nodes.push(p);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });
        vortex_ensure!(
            probe_nodes.len() == 1,
            "Expected SortedProbeJoinRule to produce 1 ScandalSortedProbeExec for {fmt:?}:\n{}",
            datafusion::physical_plan::displayable(phys.as_ref()).indent(true)
        );

        let semi_out = collect(Arc::clone(&phys), ctx.task_ctx())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let semi_oracle = oracle_ctx
            .sql(semi_sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .collect()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        vortex_ensure!(
            format_batches_canonical(&semi_out)? == format_batches_canonical(&semi_oracle)?,
            "SemiJoin parity mismatch for {fmt:?}"
        );
        let tel = probe_nodes[0].telemetry();
        vortex_ensure!(
            tel.zones_skipped > 0,
            "Expected ZoneGallop to skip unmatched zones on {fmt:?}, got {tel:?}"
        );

        assert_sql_parity(&oracle_ctx, &ctx, anti_exists_sql, true).await?;
        assert_sql_parity(&oracle_ctx, &ctx, anti_not_in_null_sql, true).await?;
        // Mixed residual `FilterExec` (`(k % 2) = 0` stays in `FilterExec` alongside `DynamicFilter`
        // and filters out `k = 1005`, keeping only `k in {1010, 8200}`) must NEVER drop the static filter!
        assert_sql_parity(
            &oracle_ctx,
            &ctx,
            "SELECT v, label FROM sorted_fact WHERE (k % 2) = 0 AND k IN (SELECT b_key FROM probe_dim) ORDER BY v",
            false,
        )
        .await?;
    }

    // Nullable probe key `NOT IN` (`NULL NOT IN (1005, ...)` -> `UNKNOWN` -> dropped!):
    let nul_fact_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let nul_fact_batch = RecordBatch::try_new(
        Arc::clone(&nul_fact_schema),
        vec![
            Arc::new(Int64Array::from(vec![
                Some(1_005),
                Some(2_000),
                Some(8_200),
                None,
            ])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let nul_pq = tmp.path().join("nul_sorted.parquet");
    let nul_vx = tmp.path().join("nul_sorted.vortex");
    std::fs::write(&nul_pq, write_parquet_bytes(&nul_fact_batch, 2)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(
        &nul_vx,
        write_vortex_bytes(&vx_session, &nul_fact_batch, 2)?,
    )
    .map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table(
            "nul_sorted_fact",
            Arc::new(
                MemTable::try_new(Arc::clone(&nul_fact_schema), vec![vec![nul_fact_batch]])
                    .map_err(|e| vortex_err!("{e}"))?,
            ),
        )
        .map_err(|e| vortex_err!("{e}"))?;
    for (fmt, path) in [
        (ScandalFormat::Vortex, &nul_vx),
        (ScandalFormat::Parquet, &nul_pq),
    ] {
        let ctx = make_scandal_ctx(4);
        let cfg = ScandalTableConfig::new().with_sort_order("k", SortOrder::ascending_sql());
        let prov = ScandalTableProvider::try_from_local_path(fmt, path, cfg)
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("nul_sorted_fact", Arc::new(prov))
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table(
            "probe_dim",
            Arc::new(
                MemTable::try_new(Arc::clone(&dim_schema), vec![vec![dim_batch.clone()]])
                    .map_err(|e| vortex_err!("{e}"))?,
            ),
        )
        .map_err(|e| vortex_err!("{e}"))?;
        assert_sql_parity(
            &oracle_ctx,
            &ctx,
            "SELECT v FROM nul_sorted_fact WHERE k NOT IN (SELECT b_key FROM probe_dim) ORDER BY v",
            false,
        )
        .await?;
    }

    Ok(())
}

type FloatBitRow = (i32, Option<u64>, Option<u32>);

fn extract_float_bit_rows(batches: &[RecordBatch]) -> VortexResult<Vec<FloatBitRow>> {
    let mut rows = Vec::new();
    for rb in batches {
        let ids = rb.column(0).as_primitive::<Int32Type>();
        let f64s = rb.column(1).as_primitive::<Float64Type>();
        let f32s = rb.column(2).as_primitive::<Float32Type>();
        for r in 0..rb.num_rows() {
            let id = ids.value(r);
            let b64 = (!f64s.is_null(r)).then(|| f64s.value(r).to_bits());
            let b32 = (!f32s.is_null(r)).then(|| f32s.value(r).to_bits());
            rows.push((id, b64, b32));
        }
    }
    rows.sort_unstable_by_key(|&(id, _, _)| id);
    Ok(rows)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn float_signed_zero_nan_inf_null_bit_exact_differential_parity() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    // Cover every IEEE-754 edge pattern across multiple zones/RowGroups (some pure-zero, some
    // pure-NaN, some all-null, some mixed `{-0.0, +0.0, ±1.5, NaN, -NaN, ±inf, NULL}`), plus Bloom
    // filters enabled on Parquet so `ParquetBloomStore`, `ParquetStatsExtractor`, `VortexZonePruner`,
    // and `DefaultExpressionConverter` (`FloatOrder::ZerosEqual`) are all exercised together!
    let neg_nan_f64 = f64::from_bits(0xFFF8_0000_0000_0001);
    let pos_nan_f64 = f64::from_bits(0x7FF8_0000_0000_0001);
    let neg_nan_f32 = f32::from_bits(0xFFC0_0001);
    let pos_nan_f32 = f32::from_bits(0x7FC0_0001);

    let pattern_f64: [Option<f64>; 10] = [
        Some(-0.0_f64),
        Some(0.0_f64),
        Some(-1.5_f64),
        Some(1.5_f64),
        Some(f64::NEG_INFINITY),
        Some(f64::INFINITY),
        Some(pos_nan_f64),
        Some(neg_nan_f64),
        None,
        Some(42.25_f64),
    ];
    let pattern_f32: [Option<f32>; 10] = [
        Some(-0.0_f32),
        Some(0.0_f32),
        Some(-1.5_f32),
        Some(1.5_f32),
        Some(f32::NEG_INFINITY),
        Some(f32::INFINITY),
        Some(pos_nan_f32),
        Some(neg_nan_f32),
        None,
        Some(42.25_f32),
    ];

    let mut ids = Vec::new();
    let mut f64_vals = Vec::new();
    let mut f32_vals = Vec::new();
    let mut next_id = 0_i32;

    // Zone 0 (rows 0..8): pure `-0.0` (tests `widen_max_zero: max == -0.0 -> +0.0` & Bloom `±0.0`!)
    for _ in 0..8 {
        ids.push(next_id);
        next_id += 1;
        f64_vals.push(Some(-0.0_f64));
        f32_vals.push(Some(-0.0_f32));
    }
    // Zone 1 (rows 8..16): pure `+0.0` (tests `widen_min_zero: min == +0.0 -> -0.0` & Bloom `±0.0`!)
    for _ in 0..8 {
        ids.push(next_id);
        next_id += 1;
        f64_vals.push(Some(0.0_f64));
        f32_vals.push(Some(0.0_f32));
    }
    // Zone 2 (rows 16..24): positive finite + `NaN` (`[1.5, NaN]` — tests `NaN > +inf` under `ZerosEqual`!)
    for i in 0..8 {
        ids.push(next_id);
        next_id += 1;
        if i % 2 == 0 {
            f64_vals.push(Some(1.5_f64));
            f32_vals.push(Some(1.5_f32));
        } else {
            f64_vals.push(Some(pos_nan_f64));
            f32_vals.push(Some(pos_nan_f32));
        }
    }
    // Zone 3 (rows 24..32): all `NULL`
    for _ in 0..8 {
        ids.push(next_id);
        next_id += 1;
        f64_vals.push(None);
        f32_vals.push(None);
    }
    // Zones 4..8 (rows 32..72): mixed edge values cycling `pattern_f64` / `pattern_f32`
    for i in 0..40 {
        ids.push(next_id);
        next_id += 1;
        f64_vals.push(pattern_f64[i % pattern_f64.len()]);
        f32_vals.push(pattern_f32[i % pattern_f32.len()]);
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("f64_col", DataType::Float64, true),
        Field::new("f32_col", DataType::Float32, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Float64Array::from(f64_vals)),
            Arc::new(Float32Array::from(f32_vals)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    // Write Parquet with small RowGroups (8 rows), Page stats, AND Bloom filters enabled!
    let pq_plain_path = tmp.path().join("flt_plain.parquet");
    let pq_dict_path = tmp.path().join("flt_dict.parquet");
    let vx_path = tmp.path().join("flt.vortex");

    for (pq_out, dict_enabled) in [(&pq_plain_path, false), (&pq_dict_path, true)] {
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_dictionary_enabled(dict_enabled)
            .set_bloom_filter_enabled(true)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_max_row_group_row_count(Some(8))
            .set_data_page_row_count_limit(4)
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, Arc::clone(&schema), Some(props))
            .map_err(|e| vortex_err!("{e}"))?;
        let mut off = 0usize;
        while off < batch.num_rows() {
            let len = (batch.num_rows() - off).min(8);
            writer
                .write(&batch.slice(off, len))
                .map_err(|e| vortex_err!("{e}"))?;
            off += len;
        }
        writer.close().map_err(|e| vortex_err!("{e}"))?;
        std::fs::write(pq_out, buf).map_err(|e| vortex_err!("{e}"))?;
    }
    std::fs::write(&vx_path, write_vortex_bytes(&vx_session, &batch, 8)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let df_cfg = SessionConfig::new().with_target_partitions(4);
    let oracle_ctx = SessionContext::new_with_config(df_cfg.clone());
    let mem_tbl = MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
        .map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table("flt", Arc::new(mem_tbl))
        .map_err(|e| vortex_err!("{e}"))?;

    let ops = ["=", "!=", "<", "<=", ">", ">="];
    let f64_lits = [
        "CAST(0.0 AS DOUBLE)",
        "CAST('-0.0' AS DOUBLE)",
        "CAST(1.5 AS DOUBLE)",
        "CAST(-1.5 AS DOUBLE)",
        "CAST('NaN' AS DOUBLE)",
        "CAST('-Infinity' AS DOUBLE)",
        "CAST('Infinity' AS DOUBLE)",
    ];
    let f32_lits = [
        "CAST(0.0 AS FLOAT)",
        "CAST('-0.0' AS FLOAT)",
        "CAST(1.5 AS FLOAT)",
        "CAST(-1.5 AS FLOAT)",
        "CAST('NaN' AS FLOAT)",
        "CAST('-Infinity' AS FLOAT)",
        "CAST('Infinity' AS FLOAT)",
    ];

    let mut sql_cases = Vec::new();
    for op in ops {
        for lit in f64_lits {
            sql_cases.push(format!(
                "SELECT id, f64_col, f32_col FROM flt WHERE f64_col {op} {lit}"
            ));
        }
        for lit in f32_lits {
            sql_cases.push(format!(
                "SELECT id, f64_col, f32_col FROM flt WHERE f32_col {op} {lit}"
            ));
        }
    }
    // Also cover `IN`, `NOT IN`, `IS NULL`, `IS NOT NULL`, `BETWEEN`, `OR`, `CASE`, and col-vs-col!
    sql_cases.extend([
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col IN (CAST(0.0 AS DOUBLE), CAST(1.5 AS DOUBLE))".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col IN (CAST('-0.0' AS DOUBLE), CAST('NaN' AS DOUBLE))".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col NOT IN (CAST(0.0 AS DOUBLE), CAST(1.5 AS DOUBLE))".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f32_col IN (CAST(0.0 AS FLOAT), CAST('-Infinity' AS FLOAT))".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f32_col NOT IN (CAST('-0.0' AS FLOAT))".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col IS NULL".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col IS NOT NULL".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col BETWEEN CAST(-0.0 AS DOUBLE) AND CAST(1.5 AS DOUBLE)".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE CASE WHEN f64_col = 0.0 THEN true ELSE f64_col > 10.0 END".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE CAST(f32_col AS DOUBLE) = f64_col".to_string(),
    ]);

    let mut expected_cache = Vec::with_capacity(sql_cases.len());
    for sql in &sql_cases {
        let batches = oracle_ctx
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("oracle plan failed on `{sql}`: {e}"))?
            .collect()
            .await
            .map_err(|e| vortex_err!("oracle exec failed on `{sql}`: {e}"))?;
        expected_cache.push(extract_float_bit_rows(&batches)?);
    }

    for (label, fmt, path) in [
        ("vortex", ScandalFormat::Vortex, &vx_path),
        ("parquet_plain", ScandalFormat::Parquet, &pq_plain_path),
        ("parquet_dict", ScandalFormat::Parquet, &pq_dict_path),
    ] {
        let ctx = make_scandal_ctx(4);
        let prov = ScandalTableProvider::try_from_local_path(fmt, path, ScandalTableConfig::new())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("flt", Arc::new(prov))
            .map_err(|e| vortex_err!("{e}"))?;

        for (sql, expected_bits) in sql_cases.iter().zip(&expected_cache) {
            let actual_batches = ctx
                .sql(sql)
                .await
                .map_err(|e| vortex_err!("{label} plan failed on `{sql}`: {e}"))?
                .collect()
                .await
                .map_err(|e| vortex_err!("{label} exec failed on `{sql}`: {e}"))?;
            let actual_bits = extract_float_bit_rows(&actual_batches)?;
            vortex_ensure!(
                &actual_bits == expected_bits,
                "Bit-exact float differential mismatch on `{label}` for `{sql}`:\nexpected={expected_bits:#x?}\n  actual={actual_bits:#x?}"
            );
        }
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_expression_pushdown_like_ilike_cast_case_colcmp_parity() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();

    let batch = build_fact_batch(1, 2_000)?;
    let pq_path = tmp.path().join("open_expr.parquet");
    let vx_path = tmp.path().join("open_expr.vortex");
    std::fs::write(&pq_path, write_parquet_bytes(&batch, 500)?).map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&vx_path, write_vortex_bytes(&vx_session, &batch, 500)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let oracle_ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    let mem_tbl =
        MemTable::try_new(batch.schema(), vec![vec![batch]]).map_err(|e| vortex_err!("{e}"))?;
    oracle_ctx
        .register_table("facts", Arc::new(mem_tbl))
        .map_err(|e| vortex_err!("{e}"))?;

    let queries: &[&str] = &[
        // Case-insensitive `ILIKE` + `NOT ILIKE`
        "SELECT id, pname FROM facts WHERE pname ILIKE '%GREEN%' ORDER BY id",
        "SELECT id, note FROM facts WHERE note NOT ILIKE '%URGENT%' ORDER BY id",
        // `CASE WHEN` pushed into Vortex open expressions
        "SELECT id, amount FROM facts WHERE CASE WHEN region_id < 3 THEN amount > 150.0 ELSE active END ORDER BY id",
        // Column-vs-column + arithmetic + `CAST`
        "SELECT id, region_id FROM facts WHERE CAST(region_id AS BIGINT) * 100 >= id ORDER BY id",
        // `IN` list (>10 literals -> `ListContains`) and nullable `NOT IN`
        "SELECT id FROM facts WHERE region_id IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9) AND id < 50 ORDER BY id",
        "SELECT id, note FROM facts WHERE note NOT IN ('urgent-0', 'normal-1') AND id < 100 ORDER BY id",
    ];

    for (fmt, path) in [
        (ScandalFormat::Vortex, &vx_path),
        (ScandalFormat::Parquet, &pq_path),
    ] {
        let ctx = make_scandal_ctx(4);
        let prov = ScandalTableProvider::try_from_local_path(fmt, path, ScandalTableConfig::new())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("facts", Arc::new(prov))
            .map_err(|e| vortex_err!("{e}"))?;

        // Verify `ILIKE` is pushed down (`FilterExec` eliminated above `ScandalExec`)!
        let explain_batches = ctx
            .sql("EXPLAIN SELECT id, pname FROM facts WHERE pname ILIKE '%GREEN%'")
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .collect()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let explain_txt = format_batches_canonical(&explain_batches)?.join("\n");
        vortex_ensure!(
            explain_txt.contains("ScandalExec") && !explain_txt.contains("FilterExec"),
            "Expected DefaultExpressionConverter to push ILIKE into ScandalExec without FilterExec on {fmt:?}:\n{explain_txt}"
        );

        for &sql in queries {
            assert_sql_parity(&oracle_ctx, &ctx, sql, true).await?;
        }
    }

    Ok(())
}
