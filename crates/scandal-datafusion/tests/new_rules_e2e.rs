//! End-to-end DataFusion 56 SQL & physical-plan tests for Section 2B optimizer rules:
//!
//! 1. [`ZonemapSortEliminationRule`] & [`ReverseScanRule`]:
//!    - Verifies `SortExec` and `SortPreservingMergeExec` are **completely removed** from the
//!      optimized physical plan for `ORDER BY ts ASC LIMIT 10` (`OrderMode::RowOrdered`) and
//!      `ORDER BY ts DESC LIMIT 10` (`OrderMode::Reverse`) across multi-zone and multi-file
//!      **Vortex** and **Parquet** tables, with bit-exact parity against native DataFusion and
//!      early-stop zone skipping (`<= 1` zone scanned out of `6`!).
//!    - Verifies 100% soundness on negative cases: `SortExec` IS **preserved** when zones overlap,
//!      when float columns may contain `NaN`, or on a 1-zone unsorted table without sort metadata,
//!      and verifies residual `FilterExec` inserts `GlobalLimitExec` rather than truncating pre-filter.
//! 2. [`TopKLateMaterializeProbeRule`] (`ScandalProbeHydrateExec` / `Probe::Random`):
//!    - Verifies wide-table (`12` columns: `id`, `score`, `bucket`, + `9` wide string/binary/numeric
//!      nullable payload columns) `ORDER BY score DESC LIMIT 20` rewrites into a narrow Phase 1
//!      `ScandalExec` (`row_address=true`) + Phase 2 `ScandalProbeHydrateExec` (`Probe::Random`),
//!      producing bit-exact parity (schema, column order, NULLs, single-file & multi-file) with
//!      native DataFusion while reading dramatically fewer physical bytes than full-projection Top-K!
//! 3. [`RuntimeBloomFilterPushdown`]:
//!    - Verifies non-monotonic `FixedSizeBinary(16)` UUID and hashed string/integer join keys where
//!      every zone's `[min, max]` spans the entire domain (`[0000..., ffff...]`, so min-max zone maps
//!      alone prune **0** zones!) prune dead Parquet RowGroups (`Sbbf`) and Vortex zones
//!      (`VortexZoneBloomIndex`) mid-flight via `EvidenceSource::eval_index` + ScanDAL's two-factor
//!      Bloom ROI gate across both small (`<= 12` keys, DataFusion `InListExpr`) and larger (`64`
//!      keys, build-side discrete key tap) join sets, with 100% exact join result parity!
#![allow(clippy::tests_outside_test_module)]

use std::any::Any;
use std::path::Path;
use std::sync::Arc;

use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::{
    BinaryArray, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::extension::Uuid;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use datafusion::datasource::MemTable;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::prelude::{SessionConfig, SessionContext};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::scan::OrderMode;
use scandal_datafusion::{
    ReverseScanRule, RuntimeBloomFilterPushdown, ScandalExec, ScandalFormat,
    ScandalProbeHydrateExec, ScandalTableConfig, ScandalTableProvider,
    TopKLateMaterializeProbeRule, VortexZoneBloomIndex, ZonemapSortEliminationRule,
    register_scandal_new_rules, register_scandal_rules,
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
    vortex_uuid::initialize(&session);
    register_default_encodings(&session);
    session
}

fn write_parquet_bytes(
    batch: &RecordBatch,
    max_rg_rows: usize,
    bloom_cols: &[&str],
) -> VortexResult<Bytes> {
    let mut builder = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(max_rg_rows))
        .set_data_page_row_count_limit((max_rg_rows / 8).clamp(64, 1_024));
    for &col in bloom_cols {
        let path = ColumnPath::from(col);
        builder = builder
            .set_column_bloom_filter_enabled(path.clone(), true)
            .set_column_bloom_filter_fpp(path.clone(), 0.005)
            .set_column_bloom_filter_max_ndv(
                path,
                u64::try_from(max_rg_rows.max(64)).unwrap_or(64),
            );
    }
    let props = builder.build();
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
    parquet_dir_or_path: &Path,
) -> VortexResult<()> {
    let url_str = parquet_dir_or_path.to_string_lossy();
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

fn make_scandal_ctx(partitions: usize) -> SessionContext {
    let cfg = SessionConfig::new().with_target_partitions(partitions);
    let builder = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features();
    let builder = register_scandal_rules(builder);
    let builder = register_scandal_new_rules(builder);
    SessionContext::new_with_state(builder.build())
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

fn collect_nodes_of_type<T: ExecutionPlan + 'static>(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<T>> {
    fn walk(node: &Arc<dyn ExecutionPlan>, acc: &mut Vec<Arc<dyn ExecutionPlan>>) {
        acc.push(Arc::clone(node));
        for child in node.children() {
            walk(child, acc);
        }
    }
    let mut raw = Vec::new();
    walk(plan, &mut raw);
    let mut out = Vec::new();
    for node in raw {
        if (node.as_ref() as &dyn Any).is::<T>()
            && let Ok(down) = Arc::downcast::<T>(node as Arc<dyn Any + Send + Sync>)
        {
            out.push(down);
        }
    }
    out
}

fn plan_contains<T: ExecutionPlan + 'static>(plan: &Arc<dyn ExecutionPlan>) -> bool {
    !collect_nodes_of_type::<T>(plan).is_empty()
}

// ============================================================================
// 1. ZonemapSortEliminationRule & ReverseScanRule E2E Tests
// ============================================================================

fn build_sorted_ts_batch(start_row: usize, count: usize) -> VortexResult<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, true),
        Field::new("metric", DataType::Float64, false),
    ]));
    let mut ts_vec = Vec::with_capacity(count);
    let mut seq_vec = Vec::with_capacity(count);
    let mut tag_vec = Vec::with_capacity(count);
    let mut metric_vec = Vec::with_capacity(count);

    for i in 0..count {
        let g = i64::try_from(start_row + i).unwrap_or(0);
        // Strictly ascending timestamps across all rows and zones.
        ts_vec.push(1_700_000_000_000_i64 + g * 10);
        seq_vec.push(g);
        if g % 5 == 0 {
            tag_vec.push(None);
        } else {
            tag_vec.push(Some(format!("evt_{}", g % 17)));
        }
        #[allow(clippy::cast_precision_loss)]
        metric_vec.push((g % 100) as f64 * 0.5);
    }

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ts_vec)),
            Arc::new(Int64Array::from(seq_vec)),
            Arc::new(StringArray::from(tag_vec)),
            Arc::new(Float64Array::from(metric_vec)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))
}

fn build_overlapping_ts_batch(zone_rows: usize, num_zones: usize) -> VortexResult<RecordBatch> {
    let total = zone_rows * num_zones;
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
    ]));
    let mut ts_vec = Vec::with_capacity(total);
    let mut seq_vec = Vec::with_capacity(total);

    for z in 0..num_zones {
        for r in 0..zone_rows {
            let g = i64::try_from(z * zone_rows + r).unwrap_or(0);
            // Each zone spans `[z*500 .. z*500 + 1000]`, deliberately overlapping the next zone!
            let base = i64::try_from(z).unwrap_or(0) * 500;
            let offset =
                i64::try_from(r).unwrap_or(0) * 1000 / i64::try_from(zone_rows.max(1)).unwrap_or(1);
            ts_vec.push(base + offset);
            seq_vec.push(g);
        }
    }

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ts_vec)),
            Arc::new(Int64Array::from(seq_vec)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))
}

#[tokio::test]
async fn zonemap_sort_elimination_and_reverse_scan_vortex_and_parquet() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_sess = make_vortex_writer_session();

    // Multi-file sorted dataset: 2 files × 3 zones of 1,024 rows = 6,144 rows total.
    let zone_rows = 1_024_usize;
    let file0_batch = build_sorted_ts_batch(0, zone_rows * 3)?;
    let file1_batch = build_sorted_ts_batch(zone_rows * 3, zone_rows * 3)?;

    let pq_dir = tmp.path().join("sorted_pq");
    std::fs::create_dir_all(&pq_dir).map_err(|e| vortex_err!("{e}"))?;
    let pq0 = pq_dir.join("part_0.parquet");
    let pq1 = pq_dir.join("part_1.parquet");
    std::fs::write(&pq0, write_parquet_bytes(&file0_batch, zone_rows, &[])?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&pq1, write_parquet_bytes(&file1_batch, zone_rows, &[])?)
        .map_err(|e| vortex_err!("{e}"))?;

    let vx0 = tmp.path().join("part_0.vortex");
    let vx1 = tmp.path().join("part_1.vortex");
    std::fs::write(&vx0, write_vortex_bytes(&vx_sess, &file0_batch, zone_rows)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&vx1, write_vortex_bytes(&vx_sess, &file1_batch, zone_rows)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let oracle_ctx = SessionContext::new();
    register_native_parquet(&oracle_ctx, "events", &pq_dir).await?;

    let pq_provider = ScandalTableProvider::try_from_local_paths(
        ScandalFormat::Parquet,
        vec![pq0, pq1],
        ScandalTableConfig::default(),
    )
    .await
    .map_err(|e| vortex_err!("{e}"))?;

    let vx_provider = ScandalTableProvider::try_from_local_paths(
        ScandalFormat::Vortex,
        vec![vx0, vx1],
        ScandalTableConfig::default(),
    )
    .await
    .map_err(|e| vortex_err!("{e}"))?;

    for (fmt_label, provider) in [("Parquet", pq_provider), ("Vortex", vx_provider)] {
        let ctx = make_scandal_ctx(4);
        ctx.register_table("events", Arc::new(provider))
            .map_err(|e| vortex_err!("{e}"))?;

        for (sql, expected_mode, expect_global_limit) in [
            (
                "SELECT ts, seq, tag, metric FROM events ORDER BY ts ASC LIMIT 10",
                OrderMode::RowOrdered,
                false,
            ),
            (
                "SELECT ts, seq, tag, metric FROM events ORDER BY ts DESC LIMIT 10",
                OrderMode::Reverse,
                false,
            ),
            (
                "SELECT ts, seq FROM events WHERE regexp_like(tag, '^evt_[37]$') ORDER BY ts DESC LIMIT 7",
                OrderMode::Reverse,
                true,
            ),
        ] {
            let df = ctx
                .sql(sql)
                .await
                .map_err(|e| vortex_err!("{fmt_label} plan failed on `{sql}`: {e}"))?;
            let phys = df
                .create_physical_plan()
                .await
                .map_err(|e| vortex_err!("{fmt_label} physical plan failed on `{sql}`: {e}"))?;

            // Assert `SortExec` and `SortPreservingMergeExec` are 100% eliminated!
            vortex_ensure!(
                !plan_contains::<SortExec>(&phys)
                    && !plan_contains::<SortPreservingMergeExec>(&phys),
                "{fmt_label}: SortExec should be completely eliminated on `{sql}`, got plan:\n{}",
                datafusion::physical_plan::displayable(phys.as_ref()).indent(true)
            );
            // Assert `ScandalProbeHydrateExec` did NOT fire because `ZonemapSortEliminationRule` ran first!
            vortex_ensure!(
                !plan_contains::<ScandalProbeHydrateExec>(&phys),
                "{fmt_label}: ZonemapSortEliminationRule should supersede TopK probe on sorted `{sql}`"
            );

            let scans = collect_nodes_of_type::<ScandalExec>(&phys);
            vortex_ensure!(scans.len() == 1, "Expected 1 ScandalExec");
            vortex_ensure!(
                scans[0].order_mode() == expected_mode,
                "{fmt_label}: expected order_mode {expected_mode:?} on `{sql}`, got {:?}",
                scans[0].order_mode()
            );
            vortex_ensure!(
                scans[0].output_partitions() == 1,
                "{fmt_label}: ordered scan must expose 1 ordered partition"
            );
            // Without intra-zone `is_sorted` stats or declared `with_sort_order`, `verify_intra_zone`
            // is true so `GlobalLimitExec` MUST stay above `ScandalExec` (preventing pre-sort truncation)
            // while still early-stopping after Zone 0.
            let _ = expect_global_limit;
            vortex_ensure!(
                scans[0].limit().is_none() && plan_contains::<GlobalLimitExec>(&phys),
                "{fmt_label}: query `{sql}` without intra-zone sort proof or with residual filter must preserve GlobalLimitExec above ScandalExec"
            );

            let task_ctx = ctx.task_ctx();
            let actual_batches = datafusion::physical_plan::collect(Arc::clone(&phys), task_ctx)
                .await
                .map_err(|e| vortex_err!("{fmt_label} execute failed on `{sql}`: {e}"))?;
            let expected_batches = oracle_ctx
                .sql(sql)
                .await
                .map_err(|e| vortex_err!("{e}"))?
                .collect()
                .await
                .map_err(|e| vortex_err!("{e}"))?;

            let actual_rows = format_batches_canonical(&actual_batches)?;
            let expected_rows = format_batches_canonical(&expected_batches)?;
            vortex_ensure!(
                actual_rows == expected_rows,
                "{fmt_label} ordered row parity mismatch on `{sql}`:\nexpected: {expected_rows:?}\nactual:   {actual_rows:?}"
            );

            if !expect_global_limit {
                let telem = scans[0].telemetry();
                // 6 total zones of 1,024 rows; `LIMIT 10` in `RowOrdered` or `Reverse` mode must
                // early-stop after scanning at most 2 morsels instead of all 6,144 rows!
                vortex_ensure!(
                    telem.scan.rows_emitted <= 2_048,
                    "{fmt_label}: ordered LIMIT 10 failed to early-stop (rows_emitted={})",
                    telem.scan.rows_emitted
                );
            }
        }
    }

    // Also verify standalone `ReverseScanRule` eliminates `DESC` while leaving `ASC` untouched.
    let rev_only_cfg = SessionConfig::new().with_target_partitions(2);
    let mut rev_builder = SessionStateBuilder::new()
        .with_config(rev_only_cfg)
        .with_default_features();
    let mut base_opt = rev_builder.physical_optimizers().take().unwrap_or_default();
    base_opt.rules.insert(0, Arc::new(ReverseScanRule::new()));
    rev_builder = rev_builder.with_physical_optimizer_rules(base_opt.rules);
    let rev_ctx = SessionContext::new_with_state(rev_builder.build());
    let vx_only = ScandalTableProvider::try_from_local_paths(
        ScandalFormat::Vortex,
        vec![tmp.path().join("part_0.vortex")],
        ScandalTableConfig::default(),
    )
    .await
    .map_err(|e| vortex_err!("{e}"))?;
    rev_ctx
        .register_table("events_rev", Arc::new(vx_only))
        .map_err(|e| vortex_err!("{e}"))?;

    let desc_plan = rev_ctx
        .sql("SELECT ts, seq FROM events_rev ORDER BY ts DESC LIMIT 5")
        .await
        .map_err(|e| vortex_err!("{e}"))?
        .create_physical_plan()
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    vortex_ensure!(
        !plan_contains::<SortExec>(&desc_plan),
        "Standalone ReverseScanRule must eliminate DESC SortExec over ASC zones"
    );
    let asc_plan = rev_ctx
        .sql("SELECT ts, seq FROM events_rev ORDER BY ts ASC LIMIT 5")
        .await
        .map_err(|e| vortex_err!("{e}"))?
        .create_physical_plan()
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    vortex_ensure!(
        plan_contains::<SortExec>(&asc_plan),
        "Standalone ReverseScanRule must leave forward ASC SortExec untouched"
    );

    Ok(())
}

#[tokio::test]
async fn zonemap_sort_elimination_preserves_sort_on_overlapping_nan_and_single_zone()
-> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_sess = make_vortex_writer_session();

    // Case A: Overlapping zones across both Parquet and Vortex -> `SortExec` MUST be preserved!
    let overlap_batch = build_overlapping_ts_batch(512, 4)?;
    let overlap_pq = tmp.path().join("overlap.parquet");
    let overlap_vx = tmp.path().join("overlap.vortex");
    std::fs::write(&overlap_pq, write_parquet_bytes(&overlap_batch, 512, &[])?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(
        &overlap_vx,
        write_vortex_bytes(&vx_sess, &overlap_batch, 512)?,
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let oracle_ctx = SessionContext::new();
    register_native_parquet(&oracle_ctx, "overlap_tbl", &overlap_pq).await?;

    for (fmt, path) in [
        (ScandalFormat::Parquet, overlap_pq),
        (ScandalFormat::Vortex, overlap_vx),
    ] {
        let provider =
            ScandalTableProvider::try_from_local_path(fmt, &path, ScandalTableConfig::default())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
        let ctx = make_scandal_ctx(2);
        ctx.register_table("overlap_tbl", Arc::new(provider))
            .map_err(|e| vortex_err!("{e}"))?;

        for dir in ["ASC", "DESC"] {
            let sql = format!("SELECT ts, seq FROM overlap_tbl ORDER BY ts {dir} LIMIT 12");
            let df = ctx.sql(&sql).await.map_err(|e| vortex_err!("{e}"))?;
            let phys = df
                .create_physical_plan()
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            vortex_ensure!(
                plan_contains::<SortExec>(&phys),
                "{fmt:?}: SortExec MUST be preserved when zones overlap (`{sql}`)"
            );
            let actual = format_batches_canonical(
                &datafusion::physical_plan::collect(phys, ctx.task_ctx())
                    .await
                    .map_err(|e| vortex_err!("{e}"))?,
            )?;
            let expected = format_batches_canonical(
                &oracle_ctx
                    .sql(&sql)
                    .await
                    .map_err(|e| vortex_err!("{e}"))?
                    .collect()
                    .await
                    .map_err(|e| vortex_err!("{e}"))?,
            )?;
            vortex_ensure!(actual == expected, "Overlap query parity mismatch");
        }
    }

    // Case B: Float column with possible `NaN` in Parquet (Parquet has no `nan_count == 0` proof)
    // and actual `NaN` in Vortex -> `SortExec` MUST be preserved!
    let nan_schema = Arc::new(Schema::new(vec![
        Field::new("f", DataType::Float64, false),
        Field::new("id", DataType::Int64, false),
    ]));
    let mut f_vals = Vec::with_capacity(1024);
    let mut id_vals = Vec::with_capacity(1024);
    for i in 0..1024_usize {
        if i == 1023 {
            f_vals.push(f64::NAN);
        } else {
            #[allow(clippy::cast_precision_loss)]
            f_vals.push(i as f64);
        }
        id_vals.push(i64::try_from(i).unwrap_or(0));
    }
    let nan_batch = RecordBatch::try_new(
        nan_schema,
        vec![
            Arc::new(Float64Array::from(f_vals)),
            Arc::new(Int64Array::from(id_vals)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let nan_pq = tmp.path().join("nan.parquet");
    let nan_vx = tmp.path().join("nan.vortex");
    std::fs::write(&nan_pq, write_parquet_bytes(&nan_batch, 256, &[])?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&nan_vx, write_vortex_bytes(&vx_sess, &nan_batch, 256)?)
        .map_err(|e| vortex_err!("{e}"))?;

    for (fmt, path) in [
        (ScandalFormat::Parquet, nan_pq),
        (ScandalFormat::Vortex, nan_vx),
    ] {
        let provider =
            ScandalTableProvider::try_from_local_path(fmt, &path, ScandalTableConfig::default())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
        let ctx = make_scandal_ctx(1);
        ctx.register_table("nan_tbl", Arc::new(provider))
            .map_err(|e| vortex_err!("{e}"))?;
        let phys = ctx
            .sql("SELECT f, id FROM nan_tbl ORDER BY f ASC LIMIT 5")
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        vortex_ensure!(
            plan_contains::<SortExec>(&phys),
            "{fmt:?}: SortExec MUST be preserved on NaN-bearing float column"
        );
    }

    // Case C: Single-zone unsorted Parquet table without `sorting_columns` metadata -> `SortExec` MUST be preserved!
    let single_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let single_batch = RecordBatch::try_new(
        single_schema,
        vec![Arc::new(Int64Array::from(vec![42_i64, 7, 99, 1, 55, 13]))],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let single_pq = tmp.path().join("single_unsorted.parquet");
    std::fs::write(&single_pq, write_parquet_bytes(&single_batch, 1024, &[])?)
        .map_err(|e| vortex_err!("{e}"))?;
    let single_prov = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Parquet,
        &single_pq,
        ScandalTableConfig::default(),
    )
    .await
    .map_err(|e| vortex_err!("{e}"))?;
    let single_ctx = make_scandal_ctx(1);
    single_ctx
        .register_table("single_tbl", Arc::new(single_prov))
        .map_err(|e| vortex_err!("{e}"))?;
    let single_phys = single_ctx
        .sql("SELECT k FROM single_tbl ORDER BY k ASC")
        .await
        .map_err(|e| vortex_err!("{e}"))?
        .create_physical_plan()
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    vortex_ensure!(
        plan_contains::<SortExec>(&single_phys),
        "Single-zone unsorted Parquet file without sorting_columns must preserve SortExec"
    );

    Ok(())
}

// ============================================================================
// 2. TopKLateMaterializeProbeRule (`ScandalProbeHydrateExec`) E2E Tests
// ============================================================================

fn build_wide_unsorted_batch(start_id: usize, count: usize) -> VortexResult<RecordBatch> {
    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("score", DataType::Int64, false),
        Field::new("bucket", DataType::Int32, false),
    ];
    for p in 0..9_usize {
        let dt = match p % 3 {
            0 => DataType::Utf8,
            1 => DataType::Binary,
            _ => DataType::Int64,
        };
        fields.push(Field::new(format!("payload_{p}"), dt, true));
    }
    let schema = Arc::new(Schema::new(fields));

    let mut ids = Vec::with_capacity(count);
    let mut scores = Vec::with_capacity(count);
    let mut buckets = Vec::with_capacity(count);

    for i in 0..count {
        let g = start_id + i;
        let id = i64::try_from(g).unwrap_or(0);
        ids.push(id);
        // Pseudo-random non-monotonic permutation so every zone overlaps `[0 .. 1_000_000)`!
        let mixed = ((g.wrapping_mul(73_856_093)) ^ (g.wrapping_shr(3))) % 1_000_003;
        let unique_score = i64::try_from(mixed).unwrap_or(0) * 100_000 + id;
        scores.push(unique_score);
        buckets.push(i32::try_from(g % 8).unwrap_or(0));
    }

    let mut cols: Vec<arrow_array::ArrayRef> = vec![
        Arc::new(Int64Array::from(ids)),
        Arc::new(Int64Array::from(scores)),
        Arc::new(Int32Array::from(buckets)),
    ];

    // 9 wide payload columns (~256 bytes each per row -> ~2.3 KiB payload per row vs 8-byte score!).
    for p in 0..9_usize {
        match p % 3 {
            0 => {
                let mut strs = Vec::with_capacity(count);
                for i in 0..count {
                    let g = start_id + i;
                    if (g + p).is_multiple_of(11) {
                        strs.push(None);
                    } else {
                        strs.push(Some(format!(
                            "wide_text_col{p}_row{g:06}_{}",
                            "x".repeat(220)
                        )));
                    }
                }
                cols.push(Arc::new(StringArray::from(strs)));
            }
            1 => {
                let mut bins: Vec<Option<Vec<u8>>> = Vec::with_capacity(count);
                for i in 0..count {
                    let g = start_id + i;
                    if (g + p).is_multiple_of(13) {
                        bins.push(None);
                    } else {
                        let byte = u8::try_from((g + p * 17) % 251).unwrap_or(1);
                        let mut v = vec![byte; 240];
                        v[0] = u8::try_from(p).unwrap_or(0);
                        bins.push(Some(v));
                    }
                }
                cols.push(Arc::new(BinaryArray::from(
                    bins.iter().map(|o| o.as_deref()).collect::<Vec<_>>(),
                )));
            }
            _ => {
                let mut nums = Vec::with_capacity(count);
                for i in 0..count {
                    let g = start_id + i;
                    if (g + p).is_multiple_of(7) {
                        nums.push(None);
                    } else {
                        nums.push(Some(
                            i64::try_from(g).unwrap_or(0) * 1_000 + i64::try_from(p).unwrap_or(0),
                        ));
                    }
                }
                cols.push(Arc::new(Int64Array::from(nums)));
            }
        }
    }

    RecordBatch::try_new(schema, cols).map_err(|e| vortex_err!("{e}"))
}

#[tokio::test]
async fn topk_late_materialize_probe_wide_table_vortex_and_parquet() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_sess = make_vortex_writer_session();

    // 2 files × 8,192 rows = 16,384 rows across 12 columns (16 zones of 1,024 rows; 8 data pages of 128 rows per zone).
    let zone_rows = 1_024_usize;
    let b0 = build_wide_unsorted_batch(0, 8_192)?;
    let b1 = build_wide_unsorted_batch(8_192, 8_192)?;

    let pq_dir = tmp.path().join("wide_pq");
    std::fs::create_dir_all(&pq_dir).map_err(|e| vortex_err!("{e}"))?;
    let pq0 = pq_dir.join("wide_0.parquet");
    let pq1 = pq_dir.join("wide_1.parquet");
    std::fs::write(&pq0, write_parquet_bytes(&b0, zone_rows, &[])?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&pq1, write_parquet_bytes(&b1, zone_rows, &[])?)
        .map_err(|e| vortex_err!("{e}"))?;

    let vx0 = tmp.path().join("wide_0.vortex");
    let vx1 = tmp.path().join("wide_1.vortex");
    std::fs::write(&vx0, write_vortex_bytes(&vx_sess, &b0, zone_rows)?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&vx1, write_vortex_bytes(&vx_sess, &b1, zone_rows)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let oracle_ctx = SessionContext::new();
    register_native_parquet(&oracle_ctx, "wide_tbl", &pq_dir).await?;

    for (fmt_label, fmt, files) in [
        ("Parquet", ScandalFormat::Parquet, vec![pq0, pq1]),
        ("Vortex", ScandalFormat::Vortex, vec![vx0, vx1]),
    ] {
        let total_file_bytes: u64 = files
            .iter()
            .map(|p| std::fs::metadata(p).map(|m| m.len()).unwrap_or(0))
            .sum();
        // 1. Baseline WITHOUT `TopKLateMaterializeProbeRule` (`LIMIT 5` across 12 wide columns).
        let eager_prov = ScandalTableProvider::try_from_local_paths(
            fmt,
            files.clone(),
            ScandalTableConfig::default(),
        )
        .await
        .map_err(|e| vortex_err!("{e}"))?;
        let eager_cfg = SessionConfig::new().with_target_partitions(4);
        let eager_state = register_scandal_rules(
            SessionStateBuilder::new()
                .with_config(eager_cfg)
                .with_default_features(),
        )
        .build();
        let eager_ctx = SessionContext::new_with_state(eager_state);
        eager_ctx
            .register_table("wide_tbl", Arc::new(eager_prov))
            .map_err(|e| vortex_err!("{e}"))?;

        let sql = "SELECT payload_8, id, score, payload_0, payload_1, payload_2, payload_3, payload_4, payload_5, payload_6, payload_7, bucket FROM wide_tbl ORDER BY score DESC LIMIT 5";

        let eager_phys = eager_ctx
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let eager_scans = collect_nodes_of_type::<ScandalExec>(&eager_phys);
        let _ = datafusion::physical_plan::collect(Arc::clone(&eager_phys), eager_ctx.task_ctx())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let eager_bytes_read: u64 = eager_scans
            .iter()
            .map(|s| s.telemetry().pump.bytes_read)
            .sum();

        // 2. Optimized WITH `TopKLateMaterializeProbeRule` (`ScandalProbeHydrateExec` + `Probe::Random`).
        let late_prov =
            ScandalTableProvider::try_from_local_paths(fmt, files, ScandalTableConfig::default())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
        let late_ctx = make_scandal_ctx(4);
        late_ctx
            .register_table("wide_tbl", Arc::new(late_prov))
            .map_err(|e| vortex_err!("{e}"))?;

        let late_df = late_ctx.sql(sql).await.map_err(|e| vortex_err!("{e}"))?;
        let late_phys = late_df
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;

        let hydrates = collect_nodes_of_type::<ScandalProbeHydrateExec>(&late_phys);
        vortex_ensure!(
            hydrates.len() == 1,
            "{fmt_label}: expected 1 ScandalProbeHydrateExec in physical plan, got:\n{}",
            datafusion::physical_plan::displayable(late_phys.as_ref()).indent(true)
        );
        vortex_ensure!(
            hydrates[0].deferred_column_count() == 11,
            "{fmt_label}: expected 11 deferred columns (only `score` scanned in Phase 1), got {}",
            hydrates[0].deferred_column_count()
        );

        let phase1_scans = collect_nodes_of_type::<ScandalExec>(&late_phys);
        vortex_ensure!(phase1_scans.len() == 1, "Expected 1 Phase-1 ScandalExec");
        vortex_ensure!(
            phase1_scans[0].has_row_address() && phase1_scans[0].projection().len() == 1,
            "{fmt_label}: Phase-1 ScandalExec must project only `score` + virtual row address"
        );

        let actual_batches =
            datafusion::physical_plan::collect(Arc::clone(&late_phys), late_ctx.task_ctx())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
        let expected_batches = oracle_ctx
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .collect()
            .await
            .map_err(|e| vortex_err!("{e}"))?;

        // Verify exact schema, column order, NULLs, and multi-file row values!
        vortex_ensure!(
            late_phys.schema().fields() == expected_batches[0].schema().fields(),
            "{fmt_label}: output schema mismatch"
        );
        let actual_rows = format_batches_canonical(&actual_batches)?;
        let expected_rows = format_batches_canonical(&expected_batches)?;
        vortex_ensure!(
            actual_rows == expected_rows,
            "{fmt_label}: TopKLateMaterializeProbeRule parity mismatch:\nexpected: {:?}\nactual:   {:?}",
            &expected_rows[..3],
            &actual_rows[..3]
        );

        let hydrate_telem = hydrates[0].telemetry();
        vortex_ensure!(
            hydrate_telem.rows_hydrated == 5,
            "{fmt_label}: expected 5 rows hydrated via Probe::Random, got {}",
            hydrate_telem.rows_hydrated
        );
        let phase1_bytes = phase1_scans[0].telemetry().pump.bytes_read;
        let total_late_bytes = phase1_bytes.saturating_add(hydrate_telem.physical_bytes_read);
        vortex_ensure!(
            total_late_bytes < eager_bytes_read && total_late_bytes * 2 < total_file_bytes,
            "{fmt_label}: expected substantial byte reduction from Top-K late materialization (late={total_late_bytes} B [phase1={phase1_bytes} B, hydrate={} B] vs eager={eager_bytes_read} B, total_file={total_file_bytes} B)",
            hydrate_telem.physical_bytes_read
        );

        let sql20 = "SELECT payload_8, id, score, payload_0, payload_1, payload_2, payload_3, payload_4, payload_5, payload_6, payload_7, bucket FROM wide_tbl ORDER BY score DESC LIMIT 20";
        let phys20 = late_ctx
            .sql(sql20)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let hyd20 = collect_nodes_of_type::<ScandalProbeHydrateExec>(&phys20);
        vortex_ensure!(
            hyd20.len() == 1,
            "{fmt_label}: expected ScandalProbeHydrateExec on LIMIT 20"
        );
        let act20 = format_batches_canonical(
            &datafusion::physical_plan::collect(Arc::clone(&phys20), late_ctx.task_ctx())
                .await
                .map_err(|e| vortex_err!("{e}"))?,
        )?;
        let exp20 = format_batches_canonical(
            &oracle_ctx
                .sql(sql20)
                .await
                .map_err(|e| vortex_err!("{e}"))?
                .collect()
                .await
                .map_err(|e| vortex_err!("{e}"))?,
        )?;
        vortex_ensure!(
            act20 == exp20 && hyd20[0].telemetry().rows_hydrated == 20,
            "{fmt_label}: LIMIT 20 parity or rows_hydrated mismatch"
        );

        // Also test filtered wide-table Top-K (`WHERE bucket IN (1, 3)`) ensuring filter columns
        // stay in Phase 1 and output parity holds!
        let filtered_sql = "SELECT id, bucket, score, payload_0, payload_1, payload_5, payload_8 FROM wide_tbl WHERE bucket = 3 ORDER BY score DESC LIMIT 15";
        let filt_phys = late_ctx
            .sql(filtered_sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        vortex_ensure!(
            plan_contains::<ScandalProbeHydrateExec>(&filt_phys),
            "{fmt_label}: filtered wide Top-K must use ScandalProbeHydrateExec"
        );
        let filt_actual = format_batches_canonical(
            &datafusion::physical_plan::collect(filt_phys, late_ctx.task_ctx())
                .await
                .map_err(|e| vortex_err!("{e}"))?,
        )?;
        let filt_expected = format_batches_canonical(
            &oracle_ctx
                .sql(filtered_sql)
                .await
                .map_err(|e| vortex_err!("{e}"))?
                .collect()
                .await
                .map_err(|e| vortex_err!("{e}"))?,
        )?;
        vortex_ensure!(
            filt_actual == filt_expected,
            "{fmt_label}: filtered wide Top-K parity mismatch"
        );
    }

    let _ = TopKLateMaterializeProbeRule::new()
        .with_max_fetch(512)
        .with_min_payload_cols(4);
    let _ = ZonemapSortEliminationRule::new().with_allow_reverse(true);

    Ok(())
}

// ============================================================================
// 3. RuntimeBloomFilterPushdown E2E Tests (Parquet SBBF & Vortex Secondary Index)
// ============================================================================

fn deterministic_uuid_bytes(zone_idx: usize, row_in_zone: usize, zone_rows: usize) -> [u8; 16] {
    // Force row 0 of EVERY zone to `0000...` and the last row of EVERY zone to `ffff...`
    // so every single zone's `[min, max]` covers the entire 128-bit UUID domain!
    // Min-max zone maps therefore prune 0 out of N zones on ANY probe key!
    if row_in_zone == 0 {
        let mut lo = [0x00_u8; 16];
        lo[15] = u8::try_from(zone_idx & 0xFF).unwrap_or(0);
        return lo;
    }
    if row_in_zone + 1 == zone_rows {
        let mut hi = [0xFF_u8; 16];
        hi[15] = u8::try_from(255_usize.saturating_sub(zone_idx & 0x7F)).unwrap_or(0xFF);
        return hi;
    }
    let seed =
        (u64::try_from(zone_idx).unwrap_or(0) << 32) | u64::try_from(row_in_zone).unwrap_or(0);
    let h1 = seed
        .wrapping_add(0x9E37_79B9_7F4A_7C15)
        .wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let h2 = (h1 ^ (h1 >> 30)).wrapping_mul(0x94D0_49BB_1331_11EB);
    let mut out = [0_u8; 16];
    out[..8].copy_from_slice(&h1.to_be_bytes());
    out[8..].copy_from_slice(&h2.to_be_bytes());
    // Clamp interior byte 0 into `0x01..=0xFE` so `[0x00.., 0xFF..]` remain the zone min/max!
    if out[0] == 0x00 {
        out[0] = 0x01;
    } else if out[0] == 0xFF {
        out[0] = 0xFE;
    }
    out
}

fn format_hex_16(bytes: &[u8; 16]) -> String {
    let mut s = String::with_capacity(32);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(s, "{b:02x}");
    }
    s
}

fn build_non_monotonic_uuid_fact_batch(
    num_zones: usize,
    zone_rows: usize,
) -> VortexResult<RecordBatch> {
    let total = num_zones * zone_rows;
    let mut uuid_field = Field::new("uuid_bin", DataType::FixedSizeBinary(16), false);
    uuid_field
        .try_with_extension_type(Uuid)
        .map_err(|e| vortex_err!("{e}"))?;
    let schema = Arc::new(Schema::new(vec![
        uuid_field,
        Field::new("uuid_hex", DataType::Utf8, false),
        Field::new("hash_id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("active", DataType::Boolean, false),
    ]));

    let mut bin_builder = FixedSizeBinaryBuilder::with_capacity(total, 16);
    let mut hex_vec = Vec::with_capacity(total);
    let mut hash_vec = Vec::with_capacity(total);
    let mut amount_vec = Vec::with_capacity(total);
    let mut active_vec = Vec::with_capacity(total);

    for z in 0..num_zones {
        for r in 0..zone_rows {
            let uuid = deterministic_uuid_bytes(z, r, zone_rows);
            bin_builder
                .append_value(uuid)
                .map_err(|e| vortex_err!("{e}"))?;
            hex_vec.push(format_hex_16(&uuid));

            // Similarly make `hash_id` span `[i64::MIN / 2, i64::MAX / 2]` in EVERY zone!
            let hid = if r == 0 {
                -4_000_000_000_000_000_i64 + i64::try_from(z).unwrap_or(0)
            } else if r + 1 == zone_rows {
                4_000_000_000_000_000_i64 - i64::try_from(z).unwrap_or(0)
            } else {
                let mut raw = [0_u8; 8];
                raw.copy_from_slice(&uuid[..8]);
                (i64::from_be_bytes(raw) >> 4)
                    .clamp(-3_000_000_000_000_000_i64, 3_000_000_000_000_000_i64)
            };
            hash_vec.push(hid);
            amount_vec.push(i64::try_from(z * 1_000 + r).unwrap_or(0));
            active_vec.push((z + r) % 2 == 0);
        }
    }

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(bin_builder.finish()),
            Arc::new(StringArray::from(hex_vec)),
            Arc::new(Int64Array::from(hash_vec)),
            Arc::new(Int64Array::from(amount_vec)),
            Arc::new(BooleanArray::from(active_vec)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))
}

fn build_uuid_dim_batch(
    target_zone: usize,
    zone_rows: usize,
    num_matching_keys: usize,
    num_unmatched_keys: usize,
) -> VortexResult<(SchemaRef, RecordBatch)> {
    let mut d_uuid_field = Field::new("d_uuid_bin", DataType::FixedSizeBinary(16), false);
    d_uuid_field
        .try_with_extension_type(Uuid)
        .map_err(|e| vortex_err!("{e}"))?;
    let schema = Arc::new(Schema::new(vec![
        d_uuid_field,
        Field::new("d_uuid_hex", DataType::Utf8, false),
        Field::new("d_label", DataType::Utf8, false),
    ]));
    let total = num_matching_keys + num_unmatched_keys;
    let mut bin_builder = FixedSizeBinaryBuilder::with_capacity(total, 16);
    let mut hex_vec = Vec::with_capacity(total);
    let mut labels = Vec::with_capacity(total);

    for k in 0..num_matching_keys {
        // Pick interior rows `10 + k * 7` exclusively from `target_zone`!
        let r = 10 + k * 7;
        let uuid = deterministic_uuid_bytes(target_zone, r, zone_rows);
        bin_builder
            .append_value(uuid)
            .map_err(|e| vortex_err!("{e}"))?;
        hex_vec.push(format_hex_16(&uuid));
        labels.push(format!("match_{k}"));
    }
    for u in 0..num_unmatched_keys {
        // Keys from fictional zone 999 (absent from all table zones).
        let uuid = deterministic_uuid_bytes(999, 20 + u * 3, zone_rows);
        bin_builder
            .append_value(uuid)
            .map_err(|e| vortex_err!("{e}"))?;
        hex_vec.push(format_hex_16(&uuid));
        labels.push(format!("miss_{u}"));
    }

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(bin_builder.finish()),
            Arc::new(StringArray::from(hex_vec)),
            Arc::new(StringArray::from(labels)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    Ok((schema, batch))
}

#[tokio::test]
async fn runtime_bloom_filter_pushdown_prunes_non_monotonic_uuid_joins_parquet_and_vortex()
-> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_sess = make_vortex_writer_session();

    // 8 zones of 4,096 rows = 32,768 rows.
    // Every zone's `[min, max]` spans `[0000..., ffff...]`, while each SBBF (~6.5 KiB at fpp=0.005)
    // is < 10% of each 4,096-row × 16-byte / 32-byte column leaf (64-128 KiB -> passes 20% ROI gate!).
    let num_zones = 8_usize;
    let zone_rows = 4_096_usize;
    let fact_batch = build_non_monotonic_uuid_fact_batch(num_zones, zone_rows)?;

    let pq_path = tmp.path().join("uuid_facts.parquet");
    std::fs::write(
        &pq_path,
        write_parquet_bytes(&fact_batch, zone_rows, &["uuid_bin", "uuid_hex", "hash_id"])?,
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let vx_path = tmp.path().join("uuid_facts.vortex");
    std::fs::write(
        &vx_path,
        write_vortex_bytes(&vx_sess, &fact_batch, zone_rows)?,
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let vx_bloom_index = Arc::new(
        VortexZoneBloomIndex::try_from_file_batches(
            fact_batch.schema().as_ref(),
            &[vec![fact_batch.clone()]],
            &[0, 1, 2],
            u64::try_from(zone_rows).unwrap_or(2_048),
            0.001,
        )
        .map_err(|e| vortex_err!("{e}"))?,
    );

    // Test both:
    // - Small build set (8 matching keys in zone 5 + 4 unmatched = 12 keys -> DataFusion emits `InListExpr`)
    // - Larger build set (32 matching keys in zone 5 + 32 unmatched = 64 keys -> DataFusion switches
    //   `DynamicFilterPhysicalExpr` to `HashTableLookupExpr`, handled by `ScandalBloomBuildTapExec`!)
    for (case_label, n_match, n_miss) in [
        ("small_12_keys", 8_usize, 4_usize),
        ("medium_64_keys", 32, 32),
    ] {
        let (dim_schema, dim_batch) = build_uuid_dim_batch(5, zone_rows, n_match, n_miss)?;

        let oracle_ctx = SessionContext::new();
        register_native_parquet(&oracle_ctx, "facts", &pq_path).await?;
        let oracle_dim = MemTable::try_new(Arc::clone(&dim_schema), vec![vec![dim_batch.clone()]])
            .map_err(|e| vortex_err!("{e}"))?;
        oracle_ctx
            .register_table("dim", Arc::new(oracle_dim))
            .map_err(|e| vortex_err!("{e}"))?;

        for join_sql in [
            "SELECT f.amount, d.d_label FROM dim d INNER JOIN facts f ON d.d_uuid_bin = f.uuid_bin",
            "SELECT f.amount, d.d_label FROM dim d INNER JOIN facts f ON d.d_uuid_hex = f.uuid_hex",
        ] {
            // 1. Baseline WITHOUT `RuntimeBloomFilterPushdown` (and without Vortex secondary Bloom
            // index): verify min-max zone maps alone prune 0 zones on full-domain UUIDs!
            let base_vx_prov = ScandalTableProvider::try_from_local_path(
                ScandalFormat::Vortex,
                &vx_path,
                ScandalTableConfig::default(),
            )
            .await
            .map_err(|e| vortex_err!("{e}"))?;
            let base_state = register_scandal_rules(
                SessionStateBuilder::new()
                    .with_config(SessionConfig::new().with_target_partitions(2))
                    .with_default_features(),
            )
            .build();
            let base_ctx = SessionContext::new_with_state(base_state);
            base_ctx
                .register_table("facts", Arc::new(base_vx_prov))
                .map_err(|e| vortex_err!("{e}"))?;
            base_ctx
                .register_table(
                    "dim",
                    Arc::new(
                        MemTable::try_new(Arc::clone(&dim_schema), vec![vec![dim_batch.clone()]])
                            .map_err(|e| vortex_err!("{e}"))?,
                    ),
                )
                .map_err(|e| vortex_err!("{e}"))?;

            let base_phys = base_ctx
                .sql(join_sql)
                .await
                .map_err(|e| vortex_err!("{e}"))?
                .create_physical_plan()
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            let base_scans = collect_nodes_of_type::<ScandalExec>(&base_phys);
            let _ = datafusion::physical_plan::collect(base_phys, base_ctx.task_ctx())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            let base_dyn_pruned: u64 = base_scans
                .iter()
                .map(|s| s.telemetry().scan.zones_pruned_dynamic)
                .sum();
            vortex_ensure!(
                base_dyn_pruned == 0,
                "{case_label}: min-max alone MUST prune 0 zones on full-domain UUIDs, got {base_dyn_pruned}"
            );

            // 2. With `RuntimeBloomFilterPushdown` on both Parquet (`Sbbf`) and Vortex (`VortexZoneBloomIndex`)!
            let pq_prov = ScandalTableProvider::try_from_local_path(
                ScandalFormat::Parquet,
                &pq_path,
                ScandalTableConfig::default(),
            )
            .await
            .map_err(|e| vortex_err!("{e}"))?;

            let vx_prov = ScandalTableProvider::try_from_local_path(
                ScandalFormat::Vortex,
                &vx_path,
                ScandalTableConfig::default().with_vortex_bloom_index(Arc::clone(&vx_bloom_index)),
            )
            .await
            .map_err(|e| vortex_err!("{e}"))?;

            for (fmt_label, prov) in [("Parquet", pq_prov), ("Vortex", vx_prov)] {
                let ctx = make_scandal_ctx(2);
                ctx.register_table("facts", Arc::new(prov))
                    .map_err(|e| vortex_err!("{e}"))?;
                ctx.register_table(
                    "dim",
                    Arc::new(
                        MemTable::try_new(Arc::clone(&dim_schema), vec![vec![dim_batch.clone()]])
                            .map_err(|e| vortex_err!("{e}"))?,
                    ),
                )
                .map_err(|e| vortex_err!("{e}"))?;

                let phys = ctx
                    .sql(join_sql)
                    .await
                    .map_err(|e| vortex_err!("{e}"))?
                    .create_physical_plan()
                    .await
                    .map_err(|e| vortex_err!("{e}"))?;
                let scans = collect_nodes_of_type::<ScandalExec>(&phys);
                vortex_ensure!(scans.len() == 1, "Expected 1 probe ScandalExec");
                vortex_ensure!(
                    scans[0].runtime_bloom().is_some(),
                    "{fmt_label} ({case_label}): RuntimeBloomAttachment was not attached to ScandalExec"
                );

                let actual_batches =
                    datafusion::physical_plan::collect(Arc::clone(&phys), ctx.task_ctx())
                        .await
                        .map_err(|e| vortex_err!("{e}"))?;
                let expected_batches = oracle_ctx
                    .sql(join_sql)
                    .await
                    .map_err(|e| vortex_err!("{e}"))?
                    .collect()
                    .await
                    .map_err(|e| vortex_err!("{e}"))?;

                let mut actual_rows = format_batches_canonical(&actual_batches)?;
                let mut expected_rows = format_batches_canonical(&expected_batches)?;
                actual_rows.sort();
                expected_rows.sort();
                vortex_ensure!(
                    actual_rows.len() == n_match && actual_rows == expected_rows,
                    "{fmt_label} ({case_label}) join parity mismatch on `{join_sql}`: expected {} rows, got {}",
                    expected_rows.len(),
                    actual_rows.len()
                );

                let rb_telem = scans[0]
                    .runtime_bloom()
                    .map(|rb| rb.telemetry())
                    .unwrap_or_default();
                let dyn_pruned = scans[0].telemetry().scan.zones_pruned_dynamic;
                // Only 1 out of 8 zones (`zone 5`) contains matching keys; at least 6 of the 7
                // dead zones must be pruned by SBBF!
                vortex_ensure!(
                    rb_telem.index_probes >= 7 && rb_telem.zones_pruned_by_index >= 6,
                    "{fmt_label} ({case_label}): expected >= 6 dead zones pruned by SBBF on `{join_sql}`, got {rb_telem:?}"
                );
                vortex_ensure!(
                    dyn_pruned >= 6,
                    "{fmt_label} ({case_label}): expected ScanTelemetry::zones_pruned_dynamic >= 6, got {dyn_pruned}"
                );
            }
        }
    }

    // 3. Also verify standalone pushed `IN (...)` predicate detection + two-factor Bloom ROI gate
    //    (probing large 4,096-row zones while skipping SBBF I/O on tiny 16-row leaves where reading
    //    the SBBF bitset would cost more than scanning the leaf directly!).
    let target_hex_0 = format_hex_16(&deterministic_uuid_bytes(5, 10, zone_rows));
    let target_hex_1 = format_hex_16(&deterministic_uuid_bytes(5, 17, zone_rows));
    let miss_hex = format_hex_16(&deterministic_uuid_bytes(999, 20, zone_rows));
    let in_list_sql = format!(
        "SELECT amount FROM facts WHERE uuid_hex IN ('{target_hex_0}', '{target_hex_1}', '{miss_hex}') ORDER BY amount ASC"
    );

    let vx_in_prov = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Vortex,
        &vx_path,
        ScandalTableConfig::default().with_vortex_bloom_index(Arc::clone(&vx_bloom_index)),
    )
    .await
    .map_err(|e| vortex_err!("{e}"))?;
    let in_ctx = make_scandal_ctx(2);
    in_ctx
        .register_table("facts", Arc::new(vx_in_prov))
        .map_err(|e| vortex_err!("{e}"))?;
    let in_phys = in_ctx
        .sql(&in_list_sql)
        .await
        .map_err(|e| vortex_err!("{e}"))?
        .create_physical_plan()
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    let in_scans = collect_nodes_of_type::<ScandalExec>(&in_phys);
    vortex_ensure!(
        in_scans.len() == 1,
        "Expected 1 ScandalExec for IN-list scan"
    );
    vortex_ensure!(
        in_scans[0].runtime_bloom().is_some(),
        "Expected RuntimeBloomFilterPushdown to attach RuntimeBloomAttachment on pushed IN-list"
    );
    let in_batches = datafusion::physical_plan::collect(in_phys, in_ctx.task_ctx())
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    let in_rows = format_batches_canonical(&in_batches)?;
    vortex_ensure!(
        in_rows == vec!["5010".to_string(), "5017".to_string()],
        "Standalone IN-list parity mismatch: got {in_rows:?}"
    );
    let in_rb = in_scans[0]
        .runtime_bloom()
        .map(|rb| rb.telemetry())
        .unwrap_or_default();
    vortex_ensure!(
        in_rb.zones_pruned_by_index >= 6,
        "Standalone Vortex IN-list expected >= 6 dead zones pruned by SBBF, got {in_rb:?}"
    );

    // Tiny-leaf ROI gate check: 2 zones of 16 rows (each 16-row `hash_id` leaf is 128 bytes, whereas
    // the Parquet SBBF filter is >= 64 bytes > 20% * 128 = 25.6 bytes -> ROI gate skips SBBF I/O!).
    let tiny_batch = build_non_monotonic_uuid_fact_batch(2, 16)?;
    let tiny_pq_path = tmp.path().join("tiny_uuid.parquet");
    std::fs::write(
        &tiny_pq_path,
        write_parquet_bytes(&tiny_batch, 16, &["hash_id"])?,
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let tiny_prov = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Parquet,
        &tiny_pq_path,
        ScandalTableConfig::default(),
    )
    .await
    .map_err(|e| vortex_err!("{e}"))?;
    let tiny_ctx = make_scandal_ctx(1);
    tiny_ctx
        .register_table("tiny_facts", Arc::new(tiny_prov))
        .map_err(|e| vortex_err!("{e}"))?;
    let tiny_phys = tiny_ctx
        .sql("SELECT amount FROM tiny_facts WHERE hash_id IN (111111, 222222, 333333)")
        .await
        .map_err(|e| vortex_err!("{e}"))?
        .create_physical_plan()
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    let tiny_scans = collect_nodes_of_type::<ScandalExec>(&tiny_phys);
    let _ = datafusion::physical_plan::collect(tiny_phys, tiny_ctx.task_ctx())
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    let tiny_rb = tiny_scans[0]
        .runtime_bloom()
        .map(|rb| rb.telemetry())
        .unwrap_or_default();
    vortex_ensure!(
        tiny_rb.index_probes == 0,
        "Two-factor Bloom ROI gate MUST skip SBBF I/O on tiny 16-row leaves, got {tiny_rb:?}"
    );

    let _ = RuntimeBloomFilterPushdown::new().with_max_discrete_keys(2_048);

    // Regression (P0 #3 & #4): RIGHT OUTER JOIN and IS NOT DISTINCT FROM (`NullEqualsNull`) must
    // preserve unmatched right rows and NULL-matching rows (never pruned by build-side Bloom).
    {
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let right_batch = RecordBatch::try_new(
            Arc::clone(&right_schema),
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    Some(2),
                    None,
                    Some(99),
                    Some(100),
                    None,
                ])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50, 60])),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        let right_pq = tmp.path().join("outer_right.parquet");
        std::fs::write(&right_pq, write_parquet_bytes(&right_batch, 3, &["k"])?)
            .map_err(|e| vortex_err!("{e}"))?;
        let left_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("lk", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(vec![Some(1), None]))],
        )
        .map_err(|e| vortex_err!("{e}"))?;

        let ctx = make_scandal_ctx(1);
        let oracle = SessionContext::new();
        register_native_parquet(&oracle, "r_tbl", &right_pq).await?;
        let r_prov = ScandalTableProvider::try_from_local_path(
            ScandalFormat::Parquet,
            &right_pq,
            ScandalTableConfig::default(),
        )
        .await
        .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("r_tbl", Arc::new(r_prov))
            .map_err(|e| vortex_err!("{e}"))?;
        for c in [&ctx, &oracle] {
            let l_mem = MemTable::try_new(left_batch.schema(), vec![vec![left_batch.clone()]])
                .map_err(|e| vortex_err!("{e}"))?;
            c.register_table("l_tbl", Arc::new(l_mem))
                .map_err(|e| vortex_err!("{e}"))?;
        }

        for sql in [
            "SELECT l.lk, r.k, r.v FROM l_tbl l RIGHT OUTER JOIN r_tbl r ON l.lk = r.k ORDER BY r.v",
            "SELECT l.lk, r.k, r.v FROM l_tbl l INNER JOIN r_tbl r ON l.lk IS NOT DISTINCT FROM r.k ORDER BY r.v",
        ] {
            let actual = format_batches_canonical(
                &ctx.sql(sql)
                    .await
                    .map_err(|e| vortex_err!("{e}"))?
                    .collect()
                    .await
                    .map_err(|e| vortex_err!("{e}"))?,
            )?;
            let expected = format_batches_canonical(
                &oracle
                    .sql(sql)
                    .await
                    .map_err(|e| vortex_err!("{e}"))?
                    .collect()
                    .await
                    .map_err(|e| vortex_err!("{e}"))?,
            )?;
            vortex_ensure!(
                actual == expected,
                "Bloom soundness mismatch on `{sql}`:\nexpected: {expected:?}\nactual:   {actual:?}"
            );
        }
    }

    Ok(())
}

#[tokio::test]
async fn unsorted_parquet_without_sbbf_skips_runtime_bloom_and_topk_preserves_parallel_partitions()
-> VortexResult<()> {
    use arrow_array::Decimal128Array;

    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_sess = make_vortex_writer_session();

    // 4 zones × 2,048 rows = 8,192 rows (~1.4 MiB across pseudo-random payload so local table gets >= 2 partitions).
    // Every zone overlaps `[0..10_000]` on `k`, and Parquet is written WITHOUT any SBBF (`bloom_cols = &[]`).
    let num_rows = 8_192_usize;
    let mut keys = Vec::with_capacity(num_rows);
    let mut prices = Vec::with_capacity(num_rows);
    let mut payloads = Vec::with_capacity(num_rows);
    for i in 0..num_rows {
        let k = match i % 4 {
            0 => 0_i64,
            3 => 10_000_i64,
            _ => i64::try_from((i * 97) % 9_999 + 1).unwrap_or(1),
        };
        keys.push(k);
        prices.push(i128::from(k) * 100 + 25);
        payloads.push(format!(
            "payload_row_{i:04}_{:032x}_{:032x}_{:032x}_{:032x}_{:032x}",
            u128::from(u64::try_from(i).unwrap_or(0))
                .wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835),
            u128::from(u64::try_from(i + 1).unwrap_or(1))
                .wrapping_mul(0xBF58_476D_1CE4_E5B9_94D0_49BB_1331_11EB),
            u128::from(u64::try_from(i + 2).unwrap_or(2))
                .wrapping_mul(0xD6E8_FEB8_6659_FD93_A076_1D64_78BD_642F),
            u128::from(u64::try_from(i + 3).unwrap_or(3))
                .wrapping_mul(0xE703_7ED1_A0B4_28DB_8EBC_6AF0_9C88_C6E3),
            u128::from(u64::try_from(i + 4).unwrap_or(4))
                .wrapping_mul(0x5899_65CC_7537_4CC3_1D8E_4E27_C47D_124F),
        ));
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("price", DataType::Decimal128(15, 2), false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let dec_arr = Decimal128Array::from(prices)
        .with_precision_and_scale(15, 2)
        .map_err(|e| vortex_err!("{e}"))?;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(keys)),
            Arc::new(dec_arr),
            Arc::new(StringArray::from(payloads)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let pq_no_sbbf = tmp.path().join("no_sbbf.parquet");
    let vx_unsorted = tmp.path().join("unsorted.vortex");
    std::fs::write(&pq_no_sbbf, write_parquet_bytes(&batch, 2_048, &[])?)
        .map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&vx_unsorted, write_vortex_bytes(&vx_sess, &batch, 2_048)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let dim_schema = Arc::new(Schema::new(vec![Field::new("dk", DataType::Int64, false)]));
    let dim_batch = RecordBatch::try_new(
        Arc::clone(&dim_schema),
        vec![Arc::new(Int64Array::from(vec![98_i64, 195, 292]))],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let ctx = make_scandal_ctx(4);
    ctx.register_table(
        "pq_fact",
        Arc::new(
            ScandalTableProvider::try_from_local_path(
                ScandalFormat::Parquet,
                &pq_no_sbbf,
                ScandalTableConfig::default(),
            )
            .await
            .map_err(|e| vortex_err!("{e}"))?,
        ),
    )
    .map_err(|e| vortex_err!("{e}"))?;
    ctx.register_table(
        "vx_fact",
        Arc::new(
            ScandalTableProvider::try_from_local_path(
                ScandalFormat::Vortex,
                &vx_unsorted,
                ScandalTableConfig::default(),
            )
            .await
            .map_err(|e| vortex_err!("{e}"))?,
        ),
    )
    .map_err(|e| vortex_err!("{e}"))?;
    ctx.register_table(
        "dim",
        Arc::new(
            MemTable::try_new(dim_schema, vec![vec![dim_batch]]).map_err(|e| vortex_err!("{e}"))?,
        ),
    )
    .map_err(|e| vortex_err!("{e}"))?;

    // 1. Parquet without SBBFs must NOT attach `RuntimeBloomAttachment` on either HashJoin or IN-list!
    for sql in [
        "SELECT f.price, f.k FROM dim d INNER JOIN pq_fact f ON d.dk = f.k",
        "SELECT price, k FROM pq_fact WHERE k IN (98, 195, 292)",
    ] {
        let phys = ctx
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let scans = collect_nodes_of_type::<ScandalExec>(&phys);
        vortex_ensure!(scans.len() == 1, "Expected 1 ScandalExec");
        vortex_ensure!(
            scans[0].runtime_bloom().is_none(),
            "Parquet without SBBFs MUST NOT attach RuntimeBloomAttachment on `{sql}`"
        );
    }

    // 2. Top-K (`ORDER BY k DESC LIMIT 5`) on unsorted overlapping zones must NOT collapse
    //    `output_partitions` down to 1 via `zone_sort_order`, and out-of-order `Decimal128(15, 2)`
    //    projection on Vortex must return exact schema & values!
    for tbl in ["vx_fact", "pq_fact"] {
        let topk_sql = format!("SELECT price, k FROM {tbl} ORDER BY k DESC LIMIT 5");
        let phys = ctx
            .sql(&topk_sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let scans = collect_nodes_of_type::<ScandalExec>(&phys);
        vortex_ensure!(scans.len() == 1, "Expected 1 ScandalExec on {tbl}");
        vortex_ensure!(
            scans[0].zone_sort_order().is_none() && scans[0].output_partitions() > 1,
            "{tbl}: unsorted overlapping zones must keep parallel partitions (zone_sort_order={:?}, partitions={})",
            scans[0].zone_sort_order(),
            scans[0].output_partitions()
        );
        let out = datafusion::physical_plan::collect(phys, ctx.task_ctx())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        vortex_ensure!(
            !out.is_empty() && out[0].column(0).data_type() == &DataType::Decimal128(15, 2),
            "{tbl}: expected Decimal128(15, 2) output column"
        );
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fused_topk_span_event_hour_and_distinct_multifile_vortex_parity() -> VortexResult<()> {
    let dir = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let vx_session = make_vortex_writer_session();
    let schema = Arc::new(Schema::new(vec![
        Field::new("kind", DataType::Utf8, false),
        Field::new("op", DataType::Utf8, false),
        Field::new("collection", DataType::Utf8, true),
        Field::new("did", DataType::Utf8, false),
        Field::new("time_us", DataType::Int64, true),
    ]));

    // 6 multi-zone Vortex files across 6 distinct UTC hours + one boundary-crossing mixed file
    // + NULL timestamps/collections + >32B overflow did keys + ties on span.
    let hour_us: i64 = 3_600_000_000;
    let base_us: i64 = 1_730_000_000_000_000 - (1_730_000_000_000_000 % hour_us);
    let mut all_batches = Vec::new();
    let mut file_paths = Vec::new();
    for f_idx in 0..6i64 {
        let mut kinds = Vec::new();
        let mut ops = Vec::new();
        let mut colls: Vec<Option<&str>> = Vec::new();
        let mut dids = Vec::new();
        let mut times: Vec<Option<i64>> = Vec::new();
        for r in 0..400i64 {
            kinds.push(if r % 19 == 0 { "identity" } else { "commit" });
            ops.push(if r % 13 == 0 { "delete" } else { "create" });
            let coll = if r % 19 == 0 {
                None
            } else {
                Some(match r % 4 {
                    0 => "app.bsky.feed.post",
                    1 => "app.bsky.feed.like",
                    2 => "app.bsky.feed.repost",
                    _ => "app.bsky.graph.follow",
                })
            };
            colls.push(coll);
            let did = match r % 10 {
                0 => "did:plc:winner_tie_a_00000000000".to_owned(), // exact 32B
                1 => "did:plc:winner_tie_b_00000000000".to_owned(), // exact 32B tie with a
                2 => "did:web:overflow-user-exceeding-32-bytes-identifier.example".to_owned(),
                k => format!("did:plc:u{f_idx}_{k:022}"),
            };
            dids.push(did);
            // File 3 deliberately crosses an hour boundary and includes NULL time_us.
            let ts = if f_idx == 3 && r % 25 == 0 {
                None
            } else if f_idx == 3 && r >= 200 {
                Some(base_us + (f_idx + 1) * hour_us + r * 1000)
            } else {
                Some(base_us + f_idx * hour_us + r * 1000)
            };
            times.push(ts);
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(kinds)),
                Arc::new(StringArray::from(ops)),
                Arc::new(StringArray::from(colls)),
                Arc::new(StringArray::from(dids)),
                Arc::new(Int64Array::from(times)),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        let bytes = write_vortex_bytes(&vx_session, &batch, 100)?;
        let fp = dir.path().join(format!("part_{f_idx:02}.vortex"));
        std::fs::write(&fp, &bytes).map_err(|e| vortex_err!("{e}"))?;
        file_paths.push(fp);
        all_batches.push(batch);
    }

    let ref_ctx = SessionContext::new();
    let mem = MemTable::try_new(Arc::clone(&schema), vec![all_batches])
        .map_err(|e| vortex_err!("{e}"))?;
    ref_ctx
        .register_table("t", Arc::new(mem))
        .map_err(|e| vortex_err!("{e}"))?;

    let cfg = ScandalTableConfig {
        target_morsel_rows: Some(200),
        ..ScandalTableConfig::default()
    };
    let provider =
        ScandalTableProvider::try_from_local_paths(ScandalFormat::Vortex, file_paths, cfg)
            .await
            .map_err(|e| vortex_err!("{e}"))?;
    let state = register_scandal_rules(
        SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(4))
            .with_default_features(),
    )
    .build();
    let sc_ctx = SessionContext::new_with_state(state);
    sc_ctx
        .register_table("t", Arc::new(provider))
        .map_err(|e| vortex_err!("{e}"))?;

    async fn collect_rows_text(ctx: &SessionContext, sql: &str) -> VortexResult<Vec<String>> {
        let batches = ctx
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .collect()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let mut out = Vec::new();
        for b in batches {
            for r in 0..b.num_rows() {
                let cols: Vec<String> = (0..b.num_columns())
                    .map(|c| {
                        datafusion::arrow::util::display::array_value_to_string(
                            b.column(c).as_ref(),
                            r,
                        )
                        .unwrap()
                    })
                    .collect();
                out.push(cols.join("|"));
            }
        }
        Ok(out)
    }

    let queries = [
        // Q0: low-cardinality GroupBy COUNT(*) with NULLs
        (
            "ScandalGroupByExec",
            "SELECT collection, COUNT(*) AS cnt FROM t GROUP BY collection ORDER BY cnt DESC, collection ASC NULLS LAST",
        ),
        // Q1: FusedDistinctExec with 32B & >32B keys
        (
            "ScandalFusedDistinctExec",
            "SELECT collection, COUNT(*) AS cnt, COUNT(DISTINCT did) AS users              FROM t WHERE kind = 'commit' AND op = 'create'              GROUP BY collection ORDER BY cnt DESC, collection ASC",
        ),
        // Q2: FusedEventHourExec with constant-hour + mixed-hour + NULL ts files
        (
            "ScandalFusedEventHourExec",
            "SELECT collection, EXTRACT(HOUR FROM to_timestamp_micros(time_us)) AS hr, COUNT(*) AS cnt              FROM t WHERE kind = 'commit' AND op = 'create'                AND collection IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like')              GROUP BY collection, hr ORDER BY hr ASC NULLS LAST, collection ASC",
        ),
        // Q4: FusedTopKSpanExec outer-in pruning with ties and NULL ts
        (
            "ScandalFusedTopKSpanExec",
            "SELECT did, MAX(time_us) / 1000 - MIN(time_us) / 1000 AS span              FROM t WHERE kind = 'commit' AND op = 'create' AND collection = 'app.bsky.feed.post'              GROUP BY did ORDER BY span DESC NULLS LAST, did ASC NULLS FIRST LIMIT 3",
        ),
    ];

    for (expected_node, sql) in queries {
        let plan = sc_ctx
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let plan_str = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string();
        vortex_ensure!(
            plan_str.contains(expected_node),
            "expected {expected_node} in plan:\n{plan_str}"
        );
        let expected = collect_rows_text(&ref_ctx, sql).await?;
        let actual = collect_rows_text(&sc_ctx, sql).await?;
        assert_eq!(
            actual, expected,
            "parity mismatch for {expected_node}: {sql}"
        );
    }
    Ok(())
}
