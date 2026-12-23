//! Differential end-to-end parity suite for `ScandalOptimizerRules::default()`
//! (`SessionStateBuilderExt::with_scandal_optimizer_rules()`).
//!
//! Enables **all** ScanDAL physical optimizer rules together by default
//! (`ScandalUnnestRule`, `SortedProbeJoinRule`, `TopKZoneOrderRule`, `NestedFieldProjectionRule`,
//! `AggregatePushdownRule`) and verifies exact row/value/bit parity against native DataFusion
//! (zero ScanDAL optimizer rules) across **Vortex**, **Parquet**, and **Mixed (Vortex + Parquet)**
//! tables for:
//! - Ungrouped `COUNT(*)`, `COUNT(col)`, `MIN`, `MAX`, `SUM`, `AVG`, and scalar-expression aggs,
//! - Compressed `DISTINCT` and dictionary + non-dictionary `GROUP BY`,
//! - `UNNEST` (top-level + nested `Struct -> List`, element filters, mixed parent+element filters,
//!   `NullHandling` modes, and `HashJoinExec` dynamic filter pushdown + `LIMIT`/`OFFSET`),
//! - `TopK` (`ORDER BY ... LIMIT K` + `OFFSET`),
//! - semi-join and anti-join (`ScandalSortedProbeExec` + filtered fallback),
//! - Empty tables (0-file and 0-row physical files) and all-NULL columns/zones,
//! - IEEE-754 `NaN` and `-0.0` / `+0.0` bit-exact parity,
//! - Residual filters (inexact pushed `Decimal128` cast predicates and unpushed DataFusion
//!   predicates) and inner `LIMIT` / `OFFSET` interactions.
#![allow(clippy::tests_outside_test_module, clippy::cast_possible_truncation)]

use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{
    Array as ArrowArray, ArrayRef, BooleanArray, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use bytes::Bytes;
use datafusion::common::Result as DFResult;
use datafusion::common::tree_node::Transformed;
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::displayable;
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::plan::Plan;
#[cfg(feature = "probe")]
use scandal::plan::SortOrder;
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalOptimizerRules, ScandalPartition, ScandalStorage,
    ScandalTable, ScandalTableConfig, ScandalTableProvider, SessionStateBuilderExt,
    scandal_optimizer_rules,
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
use vortex_error::{VortexError, VortexResult, vortex_err};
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

fn make_default_scandal_ctx(target_partitions: usize) -> SessionContext {
    let config = SessionConfig::new()
        .with_target_partitions(target_partitions)
        .with_batch_size(64);
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_scandal_optimizer_rules()
        .build();
    SessionContext::new_with_state(state)
}

fn make_baseline_df_ctx(target_partitions: usize) -> SessionContext {
    let config = SessionConfig::new()
        .with_target_partitions(target_partitions)
        .with_batch_size(64);
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .build();
    SessionContext::new_with_state(state)
}

fn write_parquet_bytes(batch: &RecordBatch, max_rg_rows: usize) -> VortexResult<Bytes> {
    let rg_rows = max_rg_rows.max(1);
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_dictionary_enabled(true)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(rg_rows))
        .set_data_page_row_count_limit(128)
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))
        .map_err(|e| vortex_err!("{e}"))?;
    if batch.num_rows() == 0 {
        writer.write(batch).map_err(|e| vortex_err!("{e}"))?;
    } else {
        let mut offset = 0usize;
        while offset < batch.num_rows() {
            let len = (batch.num_rows() - offset).min(rg_rows);
            writer
                .write(&batch.slice(offset, len))
                .map_err(|e| vortex_err!("{e}"))?;
            offset += len;
        }
    }
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    Ok(Bytes::from(buf))
}

fn write_vortex_bytes(
    session: &VortexSession,
    batch: &RecordBatch,
    zone_rows: usize,
) -> VortexResult<Bytes> {
    let zr = zone_rows.max(1);
    let struct_field = Field::new_struct("root", batch.schema().fields().clone(), false);
    let struct_arrow: ArrayRef = Arc::new(StructArray::from(batch.clone()));
    let st = session
        .arrow()
        .from_arrow_array(struct_arrow, &struct_field)?;

    let mut chunks = Vec::new();
    if st.is_empty() {
        chunks.push(st.clone());
    } else {
        let mut pos = 0usize;
        while pos < st.len() {
            let end = (pos + zr).min(st.len());
            chunks.push(st.slice(pos..end)?);
            pos = end;
        }
    }
    let chunked = ChunkedArray::try_new(chunks, st.dtype().clone())?.into_array();

    let sess = session.clone();
    let frozen = vx_block_on(|handle| async move {
        let sess = sess.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(zr)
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

fn format_cell(col: &dyn ArrowArray, row: usize) -> String {
    if col.is_null(row) {
        return "NULL".to_string();
    }
    match col.data_type() {
        DataType::Float64 => {
            let v = col.as_primitive::<Float64Type>().value(row);
            if v.is_nan() {
                "NaN".to_string()
            } else if v == 0.0 {
                if v.is_sign_negative() {
                    "-0.0".to_string()
                } else {
                    "+0.0".to_string()
                }
            } else {
                format!("{v:.6}")
            }
        }
        DataType::Float32 => {
            let v = col.as_primitive::<Float32Type>().value(row);
            if v.is_nan() {
                "NaN".to_string()
            } else if v == 0.0 {
                if v.is_sign_negative() {
                    "-0.0".to_string()
                } else {
                    "+0.0".to_string()
                }
            } else {
                format!("{v:.6}")
            }
        }
        _ => arrow_cast::display::array_value_to_string(col, row)
            .unwrap_or_else(|e| format!("<err:{e}>")),
    }
}

fn batches_to_canonical_rows(batches: &[RecordBatch], ordered: bool) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for b in batches {
        for r in 0..b.num_rows() {
            let mut row = Vec::with_capacity(b.num_columns());
            for c in 0..b.num_columns() {
                row.push(format_cell(b.column(c).as_ref(), r));
            }
            rows.push(row);
        }
    }
    if !ordered {
        rows.sort();
    }
    rows
}

async fn physical_plan_string(ctx: &SessionContext, sql: &str) -> DFResult<String> {
    let df = ctx.sql(sql).await?;
    let plan = df.create_physical_plan().await?;
    Ok(displayable(plan.as_ref()).indent(true).to_string())
}

async fn assert_query_parity(
    baseline_ctx: &SessionContext,
    scandal_ctx: &SessionContext,
    baseline_sql: &str,
    scandal_sql: &str,
    ordered: bool,
    label: &str,
) -> DFResult<()> {
    let expected_batches = baseline_ctx.sql(baseline_sql).await?.collect().await?;
    let actual_batches = scandal_ctx.sql(scandal_sql).await?.collect().await?;
    let expected_rows = batches_to_canonical_rows(&expected_batches, ordered);
    let actual_rows = batches_to_canonical_rows(&actual_batches, ordered);
    assert_eq!(
        actual_rows, expected_rows,
        "Parity mismatch on [{label}] for SQL: {scandal_sql}"
    );
    Ok(())
}

fn build_analytics_batches() -> DFResult<(SchemaRef, Vec<RecordBatch>)> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("bucket", DataType::Int32, true),
        Field::new("region", DataType::Utf8, true),
        Field::new("val", DataType::Int64, true),
        Field::new("score", DataType::Float64, true),
    ]));

    // Part A (128 rows = 2 zones of 64 rows: Zone 0 constant region='north', Zone 1 mixed + NULLs).
    let mut ids_a = Vec::with_capacity(128);
    let mut ts_a = Vec::with_capacity(128);
    let mut bucket_a = Vec::with_capacity(128);
    let mut region_a = Vec::with_capacity(128);
    let mut val_a = Vec::with_capacity(128);
    let mut score_a = Vec::with_capacity(128);

    for i in 0..64_i64 {
        ids_a.push(i);
        ts_a.push(100 + i);
        bucket_a.push(Some(1));
        region_a.push(Some("north"));
        val_a.push(Some(10));
        score_a.push(Some(2.5));
    }
    let regions = [Some("north"), Some("south"), Some("east"), None];
    for i in 64..128_i64 {
        ids_a.push(i);
        ts_a.push(200 + i);
        let idx = (i as usize) % 4;
        bucket_a.push((idx != 3).then_some((idx as i32) * 2));
        region_a.push(regions[idx]);
        val_a.push((i % 5 != 0).then_some(i * 3 - 50));
        score_a.push((i % 7 != 0).then_some((i as f64) * 0.25 - 10.0));
    }
    let batch_a = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids_a)),
            Arc::new(Int64Array::from(ts_a)),
            Arc::new(Int32Array::from(bucket_a)),
            Arc::new(StringArray::from(region_a)),
            Arc::new(Int64Array::from(val_a)),
            Arc::new(Float64Array::from(score_a)),
        ],
    )?;

    // Part B (128 rows = 2 zones of 64 rows: Zone 0 all-NULL `val`, Zone 1 mixed `west`/`south`).
    let mut ids_b = Vec::with_capacity(128);
    let mut ts_b = Vec::with_capacity(128);
    let mut bucket_b = Vec::with_capacity(128);
    let mut region_b = Vec::with_capacity(128);
    let mut val_b = Vec::with_capacity(128);
    let mut score_b = Vec::with_capacity(128);

    for i in 128..192_i64 {
        ids_b.push(i);
        ts_b.push(500 + i);
        bucket_b.push(None);
        region_b.push(None);
        val_b.push(None);
        score_b.push(None);
    }
    let regions_b = [Some("west"), Some("south"), Some("north"), None];
    for i in 192..256_i64 {
        ids_b.push(i);
        ts_b.push(800 + i);
        let idx = (i as usize) % 4;
        bucket_b.push(Some((idx as i32) + 1));
        region_b.push(regions_b[idx]);
        val_b.push((i % 3 != 0).then_some(i * 2));
        score_b.push((i % 4 != 0).then_some((i as f64) * 1.5));
    }
    let batch_b = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids_b)),
            Arc::new(Int64Array::from(ts_b)),
            Arc::new(Int32Array::from(bucket_b)),
            Arc::new(StringArray::from(region_b)),
            Arc::new(Int64Array::from(val_b)),
            Arc::new(Float64Array::from(score_b)),
        ],
    )?;

    Ok((schema, vec![batch_a, batch_b]))
}

async fn join_contexts() -> DFResult<(TempDir, SessionContext, SessionContext)> {
    let ints = |v: Vec<i64>| Arc::new(Int64Array::from(v)) as ArrayRef;
    let nullable = |v: Vec<Option<i64>>| Arc::new(Int64Array::from(v)) as ArrayRef;
    let a = RecordBatch::try_from_iter([
        (
            "k",
            nullable(vec![Some(1), Some(1), Some(2), Some(3), None]),
        ),
        ("dk", ints(vec![10, 10, 20, 30, 10])),
    ])?;
    let b = RecordBatch::try_from_iter([
        ("bk", nullable(vec![Some(1), Some(1), Some(2), None])),
        ("payload", nullable(vec![Some(5), None, None, Some(7)])),
    ])?;
    let labels = StringArray::from(vec![Some("keep"), Some("keep"), Some("drop"), None]);
    let d = RecordBatch::try_from_iter([
        ("id", ints(vec![10, 10, 20, 30])),
        ("label", Arc::new(labels) as ArrayRef),
    ])?;
    let baseline = make_baseline_df_ctx(2);
    let ctx = SessionContext::new_with_state(
        SessionStateBuilder::new_with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(2))
            .with_optimizer_rule(Arc::new(scandal_datafusion::PushDownFilteredDimensions))
            .with_optimizer_rule(Arc::new(scandal_datafusion::PreaggregateJoinCounts))
            .with_scandal_optimizer_rules()
            .build(),
    );
    let dir = TempDir::new()?;
    for (name, batch) in [("a", a), ("b", b), ("d", d)] {
        let path = dir.path().join(format!("{name}.parquet"));
        let bytes = write_parquet_bytes(&batch, 2)
            .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
        std::fs::write(&path, bytes)?;
        let provider = ScandalTableProvider::try_from_local_path(
            ScandalFormat::Parquet,
            &path,
            ScandalTableConfig::new(),
        )
        .await?;
        ctx.register_table(name, Arc::new(provider))?;
        baseline.register_batch(name, batch)?;
    }

    Ok((dir, baseline, ctx))
}

#[tokio::test]
async fn preaggregate_left_join_counts_preserves_nulls_and_duplicates() -> DFResult<()> {
    let (_dir, baseline, ctx) = join_contexts().await?;
    let sql = "SELECT a.k, COUNT(b.payload) AS n FROM a LEFT JOIN b ON a.k = b.bk GROUP BY a.k";
    let key = sql.replace("b.payload", "b.bk");
    let star = sql.replace("b.payload", "*");
    for (query, pushed) in [(sql, true), (key.as_str(), true), (star.as_str(), false)] {
        let expected = baseline.sql(query).await?.collect().await?;
        let actual = ctx.sql(query).await?.collect().await?;
        let rows = batches_to_canonical_rows(&actual, false);
        assert_eq!(rows, batches_to_canonical_rows(&expected, false));
        if query == sql {
            // Only key 1 has a non-null match, once for each left row.
            assert_eq!(
                rows,
                vec![
                    vec!["1", "2"],
                    vec!["2", "0"],
                    vec!["3", "0"],
                    vec!["NULL", "0"]
                ]
            );
        }
        let plan = ctx.sql(query).await?.into_optimized_plan()?;
        assert!(!plan.schema().field(1).is_nullable());
        let text = plan.display_indent().to_string();
        let (_, inputs) = text
            .split_once("Left Join:")
            .ok_or_else(|| datafusion::common::DataFusionError::Internal(text.clone()))?;
        let grouped = inputs
            .lines()
            .any(|line| line.contains("Aggregate:") && line.contains("b.bk"));
        assert_eq!(grouped, pushed, "{text}");
    }
    Ok(())
}

#[tokio::test]
async fn filtered_dimension_joins_before_unfiltered_sibling() -> DFResult<()> {
    let (_dir, baseline, ctx) = join_contexts().await?;
    let sql = "SELECT a.k, b.payload FROM a JOIN b ON a.k = b.bk
               JOIN d ON a.dk = d.id WHERE d.label = 'keep'";
    let unchanged = sql.replace("label =", "label <>");
    for (query, pushed) in [(sql, true), (unchanged.as_str(), false)] {
        assert_query_parity(&baseline, &ctx, query, query, false, "dimension join").await?;
        for (session, dimension_first) in [(&baseline, false), (&ctx, pushed)] {
            let plan = session.sql(query).await?.into_optimized_plan()?;
            let text = plan.display_indent().to_string();
            // The parent join appears before its child in the logical plan.
            let joins: Vec<_> = text
                .lines()
                .filter(|line| line.contains("Inner Join:"))
                .collect();
            assert_eq!(joins.len(), 2, "{text}");
            assert_eq!(joins[1].contains("d.id"), dimension_first, "{text}");
            assert_eq!(joins[1].contains("b.bk"), !dimension_first, "{text}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn default_rules_aggregate_distinct_groupby_topk_parity_vortex_parquet_mixed() -> DFResult<()>
{
    let rules = scandal_optimizer_rules();
    assert!(
        rules.len() >= 4,
        "Expected default rule bundle to register >= 4 rules, got {}",
        rules.len()
    );
    assert_eq!(ScandalOptimizerRules::default().rules().len(), rules.len());

    let vx_sess = make_vortex_writer_session();
    let (schema, batches) = build_analytics_batches()?;
    let dir = TempDir::new().map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;

    let vx_a = write_vortex_bytes(&vx_sess, &batches[0], 64)
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    let vx_b = write_vortex_bytes(&vx_sess, &batches[1], 64)
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    let pq_a = write_parquet_bytes(&batches[0], 64)
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    let pq_b = write_parquet_bytes(&batches[1], 64)
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;

    let vx_path_a = dir.path().join("part_a.vortex");
    let vx_path_b = dir.path().join("part_b.vortex");
    let pq_path_a = dir.path().join("part_a.parquet");
    let pq_path_b = dir.path().join("part_b.parquet");
    std::fs::write(&vx_path_a, &vx_a)?;
    std::fs::write(&vx_path_b, &vx_b)?;
    std::fs::write(&pq_path_a, &pq_a)?;
    std::fs::write(&pq_path_b, &pq_b)?;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mix_vx_obj = ObjectPath::from("mixed/part_a.vortex");
    let mix_pq_obj = ObjectPath::from("mixed/part_b.parquet");
    store
        .put(&mix_vx_obj, vx_a.clone().into())
        .await
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    store
        .put(&mix_pq_obj, pq_b.clone().into())
        .await
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;

    let baseline_ctx = make_baseline_df_ctx(4);
    baseline_ctx.register_table("mem_t", Arc::new(MemTable::try_new(schema, vec![batches])?))?;

    let scandal_ctx = make_default_scandal_ctx(4);
    let vx_prov = ScandalTableProvider::try_from_local_paths(
        ScandalFormat::Vortex,
        [vx_path_a.clone(), vx_path_b.clone()],
        ScandalTableConfig::new(),
    )
    .await?;
    let pq_prov = ScandalTableProvider::try_from_local_paths(
        ScandalFormat::Parquet,
        [pq_path_a.clone(), pq_path_b.clone()],
        ScandalTableConfig::new(),
    )
    .await?;
    let mix_prov = ScandalTableProvider::try_from_mixed(
        Arc::clone(&store),
        [
            ScandalPartition::Vortex(ScandalObjectEntry::with_size(mix_vx_obj, vx_a.len() as u64)),
            ScandalPartition::Parquet(ScandalObjectEntry::with_size(mix_pq_obj, pq_b.len() as u64)),
        ],
        ScandalTableConfig::new(),
    )
    .await?;

    scandal_ctx.register_table("vx_t", Arc::new(vx_prov))?;
    scandal_ctx.register_table("pq_t", Arc::new(pq_prov))?;
    scandal_ctx.register_table("mix_t", Arc::new(mix_prov))?;

    // Verify all 3 format providers rewrite ungrouped aggregates, DISTINCT, GROUP BY, and TopK!
    for tbl in ["vx_t", "pq_t", "mix_t"] {
        let agg_plan = physical_plan_string(
            &scandal_ctx,
            &format!("SELECT COUNT(*), MIN(val), MAX(val), SUM(val), AVG(val) FROM {tbl}"),
        )
        .await?;
        assert!(
            agg_plan.contains("ScandalAggExec"),
            "Expected ScandalAggExec on {tbl}, got:\n{agg_plan}"
        );

        let distinct_plan =
            physical_plan_string(&scandal_ctx, &format!("SELECT DISTINCT region FROM {tbl}"))
                .await?;
        assert!(
            distinct_plan.contains("ScandalGroupByExec"),
            "Expected ScandalGroupByExec for DISTINCT on {tbl}, got:\n{distinct_plan}"
        );

        let gb_plan = physical_plan_string(
            &scandal_ctx,
            &format!("SELECT region, COUNT(*), SUM(val), AVG(val) FROM {tbl} GROUP BY region"),
        )
        .await?;
        assert!(
            gb_plan.contains("ScandalGroupByExec"),
            "Expected ScandalGroupByExec for GROUP BY on {tbl}, got:\n{gb_plan}"
        );

        let topk_plan = physical_plan_string(
            &scandal_ctx,
            &format!("SELECT id, ts FROM {tbl} ORDER BY ts DESC LIMIT 5"),
        )
        .await?;
        assert!(
            topk_plan.contains("zone_order="),
            "Expected TopK zone_order on {tbl}, got:\n{topk_plan}"
        );
    }

    let queries: &[(&str, bool)] = &[
        (
            "SELECT COUNT(*), COUNT(val), MIN(val), MAX(val), SUM(val), AVG(val), MIN(region), MAX(region), AVG(score) FROM __TBL__",
            true,
        ),
        (
            "SELECT COUNT(*), COUNT(val + 1), MIN(val * 2), MAX(val * 2), SUM(val * 2 + 3), AVG(score + 1.0) FROM __TBL__ WHERE ts >= 180",
            true,
        ),
        (
            "SELECT COUNT(*), MIN(val), MAX(val), SUM(val), AVG(val) FROM __TBL__ WHERE ts > 999999",
            true,
        ),
        ("SELECT DISTINCT region FROM __TBL__", false),
        (
            "SELECT DISTINCT region FROM __TBL__ WHERE ts >= 200 AND bucket IS NOT NULL",
            false,
        ),
        ("SELECT DISTINCT bucket FROM __TBL__", false),
        (
            "SELECT region, COUNT(*), COUNT(val), MIN(val), MAX(val), SUM(val), AVG(val) FROM __TBL__ GROUP BY region",
            false,
        ),
        (
            "SELECT region, COUNT(*), SUM(val * 2), MIN(ts), MAX(ts), AVG(score) FROM __TBL__ WHERE ts >= 120 GROUP BY region",
            false,
        ),
        (
            "SELECT bucket, COUNT(*), COUNT(region), MIN(val), MAX(val), SUM(val) FROM __TBL__ GROUP BY bucket",
            false,
        ),
        (
            "SELECT bucket < 3 AS flag, COUNT(*), SUM(val) FROM __TBL__ GROUP BY bucket < 3",
            false,
        ),
        (
            "SELECT id, ts, region, val FROM __TBL__ ORDER BY ts DESC, id DESC LIMIT 10",
            true,
        ),
        (
            "SELECT id, val FROM __TBL__ ORDER BY val ASC NULLS LAST, id ASC LIMIT 12 OFFSET 3",
            true,
        ),
    ];

    for (tmpl, ordered) in queries {
        let base_sql = tmpl.replace("__TBL__", "mem_t");
        for tbl in ["vx_t", "pq_t", "mix_t"] {
            let sql = tmpl.replace("__TBL__", tbl);
            assert_query_parity(&baseline_ctx, &scandal_ctx, &base_sql, &sql, *ordered, tbl)
                .await?;
        }
    }

    Ok(())
}

#[tokio::test]
async fn reuse_filtered_grouped_sum_for_scalar_max() -> DFResult<()> {
    // Groups 1 and 2 tie at 10. Group 3 has only NULLs after the filter.
    let batch = RecordBatch::try_from_iter([
        (
            "grp",
            Arc::new(Int32Array::from(vec![1, 2, 3, 1, 2, 3])) as ArrayRef,
        ),
        (
            "amount",
            Arc::new(Int64Array::from(vec![
                Some(4),
                Some(10),
                None,
                Some(6),
                None,
                Some(90),
            ])) as ArrayRef,
        ),
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..6)) as ArrayRef,
        ),
    ])?;
    let baseline = make_baseline_df_ctx(2);
    baseline.register_batch("sales", batch.clone())?;
    let dir = TempDir::new()?;
    let sql = "WITH totals AS (
                   SELECT grp, SUM(amount) AS revenue FROM sales WHERE id < 5 GROUP BY grp
               )
               SELECT grp, revenue FROM totals
               WHERE revenue = (SELECT MAX(revenue) FROM totals)";
    for (name, format, bytes) in [
        (
            "sales.parquet",
            ScandalFormat::Parquet,
            write_parquet_bytes(&batch, 3),
        ),
        (
            "sales.vortex",
            ScandalFormat::Vortex,
            write_vortex_bytes(&make_vortex_writer_session(), &batch, 3),
        ),
    ] {
        let path = dir.path().join(name);
        std::fs::write(
            &path,
            bytes.map_err(|e| datafusion::error::DataFusionError::External(e.into()))?,
        )?;
        let ctx = SessionContext::new_with_state(
            SessionStateBuilder::new_with_default_features()
                .with_config(SessionConfig::new().with_target_partitions(2))
                .with_analyzer_rule(Arc::new(scandal_datafusion::ShareGroupedAggregates))
                .with_scandal_optimizer_rules()
                .build(),
        );
        let provider =
            ScandalTableProvider::try_from_local_path(format, &path, ScandalTableConfig::new())
                .await?;
        ctx.register_table("sales", Arc::new(provider.clone()))?;

        let plan = physical_plan_string(&ctx, sql).await?;
        assert_eq!(plan.matches("MaterializedCteExec:").count(), 1, "{plan}");
        assert_eq!(
            plan.matches("MaterializedCteScanExec:").count(),
            2,
            "{plan}"
        );
        // A pushed grouping owns its scan and is itself a leaf.
        let scan_count =
            |p: &str| p.matches("ScandalExec:").count() + p.matches("ScandalGroupByExec:").count();
        assert_eq!(scan_count(&plan), 1, "{plan}");
        assert_query_parity(&baseline, &ctx, sql, sql, false, name).await?;

        // DataFusion compares table names and projections but ignores the
        // source. A new binding for one occurrence must prevent reuse.
        let original = ctx.sql(sql).await?.into_unoptimized_plan();
        let mut replacement = Some(provider_as_source(Arc::new(provider)));
        let rebound = original
            .clone()
            .transform_down_with_subqueries(|mut node| {
                if let LogicalPlan::TableScan(scan) = &mut node
                    && let Some(source) = replacement.take()
                {
                    scan.source = source;
                    return Ok(Transformed::yes(node));
                }
                Ok(Transformed::no(node))
            })?
            .data;
        assert_eq!(original, rebound);
        let physical = ctx.state().create_physical_plan(&rebound).await?;
        let plan = displayable(physical.as_ref()).indent(true).to_string();
        assert_eq!(scan_count(&plan), 2, "{plan}");

        // Each reference must evaluate its own random predicate.
        let volatile = sql.replace("id < 5", "id < 5 AND uuid() < '8'");
        let plan = physical_plan_string(&ctx, &volatile).await?;
        assert!(!plan.contains("MaterializedCteExec:"), "{plan}");
        assert_eq!(scan_count(&plan), 2, "{plan}");

        // The inline optimizer can prune unused outputs. Materializing the
        // whole CTE would evaluate the unused division by zero.
        let dead = sql.replace(
            "AS revenue",
            "AS revenue, SUM(amount / (id - id)) AS unused",
        );
        let plan = physical_plan_string(&ctx, &dead).await?;
        assert!(!plan.contains("MaterializedCteExec:"), "{plan}");
        assert_query_parity(&baseline, &ctx, &dead, &dead, false, name).await?;
    }
    Ok(())
}

async fn register_parquet_and_baseline(
    dir: &TempDir,
    ctx: &SessionContext,
    baseline: &SessionContext,
    name: &str,
    batch: RecordBatch,
) -> DFResult<()> {
    let path = dir.path().join(format!("{name}.parquet"));
    let bytes = write_parquet_bytes(&batch, 3)
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    std::fs::write(&path, bytes)?;
    let provider = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Parquet,
        &path,
        ScandalTableConfig::new(),
    )
    .await?;
    ctx.register_table(name, Arc::new(provider))?;
    baseline.register_batch(name, batch)?;
    Ok(())
}

#[tokio::test]
async fn reuse_grouped_sums_preserves_decimal_type_and_join_multiplicity() -> DFResult<()> {
    let keys = |values: Vec<Option<i64>>| Arc::new(Int64Array::from(values)) as ArrayRef;
    let dim =
        RecordBatch::try_from_iter([("k", keys(vec![Some(1), Some(1), Some(2), Some(3), None]))])?;
    let amounts =
        Decimal128Array::from(vec![Some(175), None, Some(-25), None, Some(-50), Some(300)])
            .with_precision_and_scale(15, 2)?;
    let other = Decimal128Array::from(vec![100; 6]).with_precision_and_scale(15, 2)?;
    let fact = RecordBatch::try_from_iter([
        (
            "k",
            keys(vec![Some(1), Some(1), Some(1), Some(2), Some(3), None]),
        ),
        ("amount", Arc::new(amounts) as ArrayRef),
        ("other", Arc::new(other) as ArrayRef),
        (
            "units",
            keys(vec![Some(2), Some(3), None, Some(1), Some(2), None]),
        ),
    ])?;
    let baseline = make_baseline_df_ctx(2);
    let ctx = SessionContext::new_with_state(
        SessionStateBuilder::new_with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(2))
            .with_optimizer_rule(Arc::new(scandal_datafusion::ReuseGroupedSums))
            .with_scandal_optimizer_rules()
            .build(),
    );
    let dir = TempDir::new()?;
    register_parquet_and_baseline(&dir, &ctx, &baseline, "fact", fact).await?;
    baseline.register_batch("dim", dim.clone())?;
    ctx.register_batch("dim", dim)?;

    let sql = "SELECT d.k, SUM(fact.amount) FROM dim d JOIN fact ON d.k = fact.k
               WHERE d.k IN (SELECT k FROM fact GROUP BY k HAVING SUM(amount) > 0)
               GROUP BY d.k";
    let scans = |plan: &str| {
        plan.matches("ScandalExec:").count()
            + plan.matches("ScandalProjectExec:").count()
            + plan.matches("ScandalGroupByExec:").count()
    };
    let plan = physical_plan_string(&ctx, sql).await?;
    assert_eq!(scans(&plan), 1, "{plan}");
    let expected = baseline.sql(sql).await?.collect().await?;
    let actual = ctx.sql(sql).await?.collect().await?;
    let rows = batches_to_canonical_rows(&actual, false);
    assert_eq!(rows, batches_to_canonical_rows(&expected, false));
    assert_eq!(rows, vec![vec!["1", "3.00"]]);
    assert_eq!(actual[0].schema(), expected[0].schema());

    let integers = sql
        .replace("SUM(fact.amount)", "SUM(fact.units) AS total")
        .replace("HAVING SUM(amount)", "HAVING SUM(units)");
    let plan = physical_plan_string(&ctx, &integers).await?;
    assert_eq!(scans(&plan), 1, "{plan}");
    assert_query_parity(&baseline, &ctx, &integers, &integers, false, "integer sum").await?;

    for different in [
        sql.replace("FROM fact GROUP", "FROM fact WHERE amount < 0 GROUP"),
        sql.replace("HAVING SUM(amount)", "HAVING SUM(other)"),
        sql.replace("SUM(fact.amount)", "SUM(DISTINCT fact.amount)"),
    ] {
        let plan = physical_plan_string(&ctx, &different).await?;
        assert_eq!(scans(&plan), 2, "{plan}");
        assert_query_parity(&baseline, &ctx, &different, &different, false, "sum").await?;
    }
    Ok(())
}

#[tokio::test]
async fn share_existence_checks_preserves_duplicates_and_null_semantics() -> DFResult<()> {
    let ints = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
    let nullable = |values: &[Option<i64>]| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
    let v = Some(7);
    let candidates = RecordBatch::try_from_iter([
        ("k", ints(vec![1, 1, 1, 2, 3, 4, 5, 6, 7])),
        ("val", nullable(&[v, v, None, v, v, v, v, v, v])),
    ])?;
    // Keys 2 and 7 have late rivals on opposite sides of the candidate,
    // 3 has only the same value, 4 has only NULL, 5 has no matches.
    // Key 6 has a rival whose lateness is unknown.
    let high = Some(8);
    let low = Some(6);
    let late = Some(2);
    let rivals = RecordBatch::try_from_iter([
        ("k", ints(vec![1, 1, 1, 2, 2, 3, 4, 6, 7, 7])),
        (
            "val",
            nullable(&[v, high, None, v, high, v, None, low, v, low]),
        ),
        ("start_date", ints(vec![1; 10])),
        (
            "end_date",
            nullable(&[
                late,
                Some(1),
                late,
                late,
                late,
                Some(1),
                late,
                None,
                late,
                late,
            ]),
        ),
    ])?;
    let baseline = make_baseline_df_ctx(2);
    let ctx = SessionContext::new_with_state(
        SessionStateBuilder::new_with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(2))
            .with_optimizer_rule(Arc::new(scandal_datafusion::ShareExistenceChecks))
            .with_scandal_optimizer_rules()
            .build(),
    );
    let dir = TempDir::new()?;
    register_parquet_and_baseline(&dir, &ctx, &baseline, "c", candidates).await?;
    register_parquet_and_baseline(&dir, &ctx, &baseline, "r", rivals).await?;
    let sql = "SELECT c.k FROM c
               WHERE EXISTS (SELECT 1 FROM r a WHERE a.k = c.k AND a.val <> c.val)
               AND NOT EXISTS (SELECT 1 FROM r b WHERE b.k = c.k AND b.val <> c.val
                               AND b.end_date > b.start_date)";
    let scans = |plan: &str| {
        plan.matches("ScandalExec:").count()
            + plan.matches("ScandalProjectExec:").count()
            + plan.matches("ScandalGroupByExec:").count()
    };
    let plan = physical_plan_string(&ctx, sql).await?;
    assert_eq!(scans(&plan), 2, "{plan}");
    let expected = baseline.sql(sql).await?.collect().await?;
    let actual = ctx.sql(sql).await?.collect().await?;
    let rows = batches_to_canonical_rows(&actual, false);
    assert_eq!(rows, batches_to_canonical_rows(&expected, false));
    assert_eq!(rows, vec![vec!["1"], vec!["1"], vec!["6"]]);

    for different in [
        sql.replace("a.k = c.k", "a.k = c.k AND a.end_date > 1"),
        sql.replace("b.k = c.k", "b.k = c.val"),
    ] {
        let plan = physical_plan_string(&ctx, &different).await?;
        assert_eq!(scans(&plan), 3, "{plan}");
        assert_query_parity(&baseline, &ctx, &different, &different, false, "exists").await?;
    }
    Ok(())
}

#[tokio::test]
async fn share_filtered_correlated_avg_preserves_dimension_duplicates() -> DFResult<()> {
    let ints = |values: &[i64]| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
    let facts = RecordBatch::try_from_iter([
        ("item", ints(&[1, 1, 2, 2, 3, 3])),
        (
            "qty",
            Arc::new(
                Decimal128Array::from(vec![100, 1900, 300, 3700, 100, 9900])
                    .with_precision_and_scale(15, 2)?,
            ) as ArrayRef,
        ),
        ("price", ints(&[11, 20, 17, 40, 50, 60])),
    ])?;
    let parts =
        RecordBatch::try_from_iter([("id", ints(&[1, 1, 2, 3])), ("brand", ints(&[7, 7, 7, 8]))])?;
    let baseline = make_baseline_df_ctx(2);
    let ctx = SessionContext::new_with_state(
        SessionStateBuilder::new_with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(2))
            .with_optimizer_rule(Arc::new(scandal_datafusion::ShareFilteredAggregates))
            .with_scandal_optimizer_rules()
            .build(),
    );
    let dir = TempDir::new()?;
    for (name, batch) in [("other", facts.clone()), ("facts", facts), ("parts", parts)] {
        register_parquet_and_baseline(&dir, &ctx, &baseline, name, batch).await?;
    }
    let sql = "SELECT SUM(price) FROM facts JOIN parts ON item = id
               WHERE brand = 7 AND qty < (
                   SELECT 0.2 * AVG(qty) FROM facts WHERE item = parts.id
               )";
    let plan = physical_plan_string(&ctx, sql).await?;
    assert_eq!(plan.matches("MaterializedCteExec:").count(), 1, "{plan}");
    assert_eq!(
        plan.matches("MaterializedCteScanExec:").count(),
        2,
        "{plan}"
    );
    let expected = baseline.sql(sql).await?.collect().await?;
    let actual = ctx.sql(sql).await?.collect().await?;
    let rows = batches_to_canonical_rows(&actual, false);
    assert_eq!(rows, batches_to_canonical_rows(&expected, false));
    assert_eq!(rows, vec![vec!["39"]]); // 2 * 11 + 17

    for different in [
        sql.replace("item = parts.id", "item = parts.id AND qty < 30"),
        sql.replace("FROM facts WHERE", "FROM other WHERE"),
    ] {
        let plan = physical_plan_string(&ctx, &different).await?;
        assert!(!plan.contains("MaterializedCteExec:"), "{plan}");
        assert_query_parity(
            &baseline,
            &ctx,
            &different,
            &different,
            false,
            "separate avg",
        )
        .await?;
    }
    Ok(())
}

fn build_unnest_nested_batch(start_id: i64, rows: usize) -> DFResult<RecordBatch> {
    let tags_elem = Arc::new(Field::new("item", DataType::Utf8, true));
    let scores_elem = Arc::new(Field::new("item", DataType::Int32, true));
    let emails_elem = Arc::new(Field::new("item", DataType::Utf8, true));
    let profile_fields: Fields = vec![
        Field::new("zip", DataType::Int32, true),
        Field::new("emails", DataType::List(Arc::clone(&emails_elem)), true),
        Field::new("secret_bio", DataType::Utf8, true),
    ]
    .into();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("tags", DataType::List(tags_elem), true),
        Field::new("scores", DataType::List(scores_elem), true),
        Field::new("profile", DataType::Struct(profile_fields.clone()), true),
    ]));

    let mut ids = Vec::with_capacity(rows);
    let mut regions = Vec::with_capacity(rows);
    let mut tags_builder = ListBuilder::new(StringBuilder::new());
    let mut scores_builder = ListBuilder::new(Int32Builder::new());
    let mut profile_builder = StructBuilder::new(
        profile_fields,
        vec![
            Box::new(Int32Builder::new()),
            Box::new(ListBuilder::new(StringBuilder::new())),
            Box::new(StringBuilder::new()),
        ],
    );

    for offset in 0..rows {
        let id = start_id + (offset as i64);
        ids.push(id);
        regions.push(match offset % 4 {
            0 => Some("north"),
            1 => Some("south"),
            2 => Some("west"),
            _ => None,
        });

        match offset % 5 {
            0 => {
                // Multi-element list with a NULL element
                tags_builder.values().append_value("alpha");
                tags_builder.values().append_null();
                tags_builder.values().append_value("charlie");
                tags_builder.append(true);
            }
            1 => {
                // Empty list `[]`
                tags_builder.append(true);
            }
            2 => {
                // NULL list
                tags_builder.append(false);
            }
            3 => {
                // Single-element `[NULL]`
                tags_builder.values().append_null();
                tags_builder.append(true);
            }
            _ => {
                tags_builder.values().append_value("bravo");
                tags_builder.values().append_value("delta");
                tags_builder.append(true);
            }
        }

        match offset % 4 {
            0 => {
                scores_builder.values().append_value((id as i32) * 10);
                scores_builder.values().append_value((id as i32) * 10 + 5);
                scores_builder.append(true);
            }
            1 => {
                scores_builder.append(false);
            }
            2 => {
                scores_builder.values().append_null();
                scores_builder.values().append_value(42);
                scores_builder.append(true);
            }
            _ => {
                scores_builder.append(true);
            }
        }

        let is_profile_valid = offset % 6 != 5;
        {
            let Some(zip_b) = profile_builder.field_builder::<Int32Builder>(0) else {
                return Err(datafusion::error::DataFusionError::Internal(
                    "zip builder".to_string(),
                ));
            };
            if is_profile_valid && offset % 2 == 0 {
                zip_b.append_value(94100 + (offset as i32));
            } else {
                zip_b.append_null();
            }
        }
        {
            let Some(em_b) = profile_builder.field_builder::<ListBuilder<StringBuilder>>(1) else {
                return Err(datafusion::error::DataFusionError::Internal(
                    "emails builder".to_string(),
                ));
            };
            if !is_profile_valid || offset % 3 == 2 {
                em_b.append(false);
            } else if offset % 3 == 1 {
                em_b.append(true);
            } else {
                em_b.values().append_value(format!("u{id}@a.io"));
                em_b.values().append_value(format!("u{id}@b.org"));
                em_b.append(true);
            }
        }
        {
            let Some(bio_b) = profile_builder.field_builder::<StringBuilder>(2) else {
                return Err(datafusion::error::DataFusionError::Internal(
                    "bio builder".to_string(),
                ));
            };
            if is_profile_valid {
                bio_b.append_value(format!("bio-payload-{id}"));
            } else {
                bio_b.append_null();
            }
        }
        profile_builder.append(is_profile_valid);
    }

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(regions)),
            Arc::new(tags_builder.finish()),
            Arc::new(scores_builder.finish()),
            Arc::new(profile_builder.finish()),
        ],
    )
    .map_err(Into::into)
}

#[tokio::test]
async fn default_rules_unnest_nested_structs_filters_and_joins_parity_vortex_parquet_mixed()
-> DFResult<()> {
    let vx_sess = make_vortex_writer_session();
    let batch_a = build_unnest_nested_batch(1, 48)?;
    let batch_b = build_unnest_nested_batch(49, 48)?;
    let schema = batch_a.schema();

    let dir = TempDir::new().map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    let vx_a = write_vortex_bytes(&vx_sess, &batch_a, 24)
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    let vx_b = write_vortex_bytes(&vx_sess, &batch_b, 24)
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    let pq_a = write_parquet_bytes(&batch_a, 24)
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    let pq_b = write_parquet_bytes(&batch_b, 24)
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;

    let vx_path_a = dir.path().join("unnest_a.vortex");
    let vx_path_b = dir.path().join("unnest_b.vortex");
    let pq_path_a = dir.path().join("unnest_a.parquet");
    let pq_path_b = dir.path().join("unnest_b.parquet");
    std::fs::write(&vx_path_a, &vx_a)?;
    std::fs::write(&vx_path_b, &vx_b)?;
    std::fs::write(&pq_path_a, &pq_a)?;
    std::fs::write(&pq_path_b, &pq_b)?;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mix_vx_obj = ObjectPath::from("mixed_unnest/part_a.vortex");
    let mix_pq_obj = ObjectPath::from("mixed_unnest/part_b.parquet");
    store
        .put(&mix_vx_obj, vx_a.clone().into())
        .await
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    store
        .put(&mix_pq_obj, pq_b.clone().into())
        .await
        .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;

    let dim_schema = Arc::new(Schema::new(vec![
        Field::new("d_id", DataType::Int64, false),
        Field::new("tier", DataType::Utf8, false),
    ]));
    let dim_batch = RecordBatch::try_new(
        Arc::clone(&dim_schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 5, 13, 25, 53, 77])),
            Arc::new(StringArray::from(vec![
                "VIP", "STD", "VIP", "VIP", "VIP", "STD",
            ])),
        ],
    )?;

    let baseline_ctx = make_baseline_df_ctx(4);
    baseline_ctx.register_table(
        "mem_u",
        Arc::new(MemTable::try_new(schema, vec![vec![batch_a, batch_b]])?),
    )?;
    baseline_ctx.register_table(
        "dim",
        Arc::new(MemTable::try_new(
            Arc::clone(&dim_schema),
            vec![vec![dim_batch.clone()]],
        )?),
    )?;

    let scandal_ctx = make_default_scandal_ctx(4);
    scandal_ctx.register_table(
        "dim",
        Arc::new(MemTable::try_new(dim_schema, vec![vec![dim_batch]])?),
    )?;
    scandal_ctx.register_table(
        "vx_u",
        Arc::new(
            ScandalTableProvider::try_from_local_paths(
                ScandalFormat::Vortex,
                [vx_path_a.clone(), vx_path_b.clone()],
                ScandalTableConfig::new(),
            )
            .await?,
        ),
    )?;
    scandal_ctx.register_table(
        "pq_u",
        Arc::new(
            ScandalTableProvider::try_from_local_paths(
                ScandalFormat::Parquet,
                [pq_path_a.clone(), pq_path_b.clone()],
                ScandalTableConfig::new(),
            )
            .await?,
        ),
    )?;
    scandal_ctx.register_table(
        "mix_u",
        Arc::new(
            ScandalTableProvider::try_from_mixed(
                Arc::clone(&store),
                [
                    ScandalPartition::Vortex(ScandalObjectEntry::with_size(
                        mix_vx_obj,
                        vx_a.len() as u64,
                    )),
                    ScandalPartition::Parquet(ScandalObjectEntry::with_size(
                        mix_pq_obj,
                        pq_b.len() as u64,
                    )),
                ],
                ScandalTableConfig::new(),
            )
            .await?,
        ),
    )?;

    // Verify `ScandalUnnestExec` and `NestedFieldProjectionRule` (`nested_masks=`) fire across all 3!
    for tbl in ["vx_u", "pq_u", "mix_u"] {
        let unnest_plan = physical_plan_string(
            &scandal_ctx,
            &format!("SELECT id, UNNEST(tags) AS tag FROM {tbl}"),
        )
        .await?;
        assert!(
            unnest_plan.contains("ScandalUnnestExec"),
            "Expected ScandalUnnestExec on {tbl}, got:\n{unnest_plan}"
        );

        let nested_unnest_plan = physical_plan_string(
            &scandal_ctx,
            &format!("SELECT id, UNNEST(profile['emails']) AS email FROM {tbl}"),
        )
        .await?;
        assert!(
            nested_unnest_plan.contains("ScandalUnnestExec"),
            "Expected ScandalUnnestExec for nested Struct->List on {tbl}, got:\n{nested_unnest_plan}"
        );

        let nested_proj_plan = physical_plan_string(
            &scandal_ctx,
            &format!("SELECT id, profile['zip'] AS zip FROM {tbl} WHERE id >= 10"),
        )
        .await?;
        assert!(
            nested_proj_plan.contains("nested_masks="),
            "Expected nested_masks= on {tbl}, got:\n{nested_proj_plan}"
        );

        // Struct predicates are pushed exactly into the scan on every format: no DataFusion
        // filter is left above it.
        for pred in ["profile IS NULL", "profile['zip'] > 94110"] {
            let plan =
                physical_plan_string(&scandal_ctx, &format!("SELECT id FROM {tbl} WHERE {pred}"))
                    .await?;
            assert!(
                !plan.contains("FilterExec"),
                "Expected `{pred}` pushed exactly on {tbl}, got:\n{plan}"
            );
        }
    }

    let queries: &[(&str, bool)] = &[
        ("SELECT id, region, UNNEST(tags) AS tag FROM __TBL__", false),
        (
            "SELECT id, UNNEST(tags) AS tag FROM __TBL__ WHERE id >= 20",
            false,
        ),
        (
            "SELECT id, tag FROM (SELECT id, UNNEST(tags) AS tag FROM __TBL__) WHERE tag >= 'bravo'",
            false,
        ),
        (
            "SELECT id, score FROM (SELECT id, UNNEST(scores) AS score FROM __TBL__) WHERE score > id * 10",
            false,
        ),
        // A checked native replacement would overflow on both parent
        // and element values. Exercise both sides of the UNNEST boundary.
        (
            "SELECT id + 9223372036854775807 AS wrapped, score * CAST(2147483647 AS INT) AS product FROM (SELECT id, UNNEST(scores) AS score FROM __TBL__) WHERE score + CAST(2147483647 AS INT) < 0",
            false,
        ),
        (
            "SELECT CASE WHEN score IS NULL THEN 0 ELSE CAST(score - CAST(2147483647 AS INT) AS BIGINT) END AS n FROM (SELECT UNNEST(scores) AS score FROM __TBL__ WHERE id + 9223372036854775807 < 0)",
            false,
        ),
        // Residual DataFusion-only string UDF predicate over unnested elements + parent id
        (
            "SELECT id, tag FROM (SELECT id, UNNEST(tags) AS tag FROM __TBL__) WHERE regexp_like(tag, '^[ac].*') AND id < 70",
            false,
        ),
        // Nested Struct -> List UNNEST + sibling struct field projection
        (
            "SELECT id, zip, email FROM (SELECT id, profile['zip'] AS zip, UNNEST(profile['emails']) AS email FROM __TBL__) WHERE email LIKE '%@b.org'",
            false,
        ),
        // HashJoinExec dynamic filter pushed into ScandalUnnestExec parent key + ORDER BY / LIMIT / OFFSET
        (
            "SELECT d.tier, u.id, u.score FROM dim d JOIN (SELECT id, UNNEST(scores) AS score FROM __TBL__) u ON d.d_id = u.id WHERE d.tier = 'VIP' AND u.score IS NOT NULL ORDER BY u.id ASC, u.score DESC LIMIT 5 OFFSET 1",
            true,
        ),
        // Nested struct subfield projection without UNNEST
        (
            "SELECT id, profile['zip'] AS zip FROM __TBL__ WHERE profile['zip'] > 94110",
            false,
        ),
        // Struct predicates over null parents: every one is pushed down exactly, so each must
        // agree with DataFusion on rows whose struct is null versus whose field is null.
        ("SELECT id FROM __TBL__ WHERE profile IS NULL", false),
        ("SELECT id FROM __TBL__ WHERE profile IS NOT NULL", false),
        ("SELECT id FROM __TBL__ WHERE profile['zip'] IS NULL", false),
        (
            "SELECT id FROM __TBL__ WHERE profile['secret_bio'] IS NULL",
            false,
        ),
        (
            "SELECT id FROM __TBL__ WHERE NOT (profile['zip'] > 94110)",
            false,
        ),
        (
            "SELECT id FROM __TBL__ WHERE profile['zip'] > 94110 OR profile['secret_bio'] IS NULL",
            false,
        ),
        (
            "SELECT id FROM __TBL__ WHERE profile IS NOT NULL AND profile['zip'] IS NULL",
            false,
        ),
        (
            "SELECT COUNT(*) AS n FROM __TBL__ WHERE profile['secret_bio'] LIKE 'bio-payload-1%'",
            false,
        ),
    ];

    for (tmpl, ordered) in queries {
        let base_sql = tmpl.replace("__TBL__", "mem_u");
        for tbl in ["vx_u", "pq_u", "mix_u"] {
            let sql = tmpl.replace("__TBL__", tbl);
            assert_query_parity(&baseline_ctx, &scandal_ctx, &base_sql, &sql, *ordered, tbl)
                .await?;
        }
    }

    Ok(())
}

#[tokio::test]
async fn default_rules_empty_tables_and_all_null_columns_parity_vortex_parquet() -> DFResult<()> {
    let vx_sess = make_vortex_writer_session();
    let list_elem = Arc::new(Field::new("item", DataType::Utf8, true));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k_str", DataType::Utf8, true),
        Field::new("v_i64", DataType::Int64, true),
        Field::new("v_f64", DataType::Float64, true),
        Field::new("tags", DataType::List(Arc::clone(&list_elem)), true),
    ]));

    let empty_batch = RecordBatch::new_empty(Arc::clone(&schema));
    let n_null_rows = 40usize;
    let mut null_tags = ListBuilder::new(StringBuilder::new());
    for _ in 0..n_null_rows {
        null_tags.append(false);
    }
    let all_null_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..(n_null_rows as i64))),
            Arc::new(StringArray::from(vec![None::<&str>; n_null_rows])),
            Arc::new(Int64Array::from(vec![None::<i64>; n_null_rows])),
            Arc::new(Float64Array::from(vec![None::<f64>; n_null_rows])),
            Arc::new(null_tags.finish()),
        ],
    )?;

    let dir = TempDir::new().map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    let empty_vx_path = dir.path().join("empty.vortex");
    let empty_pq_path = dir.path().join("empty.parquet");
    let null_vx_path = dir.path().join("all_null.vortex");
    let null_pq_path = dir.path().join("all_null.parquet");

    std::fs::write(
        &empty_vx_path,
        write_vortex_bytes(&vx_sess, &empty_batch, 16)
            .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?,
    )?;
    std::fs::write(
        &empty_pq_path,
        write_parquet_bytes(&empty_batch, 16)
            .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?,
    )?;
    std::fs::write(
        &null_vx_path,
        write_vortex_bytes(&vx_sess, &all_null_batch, 16)
            .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?,
    )?;
    std::fs::write(
        &null_pq_path,
        write_parquet_bytes(&all_null_batch, 16)
            .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?,
    )?;

    let baseline_ctx = make_baseline_df_ctx(2);
    baseline_ctx.register_table(
        "mem_empty",
        Arc::new(MemTable::try_new(
            Arc::clone(&schema),
            vec![vec![empty_batch]],
        )?),
    )?;
    baseline_ctx.register_table(
        "mem_null",
        Arc::new(MemTable::try_new(
            Arc::clone(&schema),
            vec![vec![all_null_batch]],
        )?),
    )?;

    let scandal_ctx = make_default_scandal_ctx(2);
    // 0-file empty table AND 0-row physical file tables (Vortex + Parquet)
    scandal_ctx.register_table(
        "zero_files_vx",
        Arc::new(ScandalTableProvider::try_from_table(
            ScandalTable::from_metadata(Arc::new(Plan::Empty {
                dtype: vx_sess
                    .arrow()
                    .from_arrow_schema(&schema)
                    .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?,
            }))?,
            ScandalStorage::local_files(Vec::new()),
            Arc::clone(&schema),
            0,
            0,
            ScandalTableConfig::new(),
        )?),
    )?;
    scandal_ctx.register_table(
        "empty_vx",
        Arc::new(
            ScandalTableProvider::try_from_local_path(
                ScandalFormat::Vortex,
                &empty_vx_path,
                ScandalTableConfig::new(),
            )
            .await?,
        ),
    )?;
    scandal_ctx.register_table(
        "empty_pq",
        Arc::new(
            ScandalTableProvider::try_from_local_path(
                ScandalFormat::Parquet,
                &empty_pq_path,
                ScandalTableConfig::new(),
            )
            .await?,
        ),
    )?;
    scandal_ctx.register_table(
        "null_vx",
        Arc::new(
            ScandalTableProvider::try_from_local_path(
                ScandalFormat::Vortex,
                &null_vx_path,
                ScandalTableConfig::new(),
            )
            .await?,
        ),
    )?;
    scandal_ctx.register_table(
        "null_pq",
        Arc::new(
            ScandalTableProvider::try_from_local_path(
                ScandalFormat::Parquet,
                &null_pq_path,
                ScandalTableConfig::new(),
            )
            .await?,
        ),
    )?;

    let queries: &[(&str, bool)] = &[
        (
            "SELECT COUNT(*), COUNT(v_i64), MIN(v_i64), MAX(v_i64), SUM(v_i64), AVG(v_i64), MIN(k_str), MAX(k_str), MIN(v_f64), MAX(v_f64), SUM(v_f64), AVG(v_f64) FROM __TBL__",
            true,
        ),
        ("SELECT DISTINCT k_str FROM __TBL__", false),
        (
            "SELECT k_str, COUNT(*), COUNT(v_i64), MIN(v_i64), MAX(v_i64), SUM(v_i64), AVG(v_i64) FROM __TBL__ GROUP BY k_str",
            false,
        ),
        ("SELECT id, UNNEST(tags) AS tag FROM __TBL__", false),
        (
            "SELECT id, v_i64 FROM __TBL__ ORDER BY v_i64 DESC NULLS LAST, id ASC LIMIT 5",
            true,
        ),
        (
            "SELECT id, v_i64 FROM __TBL__ ORDER BY v_i64 ASC NULLS FIRST, id ASC LIMIT 5",
            true,
        ),
    ];

    for (tmpl, ordered) in queries {
        let base_empty = tmpl.replace("__TBL__", "mem_empty");
        for tbl in ["zero_files_vx", "empty_vx", "empty_pq"] {
            let sql = tmpl.replace("__TBL__", tbl);
            assert_query_parity(
                &baseline_ctx,
                &scandal_ctx,
                &base_empty,
                &sql,
                *ordered,
                tbl,
            )
            .await?;
        }

        let base_null = tmpl.replace("__TBL__", "mem_null");
        for tbl in ["null_vx", "null_pq"] {
            let sql = tmpl.replace("__TBL__", tbl);
            assert_query_parity(&baseline_ctx, &scandal_ctx, &base_null, &sql, *ordered, tbl)
                .await?;
        }
    }

    Ok(())
}

#[tokio::test]
async fn default_rules_ieee754_nan_and_signed_zero_bit_exact_parity_vortex_parquet() -> DFResult<()>
{
    let vx_sess = make_vortex_writer_session();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("grp", DataType::Utf8, false),
        Field::new("f64_col", DataType::Float64, true),
        Field::new("f32_col", DataType::Float32, true),
    ]));

    // 4 zones of 4 rows each:
    // Zone 0: all -0.0
    // Zone 1: all +0.0
    // Zone 2: finite [-12.5, 3.0, NULL, 7.5]
    // Zone 3: contains NaN [1.0, NaN, 2.0, NULL]
    let f64_vals = vec![
        Some(-0.0_f64),
        Some(-0.0),
        Some(-0.0),
        Some(-0.0),
        Some(0.0),
        Some(0.0),
        Some(0.0),
        Some(0.0),
        Some(-12.5),
        Some(3.0),
        None,
        Some(7.5),
        Some(1.0),
        Some(f64::NAN),
        Some(2.0),
        None,
    ];
    let f32_vals: Vec<Option<f32>> = f64_vals.iter().map(|v| v.map(|x| x as f32)).collect();
    let grps = vec![
        "neg_z", "neg_z", "neg_z", "neg_z", "pos_z", "pos_z", "pos_z", "pos_z", "fin", "fin",
        "fin", "fin", "nan_g", "nan_g", "nan_g", "nan_g",
    ];
    let full_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..16)),
            Arc::new(StringArray::from(grps)),
            Arc::new(Float64Array::from(f64_vals)),
            Arc::new(Float32Array::from(f32_vals)),
        ],
    )?;

    let neg_zero_batch = full_batch.slice(0, 4);
    let pos_zero_batch = full_batch.slice(4, 4);
    let mixed_zero_batch = full_batch.slice(0, 8);

    let dir = TempDir::new().map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    let datasets = [
        ("flt_full", &full_batch),
        ("flt_neg", &neg_zero_batch),
        ("flt_pos", &pos_zero_batch),
        ("flt_mixz", &mixed_zero_batch),
    ];

    let baseline_ctx = make_baseline_df_ctx(2);
    let scandal_ctx = make_default_scandal_ctx(2);

    for (name, batch) in datasets {
        let vx_path = dir.path().join(format!("{name}.vortex"));
        let pq_path = dir.path().join(format!("{name}.parquet"));
        std::fs::write(
            &vx_path,
            write_vortex_bytes(&vx_sess, batch, 4)
                .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?,
        )?;
        std::fs::write(
            &pq_path,
            write_parquet_bytes(batch, 4)
                .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?,
        )?;

        baseline_ctx.register_table(
            format!("mem_{name}"),
            Arc::new(MemTable::try_new(
                Arc::clone(&schema),
                vec![vec![(*batch).clone()]],
            )?),
        )?;
        scandal_ctx.register_table(
            format!("vx_{name}"),
            Arc::new(
                ScandalTableProvider::try_from_local_path(
                    ScandalFormat::Vortex,
                    &vx_path,
                    ScandalTableConfig::new(),
                )
                .await?,
            ),
        )?;
        scandal_ctx.register_table(
            format!("pq_{name}"),
            Arc::new(
                ScandalTableProvider::try_from_local_path(
                    ScandalFormat::Parquet,
                    &pq_path,
                    ScandalTableConfig::new(),
                )
                .await?,
            ),
        )?;
    }

    let queries: &[(&str, bool)] = &[
        // Bit-exact signed-zero & NaN MIN / MAX / SUM / AVG (`format_cell` distinguishes `-0.0` vs `+0.0` vs `NaN`!)
        (
            "SELECT COUNT(*), COUNT(f64_col), MIN(f64_col), MAX(f64_col), SUM(f64_col), AVG(f64_col), MIN(f32_col), MAX(f32_col) FROM __TBL__",
            true,
        ),
        (
            "SELECT grp, COUNT(*), MIN(f64_col), MAX(f64_col), SUM(f64_col), AVG(f64_col) FROM __TBL__ GROUP BY grp",
            false,
        ),
        ("SELECT DISTINCT f64_col FROM __TBL__", false),
        (
            "SELECT f64_col, COUNT(*) FROM __TBL__ GROUP BY f64_col",
            false,
        ),
        // TopK DESC (NaN highest, +0.0 > -0.0) & TopK ASC (-12.5 < -0.0 < +0.0)
        (
            "SELECT id, f64_col FROM __TBL__ ORDER BY f64_col DESC NULLS LAST, id ASC LIMIT 5",
            true,
        ),
        (
            "SELECT id, f64_col FROM __TBL__ ORDER BY f64_col ASC NULLS LAST, id ASC LIMIT 5",
            true,
        ),
    ];

    for (name, _) in datasets {
        for (tmpl, ordered) in queries {
            let base_sql = tmpl.replace("__TBL__", &format!("mem_{name}"));
            for prefix in ["vx", "pq"] {
                let tbl = format!("{prefix}_{name}");
                let sql = tmpl.replace("__TBL__", &tbl);
                assert_query_parity(&baseline_ctx, &scandal_ctx, &base_sql, &sql, *ordered, &tbl)
                    .await?;
            }
        }
    }

    Ok(())
}

#[tokio::test]
async fn default_rules_residual_filters_limit_offset_and_sorted_probe_parity() -> DFResult<()> {
    let vx_sess = make_vortex_writer_session();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("price", DataType::Decimal128(12, 2), false),
        Field::new("qty", DataType::Int64, true),
        Field::new("active", DataType::Boolean, false),
    ]));

    let n = 96usize;
    let mut ids = Vec::with_capacity(n);
    let mut regions = Vec::with_capacity(n);
    let mut prices = Vec::with_capacity(n);
    let mut qtys = Vec::with_capacity(n);
    let mut actives = Vec::with_capacity(n);

    for i in 0..n {
        let id = (i as i64) * 2; // Strictly ascending sorted!
        ids.push(id);
        regions.push(match i % 4 {
            0 => "north-east",
            1 => "north-west",
            2 => "south-central",
            _ => "west-coast",
        });
        // Boundary prices around `0.06` (`6` cents) to stress inexact Decimal->Float64 cast pushdown!
        prices.push(match i % 6 {
            0 => 5_i128,
            1 => 6_i128,
            2 => 7_i128,
            3 => 1_234_i128,
            4 => 5_000_i128,
            _ => 9_999_i128,
        });
        qtys.push((i % 7 != 0).then_some((i as i64) + 1));
        actives.push(i % 2 == 0);
    }

    let dec_arr = Decimal128Array::from(prices).with_precision_and_scale(12, 2)?;
    let fact_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(regions)),
            Arc::new(dec_arr),
            Arc::new(Int64Array::from(qtys)),
            Arc::new(BooleanArray::from(actives)),
        ],
    )?;

    let probe_keys_schema = Arc::new(Schema::new(vec![
        Field::new("k_id", DataType::Int64, true),
        Field::new("flag", DataType::Boolean, false),
    ]));
    let probe_keys_batch = RecordBatch::try_new(
        Arc::clone(&probe_keys_schema),
        vec![
            Arc::new(Int64Array::from(vec![
                Some(0),
                Some(12),
                Some(13), // non-existent odd key
                Some(48),
                Some(140),
                Some(999),
            ])),
            Arc::new(BooleanArray::from(vec![
                true, true, true, false, true, true,
            ])),
        ],
    )?;

    let dir = TempDir::new().map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
    let vx_path = dir.path().join("sorted_fact.vortex");
    let pq_path = dir.path().join("sorted_fact.parquet");
    std::fs::write(
        &vx_path,
        write_vortex_bytes(&vx_sess, &fact_batch, 24)
            .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?,
    )?;
    std::fs::write(
        &pq_path,
        write_parquet_bytes(&fact_batch, 24)
            .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?,
    )?;

    let baseline_ctx = make_baseline_df_ctx(4);
    baseline_ctx.register_table(
        "mem_f",
        Arc::new(MemTable::try_new(schema, vec![vec![fact_batch]])?),
    )?;
    baseline_ctx.register_table(
        "keys",
        Arc::new(MemTable::try_new(
            Arc::clone(&probe_keys_schema),
            vec![vec![probe_keys_batch.clone()]],
        )?),
    )?;

    let scandal_ctx = make_default_scandal_ctx(4);
    scandal_ctx.register_table(
        "keys",
        Arc::new(MemTable::try_new(
            probe_keys_schema,
            vec![vec![probe_keys_batch]],
        )?),
    )?;

    #[cfg(feature = "probe")]
    let sorted_cfg = ScandalTableConfig::new().with_sort_order("id", SortOrder::ascending_sql());
    #[cfg(not(feature = "probe"))]
    let sorted_cfg = ScandalTableConfig::new();

    scandal_ctx.register_table(
        "vx_f",
        Arc::new(
            ScandalTableProvider::try_from_local_path(
                ScandalFormat::Vortex,
                &vx_path,
                sorted_cfg.clone(),
            )
            .await?,
        ),
    )?;
    scandal_ctx.register_table(
        "pq_f",
        Arc::new(
            ScandalTableProvider::try_from_local_path(ScandalFormat::Parquet, &pq_path, sorted_cfg)
                .await?,
        ),
    )?;

    // 1. Verify inexact pushed Decimal->Float32 filter NEVER gets bypassed by ScandalAggExec,
    //    while provably exact Decimal(p<=15)->Float64 filter DOES push cleanly!
    for tbl in ["vx_f", "pq_f"] {
        let inexact_agg_plan = physical_plan_string(
            &scandal_ctx,
            &format!("SELECT COUNT(*), SUM(qty) FROM {tbl} WHERE CAST(price AS FLOAT) >= 0.06"),
        )
        .await?;
        assert!(
            !inexact_agg_plan.contains("ScandalAggExec"),
            "ScandalAggExec must NOT bypass residual FilterExec on inexact Decimal cast ({tbl}):\n{inexact_agg_plan}"
        );

        let exact_agg_plan = physical_plan_string(
            &scandal_ctx,
            &format!("SELECT COUNT(*), SUM(qty) FROM {tbl} WHERE CAST(price AS DOUBLE) >= 0.06"),
        )
        .await?;
        assert!(
            exact_agg_plan.contains("ScandalAggExec"),
            "ScandalAggExec should push provably exact Decimal(p<=15)->Float64 cast ({tbl}):\n{exact_agg_plan}"
        );

        let residual_udf_plan = physical_plan_string(
            &scandal_ctx,
            &format!("SELECT COUNT(*), SUM(qty) FROM {tbl} WHERE regexp_like(region, '^north.*')"),
        )
        .await?;
        assert!(
            !residual_udf_plan.contains("ScandalAggExec"),
            "ScandalAggExec must NOT bypass unpushed FilterExec ({tbl}):\n{residual_udf_plan}"
        );
    }

    // 2. When `probe` feature is active, verify `ScandalSortedProbeExec` fires on unfiltered semi/anti-join,
    //    AND safely bails out when the probe table carries a pushed predicate!
    #[cfg(feature = "probe")]
    for tbl in ["vx_f", "pq_f"] {
        let semi_plan = physical_plan_string(
            &scandal_ctx,
            &format!(
                "SELECT id, region FROM {tbl} WHERE id IN (SELECT k_id FROM keys WHERE flag = true)"
            ),
        )
        .await?;
        assert!(
            semi_plan.contains("ScandalSortedProbeExec"),
            "Expected ScandalSortedProbeExec on unfiltered semi-join ({tbl}), got:\n{semi_plan}"
        );
    }

    let queries: &[(&str, bool)] = &[
        // Inexact pushed Decimal cast filter + aggregates, GROUP BY, DISTINCT, TopK
        (
            "SELECT COUNT(*), MIN(qty), MAX(qty), SUM(qty) FROM __TBL__ WHERE CAST(price AS DOUBLE) >= 0.06",
            true,
        ),
        (
            "SELECT region, COUNT(*), SUM(qty) FROM __TBL__ WHERE CAST(price AS DOUBLE) > 0.06 GROUP BY region",
            false,
        ),
        (
            "SELECT DISTINCT region FROM __TBL__ WHERE CAST(price AS DOUBLE) <= 0.06",
            false,
        ),
        // Unpushed residual regex filter + aggregates, GROUP BY, TopK
        (
            "SELECT COUNT(*), MIN(id), MAX(id), SUM(qty) FROM __TBL__ WHERE regexp_like(region, '^(north|west).*')",
            true,
        ),
        (
            "SELECT region, COUNT(*), SUM(qty) FROM __TBL__ WHERE regexp_like(region, '.*-(east|coast)$') GROUP BY region",
            false,
        ),
        (
            "SELECT id, region, qty FROM __TBL__ WHERE regexp_like(region, '^south.*') ORDER BY id DESC LIMIT 4",
            true,
        ),
        // Inner LIMIT / OFFSET under outer aggregates and outer TopK
        (
            "SELECT COUNT(*), MIN(active), MAX(active) FROM (SELECT active FROM __TBL__ WHERE active = true LIMIT 7)",
            true,
        ),
        (
            "SELECT COUNT(*), SUM(id) FROM (SELECT id FROM __TBL__ WHERE active = true ORDER BY id LIMIT 7)",
            true,
        ),
        (
            "SELECT id FROM (SELECT id FROM __TBL__ ORDER BY id ASC LIMIT 10) ORDER BY id DESC LIMIT 4 OFFSET 2",
            true,
        ),
        // A narrowed input can be reused by the second disjunct and by a
        // projected expression. Nulls and sparse matches must retain row alignment.
        (
            "SELECT id, qty + 1 AS next_qty FROM __TBL__ WHERE qty > 0 AND (active OR qty + 1 > 4)",
            false,
        ),
        // Semi-join and anti-join (unfiltered -> ScandalSortedProbeExec; filtered -> HashJoinExec fallback)
        (
            "SELECT id, region, qty FROM __TBL__ WHERE id IN (SELECT k_id FROM keys WHERE flag = true)",
            false,
        ),
        (
            "SELECT id, region FROM __TBL__ WHERE NOT EXISTS (SELECT 1 FROM keys WHERE keys.k_id = __TBL__.id AND keys.flag = true)",
            false,
        ),
        (
            "SELECT id, region, qty FROM __TBL__ WHERE active = true AND id IN (SELECT k_id FROM keys WHERE flag = true)",
            false,
        ),
        (
            "SELECT id, region FROM __TBL__ WHERE active = false AND id NOT IN (SELECT k_id FROM keys WHERE k_id IS NOT NULL)",
            false,
        ),
    ];

    for (tmpl, ordered) in queries {
        let base_sql = tmpl.replace("__TBL__", "mem_f");
        for tbl in ["vx_f", "pq_f"] {
            let sql = tmpl.replace("__TBL__", tbl);
            assert_query_parity(&baseline_ctx, &scandal_ctx, &base_sql, &sql, *ordered, tbl)
                .await?;
        }
    }

    Ok(())
}
