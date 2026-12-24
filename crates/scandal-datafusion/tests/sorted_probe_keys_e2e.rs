//! End-to-end coverage of `ScandalSortedProbeExec` planning cached files through the format API:
//! per-zone key spans built from `ValueBound` questions that may be inexact (truncated
//! Parquet string page bounds, widened float signed zeros), and files split into several runs
//! when `target_partitions` exceeds one. Every case checks row parity against plain DataFusion
//! over `MemTable`s and checks that unmatched zones were galloped past.
#![cfg(feature = "probe")]
#![allow(clippy::tests_outside_test_module)]

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{
    ArrayRef, Date32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::config::ConfigOptions;
use datafusion::datasource::MemTable;
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{
    ChildrenPropertiesMode, ReplaceChildrenOptions, reset_plan_states,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, collect, displayable,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::plan::SortOrder;
use scandal_datafusion::{
    ScandalFormat, ScandalSortedProbeExec, ScandalTableConfig, ScandalTableProvider,
    register_scandal_rules,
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

/// Rows per fact file.
const ROWS: usize = 10_000;
/// Rows per Vortex zone and per Parquet page: 20 zones per file.
const ZONE_ROWS: usize = 500;
/// Rows per Parquet row group: 5 row groups of 4 pages each.
const ROW_GROUP_ROWS: usize = 2_000;

const SEMI_SQL: &str =
    "SELECT v, k FROM sorted_fact WHERE k IN (SELECT b_key FROM probe_dim) ORDER BY v";

fn vortex_session() -> VortexSession {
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

/// Parquet with a page index: `ZONE_ROWS`-row pages inside `ROW_GROUP_ROWS`-row row groups, and
/// the default 64-byte column-index truncation.
fn write_parquet(batch: &RecordBatch) -> VortexResult<Bytes> {
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .set_data_page_row_count_limit(ZONE_ROWS)
        .set_write_batch_size(ZONE_ROWS)
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))
        .map_err(|e| vortex_err!("{e}"))?;
    let mut offset = 0;
    while offset < batch.num_rows() {
        let len = (batch.num_rows() - offset).min(ZONE_ROWS);
        writer
            .write(&batch.slice(offset, len))
            .map_err(|e| vortex_err!("{e}"))?;
        offset += len;
    }
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    Ok(Bytes::from(buf))
}

/// Vortex with one `ZONE_ROWS`-row zone per chunk.
fn write_vortex(session: &VortexSession, batch: &RecordBatch) -> VortexResult<Bytes> {
    let struct_field = Field::new_struct("root", batch.schema().fields().clone(), false);
    let struct_arrow: ArrayRef = Arc::new(arrow_array::StructArray::from(batch.clone()));
    let st = session
        .arrow()
        .from_arrow_array(struct_arrow, &struct_field)?;
    let mut chunks = Vec::new();
    let mut pos = 0;
    while pos < st.len() {
        let end = (pos + ZONE_ROWS).min(st.len());
        chunks.push(st.slice(pos..end)?);
        pos = end;
    }
    let chunked = ChunkedArray::try_new(chunks, st.dtype().clone())?.into_array();
    let sess = session.clone();
    let frozen = vx_block_on(|handle| async move {
        let sess = sess.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(ZONE_ROWS)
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

fn scandal_ctx(partitions: usize) -> SessionContext {
    let cfg = SessionConfig::new().with_target_partitions(partitions);
    let state = register_scandal_rules(
        SessionStateBuilder::new()
            .with_config(cfg)
            .with_default_features(),
    )
    .build();
    SessionContext::new_with_state(state)
}

fn canonical_rows(batches: &[RecordBatch]) -> VortexResult<Vec<String>> {
    let mut rows = Vec::new();
    for batch in batches {
        for r in 0..batch.num_rows() {
            let cols = (0..batch.num_columns())
                .map(|c| arrow_cast::display::array_value_to_string(batch.column(c).as_ref(), r))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| vortex_err!("{e}"))?;
            rows.push(cols.join("|"));
        }
    }
    Ok(rows)
}

fn mem_table(batch: &RecordBatch) -> VortexResult<Arc<MemTable>> {
    Ok(Arc::new(
        MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])
            .map_err(|e| vortex_err!("{e}"))?,
    ))
}

fn sorted_probe_nodes(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<ScandalSortedProbeExec>> {
    let mut nodes = Vec::new();
    let _ = plan.apply(|node| {
        let raw: Arc<dyn std::any::Any + Send + Sync> = Arc::clone(node) as _;
        if let Ok(probe) = Arc::downcast::<ScandalSortedProbeExec>(raw) {
            nodes.push(probe);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    nodes
}

/// Fact batch `(k, v)` with `v = row index`, so `ORDER BY v` gives a total order.
fn fact_batch(keys: ArrayRef) -> VortexResult<RecordBatch> {
    let len = i64::try_from(keys.len()).map_err(|e| vortex_err!("{e}"))?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", keys.data_type().clone(), false),
        Field::new("v", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![keys, Arc::new(Int64Array::from_iter_values(0..len))],
    )
    .map_err(|e| vortex_err!("{e}"))
}

fn dim_batch(keys: ArrayRef) -> VortexResult<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "b_key",
        keys.data_type().clone(),
        true,
    )]));
    RecordBatch::try_new(schema, vec![keys]).map_err(|e| vortex_err!("{e}"))
}

/// Runs `SEMI_SQL` over sorted copies of `fact` in each of `formats`, registered with cached
/// metadata and opened at scan time alike, asserting exactly one
/// `ScandalSortedProbeExec`, row parity with DataFusion over `MemTable`s, a non-empty result, and
/// `zones_skipped > 0`.
async fn assert_sorted_probe(
    name: &str,
    fact: &RecordBatch,
    dim: &RecordBatch,
    partitions: usize,
    formats: &[ScandalFormat],
) -> VortexResult<()> {
    check_sorted_probe(name, fact, dim, partitions, formats, None, SPLIT_CHECKED).await
}

/// [`assert_sorted_probe`], checking either zone skipping or native float fallback. With more than
/// one partition and `fmt` in `split_checked` it also asserts the probe's matches come from more
/// than one partition, i.e. the file was split into several runs.
async fn check_sorted_probe(
    name: &str,
    fact: &RecordBatch,
    dim: &RecordBatch,
    partitions: usize,
    formats: &[ScandalFormat],
    native_sql: Option<&str>,
    split_checked: &[ScandalFormat],
) -> VortexResult<()> {
    let sql = native_sql.unwrap_or(SEMI_SQL);
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let pq_path = tmp.path().join(format!("{name}.parquet"));
    let vx_path = tmp.path().join(format!("{name}.vortex"));
    std::fs::write(&pq_path, write_parquet(fact)?).map_err(|e| vortex_err!("{e}"))?;
    std::fs::write(&vx_path, write_vortex(&vortex_session(), fact)?)
        .map_err(|e| vortex_err!("{e}"))?;

    let oracle =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(partitions));
    oracle
        .register_table("sorted_fact", mem_table(fact)?)
        .map_err(|e| vortex_err!("{e}"))?;
    oracle
        .register_table("probe_dim", mem_table(dim)?)
        .map_err(|e| vortex_err!("{e}"))?;
    let expected = canonical_rows(
        &oracle
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .collect()
            .await
            .map_err(|e| vortex_err!("{e}"))?,
    )?;
    vortex_ensure!(!expected.is_empty(), "{name}: oracle result is empty");

    for (&fmt, cached) in formats.iter().flat_map(|f| [(f, true), (f, false)]) {
        let path = match fmt {
            ScandalFormat::Vortex => &vx_path,
            _ => &pq_path,
        };
        let ctx = scandal_ctx(partitions);
        let cfg = ScandalTableConfig::new()
            .with_sort_order("k", SortOrder::ascending_sql())
            .with_cache_metadata(cached);
        let provider = ScandalTableProvider::try_from_local_path(fmt, Path::new(path), cfg)
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("sorted_fact", Arc::new(provider))
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("probe_dim", mem_table(dim)?)
            .map_err(|e| vortex_err!("{e}"))?;

        let plan = ctx
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let probes = sorted_probe_nodes(&plan);
        vortex_ensure!(
            probes.len() == 1,
            "{name}/{fmt:?}/cached={cached}: expected one ScandalSortedProbeExec:\n{}",
            displayable(plan.as_ref()).indent(true)
        );
        let context = ctx.task_ctx();
        let before = context.memory_pool().reserved();
        let actual = canonical_rows(
            &collect(Arc::clone(&plan), Arc::clone(&context))
                .await
                .map_err(|e| vortex_err!("{e}"))?,
        )?;
        vortex_ensure!(
            actual == expected,
            "{name}/{fmt:?}/cached={cached} (partitions={partitions}): parity mismatch\nexpected ({} rows): {:?}\nactual   ({} rows): {:?}",
            expected.len(),
            &expected[..expected.len().min(8)],
            actual.len(),
            &actual[..actual.len().min(8)],
        );
        if partitions > 1 && split_checked.contains(&fmt) {
            let busy = partitions_with_matches(&ctx).await?;
            vortex_ensure!(
                busy > 1,
                "{name}/{fmt:?}/cached={cached}: expected matches from several runs, got {busy} busy partitions"
            );
        }
        // Keep the physical plan alive for telemetry. In the NaN fallback its
        // shared hash table must already have released the build reservation.
        if native_sql.is_some() {
            let reserved = context.memory_pool().reserved();
            vortex_ensure!(
                reserved == before,
                "{name}/{fmt:?}/cached={cached}: retained plan changed reserved bytes from {before} to {reserved}"
            );
        }
        let tel = probes[0].telemetry();
        vortex_ensure!(
            if native_sql.is_some() {
                tel.physical_gets > 0
            } else {
                tel.zones_skipped > 0
            },
            "{name}/{fmt:?}/cached={cached} (partitions={partitions}): unexpected probe counters {tel:?}\n{}",
            displayable(plan.as_ref()).indent(true)
        );
    }
    Ok(())
}

/// Number of the probe's output partitions that emit rows, each partition executed on its own
/// over a freshly planned query.
async fn partitions_with_matches(ctx: &SessionContext) -> VortexResult<usize> {
    let plan = ctx
        .sql(SEMI_SQL)
        .await
        .map_err(|e| vortex_err!("{e}"))?
        .create_physical_plan()
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    let probe = sorted_probe_nodes(&plan)
        .pop()
        .ok_or_else(|| vortex_err!("no ScandalSortedProbeExec"))?;
    let mut busy = 0;
    for partition in 0..probe.properties().output_partitioning().partition_count() {
        let batches: Vec<RecordBatch> = probe
            .execute(partition, ctx.task_ctx())
            .map_err(|e| vortex_err!("{e}"))?
            .try_collect()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        if batches.iter().any(|b| b.num_rows() > 0) {
            busy += 1;
        }
    }
    Ok(busy)
}

/// 80-character keys (a zero-padded ordinal plus a long constant suffix): Parquet truncates page
/// bounds to 64 bytes, so every page lower/upper bound is inexact while the ordinal prefix still
/// separates the pages.
fn key_string(i: usize) -> String {
    format!("{i:05}{}", "x".repeat(75))
}

fn long_string_keys() -> ArrayRef {
    Arc::new(StringArray::from_iter_values((0..ROWS).map(key_string)))
}

/// Probe keys hitting 2 of the 20 zones (rows 1005, 1010 and 8200) plus a miss past the end.
fn long_string_probe() -> ArrayRef {
    Arc::new(StringArray::from(vec![
        Some(key_string(8_200)),
        Some(key_string(1_005)),
        Some(key_string(1_005)),
        Some(key_string(99_999)),
        Some(key_string(1_010)),
    ]))
}

/// Sorted floats: -4990..=-1, ten `-0.0`, ten `0.0`, 1..=4990. The signed zeros straddle the
/// boundary between zones 9 and 10 (rows 4990..5010).
fn signed_zero_float_keys() -> ArrayRef {
    let negatives = (1..=4_990).rev().map(|i| -f64::from(i));
    let zeros = std::iter::repeat_n(-0.0, 10).chain(std::iter::repeat_n(0.0, 10));
    let positives = (1..=4_990).map(f64::from);
    Arc::new(Float64Array::from_iter_values(
        negatives.chain(zeros).chain(positives),
    ))
}

const BOTH: &[ScandalFormat] = &[ScandalFormat::Parquet, ScandalFormat::Vortex];

/// Formats whose files must split into several runs at more than one partition.
const SPLIT_CHECKED: &[ScandalFormat] = &[ScandalFormat::Parquet, ScandalFormat::Vortex];

/// A catalog knows the row count and table schema before the file opens. Its
/// key is the second physical column. The first column's bounds exclude every
/// requested key, so using the table ordinal to read bounds loses both hits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sorted_probe_rebinds_reordered_file_zones() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let keys = 20_000..30_000;
    let table = fact_batch(Arc::new(Int64Array::from_iter_values(
        keys.clone().map(i64::from),
    )))?;
    let dim = dim_batch(Arc::new(Int64Array::from(vec![21_005, 28_200, 99_999])))?;
    let dates = fact_batch(Arc::new(Date32Array::from_iter_values(keys.clone())))?;
    let date_dim = dim_batch(Arc::new(Date32Array::from(vec![21_005, 28_200, 99_999])))?;
    let date_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Date32, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let narrow = fact_batch(Arc::new(Int32Array::from_iter_values(keys)))?;
    let optional = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]));
    for (physical, schema, skip) in [
        (table.project(&[1, 0])?, table.schema(), true),
        (narrow.project(&[1, 0])?, table.schema(), false),
        // Missing nullable key synthesizes Constant(Null) -> ZoneKeySpan::NullOnly, so SEMI JOIN
        // skips every zone in 0 I/O while LEFT ANTI JOIN still retains all rows.
        (table.project(&[1])?, optional, true),
        (dates.project(&[1, 0])?, date_schema, false),
    ] {
        let missing = physical.num_columns() == 1;
        let is_date = schema.field(0).data_type() == &DataType::Date32;
        let dim = if is_date { &date_dim } else { &dim };
        for &fmt in BOTH {
            let bytes = match fmt {
                ScandalFormat::Vortex => write_vortex(&vortex_session(), &physical)?,
                _ => write_parquet(&physical)?,
            };
            let path = tmp
                .path()
                .join(format!("reordered-{skip}-{missing}.{}", fmt.extension()));
            std::fs::write(&path, &bytes)?;
            let config = ScandalTableConfig::new().with_sort_order("k", SortOrder::ascending_sql());
            let registered = ScandalTableProvider::try_from_local_path(
                fmt,
                &path,
                config.clone().with_arrow_schema(Arc::clone(&schema)),
            )
            .await?;
            let files = ScandalTableProvider::try_from_lazy_local_paths(
                fmt,
                Arc::clone(&schema),
                [(path, bytes.len() as u64)],
                config,
            )?;
            // A known cardinality makes the catalog table eligible for the join rule.
            let lazy = ScandalTableProvider::try_from_table(
                files.table().clone(),
                files.storage().clone(),
                Arc::clone(&schema),
                table.num_rows() as u64,
                files.total_bytes(),
                files.config().clone(),
            )?;
            for provider in [lazy, registered] {
                let ctx = scandal_ctx(1);
                ctx.register_table("sorted_fact", Arc::new(provider))?;
                ctx.register_table("probe_dim", mem_table(dim)?)?;
                let sql = SEMI_SQL.replace("v, k", "v");
                let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
                let probe = sorted_probe_nodes(&plan)
                    .pop()
                    .ok_or_else(|| vortex_err!("missing sorted probe for {fmt:?}"))?;
                let actual = collect(plan, ctx.task_ctx()).await?;
                if missing {
                    assert!(canonical_rows(&actual)?.is_empty());
                    let anti = ctx
                        .sql("SELECT v FROM sorted_fact LEFT ANTI JOIN probe_dim ON k = b_key")
                        .await?
                        .create_physical_plan()
                        .await?;
                    assert!(!sorted_probe_nodes(&anti).is_empty());
                    let retained = collect(anti, ctx.task_ctx()).await?;
                    assert_eq!(
                        retained.iter().map(RecordBatch::num_rows).sum::<usize>(),
                        table.num_rows()
                    );
                } else {
                    assert_eq!(canonical_rows(&actual)?, ["1005", "8200"]);
                }
                assert_eq!(probe.telemetry().zones_skipped > 0, skip, "{fmt:?}");
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorted_probe_keys_truncated_utf8_bounds_skip_zones() -> VortexResult<()> {
    let fact = fact_batch(long_string_keys())?;
    let dim = dim_batch(long_string_probe())?;
    assert_sorted_probe("utf8_long", &fact, &dim, 1, BOTH).await?;
    assert_sorted_probe("utf8_split", &fact, &dim, 8, BOTH).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorted_probe_keys_float_signed_zeros_match_sql_equality() -> VortexResult<()> {
    let keys = signed_zero_float_keys();
    vortex_ensure!(keys.len() == ROWS);
    let fact = fact_batch(keys)?;
    // `0.0 = -0.0` in SQL: each zero probe matches all twenty zero rows.
    let dim = dim_batch(Arc::new(Float64Array::from(vec![
        Some(0.0),
        Some(-0.0),
        Some(3_210.0),
        Some(1.0e12),
    ])))?;
    assert_sorted_probe("f64_zeros", &fact, &dim, 1, BOTH).await
}

/// Eight partitions split each 20-zone file into several runs at zone boundaries; the signed
/// zeros straddle a run boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorted_probe_keys_multi_run_split_keeps_parity_and_skips() -> VortexResult<()> {
    let fact = fact_batch(signed_zero_float_keys())?;
    let dim = dim_batch(Arc::new(Float64Array::from(vec![
        Some(-0.0),
        Some(-4_000.0),
        Some(4_500.0),
    ])))?;
    assert_sorted_probe("f64_split", &fact, &dim, 8, BOTH).await
}

/// DataFusion distinguishes NaN payloads. Only the first half of the NaN tail matches.
/// The native fallback does not promise any zone skipping.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorted_probe_keys_float_nan_tail_keeps_parity() -> VortexResult<()> {
    let finite = (0..ROWS - 500).map(|i| f64::from(u32::try_from(i).unwrap_or(0)) - 4_000.0);
    let other_nan = f64::from_bits(f64::NAN.to_bits() + 1);
    let keys = finite
        .chain(std::iter::repeat_n(f64::NAN, 250))
        .chain(std::iter::repeat_n(other_nan, 250));
    let fact = fact_batch(Arc::new(Float64Array::from_iter_values(keys)))?;
    let dim = dim_batch(Arc::new(Float64Array::from(vec![
        Some(f64::NAN),
        Some(-3_000.0),
        Some(25.0),
        Some(1.0e12),
    ])))?;
    for partitions in [1, 8] {
        for sql in [
            SEMI_SQL,
            "SELECT COUNT(*) FROM sorted_fact WHERE k NOT IN (SELECT b_key FROM probe_dim)",
        ] {
            check_sorted_probe("f64_nan", &fact, &dim, partitions, BOTH, Some(sql), &[]).await?;
        }
    }
    Ok(())
}

/// A single-partition build that yields before failing. Each attempt reports a
/// different error so a retry cannot masquerade as propagation to a sibling.
#[derive(Debug)]
struct FailingBuild {
    properties: Arc<PlanProperties>,
    attempts: AtomicUsize,
    resets: AtomicUsize,
    stream_guard: Arc<()>,
}

impl DisplayAs for FailingBuild {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FailingBuild")
    }
}

impl ExecutionPlan for FailingBuild {
    fn name(&self) -> &'static str {
        "FailingBuild"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        assert!(children.is_empty());
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.resets.fetch_add(1, Ordering::Relaxed);
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        assert_eq!(partition, 0);
        let attempt = self.attempts.fetch_add(1, Ordering::Relaxed);
        let guard = Arc::clone(&self.stream_guard);
        let stream = futures::stream::once(async move {
            tokio::task::yield_now().await;
            drop(guard);
            Err(DataFusionError::Execution(format!(
                "build attempt {attempt}"
            )))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

#[tokio::test]
async fn sorted_probe_build_outlives_first_poller_and_latches_failures()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let path = tmp.path().join("fact.parquet");
    std::fs::write(&path, write_parquet(&fact_batch(long_string_keys())?)?)?;
    let ctx = scandal_ctx(4);
    let provider = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Parquet,
        path,
        ScandalTableConfig::new().with_sort_order("k", SortOrder::ascending_sql()),
    )
    .await?;
    ctx.register_table("sorted_fact", Arc::new(provider))?;
    ctx.register_table("probe_dim", mem_table(&dim_batch(long_string_probe())?)?)?;
    let plan = ctx.sql(SEMI_SQL).await?.create_physical_plan().await?;
    let probe = sorted_probe_nodes(&plan)
        .pop()
        .ok_or("missing sorted probe")?;
    let child = Arc::new(FailingBuild {
        properties: Arc::clone(EmptyExec::new(probe.children()[0].schema()).properties()),
        attempts: AtomicUsize::new(0),
        resets: AtomicUsize::new(0),
        stream_guard: Arc::new(()),
    });
    let probe = probe.replace_children(
        vec![Arc::clone(&child) as Arc<dyn ExecutionPlan>],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    let probe = probe
        .repartitioned(3, &ConfigOptions::default())?
        .unwrap_or(probe);
    let mut first = probe.execute(1, ctx.task_ctx())?;
    let mut sibling = probe.execute(0, ctx.task_ctx())?;
    assert!(futures::poll!(first.next()).is_pending());
    // Keep the first poller alive but backpressured. Its sibling must make progress.
    assert_eq!(Arc::strong_count(&child.stream_guard), 2);
    let error = tokio::time::timeout(std::time::Duration::from_secs(5), sibling.try_next())
        .await?
        .err()
        .ok_or("missing build error")?;
    assert!(error.to_string().contains("build attempt 0"));
    drop(first);
    drop(sibling);
    let error = probe
        .execute(2, ctx.task_ctx())?
        .try_next()
        .await
        .err()
        .ok_or("late partition lost build error")?;
    assert!(error.to_string().contains("build attempt 0"));
    assert_eq!(child.attempts.load(Ordering::Relaxed), 1);
    let duplicate = probe
        .execute(0, ctx.task_ctx())
        .err()
        .ok_or("accepted replay")?;
    assert!(duplicate.to_string().contains("reset_plan_states"));

    let reset = reset_plan_states(probe)?;
    assert_eq!(child.resets.load(Ordering::Relaxed), 1);
    let mut only = reset.execute(0, ctx.task_ctx())?;
    assert!(futures::poll!(only.next()).is_pending());
    drop(only);
    assert_eq!(Arc::strong_count(&child.stream_guard), 1);
    assert!(reset.execute(1, ctx.task_ctx()).is_err());
    assert_eq!(child.attempts.load(Ordering::Relaxed), 2);
    Ok(())
}
