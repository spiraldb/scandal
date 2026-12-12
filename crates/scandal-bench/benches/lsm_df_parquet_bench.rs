//! LSMBench-style Head-to-Head Compaction Benchmark (`lsm_df_parquet_bench`):
//!
//! Compares **DataFusion 56 + Parquet** (`DataSourceExec(ParquetSource)` -> `SortPreservingMergeExec`
//! (`arrow-row` multi-column / single-column tournament) -> [streaming `SortedLwwDedupExec`] ->
//! `DataSinkExec(ParquetSink)`, full decode + `arrow-row` + re-encode, matching InfluxDB IOx /
//! DataFusion LSM compaction) head-to-head against **ScanDAL `Merge` + [`VortexPassthroughWriter`]**
//! across two 4-way sorted SST compaction workloads (`524,288` total input rows = `64` zones/row-groups
//! × `8,192` rows):
//!
//! 1. **Single-Key `i64` (`Merge<i64>` zero-copy `&[i64]` fast path vs DataFusion + Parquet)**:
//!    Schema `(key: i64 ASC, seq: i64, metric: f64, payload: Utf8)`.
//! 2. **Composite Key `(tenant_id: Utf8 ASC, ts: i64 DESC)` (`Merge<RowKey>` via `vortex-row` vs DataFusion + Parquet)**:
//!    Schema `(tenant_id: Utf8, ts: i64, seq: i64, metric: f64, payload: Utf8)` sorted by
//!    `(tenant_id ASC NULLS LAST, ts DESC NULLS FIRST)`.
//!
//! Evaluated across **`20%`**, **`50%`**, and **`80%`** disjoint zones (`12`, `32`, `52` disjoint zones
//! out of `64`) and **`KeepAll`** (event-log compaction) + **`LastWriteWins`** (KV/upsert compaction),
//! verifying **100% row-count & bit-exact `RowDigest` parity** between the compacted `.parquet` output
//! and the compacted `.vortex` output on every cell!

use std::fmt;
use std::fs::File;
use std::future::poll_fn;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, StringViewArray,
};
use arrow_buffer::BooleanBufferBuilder;
use arrow_schema::{DataType, Field, Schema, SchemaRef, SortOptions};
use arrow_select::filter::filter_record_batch;
use datafusion::common::config::TableParquetOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::datasource::file_format::parquet::ParquetSink;
use datafusion::datasource::listing::{ListingTableUrl, PartitionedFile};
use datafusion::datasource::physical_plan::{
    FileGroup, FileOutputMode, FileScanConfigBuilder, FileSinkConfig, ParquetSource,
};
use datafusion::datasource::sink::DataSinkExec;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, ReplaceChildrenOptions,
};
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, collect,
};
use datafusion::prelude::SessionContext;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectMeta;
use object_store::path::Path as ObjPath;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::SortingColumn;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::kernel::{
    CompositeKeySpec, MergePolicy, NullsOrder, RowKey, SortDirection, SortKeyColumn, SortOrder,
};
use scandal::merge::{CombineMode, Merge};
use scandal::format::ScanTuning;
use scandal::plan::{ColMask, FieldId, IoCx, LazyNode};
use scandal_bench::open::full_request;
use scandal_vortex::{
    PassthroughRunSource, VortexCompositeMergeExt, VortexMergeExt, VortexMergeRun,
    VortexPassthroughWriter, VortexFileNode,
};
use vortex::VortexSessionDefault;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::{DType, FieldNames, Nullability};
use vortex_array::memory::BufferAllocatorRef;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::BufferMut;
use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const NUM_RUNS: usize = 4;
const ZONE_ROWS: usize = 8_192;
const ZONES_PER_RUN: usize = 16;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone, Debug, PartialEq, Eq)]
struct RowDigest {
    count: usize,
    key_fnv: u64,
    seq_sum: i128,
    metric_bits_xor: u64,
    payload_bytes_fnv: u64,
}

impl RowDigest {
    const fn new() -> Self {
        Self {
            count: 0,
            key_fnv: 0xcbf2_9ce4_8422_2325,
            seq_sum: 0,
            metric_bits_xor: 0,
            payload_bytes_fnv: 0xcbf2_9ce4_8422_2325,
        }
    }

    fn feed_single_row(&mut self, key: i64, seq: i64, metric: f64, payload: &[u8]) {
        let row_pos = self.count as u64;
        for b in key.to_le_bytes() {
            self.key_fnv ^= u64::from(b);
            self.key_fnv = self.key_fnv.wrapping_mul(0x0100_0000_01b3);
        }
        self.seq_sum += i128::from(seq);
        let rot = u32::try_from(row_pos % 61).unwrap_or(0);
        self.metric_bits_xor ^= metric.to_bits().rotate_right(rot);
        for &b in payload {
            self.payload_bytes_fnv ^= u64::from(b);
            self.payload_bytes_fnv = self.payload_bytes_fnv.wrapping_mul(0x0100_0000_01b3);
        }
        self.count += 1;
    }

    fn feed_composite_row(
        &mut self,
        tenant: &[u8],
        ts: i64,
        seq: i64,
        metric: f64,
        payload: &[u8],
    ) {
        let row_pos = self.count as u64;
        for &b in tenant {
            self.key_fnv ^= u64::from(b);
            self.key_fnv = self.key_fnv.wrapping_mul(0x0100_0000_01b3);
        }
        self.key_fnv ^= 0xff;
        self.key_fnv = self.key_fnv.wrapping_mul(0x0100_0000_01b3);
        for b in ts.to_le_bytes() {
            self.key_fnv ^= u64::from(b);
            self.key_fnv = self.key_fnv.wrapping_mul(0x0100_0000_01b3);
        }
        self.seq_sum += i128::from(seq);
        let rot = u32::try_from(row_pos % 61).unwrap_or(0);
        self.metric_bits_xor ^= metric.to_bits().rotate_right(rot);
        for &b in payload {
            self.payload_bytes_fnv ^= u64::from(b);
            self.payload_bytes_fnv = self.payload_bytes_fnv.wrapping_mul(0x0100_0000_01b3);
        }
        self.count += 1;
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum WorkloadKind {
    SingleI64,
    CompositeTenantTs,
}

#[derive(Clone, Debug)]
struct PreparedDualWorkload {
    kind: WorkloadKind,
    disjoint_pct: usize,
    expected_disjoint_zones: usize,
    parquet_paths: Vec<PathBuf>,
    parquet_sizes: Vec<u64>,
    total_parquet_bytes: u64,
    vortex_paths: Vec<PathBuf>,
    vortex_sizes: Vec<u64>,
    total_vortex_bytes: u64,
}

#[derive(Copy, Clone, Debug)]
struct CompactionSample {
    wall_ms: f64,
    input_mib_per_s: f64,
    rows_per_sec_m: f64,
    passthrough_zones: usize,
    passthrough_bytes: u64,
    output_bytes: u64,
}

fn parse_arg_val(flag: &str) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    for pair in args.windows(2) {
        if pair[0] == flag {
            return Some(pair[1].clone());
        }
    }
    None
}

fn main() -> BenchResult {
    let iters: usize = parse_arg_val("--iters")
        .and_then(|s| s.parse().ok())
        .unwrap_or(3)
        .max(1);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    rt.block_on(async move {
        for _ in 0..16 {
            let _ = tokio::task::spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(1));
            })
            .await;
        }

        let session = VortexSession::default().with_tokio();
        let temp_dir = tempfile::tempdir()?;
        let out_dir = std::fs::canonicalize(temp_dir.path())?;
        let data_root = PathBuf::from("target/bench-data/lsm_df_parquet_vs_scandal_v1");
        std::fs::create_dir_all(&data_root)?;
        let abs_data_root = std::fs::canonicalize(&data_root)?;

        // 64 zones total (16 zones/SST × 4 SSTs = 524,288 rows):
        // - 20% disjoint ->  3 disjoint zones/run = 12 disjoint + 52 overlapping
        // - 50% disjoint ->  8 disjoint zones/run = 32 disjoint + 32 overlapping
        // - 80% disjoint -> 13 disjoint zones/run = 52 disjoint + 12 overlapping
        let configs = [(20usize, 3usize), (50usize, 8usize), (80usize, 13usize)];

        for kind in [WorkloadKind::SingleI64, WorkloadKind::CompositeTenantTs] {
            let mut workloads = Vec::with_capacity(configs.len());
            for (pct_label, disj_per_run) in configs {
                workloads.push(
                    prepare_dual_workload(&session, &abs_data_root, kind, pct_label, disj_per_run)
                        .await?,
                );
            }
            run_workload_suite(&session, kind, &workloads, &out_dir, iters).await?;
        }

        Ok(())
    })
}

async fn run_workload_suite(
    session: &VortexSession,
    kind: WorkloadKind,
    workloads: &[PreparedDualWorkload],
    out_dir: &Path,
    iters: usize,
) -> BenchResult {
    let title = match kind {
        WorkloadKind::SingleI64 => {
            "Workload A: Single-Key `i64` (`Merge<i64>` zero-copy `&[i64]` vs DataFusion 56 + Parquet)"
        }
        WorkloadKind::CompositeTenantTs => {
            "Workload B: Composite `(tenant_id: Utf8 ASC, ts: i64 DESC)` (`Merge<RowKey>` `vortex-row` vs DataFusion 56 + Parquet)"
        }
    };
    let kind_slug = match kind {
        WorkloadKind::SingleI64 => "i64",
        WorkloadKind::CompositeTenantTs => "composite",
    };

    println!();
    println!("=== {title} (`524,288` rows = `64` zones × `8,192` rows, `--iters {iters}`) ===");
    println!(
        "{:<8} | {:<7} | {:<28} | {:>9} | {:>10} | {:>9} | {:>6} | {:>10} | {:>10} | {:>8}",
        "disjoint",
        "policy",
        "compactor",
        "wall_ms",
        "Mrows/s",
        "in_MiB/s",
        "pt_zns",
        "pt_spliced",
        "out_size",
        "speedup"
    );
    println!("{}", "-".repeat(130));

    let df_ctx = SessionContext::new();

    for policy in [MergePolicy::KeepAll, MergePolicy::LastWriteWins] {
        let policy_label = match policy {
            MergePolicy::KeepAll => "KeepAll",
            MergePolicy::LastWriteWins => "LWW",
            MergePolicy::Combine => "Combine",
        };

        for wl in workloads {
            let df_out_path = out_dir.join(format!(
                "df_parquet_{kind_slug}_{policy_label}_{}.parquet",
                wl.disjoint_pct
            ));
            let vx_out_path = out_dir.join(format!(
                "scandal_vortex_{kind_slug}_{policy_label}_{}.vortex",
                wl.disjoint_pct
            ));

            let df_row = bench_datafusion_parquet(&df_ctx, wl, policy, &df_out_path, iters).await?;
            let vx_row =
                bench_scandal_vortex_passthrough(session, wl, policy, &vx_out_path, iters).await?;

            verify_cross_engine_parity(
                session,
                kind,
                &df_out_path,
                &vx_out_path,
                policy_label,
                wl.disjoint_pct,
            )
            .await?;

            if vx_row.passthrough_zones != wl.expected_disjoint_zones {
                return Err(format!(
                    "[{kind_slug} {policy_label} {}% disjoint] expected {} passthrough zones, got {}",
                    wl.disjoint_pct, wl.expected_disjoint_zones, vx_row.passthrough_zones
                )
                .into());
            }
            if vx_row.passthrough_bytes == 0 {
                return Err(format!(
                    "[{kind_slug} {policy_label} {}% disjoint] expected >0 passthrough bytes",
                    wl.disjoint_pct
                )
                .into());
            }

            let speedup = df_row.wall_ms / vx_row.wall_ms.max(0.001);
            println!(
                "{:>6}%  | {:<7} | {:<28} | {:>9.2} | {:>10.2} | {:>9.1} | {:>6} | {:>8.2} M | {:>8.2} M | {:>7.2}x",
                wl.disjoint_pct,
                policy_label,
                "DataFusion56+Parquet(Zstd3)",
                df_row.wall_ms,
                df_row.rows_per_sec_m,
                df_row.input_mib_per_s,
                0,
                0.0,
                bytes_to_mib(df_row.output_bytes),
                1.0,
            );
            println!(
                "{:>6}%  | {:<7} | {:<28} | {:>9.2} | {:>10.2} | {:>9.1} | {:>6} | {:>8.2} M | {:>8.2} M | {:>7.2}x",
                wl.disjoint_pct,
                policy_label,
                "ScanDAL+VortexPassthrough",
                vx_row.wall_ms,
                vx_row.rows_per_sec_m,
                vx_row.input_mib_per_s,
                vx_row.passthrough_zones,
                bytes_to_mib(vx_row.passthrough_bytes),
                bytes_to_mib(vx_row.output_bytes),
                speedup,
            );
        }
        println!("{}", "-".repeat(130));
    }

    Ok(())
}

fn bytes_to_mib(bytes: u64) -> f64 {
    (bytes as f64) / (1024.0 * 1024.0)
}

fn total_input_rows() -> f64 {
    (NUM_RUNS * ZONES_PER_RUN * ZONE_ROWS) as f64
}

fn single_arrow_file_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("metric", DataType::Float64, false),
        Field::new("payload", DataType::Utf8View, false),
    ]))
}

fn composite_arrow_file_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("tenant_id", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("metric", DataType::Float64, false),
        Field::new("payload", DataType::Utf8View, false),
    ]))
}

fn build_sst_vortex_strategy(
    session: &VortexSession,
    zone_rows: usize,
) -> Arc<dyn vortex_layout::LayoutStrategy> {
    WriteStrategyBuilder::from_session(session)
        .with_row_block_size(zone_rows)
        .with_data_block_target_bytes(None)
        .with_dict_max_bytes(0)
        .build()
}

fn build_sst_parquet_props(kind: WorkloadKind) -> BenchResult<WriterProperties> {
    let sorting_cols = match kind {
        WorkloadKind::SingleI64 => vec![SortingColumn {
            column_idx: 0,
            descending: false,
            nulls_first: false,
        }],
        WorkloadKind::CompositeTenantTs => vec![
            SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: false,
            },
            SortingColumn {
                column_idx: 1,
                descending: true,
                nulls_first: true,
            },
        ],
    };
    Ok(WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_max_row_group_row_count(Some(ZONE_ROWS))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_sorting_columns(Some(sorting_cols))
        .build())
}

fn synthesize_single_zone(
    base_key: i64,
    key_step: i64,
    run_idx: usize,
    zone_idx: usize,
    arrow_schema: &SchemaRef,
) -> BenchResult<(RecordBatch, ArrayRef)> {
    let mut keys_vx = BufferMut::<i64>::with_capacity(ZONE_ROWS);
    let mut seqs_vx = BufferMut::<i64>::with_capacity(ZONE_ROWS);
    let mut metrics_vx = BufferMut::<f64>::with_capacity(ZONE_ROWS);
    let mut payloads_vx = VarBinViewBuilder::with_capacity_in(
        DType::Utf8(Nullability::NonNullable),
        ZONE_ROWS,
        BufferAllocatorRef::static_ref().clone(),
    );

    let mut keys_ar = Vec::with_capacity(ZONE_ROWS);
    let mut seqs_ar = Vec::with_capacity(ZONE_ROWS);
    let mut metrics_ar = Vec::with_capacity(ZONE_ROWS);
    let mut payloads_ar = Vec::with_capacity(ZONE_ROWS);

    let run_i64 = i64::try_from(run_idx).unwrap_or(0);
    let zone_i64 = i64::try_from(zone_idx).unwrap_or(0);
    for r in 0..ZONE_ROWS {
        let r_i64 = i64::try_from(r).unwrap_or(0);
        let k = base_key + r_i64 * key_step;
        let seq = run_i64 * 10_000_000 + zone_i64 * 100_000 + r_i64;
        let metric = ((k % 100_000) as f64) * 0.01 + (run_i64 as f64) * 0.25;
        let line = format!(
            "svc=checkout-gateway env=prod-us-east1 shard={:02} region=iad status=200 trace={:012x} run={run_idx}",
            (k % 32).abs(),
            (k as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
        );
        keys_vx.push(k);
        seqs_vx.push(seq);
        metrics_vx.push(metric);
        payloads_vx.append_value(line.as_bytes());

        keys_ar.push(k);
        seqs_ar.push(seq);
        metrics_ar.push(metric);
        payloads_ar.push(line);
    }

    let vx_struct = StructArray::try_new(
        FieldNames::from(["key", "seq", "metric", "payload"]),
        vec![
            PrimitiveArray::new(keys_vx.freeze(), Validity::NonNullable).into_array(),
            PrimitiveArray::new(seqs_vx.freeze(), Validity::NonNullable).into_array(),
            PrimitiveArray::new(metrics_vx.freeze(), Validity::NonNullable).into_array(),
            payloads_vx.finish(),
        ],
        ZONE_ROWS,
        Validity::NonNullable,
    )?
    .into_array();

    let batch = RecordBatch::try_new(
        Arc::clone(arrow_schema),
        vec![
            Arc::new(Int64Array::from(keys_ar)),
            Arc::new(Int64Array::from(seqs_ar)),
            Arc::new(Float64Array::from(metrics_ar)),
            Arc::new(StringViewArray::from(payloads_ar)),
        ],
    )?;

    Ok((batch, vx_struct))
}

fn synthesize_composite_zone(
    cold_global_slot: Option<usize>,
    hot_zone_idx: usize,
    run_idx: usize,
    zone_idx: usize,
    arrow_schema: &SchemaRef,
) -> BenchResult<(RecordBatch, ArrayRef)> {
    let mut tenants_vx = VarBinViewBuilder::with_capacity_in(
        DType::Utf8(Nullability::NonNullable),
        ZONE_ROWS,
        BufferAllocatorRef::static_ref().clone(),
    );
    let mut ts_vx = BufferMut::<i64>::with_capacity(ZONE_ROWS);
    let mut seqs_vx = BufferMut::<i64>::with_capacity(ZONE_ROWS);
    let mut metrics_vx = BufferMut::<f64>::with_capacity(ZONE_ROWS);
    let mut payloads_vx = VarBinViewBuilder::with_capacity_in(
        DType::Utf8(Nullability::NonNullable),
        ZONE_ROWS,
        BufferAllocatorRef::static_ref().clone(),
    );

    let mut tenants_ar = Vec::with_capacity(ZONE_ROWS);
    let mut ts_ar = Vec::with_capacity(ZONE_ROWS);
    let mut seqs_ar = Vec::with_capacity(ZONE_ROWS);
    let mut metrics_ar = Vec::with_capacity(ZONE_ROWS);
    let mut payloads_ar = Vec::with_capacity(ZONE_ROWS);

    let run_i64 = i64::try_from(run_idx).unwrap_or(0);
    let zone_i64 = i64::try_from(zone_idx).unwrap_or(0);

    for r in 0..ZONE_ROWS {
        let r_i64 = i64::try_from(r).unwrap_or(0);
        let (tenant, ts) = if let Some(slot) = cold_global_slot {
            // Disjoint cold tenant range: strictly sorted by `(tenant_id ASC, ts DESC)`, and
            // strictly `< "tenant-hot-..."` (`'c' < 'h'`).
            let sub = r / 256;
            let within = i64::try_from(r % 256).unwrap_or(0);
            (
                format!("tenant-cold-{slot:04}-sub-{sub:02}"),
                1_700_000_000_000_i64 - within * 20,
            )
        } else {
            // Overlapping hot tenant window: all 4 SSTs share `"tenant-hot-XXXXX"` with staggered
            // `run_idx * 64` positions so ~75%-99% of `(tenant_id, ts)` composite keys collide
            // across runs while remaining strictly monotonic `(tenant_id ASC, ts DESC)` per run!
            let pos = hot_zone_idx * ZONE_ROWS + r + run_idx * 64;
            let tenant_num = pos / 256;
            let within = i64::try_from(pos % 256).unwrap_or(0);
            (
                format!("tenant-hot-{tenant_num:05}"),
                1_700_000_000_000_i64 - within * 20,
            )
        };

        let seq = run_i64 * 10_000_000 + zone_i64 * 100_000 + r_i64;
        let metric = ((ts % 100_000) as f64) * 0.01 + (run_i64 as f64) * 0.25;
        let line =
            format!("svc=ingest-edge tenant={tenant} region=iad status=200 ts={ts} run={run_idx}");

        tenants_vx.append_value(tenant.as_bytes());
        ts_vx.push(ts);
        seqs_vx.push(seq);
        metrics_vx.push(metric);
        payloads_vx.append_value(line.as_bytes());

        tenants_ar.push(tenant);
        ts_ar.push(ts);
        seqs_ar.push(seq);
        metrics_ar.push(metric);
        payloads_ar.push(line);
    }

    let vx_struct = StructArray::try_new(
        FieldNames::from(["tenant_id", "ts", "seq", "metric", "payload"]),
        vec![
            tenants_vx.finish(),
            PrimitiveArray::new(ts_vx.freeze(), Validity::NonNullable).into_array(),
            PrimitiveArray::new(seqs_vx.freeze(), Validity::NonNullable).into_array(),
            PrimitiveArray::new(metrics_vx.freeze(), Validity::NonNullable).into_array(),
            payloads_vx.finish(),
        ],
        ZONE_ROWS,
        Validity::NonNullable,
    )?
    .into_array();

    let batch = RecordBatch::try_new(
        Arc::clone(arrow_schema),
        vec![
            Arc::new(StringViewArray::from(tenants_ar)),
            Arc::new(Int64Array::from(ts_ar)),
            Arc::new(Int64Array::from(seqs_ar)),
            Arc::new(Float64Array::from(metrics_ar)),
            Arc::new(StringViewArray::from(payloads_ar)),
        ],
    )?;

    Ok((batch, vx_struct))
}

async fn prepare_dual_workload(
    session: &VortexSession,
    dir: &Path,
    kind: WorkloadKind,
    disjoint_pct: usize,
    disjoint_per_run: usize,
) -> BenchResult<PreparedDualWorkload> {
    let slug = match kind {
        WorkloadKind::SingleI64 => "single_i64",
        WorkloadKind::CompositeTenantTs => "composite_tenant_ts",
    };
    let overlap_per_run = ZONES_PER_RUN - disjoint_per_run;
    let mut parquet_paths = Vec::with_capacity(NUM_RUNS);
    let mut vortex_paths = Vec::with_capacity(NUM_RUNS);
    let mut all_cached = true;

    for run_idx in 0..NUM_RUNS {
        let pq_path = dir.join(format!("sst_{slug}_disj{disjoint_pct}_r{run_idx}.parquet"));
        let vx_path = dir.join(format!("sst_{slug}_disj{disjoint_pct}_r{run_idx}.vortex"));
        if !pq_path.exists() || !vx_path.exists() {
            all_cached = false;
        }
        parquet_paths.push(pq_path);
        vortex_paths.push(vx_path);
    }

    if !all_cached {
        let arrow_schema = match kind {
            WorkloadKind::SingleI64 => single_arrow_file_schema(),
            WorkloadKind::CompositeTenantTs => composite_arrow_file_schema(),
        };

        for run_idx in 0..NUM_RUNS {
            let mut batches = Vec::with_capacity(ZONES_PER_RUN);
            let mut vx_chunks = Vec::with_capacity(ZONES_PER_RUN);

            for z in 0..disjoint_per_run {
                let global_slot = z * NUM_RUNS + run_idx;
                let (batch, vx_chunk) = match kind {
                    WorkloadKind::SingleI64 => {
                        let base_key = i64::try_from(global_slot).unwrap_or(0) * 100_000;
                        synthesize_single_zone(base_key, 2, run_idx, z, &arrow_schema)?
                    }
                    WorkloadKind::CompositeTenantTs => {
                        synthesize_composite_zone(Some(global_slot), 0, run_idx, z, &arrow_schema)?
                    }
                };
                batches.push(batch);
                vx_chunks.push(vx_chunk);
            }

            let hot_base_root = 50_000_000_i64;
            for oz in 0..overlap_per_run {
                let zone_idx = disjoint_per_run + oz;
                let (batch, vx_chunk) = match kind {
                    WorkloadKind::SingleI64 => {
                        let base_key = hot_base_root
                            + i64::try_from(oz * ZONE_ROWS * 2 + run_idx * 512).unwrap_or(0);
                        synthesize_single_zone(base_key, 2, run_idx, zone_idx, &arrow_schema)?
                    }
                    WorkloadKind::CompositeTenantTs => {
                        synthesize_composite_zone(None, oz, run_idx, zone_idx, &arrow_schema)?
                    }
                };
                batches.push(batch);
                vx_chunks.push(vx_chunk);
            }

            // Write Parquet SST with Zstd(3), 8,192-row row groups, page stats, and SortingColumn.
            let pq_file = File::create(&parquet_paths[run_idx])?;
            let pq_props = build_sst_parquet_props(kind)?;
            let mut pq_writer =
                ArrowWriter::try_new(pq_file, Arc::clone(&arrow_schema), Some(pq_props))?;
            for b in &batches {
                pq_writer.write(b)?;
                pq_writer.flush()?;
            }
            pq_writer.close()?;

            // Write Vortex SST with zone-isolated 8,192-row blocks (`ZonedLayout` + ALP/FSST/FoR).
            let dt = vx_chunks[0].dtype().clone();
            let stream =
                ArrayStreamAdapter::new(dt, futures::stream::iter(vx_chunks.into_iter().map(Ok)));
            let strategy = build_sst_vortex_strategy(session, ZONE_ROWS);
            let mut vx_file = tokio::fs::File::create(&vortex_paths[run_idx]).await?;
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut vx_file, stream)
                .await?;
        }
    }

    let mut parquet_sizes = Vec::with_capacity(NUM_RUNS);
    let mut total_parquet_bytes = 0_u64;
    for p in &parquet_paths {
        let len = std::fs::metadata(p)?.len();
        parquet_sizes.push(len);
        total_parquet_bytes = total_parquet_bytes.saturating_add(len);
    }

    let mut vortex_sizes = Vec::with_capacity(NUM_RUNS);
    let mut total_vortex_bytes = 0_u64;
    for p in &vortex_paths {
        let len = std::fs::metadata(p)?.len();
        vortex_sizes.push(len);
        total_vortex_bytes = total_vortex_bytes.saturating_add(len);
    }

    Ok(PreparedDualWorkload {
        kind,
        disjoint_pct,
        expected_disjoint_zones: disjoint_per_run * NUM_RUNS,
        parquet_paths,
        parquet_sizes,
        total_parquet_bytes,
        vortex_paths,
        vortex_sizes,
        total_vortex_bytes,
    })
}

fn build_df_lex_ordering(kind: WorkloadKind) -> BenchResult<LexOrdering> {
    let exprs = match kind {
        WorkloadKind::SingleI64 => vec![PhysicalSortExpr::new(
            Arc::new(Column::new("key", 0)),
            SortOptions {
                descending: false,
                nulls_first: false,
            },
        )],
        WorkloadKind::CompositeTenantTs => vec![
            PhysicalSortExpr::new(
                Arc::new(Column::new("tenant_id", 0)),
                SortOptions {
                    descending: false,
                    nulls_first: false,
                },
            ),
            PhysicalSortExpr::new(
                Arc::new(Column::new("ts", 1)),
                SortOptions {
                    descending: true,
                    nulls_first: true,
                },
            ),
        ],
    };
    LexOrdering::new(exprs).ok_or_else(|| "LexOrdering must be non-empty".into())
}

/// Vectorized streaming adjacent-key deduplicator implementing `LastWriteWins` on top of
/// `SortPreservingMergeExec(..., enable_round_robin_repartition = false)` when input SST
/// partitions are ordered newest -> oldest (`[sst_3, sst_2, sst_1, sst_0]`).
#[derive(Debug)]
struct SortedLwwDedupExec {
    input: Arc<dyn ExecutionPlan>,
    kind: WorkloadKind,
    cache: Arc<PlanProperties>,
}

impl SortedLwwDedupExec {
    fn new(input: Arc<dyn ExecutionPlan>, kind: WorkloadKind) -> Self {
        let schema = input.schema();
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self { input, kind, cache }
    }
}

impl DisplayAs for SortedLwwDedupExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SortedLwwDedupExec({:?})", self.kind)
    }
}

impl ExecutionPlan for SortedLwwDedupExec {
    fn name(&self) -> &'static str {
        "SortedLwwDedupExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "SortedLwwDedupExec expects 1 child".to_string(),
            ));
        }
        let child = children.swap_remove(0);
        Ok(Arc::new(Self::new(child, self.kind)))
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "SortedLwwDedupExec expects 1 child".to_string(),
            ));
        }
        let child = children.swap_remove(0);
        Ok(Arc::new(Self::new(child, self.kind)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let schema = self.input.schema();
        let upstream = self.input.execute(partition, context)?;
        let kind = self.kind;

        let stream = futures::stream::unfold(
            (
                upstream,
                Option::<i64>::None,
                Option::<(Vec<u8>, i64)>::None,
            ),
            move |(mut up, mut prev_i64, mut prev_comp)| async move {
                loop {
                    let next_item = up.next().await?;
                    let batch = match next_item {
                        Ok(b) => b,
                        Err(e) => return Some((Err(e), (up, prev_i64, prev_comp))),
                    };
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let filtered = match kind {
                        WorkloadKind::SingleI64 => dedup_single_i64_batch(batch, &mut prev_i64),
                        WorkloadKind::CompositeTenantTs => {
                            dedup_composite_batch(batch, &mut prev_comp)
                        }
                    };
                    match filtered {
                        Ok(Some(out_b)) => return Some((Ok(out_b), (up, prev_i64, prev_comp))),
                        Ok(None) => continue,
                        Err(e) => return Some((Err(e), (up, prev_i64, prev_comp))),
                    }
                }
            },
        );

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

fn dedup_single_i64_batch(
    batch: RecordBatch,
    prev_key: &mut Option<i64>,
) -> DFResult<Option<RecordBatch>> {
    let n = batch.num_rows();
    let keys = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| DataFusionError::Execution("expected Int64Array at col 0".to_string()))?;
    let vals = keys.values();

    let mut mask = BooleanBufferBuilder::new(n);
    let mut kept = 0usize;

    let keep0 = *prev_key != Some(vals[0]);
    mask.append(keep0);
    if keep0 {
        kept += 1;
    }
    for i in 1..n {
        let diff = vals[i] != vals[i - 1];
        mask.append(diff);
        if diff {
            kept += 1;
        }
    }
    *prev_key = Some(vals[n - 1]);

    if kept == 0 {
        return Ok(None);
    }
    if kept == n {
        return Ok(Some(batch));
    }
    let pred = BooleanArray::new(mask.finish(), None);
    let out = filter_record_batch(&batch, &pred)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
    Ok(Some(out))
}

fn dedup_composite_batch(
    batch: RecordBatch,
    prev_comp: &mut Option<(Vec<u8>, i64)>,
) -> DFResult<Option<RecordBatch>> {
    let n = batch.num_rows();
    let col0 = batch.column(0);
    let ts_arr = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| DataFusionError::Execution("expected Int64Array at col 1".to_string()))?;
    let ts_vals = ts_arr.values();

    let mut mask = BooleanBufferBuilder::new(n);
    let mut kept = 0usize;

    if let Some(sv) = col0.as_any().downcast_ref::<StringViewArray>() {
        let b0 = sv.value(0).as_bytes();
        let t0 = ts_vals[0];
        let keep0 = prev_comp
            .as_ref()
            .is_none_or(|(pb, pt)| *pt != t0 || pb.as_slice() != b0);
        mask.append(keep0);
        if keep0 {
            kept += 1;
        }
        for i in 1..n {
            let diff = ts_vals[i] != ts_vals[i - 1]
                || sv.value(i).as_bytes() != sv.value(i - 1).as_bytes();
            mask.append(diff);
            if diff {
                kept += 1;
            }
        }
        *prev_comp = Some((sv.value(n - 1).as_bytes().to_vec(), ts_vals[n - 1]));
    } else if let Some(sa) = col0.as_any().downcast_ref::<StringArray>() {
        let b0 = sa.value(0).as_bytes();
        let t0 = ts_vals[0];
        let keep0 = prev_comp
            .as_ref()
            .is_none_or(|(pb, pt)| *pt != t0 || pb.as_slice() != b0);
        mask.append(keep0);
        if keep0 {
            kept += 1;
        }
        for i in 1..n {
            let diff = ts_vals[i] != ts_vals[i - 1]
                || sa.value(i).as_bytes() != sa.value(i - 1).as_bytes();
            mask.append(diff);
            if diff {
                kept += 1;
            }
        }
        *prev_comp = Some((sa.value(n - 1).as_bytes().to_vec(), ts_vals[n - 1]));
    } else {
        return Err(DataFusionError::Execution(
            "expected StringViewArray or StringArray at col 0".to_string(),
        ));
    }

    if kept == 0 {
        return Ok(None);
    }
    if kept == n {
        return Ok(Some(batch));
    }
    let pred = BooleanArray::new(mask.finish(), None);
    let out = filter_record_batch(&batch, &pred)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
    Ok(Some(out))
}

/// Compactor 1: DataFusion 56 + Parquet (`DataSourceExec(ParquetSource)` ->
/// `SortPreservingMergeExec` -> [streaming `SortedLwwDedupExec`] -> `DataSinkExec(ParquetSink)`).
async fn bench_datafusion_parquet(
    ctx: &SessionContext,
    wl: &PreparedDualWorkload,
    policy: MergePolicy,
    out_path: &Path,
    iters: usize,
) -> BenchResult<CompactionSample> {
    let schema = match wl.kind {
        WorkloadKind::SingleI64 => single_arrow_file_schema(),
        WorkloadKind::CompositeTenantTs => composite_arrow_file_schema(),
    };
    let lex_ordering = build_df_lex_ordering(wl.kind)?;
    let sorting_cols = match wl.kind {
        WorkloadKind::SingleI64 => vec![SortingColumn {
            column_idx: 0,
            descending: false,
            nulls_first: false,
        }],
        WorkloadKind::CompositeTenantTs => vec![
            SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: false,
            },
            SortingColumn {
                column_idx: 1,
                descending: true,
                nulls_first: true,
            },
        ],
    };

    // Order file groups chronologically `[0, 1, 2, 3]` for `KeepAll`, or newest-first `[3, 2, 1, 0]`
    // for `LastWriteWins` so `SortPreservingMergeExec(enable_round_robin_repartition = false)`
    // places newest-run ties first before `SortedLwwDedupExec`.
    let run_order: [usize; NUM_RUNS] = match policy {
        MergePolicy::LastWriteWins => [3, 2, 1, 0],
        MergePolicy::KeepAll | MergePolicy::Combine => [0, 1, 2, 3],
    };

    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        if out_path.exists() {
            std::fs::remove_file(out_path)?;
        }
        let t0 = Instant::now();

        let mut file_groups = Vec::with_capacity(NUM_RUNS);
        for &r_idx in &run_order {
            let loc = ObjPath::from_filesystem_path(&wl.parquet_paths[r_idx])?;
            let meta = ObjectMeta {
                location: loc,
                last_modified: Default::default(),
                size: wl.parquet_sizes[r_idx],
                e_tag: None,
                version: None,
            };
            file_groups.push(FileGroup::new(vec![PartitionedFile::new_from_meta(meta)]));
        }

        let mut read_pq_opts = TableParquetOptions::default();
        read_pq_opts.global.schema_force_view_types = true;
        let pq_source = Arc::new(
            ParquetSource::new(Arc::clone(&schema)).with_table_parquet_options(read_pq_opts),
        );
        let scan_cfg = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), pq_source)
            .with_file_groups(file_groups)
            .with_output_ordering(vec![lex_ordering.clone()])
            .with_batch_size(Some(ZONE_ROWS))
            .build();
        let scan_exec: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(scan_cfg);

        let spm_exec: Arc<dyn ExecutionPlan> = Arc::new(
            SortPreservingMergeExec::new(lex_ordering.clone(), scan_exec)
                .with_round_robin_repartition(false),
        );

        let merged_input: Arc<dyn ExecutionPlan> = match policy {
            MergePolicy::LastWriteWins => Arc::new(SortedLwwDedupExec::new(spm_exec, wl.kind)),
            MergePolicy::KeepAll | MergePolicy::Combine => spm_exec,
        };

        let out_url = ListingTableUrl::parse(out_path.to_string_lossy().as_ref())?;
        let sink_cfg = FileSinkConfig {
            original_url: out_path.to_string_lossy().into_owned(),
            object_store_url: ObjectStoreUrl::local_filesystem(),
            file_group: FileGroup::default(),
            table_paths: vec![out_url],
            output_schema: Arc::clone(&schema),
            table_partition_cols: Vec::new(),
            insert_op: InsertOp::Overwrite,
            keep_partition_by_columns: false,
            file_extension: "parquet".to_string(),
            file_output_mode: FileOutputMode::SingleFile,
        };

        let mut write_pq_opts = TableParquetOptions::default();
        write_pq_opts.global.compression = Some("zstd(3)".parse()?);
        write_pq_opts.global.max_row_group_size = ZONE_ROWS;
        write_pq_opts.global.statistics_enabled = Some("page".parse()?);
        let pq_sink = Arc::new(
            ParquetSink::new(sink_cfg, write_pq_opts)
                .with_sorting_columns(Some(sorting_cols.clone())),
        );
        let sink_exec: Arc<dyn ExecutionPlan> =
            Arc::new(DataSinkExec::new(merged_input, pq_sink, None));

        let _ = collect(sink_exec, ctx.task_ctx()).await?;

        let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let out_len = std::fs::metadata(out_path)?.len();
        if iter > 0 {
            let secs = (wall_ms / 1000.0).max(1e-6);
            samples.push(CompactionSample {
                wall_ms,
                input_mib_per_s: bytes_to_mib(wl.total_parquet_bytes) / secs,
                rows_per_sec_m: (total_input_rows() / secs) / 1_000_000.0,
                passthrough_zones: 0,
                passthrough_bytes: 0,
                output_bytes: out_len,
            });
        }
    }

    samples.sort_by(|a, b| a.wall_ms.total_cmp(&b.wall_ms));
    Ok(samples[samples.len() / 2])
}

/// Compactor 2: ScanDAL `Merge` (`Merge<i64>` zero-copy `&[i64]` fast path or
/// `Merge<RowKey>` `vortex-row` composite path) + [`VortexPassthroughWriter`].
async fn bench_scandal_vortex_passthrough(
    session: &VortexSession,
    wl: &PreparedDualWorkload,
    policy: MergePolicy,
    out_path: &Path,
    iters: usize,
) -> BenchResult<CompactionSample> {
    let composite_spec = CompositeKeySpec::try_new(vec![
        SortKeyColumn::new(FieldId(0), SortOrder::ascending_sql()),
        SortKeyColumn::new(
            FieldId(1),
            SortOrder {
                direction: SortDirection::Descending,
                nulls: NullsOrder::First,
                null_eq: true,
                nan_eq: true,
            },
        ),
    ])?;
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        let t0 = Instant::now();
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let driver = LocalFileDriver::new();

        let mut oids = Vec::with_capacity(NUM_RUNS);
        let mut specs = Vec::with_capacity(NUM_RUNS);
        for i in 0..NUM_RUNS {
            let spec = ObjectSpec::new(
                ObjectIdentity::unique(wl.vortex_paths[i].to_string_lossy().as_ref()),
                128,
                None,
                Some(wl.vortex_sizes[i]),
            );
            let oid = scheduler.register(spec.clone());
            driver.register_file(oid, &wl.vortex_paths[i])?;
            oids.push(oid);
            specs.push(spec);
        }

        let open_scope = scheduler.scope();
        let mut sessions: Vec<_> = (0..NUM_RUNS)
            .map(|_| scheduler.session(&open_scope))
            .collect();
        let merge_runs = {
            let mut futs = Vec::with_capacity(NUM_RUNS);
            for (i, io_sess) in sessions.iter_mut().enumerate() {
                let oid = oids[i];
                let spec = &specs[i];
                let vx_s = session.clone();
                let sched_r = &scheduler;
                let scope_r = &open_scope;
                futs.push(Box::pin(async move {
                    let mut io_cx = IoCx::new(sched_r, io_sess, Some(scope_r));
                    let node = VortexFileNode::open(spec, vx_s.clone(), &mut io_cx).await?;
                    let request = full_request(node.dtype())?.with_tuning(ScanTuning {
                        target_morsel_rows: Some(ZONE_ROWS as u64),
                        ..ScanTuning::default()
                    });
                    let plan = node.expand(&request, &mut io_cx).await?;
                    Ok::<VortexMergeRun, vortex_error::VortexError>(VortexMergeRun {
                        footer: node.footer().clone(),
                        plan,
                        object_id: oid,
                        session: vx_s,
                    })
                }));
            }
            let mut resolved: Vec<Option<VortexMergeRun>> = (0..NUM_RUNS).map(|_| None).collect();
            loop {
                let mut all_done = true;
                for (i, fut) in futs.iter_mut().enumerate() {
                    if resolved[i].is_some() {
                        continue;
                    }
                    let step = poll_fn(|cx| match fut.as_mut().poll(cx) {
                        Poll::Ready(r) => Poll::Ready(Some(r)),
                        Poll::Pending => Poll::Ready(None),
                    })
                    .await;
                    if let Some(res) = step {
                        resolved[i] = Some(res?);
                    } else {
                        all_done = false;
                    }
                }
                if all_done {
                    break;
                }
                driver.drive_async(&scheduler, 64).await;
            }
            resolved.into_iter().flatten().collect::<Vec<_>>()
        };

        let pt_sources: Vec<PassthroughRunSource> =
            merge_runs.iter().map(PassthroughRunSource::from).collect();
        let dtype = pt_sources[0].footer.dtype().clone();
        let writer = VortexPassthroughWriter::try_with_zone_block_rows(
            session.clone(),
            pt_sources,
            dtype,
            ZONE_ROWS,
        )?;
        let out_file = tokio::fs::File::create(out_path).await?;

        let write_stats = match wl.kind {
            WorkloadKind::SingleI64 => {
                let mut merge = Merge::<i64>::open_vortex_runs(
                    merge_runs,
                    FieldId(0),
                    ColMask::all(),
                    SortOrder::ascending_sql(),
                    policy,
                    Arc::clone(&scheduler),
                )?
                .with_combine_mode(CombineMode::SumNumeric);
                writer
                    .compact(&mut merge, &scheduler, &driver, out_file)
                    .await?
                    .write_stats
            }
            WorkloadKind::CompositeTenantTs => {
                let mut merge = Merge::<RowKey>::open_vortex_composite_runs(
                    merge_runs,
                    composite_spec.clone(),
                    ColMask::all(),
                    policy,
                    Arc::clone(&scheduler),
                )?
                .with_combine_mode(CombineMode::SumNumeric);
                writer
                    .compact(&mut merge, &scheduler, &driver, out_file)
                    .await?
                    .write_stats
            }
        };

        let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
        if iter > 0 {
            let secs = (wall_ms / 1000.0).max(1e-6);
            samples.push(CompactionSample {
                wall_ms,
                input_mib_per_s: bytes_to_mib(wl.total_vortex_bytes) / secs,
                rows_per_sec_m: (total_input_rows() / secs) / 1_000_000.0,
                passthrough_zones: write_stats.passthrough_zones,
                passthrough_bytes: write_stats.passthrough_bytes_copied,
                output_bytes: write_stats.output_bytes,
            });
        }
    }

    samples.sort_by(|a, b| a.wall_ms.total_cmp(&b.wall_ms));
    Ok(samples[samples.len() / 2])
}

async fn verify_cross_engine_parity(
    session: &VortexSession,
    kind: WorkloadKind,
    parquet_path: &Path,
    vortex_path: &Path,
    policy_label: &str,
    disjoint_pct: usize,
) -> BenchResult {
    let pq_digest = compute_parquet_digest(parquet_path, kind)?;
    let vx_digest = compute_vortex_digest(session, vortex_path, kind).await?;
    if pq_digest.count == 0 {
        return Err(format!(
            "[{kind:?} {policy_label} {disjoint_pct}%] compacted Parquet output was empty!"
        )
        .into());
    }
    if pq_digest != vx_digest {
        return Err(format!(
            "[{kind:?} {policy_label} {disjoint_pct}%] DataFusion+Parquet vs ScanDAL+Vortex parity mismatch!\n  df_parquet:     {pq_digest:?}\n  scandal_vortex: {vx_digest:?}"
        )
        .into());
    }
    Ok(())
}

fn compute_parquet_digest(path: &Path, kind: WorkloadKind) -> BenchResult<RowDigest> {
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?
        .with_batch_size(ZONE_ROWS)
        .build()?;
    let mut digest = RowDigest::new();

    match kind {
        WorkloadKind::SingleI64 => {
            let mut prev_key: Option<i64> = None;
            for batch_res in reader {
                let batch = batch_res?;
                let keys = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("Parquet col 0 not Int64Array")?;
                let seqs = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("Parquet col 1 not Int64Array")?;
                let metrics = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or("Parquet col 2 not Float64Array")?;
                let p_col = batch.column(3);

                for i in 0..batch.num_rows() {
                    let k = keys.value(i);
                    if let Some(pk) = prev_key
                        && k < pk
                    {
                        return Err(format!(
                            "Parquet compacted output violated key ASC: {k} < {pk}"
                        )
                        .into());
                    }
                    prev_key = Some(k);
                    let payload = arrow_str_bytes(p_col.as_ref(), i)?;
                    digest.feed_single_row(k, seqs.value(i), metrics.value(i), payload);
                }
            }
        }
        WorkloadKind::CompositeTenantTs => {
            let mut prev_key: Option<(Vec<u8>, i64)> = None;
            for batch_res in reader {
                let batch = batch_res?;
                let t_col = batch.column(0);
                let ts_arr = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("Parquet col 1 not Int64Array")?;
                let seqs = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("Parquet col 2 not Int64Array")?;
                let metrics = batch
                    .column(3)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or("Parquet col 3 not Float64Array")?;
                let p_col = batch.column(4);

                for i in 0..batch.num_rows() {
                    let tenant = arrow_str_bytes(t_col.as_ref(), i)?;
                    let ts = ts_arr.value(i);
                    if let Some((ref pt, pts)) = prev_key
                        && (tenant < pt.as_slice() || (tenant == pt.as_slice() && ts > pts))
                    {
                        return Err(
                            "Parquet compacted output violated (tenant_id ASC, ts DESC)".into()
                        );
                    }
                    prev_key = Some((tenant.to_vec(), ts));
                    let payload = arrow_str_bytes(p_col.as_ref(), i)?;
                    digest.feed_composite_row(tenant, ts, seqs.value(i), metrics.value(i), payload);
                }
            }
        }
    }

    Ok(digest)
}

fn arrow_str_bytes(col: &dyn Array, row: usize) -> BenchResult<&[u8]> {
    if let Some(sv) = col.as_any().downcast_ref::<StringViewArray>() {
        Ok(sv.value(row).as_bytes())
    } else if let Some(sa) = col.as_any().downcast_ref::<StringArray>() {
        Ok(sa.value(row).as_bytes())
    } else {
        Err("expected StringViewArray or StringArray".into())
    }
}

async fn compute_vortex_digest(
    session: &VortexSession,
    path: &Path,
    kind: WorkloadKind,
) -> BenchResult<RowDigest> {
    let vxf = session.open_options().open_path(path).await?;
    let chunks: Vec<ArrayRef> = vxf.scan()?.into_array_stream()?.try_collect().await?;
    let mut ctx = session.create_execution_ctx();
    let mut digest = RowDigest::new();

    match kind {
        WorkloadKind::SingleI64 => {
            let mut prev_key: Option<i64> = None;
            for chunk in chunks {
                let canon = chunk.execute::<Canonical>(&mut ctx)?.into_array();
                digest_vortex_single_chunk(&canon, &mut ctx, &mut prev_key, &mut digest)?;
            }
        }
        WorkloadKind::CompositeTenantTs => {
            let mut prev_key: Option<(Vec<u8>, i64)> = None;
            for chunk in chunks {
                let canon = chunk.execute::<Canonical>(&mut ctx)?.into_array();
                digest_vortex_composite_chunk(&canon, &mut ctx, &mut prev_key, &mut digest)?;
            }
        }
    }

    Ok(digest)
}

fn digest_vortex_single_chunk(
    canon: &ArrayRef,
    ctx: &mut ExecutionCtx,
    prev_key: &mut Option<i64>,
    digest: &mut RowDigest,
) -> BenchResult {
    let st = canon.clone().execute::<StructArray>(ctx)?;
    let keys = st
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let seqs = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let metrics = st
        .unmasked_field(2)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let payloads = st
        .unmasked_field(3)
        .clone()
        .execute::<VarBinViewArray>(ctx)?;

    let ks = keys.as_slice::<i64>();
    let ss = seqs.as_slice::<i64>();
    let ms = metrics.as_slice::<f64>();
    for i in 0..st.len() {
        let k = ks[i];
        if let Some(pk) = *prev_key
            && k < pk
        {
            return Err(format!("Vortex compacted output violated key ASC: {k} < {pk}").into());
        }
        *prev_key = Some(k);
        digest.feed_single_row(k, ss[i], ms[i], payloads.bytes_at(i).as_slice());
    }
    Ok(())
}

fn digest_vortex_composite_chunk(
    canon: &ArrayRef,
    ctx: &mut ExecutionCtx,
    prev_key: &mut Option<(Vec<u8>, i64)>,
    digest: &mut RowDigest,
) -> BenchResult {
    let st = canon.clone().execute::<StructArray>(ctx)?;
    let tenants = st
        .unmasked_field(0)
        .clone()
        .execute::<VarBinViewArray>(ctx)?;
    let ts_arr = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let seqs = st
        .unmasked_field(2)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let metrics = st
        .unmasked_field(3)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let payloads = st
        .unmasked_field(4)
        .clone()
        .execute::<VarBinViewArray>(ctx)?;

    let ts_s = ts_arr.as_slice::<i64>();
    let ss = seqs.as_slice::<i64>();
    let ms = metrics.as_slice::<f64>();
    for i in 0..st.len() {
        let tenant_buf = tenants.bytes_at(i);
        let tenant = tenant_buf.as_slice();
        let ts = ts_s[i];
        if let Some((pt, pts)) = prev_key
            && (tenant < pt.as_slice() || (tenant == pt.as_slice() && ts > *pts))
        {
            return Err("Vortex compacted output violated (tenant_id ASC, ts DESC)".into());
        }
        *prev_key = Some((tenant.to_vec(), ts));
        digest.feed_composite_row(tenant, ts, ss[i], ms[i], payloads.bytes_at(i).as_slice());
    }
    Ok(())
}
