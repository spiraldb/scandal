//! Wave 16A — Opt-In DataFusion `PhysicalOptimizerRule`s Benchmark (`register_scandal_rules`):
//!
//! Benchmarks all four opt-in `scandal-datafusion` physical optimizer rules cleanly separated from
//! standard TPC-H runs on `6,000,004`-row `lineitem` (`SF=1.0`) and `200,000`-row `nested_events`,
//! comparing `df-parquet`, default `ScandalTableProvider` (no custom rules), and
//! `ScandalTableProvider + register_scandal_rules` across both **Local NVMe (`pread`)** and
//! **Simulated Cloud S3 (`s3_50ms`: `50 ms` TTFB, `100 MiB/s`, fair `object_store::coalesce_ranges`)**:
//!
//! 1. `Q1_AggPush` (`AggregatePushdownRule` -> `ScandalAggExec`):
//!    `SELECT COUNT(*), MIN(l_orderkey), MAX(l_orderkey), ROUND(SUM(l_quantity), 2) FROM lineitem WHERE l_orderkey >= 1000000`
//! 2. `Q2_TopKZone` (`TopKZoneOrderRule` -> best-first zone order + TopK `DynamicFilter` early prune):
//!    `SELECT l_orderkey, ROUND(l_extendedprice, 2) FROM lineitem ORDER BY l_orderkey DESC LIMIT 20`
//! 3. `Q3_SortedSemi` (`SortedProbeJoinRule` -> `ScandalSortedProbeExec(MatchMode::Include)`):
//!    `SELECT l_orderkey, ROUND(l_extendedprice, 2) FROM lineitem WHERE l_orderkey IN (SELECT p_orderkey FROM probe_keys_32) ORDER BY l_orderkey`
//! 4. `Q4_SortedAnti` (`SortedProbeJoinRule` -> `ScandalSortedProbeExec(MatchMode::Exclude)`):
//!    `SELECT COUNT(*), ROUND(SUM(l_extendedprice), 2) FROM lineitem WHERE l_orderkey NOT IN (SELECT p_orderkey FROM probe_keys_32)`
//! 5. `Q5_NestedProj` (`NestedFieldProjectionRule` -> nested `FieldMask` leaf pruning + zero-I/O sibling pad):
//!    `SELECT COUNT(user['address']['zip']), SUM(CAST(user['address']['zip'] AS BIGINT)) FROM nested_events`
//!
//! CLI flags: `--nvme-iters N` (default `3`), `--s3-iters N` (default `1`), `--only nvme|s3`.

use std::any::Any;
use std::fmt;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{
    Int32Array, Int64Array, RecordBatch, StringArray, StructArray as ArrowStructArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use async_trait::async_trait;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::MemTable;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::BoxStream;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::plan::SortOrder;
use scandal_bench::tpch_gen::SqlDatasetGen;
use scandal_bench::{ThrottledMetrics, ThrottledObjectStore};
use scandal_datafusion::{
    IoPumpMode, ScandalAggExec, ScandalExec, ScandalFormat, ScandalObjectEntry,
    ScandalSortedProbeExec, ScandalTableConfig, ScandalTableProvider, default_scandal_session,
    register_scandal_rules,
};
use vortex_array::IntoArray;
use vortex_array::arrays::ChunkedArray;
use vortex_arrow::ArrowSessionExt;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const S3_TTFB: Duration = Duration::from_millis(50);
const S3_BW_BYTES_PER_SEC: u64 = 100 * 1024 * 1024;
const NESTED_ROWS: usize = 200_000;
const NESTED_CHUNK_ROWS: usize = 25_000;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum StorageTier {
    Nvme,
    S350ms,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum EngineKind {
    DfParquet,
    ScandalPqDefault,
    ScandalPqRules,
    ScandalVxDefault,
    ScandalVxRules,
}

impl EngineKind {
    const ALL: [Self; 5] = [
        Self::DfParquet,
        Self::ScandalPqDefault,
        Self::ScandalPqRules,
        Self::ScandalVxDefault,
        Self::ScandalVxRules,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::DfParquet => "df-parquet",
            Self::ScandalPqDefault => "scandal-pq(default)",
            Self::ScandalPqRules => "scandal-pq(+rules)",
            Self::ScandalVxDefault => "scandal-vx(default)",
            Self::ScandalVxRules => "scandal-vx(+rules)",
        }
    }

    const fn uses_rules(self) -> bool {
        matches!(self, Self::ScandalPqRules | Self::ScandalVxRules)
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum ExpectedRuleKind {
    AggPushdown,
    TopKZoneOrder,
    SortedProbeJoin,
    NestedFieldProj,
}

struct BenchQuery {
    id: &'static str,
    rule_name: &'static str,
    expected_rule: ExpectedRuleKind,
    sql: &'static str,
    ordered: bool,
}

const QUERIES: [BenchQuery; 5] = [
    BenchQuery {
        id: "Q1_AggPush",
        rule_name: "AggregatePushdownRule",
        expected_rule: ExpectedRuleKind::AggPushdown,
        sql: "SELECT COUNT(*), COUNT(l_shipdate), MIN(l_orderkey), MAX(l_orderkey), \
                     MIN(l_linenumber), MAX(l_shipdate) \
              FROM lineitem WHERE l_orderkey >= 1000000",
        ordered: true,
    },
    BenchQuery {
        id: "Q2_TopKZone",
        rule_name: "TopKZoneOrderRule",
        expected_rule: ExpectedRuleKind::TopKZoneOrder,
        sql: "SELECT l_orderkey, l_linenumber, l_extendedprice \
              FROM lineitem ORDER BY l_orderkey DESC, l_linenumber ASC LIMIT 20",
        ordered: true,
    },
    BenchQuery {
        id: "Q3_SortedSemi",
        rule_name: "SortedProbeJoinRule(Semi)",
        expected_rule: ExpectedRuleKind::SortedProbeJoin,
        sql: "SELECT l_orderkey, l_linenumber, l_extendedprice \
              FROM lineitem \
              WHERE l_orderkey IN (SELECT p_orderkey FROM probe_keys_32) \
              ORDER BY l_orderkey, l_linenumber",
        ordered: true,
    },
    BenchQuery {
        id: "Q4_SortedAnti",
        rule_name: "SortedProbeJoinRule(Anti)",
        expected_rule: ExpectedRuleKind::SortedProbeJoin,
        sql: "SELECT COUNT(*), SUM(l_extendedprice) \
              FROM lineitem \
              WHERE l_orderkey NOT IN (SELECT p_orderkey FROM probe_keys_32)",
        ordered: true,
    },
    BenchQuery {
        id: "Q5_NestedProj",
        rule_name: "NestedFieldProjectionRule",
        expected_rule: ExpectedRuleKind::NestedFieldProj,
        sql: "SELECT COUNT(user['address']['zip']), SUM(CAST(user['address']['zip'] AS BIGINT)) \
              FROM nested_events",
        ordered: true,
    },
];

/// Toggleable S3 simulation store: unthrottled during metadata registration, throttled (`50ms` TTFB,
/// `100 MiB/s`, inheriting `object_store`'s fair `coalesce_ranges` `get_ranges`) during timed runs.
#[derive(Debug)]
struct BenchS3Store {
    raw: Arc<dyn ObjectStore>,
    throttled: ThrottledObjectStore,
    enabled: AtomicBool,
}

impl BenchS3Store {
    fn new(raw: Arc<dyn ObjectStore>) -> Self {
        let throttled = ThrottledObjectStore::new(Arc::clone(&raw), S3_TTFB, S3_BW_BYTES_PER_SEC);
        Self {
            raw,
            throttled,
            enabled: AtomicBool::new(false),
        }
    }

    fn set_throttled(&self, active: bool) {
        self.enabled.store(active, Ordering::Release);
    }

    fn reset_metrics(&self) {
        self.throttled.reset_metrics();
    }

    fn metrics(&self) -> ThrottledMetrics {
        self.throttled.metrics()
    }
}

impl fmt::Display for BenchS3Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BenchS3Store")
    }
}

#[async_trait]
impl ObjectStore for BenchS3Store {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.raw.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.raw.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if self.enabled.load(Ordering::Acquire) {
            self.throttled.get_opts(location, options).await
        } else {
            self.raw.get_opts(location, options).await
        }
    }

    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.raw.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<ListResult> {
        self.raw.list_with_delimiter(prefix).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjPath>> {
        self.raw.delete_stream(locations)
    }

    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.raw.copy_opts(from, to, options).await
    }
}

#[derive(Clone, Debug)]
struct NestedTablePaths {
    parquet_path: PathBuf,
    vortex_path: PathBuf,
}

#[derive(Copy, Clone, Debug, Default)]
struct QueryRunStats {
    median_ms: f64,
    gets: u64,
    bytes: u64,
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

fn build_probe_keys_batch() -> BenchResult<RecordBatch> {
    // 32 existing `l_orderkey`s (`4 * ord_i + 1`) across 8 sparse clusters spanning `[4_001 ..= 5_884_013]`.
    let mut keys = Vec::with_capacity(32);
    for cluster in 0..8_usize {
        let base_ord = 1_000 + cluster * 210_000;
        for step in 0..4_usize {
            let ord_i = base_ord + step;
            keys.push((ord_i as i64) * 4 + 1);
        }
    }
    let schema = Arc::new(Schema::new(vec![Field::new(
        "p_orderkey",
        DataType::Int64,
        false,
    )]));
    Ok(RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(keys))],
    )?)
}

fn build_nested_events_chunk(start_row: usize, end_row: usize) -> BenchResult<RecordBatch> {
    let n = end_row - start_row;
    let addr_fields: Fields = vec![
        Field::new("zip", DataType::Int32, true),
        Field::new("street", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, true),
    ]
    .into();
    let user_fields: Fields = vec![
        Field::new("address", DataType::Struct(addr_fields.clone()), true),
        Field::new("bio", DataType::Utf8, true),
    ]
    .into();
    let schema = Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Int64, false),
        Field::new("user", DataType::Struct(user_fields.clone()), true),
        Field::new("payload", DataType::Utf8, false),
    ]));

    let mut event_ids = Vec::with_capacity(n);
    let mut zips = Vec::with_capacity(n);
    let mut streets = Vec::with_capacity(n);
    let mut cities = Vec::with_capacity(n);
    let mut bios = Vec::with_capacity(n);
    let mut payloads = Vec::with_capacity(n);
    let mut user_valid = Vec::with_capacity(n);
    let mut addr_valid = Vec::with_capacity(n);

    for i in start_row..end_row {
        event_ids.push(i as i64);
        user_valid.push(i % 29 != 0);
        addr_valid.push(i % 19 != 0);
        if i % 23 == 0 {
            zips.push(None);
        } else {
            zips.push(Some(10_000 + i32::try_from((i * 73) % 90_000).unwrap_or(0)));
        }
        let h = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        streets.push(format!("st_{i:06}_{h:016x}_{:016x}_ave", h.rotate_left(17),));
        if i % 31 == 0 {
            cities.push(None);
        } else {
            cities.push(Some(format!(
                "city_{:03}_{:016x}_district",
                i % 500,
                h ^ 0xA5A5_5A5A_F0F0_0F0F,
            )));
        }
        if i % 17 == 0 {
            bios.push(None);
        } else {
            let hb = h ^ 0x1234_5678_9ABC_DEF0;
            bios.push(Some(format!(
                "bio_{i:06}_{hb:016x}_{:016x}_member_profile",
                hb.rotate_left(29),
            )));
        }
        let hp = h ^ 0xDEAD_BEEF_CAFE_BABE;
        payloads.push(format!(
            "evt_{i:06}_{hp:016x}_{:016x}_telemetry_payload",
            hp.rotate_left(41),
        ));
    }

    let addr_arr = ArrowStructArray::try_new(
        addr_fields,
        vec![
            Arc::new(Int32Array::from(zips)),
            Arc::new(StringArray::from(streets)),
            Arc::new(StringArray::from(cities)),
        ],
        Some(NullBuffer::from(addr_valid)),
    )?;
    let user_arr = ArrowStructArray::try_new(
        user_fields,
        vec![Arc::new(addr_arr), Arc::new(StringArray::from(bios))],
        Some(NullBuffer::from(user_valid)),
    )?;
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(event_ids)),
            Arc::new(user_arr),
            Arc::new(StringArray::from(payloads)),
        ],
    )?)
}

fn ensure_nested_events_dataset(
    base_cache_dir: &Path,
    vx_session: &VortexSession,
    rt: &tokio::runtime::Runtime,
) -> BenchResult<NestedTablePaths> {
    let dir = base_cache_dir.join("nested_opt_v1");
    std::fs::create_dir_all(&dir)?;
    let pq_path = dir.join("nested_events.parquet");
    let vx_path = dir.join("nested_events.vortex");
    if pq_path.exists() && vx_path.exists() {
        return Ok(NestedTablePaths {
            parquet_path: pq_path,
            vortex_path: vx_path,
        });
    }

    let num_chunks = NESTED_ROWS.div_ceil(NESTED_CHUNK_ROWS);
    let mut batches = Vec::with_capacity(num_chunks);
    for c in 0..num_chunks {
        let lo = c * NESTED_CHUNK_ROWS;
        let hi = (lo + NESTED_CHUNK_ROWS).min(NESTED_ROWS);
        batches.push(build_nested_events_chunk(lo, hi)?);
    }

    if !pq_path.exists() {
        let tmp_pq = dir.join("nested_events.parquet.tmp");
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_max_row_group_row_count(Some(NESTED_CHUNK_ROWS))
            .set_data_page_row_count_limit(8_192)
            .build();
        let file = File::create(&tmp_pq)?;
        let mut writer = ArrowWriter::try_new(file, batches[0].schema(), Some(props))?;
        for b in &batches {
            writer.write(b)?;
        }
        writer.close()?;
        std::fs::rename(&tmp_pq, &pq_path)?;
    }

    if !vx_path.exists() {
        let tmp_vx = dir.join("nested_events.vortex.tmp");
        let root_field = Field::new_struct("root", batches[0].schema().fields().clone(), false);
        let mut vx_chunks = Vec::with_capacity(batches.len());
        for b in &batches {
            let st_arrow: arrow_array::ArrayRef = Arc::new(ArrowStructArray::from(b.clone()));
            vx_chunks.push(vx_session.arrow().from_arrow_array(st_arrow, &root_field)?);
        }
        let chunked = ChunkedArray::try_new(vx_chunks, vx_chunks_dtype(&batches[0], vx_session)?)?
            .into_array();
        let sess = vx_session.clone();
        let tmp_vx_c = tmp_vx.clone();
        rt.block_on(async move {
            let strategy = WriteStrategyBuilder::from_session(&sess)
                .with_row_block_size(8_192)
                .build();
            let mut tokio_file = tokio::fs::File::create(&tmp_vx_c).await?;
            sess.write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut tokio_file, chunked.to_array_stream())
                .await?;
            tokio::io::AsyncWriteExt::flush(&mut tokio_file).await?;
            Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
        })?;
        std::fs::rename(&tmp_vx, &vx_path)?;
    }

    Ok(NestedTablePaths {
        parquet_path: pq_path,
        vortex_path: vx_path,
    })
}

fn vx_chunks_dtype(
    sample: &RecordBatch,
    vx_session: &VortexSession,
) -> BenchResult<vortex_array::dtype::DType> {
    Ok(vx_session
        .arrow()
        .from_arrow_schema(sample.schema().as_ref())?)
}

fn rel_obj_path(file_path: &Path, abs_cache_dir: &Path) -> BenchResult<ObjPath> {
    let rel = file_path.strip_prefix(abs_cache_dir)?;
    let rel_slash = rel.to_string_lossy().replace('\\', "/");
    Ok(ObjPath::from(rel_slash.as_str()))
}

#[expect(clippy::too_many_arguments)]
async fn build_engine_ctx(
    engine: EngineKind,
    tier: StorageTier,
    abs_cache_dir: &Path,
    lineitem_pq: &Path,
    lineitem_vx: &Path,
    nested: &NestedTablePaths,
    probe_keys: &RecordBatch,
    vx_session: &VortexSession,
) -> BenchResult<(SessionContext, Option<Arc<BenchS3Store>>)> {
    let df_cfg = SessionConfig::new().with_target_partitions(8);
    let mut state_builder = SessionStateBuilder::new()
        .with_config(df_cfg)
        .with_default_features();
    if engine.uses_rules() {
        state_builder = register_scandal_rules(state_builder);
    }
    let ctx = SessionContext::new_with_state(state_builder.build());

    let s3_store = if tier == StorageTier::S350ms {
        let prefix_fs: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(abs_cache_dir)?);
        let store = Arc::new(BenchS3Store::new(prefix_fs));
        let s3_url = ObjectStoreUrl::parse("s3://bench")?;
        ctx.runtime_env()
            .register_object_store(s3_url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        Some(store)
    } else {
        None
    };

    let mem_probe = MemTable::try_new(probe_keys.schema(), vec![vec![probe_keys.clone()]])?;
    ctx.register_table("probe_keys_32", Arc::new(mem_probe))?;

    match engine {
        EngineKind::DfParquet => {
            for (name, pq_path) in [
                ("lineitem", lineitem_pq),
                ("nested_events", nested.parquet_path.as_path()),
            ] {
                let url_str = match tier {
                    StorageTier::Nvme => format!("file://{}", pq_path.display()),
                    StorageTier::S350ms => {
                        let rel = rel_obj_path(pq_path, abs_cache_dir)?;
                        format!("s3://bench/{rel}")
                    }
                };
                let table_url = ListingTableUrl::parse(&url_str)?;
                let format = Arc::new(
                    ParquetFormat::default()
                        .with_enable_pruning(true)
                        .with_skip_metadata(true),
                );
                let opts = ListingOptions::new(format);
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(opts)
                    .infer_schema(&ctx.state())
                    .await?;
                ctx.register_table(name, Arc::new(ListingTable::try_new(lcfg)?))?;
            }
        }
        EngineKind::ScandalPqDefault
        | EngineKind::ScandalPqRules
        | EngineKind::ScandalVxDefault
        | EngineKind::ScandalVxRules => {
            let (fmt, li_path, ne_path) = match engine {
                EngineKind::ScandalPqDefault | EngineKind::ScandalPqRules => (
                    ScandalFormat::Parquet,
                    lineitem_pq,
                    nested.parquet_path.as_path(),
                ),
                _ => (
                    ScandalFormat::Vortex,
                    lineitem_vx,
                    nested.vortex_path.as_path(),
                ),
            };
            let pump_mode = match tier {
                StorageTier::Nvme => IoPumpMode::DedicatedThread,
                StorageTier::S350ms => IoPumpMode::SharedRuntime,
            };
            // Declare physical ascending sort order on `l_orderkey` identically for `(default)` AND `(+rules)`
            // so the ONLY difference is whether `register_scandal_rules` is registered on `SessionState`!
            let li_cfg = ScandalTableConfig::new()
                .with_io_pump_mode(pump_mode)
                .with_vortex_session(vx_session.clone())
                .with_sort_order("l_orderkey", SortOrder::ascending_sql());
            let ne_cfg = ScandalTableConfig::new()
                .with_io_pump_mode(pump_mode)
                .with_vortex_session(vx_session.clone());

            match tier {
                StorageTier::Nvme => {
                    let li_prov =
                        ScandalTableProvider::try_from_local_path(fmt, li_path, li_cfg).await?;
                    let ne_prov =
                        ScandalTableProvider::try_from_local_path(fmt, ne_path, ne_cfg).await?;
                    ctx.register_table("lineitem", Arc::new(li_prov))?;
                    ctx.register_table("nested_events", Arc::new(ne_prov))?;
                }
                StorageTier::S350ms => {
                    let s3 = s3_store.as_ref().ok_or("missing BenchS3Store for S350ms")?;
                    let store_arc: Arc<dyn ObjectStore> = Arc::clone(s3) as Arc<dyn ObjectStore>;
                    let li_len = std::fs::metadata(li_path)?.len();
                    let ne_len = std::fs::metadata(ne_path)?.len();
                    let li_obj = rel_obj_path(li_path, abs_cache_dir)?;
                    let ne_obj = rel_obj_path(ne_path, abs_cache_dir)?;
                    let li_prov = ScandalTableProvider::try_from_object_store(
                        fmt,
                        Arc::clone(&store_arc),
                        [ScandalObjectEntry::with_size(li_obj, li_len)],
                        li_cfg,
                    )
                    .await?;
                    let ne_prov = ScandalTableProvider::try_from_object_store(
                        fmt,
                        store_arc,
                        [ScandalObjectEntry::with_size(ne_obj, ne_len)],
                        ne_cfg,
                    )
                    .await?;
                    ctx.register_table("lineitem", Arc::new(li_prov))?;
                    ctx.register_table("nested_events", Arc::new(ne_prov))?;
                }
            }
        }
    }

    if let Some(ref s3) = s3_store {
        s3.reset_metrics();
        s3.set_throttled(true);
    }

    Ok((ctx, s3_store))
}

fn verify_expected_rule_in_plan(
    plan: &Arc<dyn ExecutionPlan>,
    expected: ExpectedRuleKind,
) -> BenchResult {
    let mut matched = false;
    let _ = plan.apply(|node| {
        let any_node = node.as_ref() as &dyn Any;
        match expected {
            ExpectedRuleKind::AggPushdown => {
                if any_node.is::<ScandalAggExec>() {
                    matched = true;
                }
            }
            ExpectedRuleKind::TopKZoneOrder => {
                if let Some(sc) = any_node.downcast_ref::<ScandalExec>()
                    && sc.zone_sort_order().is_some()
                {
                    matched = true;
                }
            }
            ExpectedRuleKind::SortedProbeJoin => {
                if any_node.is::<ScandalSortedProbeExec>() {
                    matched = true;
                }
            }
            ExpectedRuleKind::NestedFieldProj => {
                if let Some(sc) = any_node.downcast_ref::<ScandalExec>()
                    && sc.nested_field_masks().is_some()
                {
                    matched = true;
                } else if let Some(agg) = any_node.downcast_ref::<ScandalAggExec>()
                    && agg.source().nested_field_masks().is_some()
                {
                    matched = true;
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    if !matched {
        return Err(format!(
            "Expected optimizer rule {expected:?} did not rewrite plan:\n{}",
            datafusion::physical_plan::displayable(plan.as_ref()).indent(true)
        )
        .into());
    }
    Ok(())
}

fn extract_nvme_plan_io(plan: &Arc<dyn ExecutionPlan>) -> (u64, u64) {
    let mut gets = 0_u64;
    let mut bytes = 0_u64;
    let _ = plan.apply(|node| {
        let any_node = node.as_ref() as &dyn Any;
        if let Some(sc) = any_node.downcast_ref::<ScandalExec>() {
            let t = sc.telemetry();
            gets = gets.saturating_add(t.pump.physical_gets);
            bytes = bytes.saturating_add(t.pump.bytes_read);
        } else if let Some(agg) = any_node.downcast_ref::<ScandalAggExec>() {
            let t = agg.telemetry();
            gets = gets.saturating_add(t.physical_gets);
            bytes = bytes.saturating_add(t.bytes_transferred);
        } else if let Some(pr) = any_node.downcast_ref::<ScandalSortedProbeExec>() {
            let t = pr.telemetry();
            gets = gets.saturating_add(t.physical_gets);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    (gets, bytes)
}

fn canonicalize_batches(batches: &[RecordBatch], ordered: bool) -> BenchResult<Vec<String>> {
    let mut rows = Vec::new();
    for batch in batches {
        for r in 0..batch.num_rows() {
            let mut cols = Vec::with_capacity(batch.num_columns());
            for c in 0..batch.num_columns() {
                cols.push(datafusion::arrow::util::display::array_value_to_string(
                    batch.column(c).as_ref(),
                    r,
                )?);
            }
            rows.push(cols.join("|"));
        }
    }
    if !ordered {
        rows.sort();
    }
    Ok(rows)
}

async fn execute_query_bench(
    ctx: &SessionContext,
    s3_store: Option<&Arc<BenchS3Store>>,
    engine: EngineKind,
    tier: StorageTier,
    q: &BenchQuery,
    iters: usize,
) -> BenchResult<(QueryRunStats, Vec<String>)> {
    if tier == StorageTier::Nvme {
        let warmup_plan = ctx.sql(q.sql).await?.create_physical_plan().await?;
        if engine.uses_rules() {
            verify_expected_rule_in_plan(&warmup_plan, q.expected_rule)?;
        }
        let _ = collect(warmup_plan, ctx.task_ctx()).await?;
    }

    let mut samples_ms = Vec::with_capacity(iters.max(1));
    let mut last_gets = 0_u64;
    let mut last_bytes = 0_u64;
    let mut canonical_rows = Vec::new();

    for iter_idx in 0..iters.max(1) {
        if let Some(s3) = s3_store {
            s3.reset_metrics();
        }
        let t0 = Instant::now();
        let phys = ctx.sql(q.sql).await?.create_physical_plan().await?;
        if iter_idx == 0 && engine.uses_rules() {
            verify_expected_rule_in_plan(&phys, q.expected_rule)?;
        }
        let batches = collect(Arc::clone(&phys), ctx.task_ctx()).await?;
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1_000.0;
        samples_ms.push(elapsed_ms);

        if let Some(s3) = s3_store {
            let m = s3.metrics();
            last_gets = m.gets;
            last_bytes = m.bytes;
        } else {
            let (g, b) = extract_nvme_plan_io(&phys);
            last_gets = g;
            last_bytes = b;
        }

        if iter_idx == 0 {
            canonical_rows = canonicalize_batches(&batches, q.ordered)?;
        }
    }

    samples_ms.sort_by(f64::total_cmp);
    let median_ms = samples_ms[samples_ms.len() / 2];
    Ok((
        QueryRunStats {
            median_ms,
            gets: last_gets,
            bytes: last_bytes,
        },
        canonical_rows,
    ))
}

fn fmt_cell(st: QueryRunStats, engine: EngineKind, tier: StorageTier) -> String {
    let mib = (st.bytes as f64) / (1024.0 * 1024.0);
    if tier == StorageTier::Nvme && engine == EngineKind::DfParquet {
        format!("{:.2}ms", st.median_ms)
    } else if tier == StorageTier::Nvme && st.bytes == 0 && st.gets > 0 {
        format!("{:.2}ms ({}g)", st.median_ms, st.gets)
    } else {
        format!("{:.2}ms ({}g/{:.1}M)", st.median_ms, st.gets, mib)
    }
}

fn main() -> BenchResult {
    let nvme_iters: usize = parse_arg_val("--nvme-iters")
        .and_then(|s| s.parse().ok())
        .unwrap_or(3);
    let s3_iters: usize = parse_arg_val("--s3-iters")
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let only_tier = parse_arg_val("--only");

    let workspace_cache = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .join("target")
        .join("bench-data");
    std::fs::create_dir_all(&workspace_cache)?;
    let abs_cache_dir = std::fs::canonicalize(&workspace_cache)?;

    let vx_session = default_scandal_session().with_tokio();
    let tpch_tables = SqlDatasetGen::ensure_tpch_only(&abs_cache_dir, 1.0, &vx_session)?;
    let lineitem = tpch_tables
        .iter()
        .find(|t| t.name == "lineitem")
        .ok_or("missing lineitem in SqlDatasetGen::ensure_tpch_only")?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?;
    let nested = ensure_nested_events_dataset(&abs_cache_dir, &vx_session, &rt)?;
    let probe_keys = build_probe_keys_batch()?;

    println!(
        "=== Wave 16A Opt-In PhysicalOptimizerRule Benchmark (`lineitem` {} rows + `nested_events` {} rows) ===",
        lineitem.row_count, NESTED_ROWS
    );

    let tiers: &[StorageTier] = match only_tier.as_deref() {
        Some("nvme") => &[StorageTier::Nvme],
        Some("s3") => &[StorageTier::S350ms],
        _ => &[StorageTier::Nvme, StorageTier::S350ms],
    };

    rt.block_on(async {
        for &tier in tiers {
            let iters = match tier {
                StorageTier::Nvme => nvme_iters,
                StorageTier::S350ms => s3_iters,
            };
            let tier_name = match tier {
                StorageTier::Nvme => "Local NVMe (`pread`, 8 partitions)",
                StorageTier::S350ms => {
                    "Simulated Cloud S3 (`s3_50ms`: 50ms TTFB, 100 MiB/s, fair `coalesce_ranges`)"
                }
            };
            println!("\n### {tier_name} (`iters={iters}`)\n");
            println!(
                "| Query | Rule | {} | {} | {} | {} | {} | PQ Rule Speedup | VX Rule Speedup |",
                EngineKind::DfParquet.label(),
                EngineKind::ScandalPqDefault.label(),
                EngineKind::ScandalPqRules.label(),
                EngineKind::ScandalVxDefault.label(),
                EngineKind::ScandalVxRules.label(),
            );
            println!("|---|---|---:|---:|---:|---:|---:|---:|---:|");

            let mut contexts = Vec::with_capacity(EngineKind::ALL.len());
            for &eng in &EngineKind::ALL {
                let built = build_engine_ctx(
                    eng,
                    tier,
                    &abs_cache_dir,
                    &lineitem.parquet_path,
                    &lineitem.vortex_path,
                    &nested,
                    &probe_keys,
                    &vx_session,
                )
                .await?;
                contexts.push((eng, built.0, built.1));
            }

            for q in &QUERIES {
                let mut oracle_rows: Option<Vec<String>> = None;
                let mut row_stats = [QueryRunStats::default(); 5];
                for (idx, (eng, ctx, s3_opt)) in contexts.iter().enumerate() {
                    let (st, rows) =
                        execute_query_bench(ctx, s3_opt.as_ref(), *eng, tier, q, iters).await?;
                    if let Some(ref expected) = oracle_rows {
                        if expected != &rows {
                            return Err(format!(
                                "SQL parity mismatch on {} ({:?} / {:?}): expected {:?}, got {:?}",
                                q.id,
                                tier,
                                eng,
                                &expected[..expected.len().min(4)],
                                &rows[..rows.len().min(4)]
                            )
                            .into());
                        }
                    } else {
                        oracle_rows = Some(rows);
                    }
                    row_stats[idx] = st;
                }

                let pq_speedup = row_stats[1].median_ms / row_stats[2].median_ms.max(0.001);
                let vx_speedup = row_stats[3].median_ms / row_stats[4].median_ms.max(0.001);
                println!(
                    "| **{}** | `{}` | `{}` | `{}` | **`{}`** | `{}` | **`{}`** | **`{pq_speedup:.2}x`** | **`{vx_speedup:.2}x`** |",
                    q.id,
                    q.rule_name,
                    fmt_cell(row_stats[0], EngineKind::DfParquet, tier),
                    fmt_cell(row_stats[1], EngineKind::ScandalPqDefault, tier),
                    fmt_cell(row_stats[2], EngineKind::ScandalPqRules, tier),
                    fmt_cell(row_stats[3], EngineKind::ScandalVxDefault, tier),
                    fmt_cell(row_stats[4], EngineKind::ScandalVxRules, tier),
                );
            }
        }
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })?;

    println!("\nAll 5 opt-in optimizer rule queries passed 100% SQL parity!");
    Ok(())
}
