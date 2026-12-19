//! Datadog Hippodrome / SearchBench-inspired cold object-storage OpenTelemetry (`otel_logs`)
//! log search benchmark comparing DataFusion 56 native readers against Scandal over Parquet
//! (`ZSTD(3)` + `PageIndex`) and Vortex.
//!
//! Compares 4 engines on identical sorted datasets (`2,097,152` rows = `8` files × `4` row-groups
//! × `65,536` rows, sorted by `(service_name, ts_ns)`):
//! 1. `df-parquet`: DataFusion 56 native `ParquetExec`
//! 2. `scandal-df-pq`: `scandal-datafusion` over Parquet (`register_scandal_rules`)
//! 3. `vortex-datafusion`: Upstream `vortex-datafusion` (`scan_v2 = false`)
//! 4. `scandal-df-vx`: `scandal-datafusion` over Vortex (`register_scandal_rules`)
//!
//! CLI flags:
//! - `--iters <N>` (default `3`)
//! - `--partitions <N>` (default `8`)
//! - `--stores <csv>` (default `s3_30ms,nvme`)

use std::fmt;
use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::common::GetExt;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::{BoxStream, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parking_lot::RwLock;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::kernel::ObjectLatencyProfile;
use scandal_bench::{ThrottledMetrics, ThrottledObjectStore};
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
    register_scandal_rules,
};
use vortex::VortexSessionDefault;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::ArrowSessionExt;
use vortex_datafusion::{VortexFormat, VortexFormatFactory, VortexTableOptions};
use vortex_file::VortexWriteOptions;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const DATASET_SUBDIR: &str = "target/bench-data/hippodrome_otel_v1";
const NUM_FILES: usize = 8;
const ROW_GROUPS_PER_FILE: usize = 4;
const ROWS_PER_ROW_GROUP: usize = 65_536;
const SERVICES_PER_FILE: usize = 2;
const ROWS_PER_SERVICE: usize = 2 * ROWS_PER_ROW_GROUP;
const TOTAL_ROWS: usize = NUM_FILES * ROW_GROUPS_PER_FILE * ROWS_PER_ROW_GROUP;

/// 2026-01-15T00:00:00Z in nanoseconds.
const BASE_TS_NS: i64 = 1_768_435_200_000_000_000;
const DAY_NS: i64 = 86_400_000_000_000;

/// Deterministic needle trace ID injected across all 16 services.
const NEEDLE_TRACE_ID: &str = "deadbeef0000cafe1234567890abcdef";

/// 16 realistic microservices, sorted lexicographically so `otel_0..otel_7` are globally sorted
/// by `(service_name, ts_ns)`.
const SERVICES_SORTED: [&str; 16] = [
    "analytics",
    "auth",
    "billing",
    "cart",
    "catalog",
    "checkout",
    "gateway",
    "ingest",
    "inventory",
    "notify",
    "payments",
    "router",
    "scheduler",
    "search",
    "shipping",
    "worker",
];

const REGIONS: [&str; 4] = ["us-east-1", "us-west-2", "eu-west-1", "ap-northeast-1"];
const HTTP_OK: [i32; 3] = [200, 201, 204];
const HTTP_4XX: [i32; 3] = [400, 404, 429];
const HTTP_5XX: [i32; 3] = [500, 502, 503];

const NORMAL_ENDPOINTS: [&str; 8] = [
    "/api/v2/items",
    "/api/v2/checkout/submit",
    "/api/v2/auth/token",
    "/api/v2/search/query",
    "/api/v2/cart/update",
    "/api/v2/billing/invoice",
    "/api/v2/shipping/quote",
    "/healthz",
];

#[derive(Clone, Debug)]
struct CliArgs {
    iters: usize,
    partitions: usize,
    stores: Vec<StoreKind>,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum StoreKind {
    S3_30ms,
    Nvme,
}

impl StoreKind {
    const fn label(self) -> &'static str {
        match self {
            Self::S3_30ms => "s3_30ms",
            Self::Nvme => "nvme",
        }
    }
}

impl CliArgs {
    fn parse() -> BenchResult<Self> {
        let raw: Vec<String> = std::env::args().skip(1).collect();
        let mut iters = 3usize;
        let mut partitions = 8usize;
        let mut stores = vec![StoreKind::S3_30ms, StoreKind::Nvme];

        let mut i = 0usize;
        while i < raw.len() {
            match raw[i].as_str() {
                "--iters" => {
                    let val = raw.get(i + 1).ok_or("missing value for --iters")?;
                    iters = val.parse::<usize>()?.max(1);
                    i += 2;
                }
                "--partitions" => {
                    let val = raw.get(i + 1).ok_or("missing value for --partitions")?;
                    partitions = val.parse::<usize>()?.max(1);
                    i += 2;
                }
                "--stores" => {
                    let val = raw.get(i + 1).ok_or("missing value for --stores")?;
                    let mut parsed = Vec::new();
                    for tok in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                        match tok {
                            "s3_30ms" | "s3" => parsed.push(StoreKind::S3_30ms),
                            "nvme" => parsed.push(StoreKind::Nvme),
                            other => return Err(format!("unknown store '{other}'").into()),
                        }
                    }
                    if parsed.is_empty() {
                        return Err("--stores must list at least one store".into());
                    }
                    stores = parsed;
                    i += 2;
                }
                other => return Err(format!("unknown argument '{other}'").into()),
            }
        }

        Ok(Self {
            iters,
            partitions,
            stores,
        })
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum EngineKind {
    DfParquet,
    ScandalDfPq,
    VortexDf,
    ScandalDfVx,
}

impl EngineKind {
    const ALL: [Self; 4] = [
        Self::DfParquet,
        Self::ScandalDfPq,
        Self::VortexDf,
        Self::ScandalDfVx,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::DfParquet => "df-parquet",
            Self::ScandalDfPq => "scandal-df-pq",
            Self::VortexDf => "vortex-datafusion",
            Self::ScandalDfVx => "scandal-df-vx",
        }
    }
}

#[derive(Clone, Debug)]
struct QuerySpec {
    family: &'static str,
    id: &'static str,
    sql: String,
}

fn build_queries() -> Vec<QuerySpec> {
    let win_start = BASE_TS_NS + (DAY_NS / 4);
    let win_end = BASE_TS_NS + (DAY_NS * 3 / 4);
    let g1_start = BASE_TS_NS + (DAY_NS / 2);

    vec![
        // Counts
        QuerySpec {
            family: "count",
            id: "HIP-C1",
            sql: format!(
                "SELECT COUNT(*) FROM otel_logs \
                 WHERE service_name = 'checkout' AND severity_text = 'ERROR' \
                 AND ts_ns BETWEEN {win_start} AND {win_end}"
            ),
        },
        QuerySpec {
            family: "count",
            id: "HIP-C2",
            sql: "SELECT COUNT(*) FROM otel_logs WHERE body LIKE '%CONNECTION_REFUSED%'".to_owned(),
        },
        QuerySpec {
            family: "count",
            id: "HIP-C3",
            sql: format!("SELECT COUNT(*) FROM otel_logs WHERE trace_id = '{NEEDLE_TRACE_ID}'"),
        },
        // Group-bys
        QuerySpec {
            family: "groupby",
            id: "HIP-G1",
            sql: format!(
                "SELECT service_name, severity_text, COUNT(*) \
                 FROM otel_logs \
                 WHERE ts_ns >= {g1_start} \
                 GROUP BY 1, 2 \
                 ORDER BY 3 DESC, 1 ASC, 2 ASC"
            ),
        },
        QuerySpec {
            family: "groupby",
            id: "HIP-G2",
            sql: "SELECT host, COUNT(*) AS c, AVG(latency_us) \
                  FROM otel_logs \
                  WHERE http_status >= 500 \
                  GROUP BY 1 \
                  ORDER BY c DESC, host ASC \
                  LIMIT 10"
                .to_owned(),
        },
        QuerySpec {
            family: "groupby",
            id: "HIP-G3",
            sql: "SELECT region, service_name, COUNT(*) AS c \
                  FROM otel_logs \
                  WHERE severity_number >= 17 \
                  GROUP BY 1, 2 \
                  ORDER BY c DESC, 1 ASC, 2 ASC \
                  LIMIT 10"
                .to_owned(),
        },
        // Log fetches
        QuerySpec {
            family: "fetch",
            id: "HIP-F1",
            sql: "SELECT ts_ns, trace_id, host, http_status, body \
                  FROM otel_logs \
                  WHERE service_name = 'checkout' AND severity_text = 'ERROR' \
                  ORDER BY ts_ns DESC \
                  LIMIT 50"
                .to_owned(),
        },
        QuerySpec {
            family: "fetch",
            id: "HIP-F2",
            sql: "SELECT ts_ns, service_name, trace_id, body \
                  FROM otel_logs \
                  WHERE body LIKE '%DEADLINE_EXCEEDED%' \
                  ORDER BY ts_ns DESC \
                  LIMIT 25"
                .to_owned(),
        },
        QuerySpec {
            family: "fetch",
            id: "HIP-F3",
            sql: format!(
                "SELECT ts_ns, service_name, span_id, severity_text, latency_us, body \
                 FROM otel_logs \
                 WHERE trace_id = '{NEEDLE_TRACE_ID}' \
                 ORDER BY ts_ns"
            ),
        },
    ]
}

#[derive(Copy, Clone, Debug)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn next_index(&mut self, len: usize) -> usize {
        let len_u64 = u64::try_from(len).unwrap_or(1);
        usize::try_from(self.next_u64() % len_u64).unwrap_or(0)
    }
}

fn otel_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("ts_ns", DataType::Int64, false),
        Field::new("service_name", DataType::Utf8, false),
        Field::new("severity_text", DataType::Utf8, false),
        Field::new("severity_number", DataType::Int32, false),
        Field::new("trace_id", DataType::Utf8, false),
        Field::new("span_id", DataType::Utf8, false),
        Field::new("host", DataType::Utf8, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("http_status", DataType::Int32, false),
        Field::new("latency_us", DataType::Int64, false),
        Field::new("body", DataType::Utf8, false),
    ]))
}

struct DatasetFiles {
    dir: PathBuf,
    parquet: Vec<PathBuf>,
    vortex: Vec<PathBuf>,
}

fn ensure_dataset(dir: &Path, vx_session: &VortexSession) -> BenchResult<DatasetFiles> {
    std::fs::create_dir_all(dir)?;
    let parquet: Vec<PathBuf> = (0..NUM_FILES)
        .map(|i| dir.join(format!("otel_{i}.parquet")))
        .collect();
    let vortex: Vec<PathBuf> = (0..NUM_FILES)
        .map(|i| dir.join(format!("otel_{i}.vortex")))
        .collect();

    if parquet.iter().all(|p| p.exists()) && vortex.iter().all(|p| p.exists()) {
        return Ok(DatasetFiles {
            dir: std::fs::canonicalize(dir)?,
            parquet,
            vortex,
        });
    }

    let schema = otel_schema();
    let hosts: Vec<String> = (0..64).map(|h| format!("prod-us-{h:02}")).collect();
    let ts_step = DAY_NS / i64::try_from(ROWS_PER_SERVICE)?;

    for file_idx in 0..NUM_FILES {
        let need_pq = !parquet[file_idx].exists();
        let need_vx = !vortex[file_idx].exists();
        if !need_pq && !need_vx {
            continue;
        }

        let mut chunks = Vec::with_capacity(ROW_GROUPS_PER_FILE);
        for local_svc in 0..SERVICES_PER_FILE {
            let svc_idx = file_idx * SERVICES_PER_FILE + local_svc;
            let service_name = SERVICES_SORTED[svc_idx];
            // Inject the needle trace ID once per service at a deterministic offset.
            let needle_row = (svc_idx * 7_919 + 13_337) % ROWS_PER_SERVICE;

            for rg_in_svc in 0..2 {
                let row_start = rg_in_svc * ROWS_PER_ROW_GROUP;
                let batch = build_otel_chunk(
                    Arc::clone(&schema),
                    svc_idx,
                    service_name,
                    row_start,
                    ts_step,
                    needle_row,
                    &hosts,
                )?;
                chunks.push(batch);
            }
        }

        if need_pq {
            write_parquet_file(&parquet[file_idx], &schema, &chunks)?;
        }
        if need_vx {
            write_vortex_file(&vortex[file_idx], &schema, &chunks, vx_session)?;
        }
    }

    Ok(DatasetFiles {
        dir: std::fs::canonicalize(dir)?,
        parquet,
        vortex,
    })
}

fn build_otel_chunk(
    schema: Arc<Schema>,
    svc_idx: usize,
    service_name: &str,
    row_start: usize,
    ts_step: i64,
    needle_row: usize,
    hosts: &[String],
) -> BenchResult<RecordBatch> {
    let n = ROWS_PER_ROW_GROUP;
    let mut rng =
        SplitMix64(0x517c_c1b7_2722_0a95_u64 ^ ((svc_idx as u64) << 32) ^ (row_start as u64));

    let mut ts_ns = Vec::with_capacity(n);
    let mut sev_text = Vec::with_capacity(n);
    let mut sev_num = Vec::with_capacity(n);
    let mut trace_id = Vec::with_capacity(n);
    let mut span_id = Vec::with_capacity(n);
    let mut host = Vec::with_capacity(n);
    let mut region = Vec::with_capacity(n);
    let mut http_status = Vec::with_capacity(n);
    let mut latency_us = Vec::with_capacity(n);
    let mut body = Vec::with_capacity(n);

    for off in 0..n {
        let svc_row = row_start + off;
        let r_sev = rng.next_u64() % 1_000;
        let (st, sn, status, lat_base) = if r_sev < 880 {
            let s = HTTP_OK[rng.next_index(HTTP_OK.len())];
            ("INFO", 9i32, s, 800i64)
        } else if r_sev < 970 {
            let s = HTTP_4XX[rng.next_index(HTTP_4XX.len())];
            ("WARN", 13i32, s, 4_500i64)
        } else if r_sev < 995 {
            let s = HTTP_5XX[rng.next_index(HTTP_5XX.len())];
            ("ERROR", 17i32, s, 45_000i64)
        } else {
            ("FATAL", 21i32, 503i32, 180_000i64)
        };

        let host_idx = rng.next_index(hosts.len());
        let region_idx = host_idx % REGIONS.len();
        let lat_jitter = i64::try_from(rng.next_u64() % 25_000).unwrap_or(0);
        let tid = if svc_row == needle_row {
            NEEDLE_TRACE_ID.to_owned()
        } else {
            let hi = rng.next_u64();
            let lo = rng.next_u64();
            format!("{hi:016x}{lo:016x}")
        };
        let sid = format!("{:016x}", rng.next_u64());
        let ep = NORMAL_ENDPOINTS[rng.next_index(NORMAL_ENDPOINTS.len())];
        let r_needle = rng.next_u64() % 1_000;
        let msg = if r_needle < 2 {
            format!(
                "level={st} service={service_name} region={} host={} endpoint={ep} status={status} \
                 err=CONNECTION_REFUSED upstream=db-primary-01.internal retry=3 msg=\"tcp dial failed after backoff\"",
                REGIONS[region_idx], hosts[host_idx]
            )
        } else if r_needle < 4 {
            format!(
                "level={st} service={service_name} region={} host={} endpoint={ep} status={status} \
                 err=DEADLINE_EXCEEDED upstream=grpc-backend-04.internal timeout_ms=2500 msg=\"context canceled\"",
                REGIONS[region_idx], hosts[host_idx]
            )
        } else if r_needle < 5 {
            format!(
                "level={st} service={service_name} region={} host={} endpoint={ep} status={status} \
                 err=OOM_KILLED container=app-worker limit_mb=4096 rss_mb=4112 msg=\"cgroup memory limit reached\"",
                REGIONS[region_idx], hosts[host_idx]
            )
        } else {
            format!(
                "level={st} service={service_name} region={} host={} endpoint={ep} status={status} \
                 latency_us={} bytes_out={} req_id={sid} msg=\"completed http request cleanly\"",
                REGIONS[region_idx],
                hosts[host_idx],
                lat_base + lat_jitter,
                512 + (rng.next_u64() % 32_768),
            )
        };

        ts_ns.push(BASE_TS_NS + i64::try_from(svc_row).unwrap_or(0) * ts_step);
        sev_text.push(st);
        sev_num.push(sn);
        trace_id.push(tid);
        span_id.push(sid);
        host.push(hosts[host_idx].as_str());
        region.push(REGIONS[region_idx]);
        http_status.push(status);
        latency_us.push(lat_base + lat_jitter);
        body.push(msg);
    }

    let svc_arr: ArrayRef = Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
        service_name,
        n,
    )));
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ts_ns)),
        svc_arr,
        Arc::new(StringArray::from_iter_values(sev_text)),
        Arc::new(Int32Array::from(sev_num)),
        Arc::new(StringArray::from_iter_values(trace_id)),
        Arc::new(StringArray::from_iter_values(span_id)),
        Arc::new(StringArray::from_iter_values(host)),
        Arc::new(StringArray::from_iter_values(region)),
        Arc::new(Int32Array::from(http_status)),
        Arc::new(Int64Array::from(latency_us)),
        Arc::new(StringArray::from_iter_values(body)),
    ];
    Ok(RecordBatch::try_new(schema, arrays)?)
}

fn write_parquet_file(path: &Path, schema: &Arc<Schema>, chunks: &[RecordBatch]) -> BenchResult {
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_dictionary_page_size_limit(64 * 1024)
        .set_max_row_group_row_count(Some(ROWS_PER_ROW_GROUP))
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let tmp = path.with_extension("parquet.tmp");
    let file = File::create(&tmp)?;
    let mut writer = ArrowWriter::try_new(file, Arc::clone(schema), Some(props))?;
    for batch in chunks {
        writer.write(batch)?;
        writer.flush()?;
    }
    writer.close()?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

fn write_vortex_file(
    path: &Path,
    schema: &Arc<Schema>,
    chunks: &[RecordBatch],
    session: &VortexSession,
) -> BenchResult {
    let mut vx_chunks = Vec::with_capacity(chunks.len());
    for b in chunks {
        vx_chunks.push(
            session
                .arrow()
                .from_arrow_record_batch(b.clone(), schema.as_ref())?,
        );
    }
    let dtype = vx_chunks[0].dtype().clone();
    let session_cloned = session.clone();
    let tmp = path.with_extension("vortex.tmp");
    let tmp_clone = tmp.clone();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let stream =
            ArrayStreamAdapter::new(dtype, futures::stream::iter(vx_chunks.into_iter().map(Ok)));
        let mut f = tokio::fs::File::create(&tmp_clone).await?;
        VortexWriteOptions::new(session_cloned)
            .write(&mut f, stream)
            .await?;
        tokio::io::AsyncWriteExt::flush(&mut f).await?;
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

struct BenchS3Store {
    link: ObjectLatencyProfile,
    backing: Arc<dyn ObjectStore>,
    active: RwLock<Arc<ThrottledObjectStore>>,
}

impl fmt::Debug for BenchS3Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BenchS3Store")
            .field("metrics", &self.metrics())
            .finish()
    }
}

impl fmt::Display for BenchS3Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BenchS3Store({})", self.backing)
    }
}

impl BenchS3Store {
    fn new_unthrottled_for_setup(backing: Arc<dyn ObjectStore>) -> Self {
        let fast = Arc::new(ThrottledObjectStore::new(
            Arc::clone(&backing),
            Duration::ZERO,
            u64::MAX / 4,
        ));
        Self {
            link: ObjectLatencyProfile::object_store(),
            backing,
            active: RwLock::new(fast),
        }
    }

    fn current(&self) -> Arc<ThrottledObjectStore> {
        Arc::clone(&self.active.read())
    }

    fn metrics(&self) -> ThrottledMetrics {
        self.active.read().metrics()
    }

    fn reset_cold(&self) {
        let store = ThrottledObjectStore::with_profile(Arc::clone(&self.backing), self.link);
        *self.active.write() = Arc::new(store);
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
        self.current().put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.current().put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.current().get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &ObjPath,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.current().get_ranges(location, ranges).await
    }

    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.current().list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<ListResult> {
        self.current().list_with_delimiter(prefix).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjPath>> {
        self.current().delete_stream(locations)
    }

    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.current().copy_opts(from, to, options).await
    }
}

async fn build_engine(
    engine: EngineKind,
    store: StoreKind,
    dataset: &DatasetFiles,
    partitions: usize,
    vx_session: &VortexSession,
) -> BenchResult<(SessionContext, Option<Arc<BenchS3Store>>)> {
    let mut cfg = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_collect_statistics(true);
    cfg.options_mut().execution.parquet.enable_page_index = true;
    cfg.options_mut().execution.parquet.pruning = true;
    cfg.options_mut().execution.parquet.reorder_filters = true;
    cfg.options_mut().execution.parquet.schema_force_view_types = true;

    let factory = Arc::new(VortexFormatFactory::new_with_session(vx_session.clone()));
    let mut state_builder = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        );
    if let Some(file_formats) = state_builder.file_formats() {
        file_formats.push(Arc::clone(&factory) as _);
    }
    if matches!(engine, EngineKind::ScandalDfPq | EngineKind::ScandalDfVx) {
        state_builder = register_scandal_rules(state_builder);
    }

    let ctx = SessionContext::new_with_state(state_builder.build());

    let throttled_s3 = if store == StoreKind::S3_30ms {
        let prefix_fs: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&dataset.dir)?);
        let bench_s3 = Arc::new(BenchS3Store::new_unthrottled_for_setup(prefix_fs));
        let s3_url = ObjectStoreUrl::parse("s3://bench")?;
        ctx.runtime_env().register_object_store(
            s3_url.as_ref(),
            Arc::clone(&bench_s3) as Arc<dyn ObjectStore>,
        );
        Some(bench_s3)
    } else {
        None
    };

    match engine {
        EngineKind::DfParquet => {
            let url_str = match store {
                StoreKind::Nvme => format!("{}/", dataset.dir.display()),
                StoreKind::S3_30ms => "s3://bench/".to_owned(),
            };
            let format = Arc::new(
                ParquetFormat::default()
                    .with_options(ctx.state().default_table_options().parquet)
                    .with_enable_pruning(true)
                    .with_skip_metadata(true),
            );
            let opts = ListingOptions::new(format).with_file_extension(".parquet");
            let lcfg = ListingTableConfig::new(ListingTableUrl::parse(&url_str)?)
                .with_listing_options(opts)
                .infer_schema(&ctx.state())
                .await?;
            ctx.register_table("otel_logs", Arc::new(ListingTable::try_new(lcfg)?))?;
        }
        EngineKind::VortexDf => {
            let url_str = match store {
                StoreKind::Nvme => format!("{}/", dataset.dir.display()),
                StoreKind::S3_30ms => "s3://bench/".to_owned(),
            };
            let mut options = VortexTableOptions::default();
            options.scan_v2 = false;
            let format = Arc::new(VortexFormat::new_with_options(vx_session.clone(), options));
            let opts = ListingOptions::new(format).with_file_extension(".vortex");
            let lcfg = ListingTableConfig::new(ListingTableUrl::parse(&url_str)?)
                .with_listing_options(opts)
                .infer_schema(&ctx.state())
                .await?;
            ctx.register_table("otel_logs", Arc::new(ListingTable::try_new(lcfg)?))?;
        }
        EngineKind::ScandalDfPq | EngineKind::ScandalDfVx => {
            let (format, files) = match engine {
                EngineKind::ScandalDfPq => (ScandalFormat::Parquet, &dataset.parquet),
                EngineKind::ScandalDfVx => (ScandalFormat::Vortex, &dataset.vortex),
                _ => unreachable!(),
            };
            let cfg = ScandalTableConfig::new();
            let provider = match store {
                StoreKind::Nvme => {
                    let abs_files = files
                        .iter()
                        .map(std::fs::canonicalize)
                        .collect::<Result<Vec<_>, _>>()?;
                    ScandalTableProvider::try_from_local_paths(format, abs_files, cfg).await?
                }
                StoreKind::S3_30ms => {
                    let s3 = throttled_s3.as_ref().ok_or("missing BenchS3Store")?;
                    let mut entries = Vec::with_capacity(files.len());
                    for p in files {
                        let abs = std::fs::canonicalize(p)?;
                        let len = std::fs::metadata(&abs)?.len();
                        let rel = abs.strip_prefix(&dataset.dir)?;
                        let obj_path = ObjPath::from(rel.to_string_lossy().replace('\\', "/"));
                        entries.push(ScandalObjectEntry::with_size(obj_path, len));
                    }
                    ScandalTableProvider::try_from_object_store(
                        format,
                        Arc::clone(s3) as Arc<dyn ObjectStore>,
                        entries,
                        cfg,
                    )
                    .await?
                }
            };
            ctx.register_table("otel_logs", Arc::new(provider))?;
        }
    }

    Ok((ctx, throttled_s3))
}

struct QueryResult {
    median_ms: f64,
    first_ms: f64,
    gets: u64,
    bytes: u64,
    rows: usize,
}

async fn run_query(
    engine: EngineKind,
    store: StoreKind,
    dataset: &DatasetFiles,
    sql: &str,
    partitions: usize,
    iters: usize,
) -> BenchResult<QueryResult> {
    let mut wall_samples = Vec::with_capacity(iters);
    let mut first_samples = Vec::with_capacity(iters);
    let mut last_gets = 0u64;
    let mut last_bytes = 0u64;
    let mut expected_rows: Option<usize> = None;

    for _ in 0..iters {
        let vx_session = VortexSession::default().with_tokio();
        let (ctx, throttled_s3) =
            build_engine(engine, store, dataset, partitions, &vx_session).await?;
        if let Some(s3) = &throttled_s3 {
            s3.reset_cold();
        }

        let start = Instant::now();
        let df = ctx.sql(sql).await?;
        let plan = df.create_physical_plan().await?;
        let mut stream = execute_stream(Arc::clone(&plan), ctx.task_ctx())?;
        let mut first: Option<Duration> = None;
        let mut rows = 0usize;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            if batch.num_rows() > 0 && first.is_none() {
                first = Some(start.elapsed());
            }
            rows += batch.num_rows();
        }
        let wall_ms = start.elapsed().as_secs_f64() * 1_000.0;
        let first_ms = first.map_or(wall_ms, |d| d.as_secs_f64() * 1_000.0);

        if let Some(prev) = expected_rows {
            if prev != rows {
                return Err(format!(
                    "non-deterministic row count for {}: {rows} vs {prev}",
                    engine.label()
                )
                .into());
            }
        } else {
            expected_rows = Some(rows);
        }

        if let Some(s3) = &throttled_s3 {
            let m = s3.metrics();
            last_gets = m.gets;
            last_bytes = m.bytes;
        }
        wall_samples.push(wall_ms);
        first_samples.push(first_ms);
    }

    wall_samples.sort_by(f64::total_cmp);
    first_samples.sort_by(f64::total_cmp);
    let mid = wall_samples.len() / 2;

    Ok(QueryResult {
        median_ms: wall_samples[mid],
        first_ms: first_samples[mid],
        gets: last_gets,
        bytes: last_bytes,
        rows: expected_rows.unwrap_or(0),
    })
}

fn main() -> BenchResult {
    let args = CliArgs::parse()?;
    let vx_session = VortexSession::default().with_tokio();

    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."));
    let data_dir = repo_root.join(DATASET_SUBDIR);

    let t_gen = Instant::now();
    let dataset = ensure_dataset(&data_dir, &vx_session)?;
    let pq_bytes: u64 = dataset
        .parquet
        .iter()
        .map(|p| std::fs::metadata(p).map(|m| m.len()).unwrap_or(0))
        .sum();
    let vx_bytes: u64 = dataset
        .vortex
        .iter()
        .map(|p| std::fs::metadata(p).map(|m| m.len()).unwrap_or(0))
        .sum();
    eprintln!(
        "hippodrome dataset ready in {:.2}s: rows={TOTAL_ROWS} files={NUM_FILES} \
         parquet_mib={:.2} vortex_mib={:.2}",
        t_gen.elapsed().as_secs_f64(),
        pq_bytes as f64 / (1024.0 * 1024.0),
        vx_bytes as f64 / (1024.0 * 1024.0),
    );

    let queries = build_queries();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.partitions)
        .enable_all()
        .build()?;

    for &store in &args.stores {
        for query in &queries {
            let mut baseline_rows: Option<usize> = None;
            for engine in EngineKind::ALL {
                let res = rt.block_on(run_query(
                    engine,
                    store,
                    &dataset,
                    &query.sql,
                    args.partitions,
                    args.iters,
                ))?;
                if let Some(expected) = baseline_rows {
                    if res.rows != expected {
                        return Err(format!(
                            "row-count mismatch on {} ({}): {} returned {}, expected {}",
                            query.id,
                            store.label(),
                            engine.label(),
                            res.rows,
                            expected
                        )
                        .into());
                    }
                } else {
                    baseline_rows = Some(res.rows);
                }
                println!(
                    "hippodrome store={} family={} query={} engine={} median_ms={:.3} \
                     first_ms={:.3} gets={} bytes={} rows={}",
                    store.label(),
                    query.family,
                    query.id,
                    engine.label(),
                    res.median_ms,
                    res.first_ms,
                    res.gets,
                    res.bytes,
                    res.rows,
                );
            }
        }
    }

    Ok(())
}
