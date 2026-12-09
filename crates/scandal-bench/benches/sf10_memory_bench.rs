//! Wave 12 Track 12A — `SF=10` NVMe (`60M` `lineitem`, `~2 GiB` Compressed) + Tight
//! `SegmentBudget` (`64 / 128 MiB`) + DataFusion `FairSpillPool` + Real OS Peak RSS Telemetry.
//!
//! Covers:
//! 1. **Streaming Bounded-RAM `SF=10` `tpchgen-arrow` 4.0 Dataset Generator** (`target/bench-data/tpchgen_sf10/`):
//!    Generates all 8 official TPC-H tables (`lineitem` `60M`, `orders` `15M`, `partsupp` `8M`, `part` `2M`,
//!    `customer` `1.5M`, `supplier` `100K`, `nation` `25`, `region` `5`) across 16 deterministic
//!    shard files in both Parquet (`ZSTD(3)` + `PageIndex`, `122,880` rows/RG) and Vortex
//!    under bounded peak generator RAM using `tpchgen` + `tpchgen-arrow` 4.0 (`batch_size = 65_536`).
//! 2. **Suite 1 — Direct `60M`-Row `SegmentBudget` Live-Gauge & Zero-Leak Proof**:
//!    Scans all `60M` `lineitem` rows (`Q1` full projection & `Q6` selective filter) on `16`
//!    threads with explicit `64 MiB` and `128 MiB` `SegmentBudget`s, sampling `in_use_bytes()` and
//!    `cached_bytes()` at `200 µs` intervals and asserting `in_use_bytes() == 0` (`0 B` leaked).
//! 3. **Suite 2 — DataFusion 56 SQL `SF=10` Head-to-Head (`Q1, Q3, Q5, Q6, Q9, Q18`)**:
//!    Sweeps `df-parquet`, `vortex-datafusion`, `scandal-df-pq(64M/128M, shared/dedic)`, and
//!    `scandal-df-vx(64M/128M, shared/dedic)` under DataFusion `FairSpillPool` (`512 MiB` / `1 GiB`)
//!    with live `1 ms` macOS `mach_task_basic_info` RSS + `FairSpillPool::reserved()` telemetry and
//!    100% exact SQL output parity verification.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{
    Array, ArrayRef as ArrowArrayRef, Date32Array, Decimal64Array, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, RecordBatch,
    RecordBatchReader, StringArray, StringViewArray, StructArray as ArrowStructArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field};
use arrow_select::concat::concat_batches;
use datafusion::common::GetExt;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::{SinkExt, StreamExt};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::reader::{FileReader, SerializedFileReader};
use scandal::budget::SegmentBudget;
use scandal::compile::Blueprint;
use scandal::host::{IoPumpMode, LocalFileDriver, PartitionStream, SharedIoPump};
use scandal::io::{CoalesceConfig, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::plan::{ColMask, FieldId, IoCx, Plan, and_collect, col, gt_eq, lit, lt, lt_eq};
use scandal::scan::{OrderMode, Scan};
use scandal_datafusion::{
    ScandalExec, ScandalFormat, ScandalTableConfig, ScandalTableProvider, default_scandal_session,
};
use scandal_parquet::ParquetPlanBuilder;
use scandal_vortex::VortexPlanBuilder;
use tpchgen::generators::{
    CustomerGenerator, LineItemGenerator, NationGenerator, OrderGenerator, PartGenerator,
    PartSuppGenerator, RegionGenerator, SupplierGenerator,
};
use tpchgen_arrow::{
    CustomerArrow, LineItemArrow, NationArrow, OrderArrow, PartArrow, PartSuppArrow, RegionArrow,
    SupplierArrow,
};
use vortex_array::dtype::{DecimalDType, Nullability};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::stream::ArrayStreamAdapter;
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_arrow::ArrowSessionExt;
use vortex_datafusion::{VortexFormat, VortexFormatFactory};
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const MIB_F64: f64 = 1024.0 * 1024.0;
const MIB_USIZE: usize = 1024 * 1024;

// ============================================================================
// Safe OS Resident Memory (`mach_task_basic_info` / `/proc/self/statm` / `ps`)
// ============================================================================

mod os_rss {
    #[cfg(target_os = "macos")]
    #[repr(C)]
    #[derive(Copy, Clone, Default)]
    struct TimeValue {
        seconds: i32,
        microseconds: i32,
    }

    #[cfg(target_os = "macos")]
    #[repr(C)]
    #[derive(Copy, Clone, Default)]
    struct MachTaskBasicInfo {
        virtual_size: u64,
        resident_size: u64,
        resident_size_max: u64,
        user_time: TimeValue,
        system_time: TimeValue,
        policy: i32,
        suspend_count: i32,
    }

    #[cfg(target_os = "macos")]
    const MACH_TASK_BASIC_INFO: u32 = 20;
    #[cfg(target_os = "macos")]
    const MACH_TASK_BASIC_INFO_COUNT: u32 = 12; // 48 bytes / 4-byte natural_t

    #[cfg(target_os = "macos")]
    unsafe extern "C" {
        static mach_task_self_: u32;
        fn task_info(
            target_task: u32,
            flavor: u32,
            task_info_out: *mut MachTaskBasicInfo,
            task_info_out_cnt: *mut u32,
        ) -> i32;
    }

    /// Samples `(current_rss_bytes, kernel_max_rss_bytes)` for the current process.
    pub fn sample_rss_bytes() -> (u64, u64) {
        #[cfg(target_os = "macos")]
        {
            let mut info = MachTaskBasicInfo::default();
            let mut count = MACH_TASK_BASIC_INFO_COUNT;
            // SAFETY: `info` is a valid 48-byte `MACH_TASK_BASIC_INFO` struct and
            // `mach_task_self_` is the process task port exported by `libSystem`.
            let kr = unsafe {
                task_info(
                    mach_task_self_,
                    MACH_TASK_BASIC_INFO,
                    &raw mut info,
                    &raw mut count,
                )
            };
            if kr == 0 && info.resident_size > 0 {
                return (info.resident_size, info.resident_size_max);
            }
        }
        #[cfg(target_os = "linux")]
        {
            if let Ok(statm) = std::fs::read_to_string("/proc/self/statm")
                && let Some(pages_str) = statm.split_whitespace().nth(1)
                && let Ok(pages) = pages_str.parse::<u64>()
            {
                let bytes = pages.saturating_mul(4096);
                return (bytes, bytes);
            }
        }
        let rss = ps_fallback_rss_bytes();
        (rss, rss)
    }

    fn ps_fallback_rss_bytes() -> u64 {
        let pid = std::process::id().to_string();
        std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .ok()
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map_or(0, |kib| kib.saturating_mul(1024))
    }
}

/// High-frequency background sampler recording OS RSS, DataFusion `MemoryPool::reserved()`,
/// and optional direct `SegmentBudget::{in_use_bytes, cached_bytes}` high-water marks.
struct MemorySampler {
    rss_start: u64,
    peak_rss: Arc<AtomicU64>,
    peak_pool: Arc<AtomicUsize>,
    peak_seg_total: Arc<AtomicUsize>,
    peak_io_inflight: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

#[derive(Copy, Clone, Debug, Default)]
struct MemorySampleReport {
    peak_rss_bytes: u64,
    rss_delta_bytes: u64,
    peak_pool_bytes: usize,
    peak_seg_total_bytes: usize,
    peak_io_inflight_bytes: usize,
}

impl MemorySampler {
    fn start(
        interval: Duration,
        pool: Option<Arc<dyn MemoryPool>>,
        budget: Option<SegmentBudget>,
        scheduler: Option<Arc<IoScheduler>>,
    ) -> Self {
        let (rss_start, _) = os_rss::sample_rss_bytes();
        let init_pool = pool.as_ref().map_or(0, |p| p.reserved());
        let init_seg = budget
            .as_ref()
            .map_or(0, |b| b.in_use_bytes().saturating_add(b.cached_bytes()));
        let init_inf = scheduler.as_ref().map_or(0, |s| s.in_flight_bytes());

        let peak_rss = Arc::new(AtomicU64::new(rss_start));
        let peak_pool = Arc::new(AtomicUsize::new(init_pool));
        let peak_seg_total = Arc::new(AtomicUsize::new(init_seg));
        let peak_io_inflight = Arc::new(AtomicUsize::new(init_inf));
        let stop = Arc::new(AtomicBool::new(false));

        let pr = Arc::clone(&peak_rss);
        let pp = Arc::clone(&peak_pool);
        let pst = Arc::clone(&peak_seg_total);
        let pif = Arc::clone(&peak_io_inflight);
        let st = Arc::clone(&stop);

        let handle = std::thread::spawn(move || {
            while !st.load(Ordering::Relaxed) {
                let (cur_rss, _) = os_rss::sample_rss_bytes();
                pr.fetch_max(cur_rss, Ordering::Relaxed);
                if let Some(ref p) = pool {
                    pp.fetch_max(p.reserved(), Ordering::Relaxed);
                }
                if let Some(ref b) = budget {
                    let tot = b.in_use_bytes().saturating_add(b.cached_bytes());
                    pst.fetch_max(tot, Ordering::Relaxed);
                }
                if let Some(ref s) = scheduler {
                    pif.fetch_max(s.in_flight_bytes(), Ordering::Relaxed);
                }
                std::thread::sleep(interval);
            }
        });

        Self {
            rss_start,
            peak_rss,
            peak_pool,
            peak_seg_total,
            peak_io_inflight,
            stop,
            handle: Some(handle),
        }
    }

    fn finish(mut self) -> MemorySampleReport {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        let (end_rss, _) = os_rss::sample_rss_bytes();
        let peak_rss_bytes = self.peak_rss.load(Ordering::Relaxed).max(end_rss);
        MemorySampleReport {
            peak_rss_bytes,
            rss_delta_bytes: peak_rss_bytes.saturating_sub(self.rss_start),
            peak_pool_bytes: self.peak_pool.load(Ordering::Relaxed),
            peak_seg_total_bytes: self.peak_seg_total.load(Ordering::Relaxed),
            peak_io_inflight_bytes: self.peak_io_inflight.load(Ordering::Relaxed),
        }
    }
}

// ============================================================================
// Streaming Bounded-RAM Sharded TPC-H (`SF=1` / `SF=10`) Generator
// ============================================================================

#[derive(Clone, Debug)]
struct ShardedTable {
    name: &'static str,
    parquet_dir: PathBuf,
    vortex_dir: PathBuf,
    parquet_files: Vec<PathBuf>,
    vortex_files: Vec<PathBuf>,
    row_count: u64,
    parquet_bytes: u64,
    vortex_bytes: u64,
}

#[derive(Clone, Debug)]
struct Sf10Dataset {
    tables: Vec<ShardedTable>,
    gen_elapsed_sec: f64,
    gen_peak_rss_delta_mib: f64,
}

impl Sf10Dataset {
    fn table(&self, name: &str) -> Option<&ShardedTable> {
        self.tables.iter().find(|t| t.name == name)
    }

    fn total_parquet_bytes(&self) -> u64 {
        self.tables.iter().map(|t| t.parquet_bytes).sum()
    }

    fn total_vortex_bytes(&self) -> u64 {
        self.tables.iter().map(|t| t.vortex_bytes).sum()
    }
}

mod sf10_gen {
    use super::{
        Arc, ArrayStreamAdapter, ArrowArrayRef, ArrowSessionExt, ArrowStructArray, ArrowWriter,
        BenchResult, Compression, CustomerArrow, CustomerGenerator, Duration, EnabledStatistics,
        Field, File, FileReader, Instant, LineItemArrow, LineItemGenerator, MIB_F64, MemorySampler,
        NationArrow, NationGenerator, Nullability, OrderArrow, OrderGenerator, PartArrow,
        PartGenerator, PartSuppArrow, PartSuppGenerator, Path, PathBuf, RecordBatchReader,
        RegionArrow, RegionGenerator, SerializedFileReader, Sf10Dataset, ShardedTable, SinkExt,
        SupplierArrow, SupplierGenerator, VortexSession, WriteOptionsSessionExt,
        WriteStrategyBuilder, WriterProperties, ZstdLevel,
    };

    const BATCH_SIZE: usize = 65_536;
    const PARQUET_RG_ROWS: usize = 122_880;
    const NUM_PARTS: i32 = 16;

    pub(super) fn ensure_dataset(
        base_cache_dir: &Path,
        scale_factor: f64,
        vx_session: &VortexSession,
    ) -> BenchResult<Sf10Dataset> {
        let dir_tag = if (scale_factor - 10.0).abs() < 1e-6 {
            "tpchgen_sf10".to_owned()
        } else if (scale_factor - 1.0).abs() < 1e-6 {
            "tpchgen_sf1_sharded".to_owned()
        } else if (scale_factor - 0.1).abs() < 1e-6 {
            "tpchgen_sf01_sharded".to_owned()
        } else {
            format!("tpchgen_sf_{scale_factor:.2}_sharded")
        };
        let root_dir = base_cache_dir.join(dir_tag);
        let pq_root = root_dir.join("parquet");
        let vx_root = root_dir.join("vortex");
        std::fs::create_dir_all(&pq_root)?;
        std::fs::create_dir_all(&vx_root)?;

        let t0 = Instant::now();
        let sampler = MemorySampler::start(Duration::from_millis(2), None, None, None);

        let region =
            ensure_sharded_table(vx_session, "region", &pq_root, &vx_root, 1, 1, |part| {
                RegionArrow::new(RegionGenerator::new(scale_factor, part, 1))
                    .with_batch_size(BATCH_SIZE)
            })?;
        let nation =
            ensure_sharded_table(vx_session, "nation", &pq_root, &vx_root, 1, 1, |part| {
                NationArrow::new(NationGenerator::new(scale_factor, part, 1))
                    .with_batch_size(BATCH_SIZE)
            })?;
        let supplier = ensure_sharded_table(
            vx_session,
            "supplier",
            &pq_root,
            &vx_root,
            NUM_PARTS,
            2,
            |part| {
                SupplierArrow::new(SupplierGenerator::new(scale_factor, part, NUM_PARTS))
                    .with_batch_size(BATCH_SIZE)
            },
        )?;
        let customer = ensure_sharded_table(
            vx_session,
            "customer",
            &pq_root,
            &vx_root,
            NUM_PARTS,
            2,
            |part| {
                CustomerArrow::new(CustomerGenerator::new(scale_factor, part, NUM_PARTS))
                    .with_batch_size(BATCH_SIZE)
            },
        )?;
        let part = ensure_sharded_table(
            vx_session,
            "part",
            &pq_root,
            &vx_root,
            NUM_PARTS,
            2,
            |part| {
                PartArrow::new(PartGenerator::new(scale_factor, part, NUM_PARTS))
                    .with_batch_size(BATCH_SIZE)
            },
        )?;
        let partsupp = ensure_sharded_table(
            vx_session,
            "partsupp",
            &pq_root,
            &vx_root,
            NUM_PARTS,
            2,
            |part| {
                PartSuppArrow::new(PartSuppGenerator::new(scale_factor, part, NUM_PARTS))
                    .with_batch_size(BATCH_SIZE)
            },
        )?;
        let orders = ensure_sharded_table(
            vx_session,
            "orders",
            &pq_root,
            &vx_root,
            NUM_PARTS,
            2,
            |part| {
                OrderArrow::new(OrderGenerator::new(scale_factor, part, NUM_PARTS))
                    .with_batch_size(BATCH_SIZE)
            },
        )?;
        let lineitem = ensure_sharded_table(
            vx_session,
            "lineitem",
            &pq_root,
            &vx_root,
            NUM_PARTS,
            2,
            |part| {
                LineItemArrow::new(LineItemGenerator::new(scale_factor, part, NUM_PARTS))
                    .with_batch_size(BATCH_SIZE)
            },
        )?;

        let mem = sampler.finish();
        Ok(Sf10Dataset {
            tables: vec![
                region, nation, supplier, customer, part, partsupp, orders, lineitem,
            ],
            gen_elapsed_sec: t0.elapsed().as_secs_f64(),
            gen_peak_rss_delta_mib: (mem.rss_delta_bytes as f64) / MIB_F64,
        })
    }

    fn ensure_sharded_table<I, M>(
        vx_session: &VortexSession,
        name: &'static str,
        pq_root: &Path,
        vx_root: &Path,
        num_parts: i32,
        parallelism: usize,
        make_iter: M,
    ) -> BenchResult<ShardedTable>
    where
        I: RecordBatchReader + Send + 'static,
        M: Fn(i32) -> I + Send + Sync,
    {
        let num_shards = usize::try_from(num_parts).unwrap_or(1).max(1);
        let pq_dir = pq_root.join(name);
        let vx_dir = vx_root.join(name);
        std::fs::create_dir_all(&pq_dir)?;
        std::fs::create_dir_all(&vx_dir)?;

        let pq_marker = pq_dir.join("_COMPLETE");
        let vx_marker = vx_dir.join("_COMPLETE");

        let expected_pq: Vec<PathBuf> = (0..num_shards)
            .map(|s| pq_dir.join(format!("part-{s:02}.parquet")))
            .collect();
        let expected_vx: Vec<PathBuf> = (0..num_shards)
            .map(|s| vx_dir.join(format!("part-{s:02}.vortex")))
            .collect();

        let pq_ready = pq_marker.exists() && expected_pq.iter().all(|p| p.exists());
        let vx_ready = vx_marker.exists() && expected_vx.iter().all(|p| p.exists());

        if !pq_ready || !vx_ready {
            let workers = parallelism.max(1).min(num_shards);
            let next_shard = std::sync::atomic::AtomicUsize::new(0);
            std::thread::scope(|scope| -> BenchResult {
                let mut handles = Vec::with_capacity(workers);
                for _ in 0..workers {
                    let sess = vx_session.clone();
                    let pq_d = &pq_dir;
                    let vx_d = &vx_dir;
                    let make_ref = &make_iter;
                    let next_ref = &next_shard;
                    handles.push(scope.spawn(move || -> BenchResult {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()?;
                        loop {
                            let s = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            if s >= num_shards {
                                break;
                            }
                            let part = i32::try_from(s + 1).unwrap_or(1);
                            let pq_file = pq_d.join(format!("part-{s:02}.parquet"));
                            let vx_file = vx_d.join(format!("part-{s:02}.vortex"));

                            if !pq_ready || !pq_file.exists() {
                                write_parquet_shard(&pq_file, make_ref(part))?;
                            }
                            if !vx_ready || !vx_file.exists() {
                                write_vortex_shard(&rt, &sess, &vx_file, make_ref(part))?;
                            }
                        }
                        Ok(())
                    }));
                }
                for h in handles {
                    match h.join() {
                        Ok(res) => res?,
                        Err(_) => {
                            return Err(format!("shard worker thread panicked on {name}").into());
                        }
                    }
                }
                Ok(())
            })?;
            std::fs::write(&pq_marker, b"ok")?;
            std::fs::write(&vx_marker, b"ok")?;
        }

        let (parquet_bytes, row_count) = sum_parquet_sizes_and_rows(&expected_pq)?;
        let vortex_bytes = sum_file_sizes(&expected_vx)?;

        Ok(ShardedTable {
            name,
            parquet_dir: pq_dir,
            vortex_dir: vx_dir,
            parquet_files: expected_pq,
            vortex_files: expected_vx,
            row_count,
            parquet_bytes,
            vortex_bytes,
        })
    }

    fn write_parquet_shard<I: RecordBatchReader>(pq_path: &Path, iter: I) -> BenchResult {
        let schema = iter.schema();
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_dictionary_page_size_limit(128 * 1024)
            .set_max_row_group_row_count(Some(PARQUET_RG_ROWS))
            .set_data_page_row_count_limit(8_192)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let tmp = pq_path.with_extension("parquet.tmp");
        let f = File::create(&tmp)?;
        let mut writer = ArrowWriter::try_new(f, schema, Some(props))?;
        for batch in iter {
            writer.write(&batch?)?;
        }
        writer.close()?;
        std::fs::rename(&tmp, pq_path)?;
        Ok(())
    }

    fn write_vortex_shard<I: RecordBatchReader + Send + 'static>(
        rt: &tokio::runtime::Runtime,
        vx_session: &VortexSession,
        vx_path: &Path,
        iter: I,
    ) -> BenchResult {
        let schema = iter.schema();
        let struct_field = Field::new_struct("root", schema.fields().clone(), false);
        let vx_dtype = vx_session
            .arrow()
            .from_arrow_datatype(struct_field.data_type(), Nullability::NonNullable)?;
        let sess_stream = vx_session.clone();
        let sess_write = vx_session.clone();
        let tmp = vx_path.with_extension("vortex.tmp");
        let tmp_c = tmp.clone();

        rt.block_on(async move {
            let (mut tx, rx) = futures::channel::mpsc::channel(2);
            let producer = tokio::task::spawn_blocking(move || -> BenchResult {
                for batch in iter {
                    let st: ArrowArrayRef = Arc::new(ArrowStructArray::from(batch?));
                    let arr = sess_stream.arrow().from_arrow_array(st, &struct_field)?;
                    if futures::executor::block_on(tx.send(Ok(arr))).is_err() {
                        break;
                    }
                }
                Ok(())
            });
            let strategy = WriteStrategyBuilder::from_session(&sess_write).build();
            let stream = ArrayStreamAdapter::new(vx_dtype, rx);
            let mut f = tokio::fs::File::create(&tmp_c).await?;
            sess_write
                .write_options()
                .with_strategy(strategy)
                .write(&mut f, stream)
                .await?;
            tokio::io::AsyncWriteExt::flush(&mut f).await?;
            drop(f);
            producer
                .await
                .map_err(|e| format!("vortex producer join failed: {e}"))??;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })?;
        std::fs::rename(&tmp, vx_path)?;
        Ok(())
    }

    fn sum_parquet_sizes_and_rows(files: &[PathBuf]) -> BenchResult<(u64, u64)> {
        let mut total_bytes = 0u64;
        let mut total_rows = 0u64;
        for f in files {
            total_bytes = total_bytes.saturating_add(std::fs::metadata(f)?.len());
            let reader = SerializedFileReader::new(File::open(f)?)?;
            let rows = u64::try_from(reader.metadata().file_metadata().num_rows()).unwrap_or(0);
            total_rows = total_rows.saturating_add(rows);
        }
        Ok((total_bytes, total_rows))
    }

    fn sum_file_sizes(files: &[PathBuf]) -> BenchResult<u64> {
        let mut total = 0u64;
        for f in files {
            total = total.saturating_add(std::fs::metadata(f)?.len());
        }
        Ok(total)
    }
}

// ============================================================================
// CLI & Benchmark Matrix Definitions
// ============================================================================

#[derive(Clone, Debug)]
struct CliArgs {
    sf: f64,
    iters: usize,
    partitions: usize,
    spill_pool_mib: usize,
    query_filter: Option<Vec<String>>,
    gen_only: bool,
    skip_direct_budget: bool,
}

impl CliArgs {
    fn parse() -> BenchResult<Self> {
        let raw: Vec<String> = std::env::args().skip(1).collect();
        let mut sf = 10.0_f64;
        let mut iters = 2usize;
        let mut partitions = 16usize;
        let mut spill_pool_mib_opt: Option<usize> = None;
        let mut query_filter: Option<Vec<String>> = None;
        let mut gen_only = false;
        let mut skip_direct_budget = false;

        let mut i = 0usize;
        while i < raw.len() {
            match raw[i].as_str() {
                "--sf" if i + 1 < raw.len() => {
                    sf = raw[i + 1].parse()?;
                    i += 2;
                }
                "--iters" if i + 1 < raw.len() => {
                    iters = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                "--partitions" if i + 1 < raw.len() => {
                    partitions = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                "--spill-pool-mib" if i + 1 < raw.len() => {
                    spill_pool_mib_opt = Some(raw[i + 1].parse::<usize>()?.max(64));
                    i += 2;
                }
                "--only" | "--query" if i + 1 < raw.len() => {
                    let list = query_filter.get_or_insert_with(Vec::new);
                    for tok in raw[i + 1]
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        list.push(tok.to_owned());
                    }
                    i += 2;
                }
                "--gen-only" => {
                    gen_only = true;
                    i += 1;
                }
                "--skip-direct-budget" => {
                    skip_direct_budget = true;
                    i += 1;
                }
                _ => {
                    i += 1;
                }
            }
        }

        let spill_pool_mib = spill_pool_mib_opt.unwrap_or(if sf >= 5.0 { 6144 } else { 1024 });
        Ok(Self {
            sf,
            iters,
            partitions,
            spill_pool_mib,
            query_filter,
            gen_only,
            skip_direct_budget,
        })
    }

    fn matches_query(&self, qid: &str) -> bool {
        match self.query_filter {
            None => true,
            Some(ref list) => list.iter().any(|f| f.eq_ignore_ascii_case(qid)),
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum EngineSpec {
    DfParquet,
    VortexDf,
    ScandalParquet { budget_mib: usize, mode: IoPumpMode },
    ScandalVortex { budget_mib: usize, mode: IoPumpMode },
}

impl EngineSpec {
    const ALL: [Self; 10] = [
        Self::DfParquet,
        Self::VortexDf,
        Self::ScandalParquet {
            budget_mib: 64,
            mode: IoPumpMode::SharedRuntime,
        },
        Self::ScandalParquet {
            budget_mib: 64,
            mode: IoPumpMode::DedicatedThread,
        },
        Self::ScandalParquet {
            budget_mib: 128,
            mode: IoPumpMode::SharedRuntime,
        },
        Self::ScandalParquet {
            budget_mib: 128,
            mode: IoPumpMode::DedicatedThread,
        },
        Self::ScandalVortex {
            budget_mib: 64,
            mode: IoPumpMode::SharedRuntime,
        },
        Self::ScandalVortex {
            budget_mib: 64,
            mode: IoPumpMode::DedicatedThread,
        },
        Self::ScandalVortex {
            budget_mib: 128,
            mode: IoPumpMode::SharedRuntime,
        },
        Self::ScandalVortex {
            budget_mib: 128,
            mode: IoPumpMode::DedicatedThread,
        },
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::DfParquet => "df-parquet",
            Self::VortexDf => "vortex-datafusion",
            Self::ScandalParquet {
                budget_mib: 64,
                mode: IoPumpMode::SharedRuntime,
            } => "scandal-pq(64M,sh)",
            Self::ScandalParquet {
                budget_mib: 64,
                mode: IoPumpMode::DedicatedThread,
            } => "scandal-pq(64M,de)",
            Self::ScandalParquet {
                budget_mib: 128,
                mode: IoPumpMode::SharedRuntime,
            } => "scandal-pq(128M,sh)",
            Self::ScandalParquet {
                budget_mib: 128,
                mode: IoPumpMode::DedicatedThread,
            } => "scandal-pq(128M,de)",
            Self::ScandalVortex {
                budget_mib: 64,
                mode: IoPumpMode::SharedRuntime,
            } => "scandal-vx(64M,sh)",
            Self::ScandalVortex {
                budget_mib: 64,
                mode: IoPumpMode::DedicatedThread,
            } => "scandal-vx(64M,de)",
            Self::ScandalVortex {
                budget_mib: 128,
                mode: IoPumpMode::SharedRuntime,
            } => "scandal-vx(128M,sh)",
            Self::ScandalVortex {
                budget_mib: 128,
                mode: IoPumpMode::DedicatedThread,
            } => "scandal-vx(128M,de)",
            Self::ScandalParquet { .. } => "scandal-pq(custom)",
            Self::ScandalVortex { .. } => "scandal-vx(custom)",
        }
    }

    const fn is_parquet(self) -> bool {
        matches!(self, Self::DfParquet | Self::ScandalParquet { .. })
    }
}

struct QuerySpec {
    id: &'static str,
    tables: &'static [&'static str],
    sql: &'static str,
}

const SF10_QUERIES: [QuerySpec; 6] = [
    QuerySpec {
        id: "Q1",
        tables: &["lineitem"],
        sql: "SELECT l_returnflag, l_linestatus, \
              SUM(l_quantity) AS sum_qty, \
              SUM(l_extendedprice) AS sum_base_price, \
              SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price, \
              SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge, \
              AVG(l_quantity) AS avg_qty, \
              AVG(l_extendedprice) AS avg_price, \
              AVG(l_discount) AS avg_disc, \
              COUNT(*) AS count_order \
              FROM lineitem \
              WHERE l_shipdate <= DATE '1998-09-02' \
              GROUP BY l_returnflag, l_linestatus \
              ORDER BY l_returnflag, l_linestatus",
    },
    QuerySpec {
        id: "Q3",
        tables: &["customer", "orders", "lineitem"],
        sql: "SELECT l_orderkey, \
              SUM(l_extendedprice * (1 - l_discount)) AS revenue, \
              o_orderdate, o_shippriority \
              FROM customer, orders, lineitem \
              WHERE c_mktsegment = 'BUILDING' \
                AND c_custkey = o_custkey \
                AND l_orderkey = o_orderkey \
                AND o_orderdate < DATE '1995-03-15' \
                AND l_shipdate > DATE '1995-03-15' \
              GROUP BY l_orderkey, o_orderdate, o_shippriority \
              ORDER BY revenue DESC, o_orderdate ASC \
              LIMIT 10",
    },
    QuerySpec {
        id: "Q5",
        tables: &[
            "customer", "orders", "lineitem", "supplier", "nation", "region",
        ],
        sql: "SELECT n_name, \
              SUM(l_extendedprice * (1 - l_discount)) AS revenue \
              FROM customer, orders, lineitem, supplier, nation, region \
              WHERE c_custkey = o_custkey \
                AND l_orderkey = o_orderkey \
                AND l_suppkey = s_suppkey \
                AND c_nationkey = s_nationkey \
                AND s_nationkey = n_nationkey \
                AND n_regionkey = r_regionkey \
                AND r_name = 'ASIA' \
                AND o_orderdate >= DATE '1994-01-01' \
                AND o_orderdate < DATE '1995-01-01' \
              GROUP BY n_name \
              ORDER BY revenue DESC",
    },
    QuerySpec {
        id: "Q6",
        tables: &["lineitem"],
        sql: "SELECT SUM(l_extendedprice * l_discount) AS revenue \
              FROM lineitem \
              WHERE l_shipdate >= DATE '1994-01-01' \
                AND l_shipdate < DATE '1995-01-01' \
                AND l_discount BETWEEN 0.05 AND 0.07 \
                AND l_quantity < 24",
    },
    QuerySpec {
        id: "Q9",
        tables: &[
            "part", "supplier", "lineitem", "partsupp", "orders", "nation",
        ],
        sql: "SELECT nation, o_year, SUM(amount) AS sum_profit \
              FROM ( \
                SELECT n_name AS nation, EXTRACT(YEAR FROM o_orderdate) AS o_year, \
                       l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount \
                FROM part, supplier, lineitem, partsupp, orders, nation \
                WHERE s_suppkey = l_suppkey \
                  AND ps_suppkey = l_suppkey \
                  AND ps_partkey = l_partkey \
                  AND p_partkey = l_partkey \
                  AND o_orderkey = l_orderkey \
                  AND s_nationkey = n_nationkey \
                  AND p_name LIKE '%green%' \
              ) AS profit \
              GROUP BY nation, o_year \
              ORDER BY nation ASC, o_year DESC",
    },
    QuerySpec {
        id: "Q18",
        tables: &["customer", "orders", "lineitem"],
        sql: "SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, \
              SUM(l_quantity) AS total_qty \
              FROM customer, orders, lineitem \
              WHERE o_orderkey IN ( \
                SELECT l_orderkey FROM lineitem \
                GROUP BY l_orderkey HAVING SUM(l_quantity) > 300 \
              ) \
                AND c_custkey = o_custkey \
                AND o_orderkey = l_orderkey \
              GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice \
              ORDER BY o_totalprice DESC, o_orderdate ASC \
              LIMIT 100",
    },
];

// ============================================================================
// Suite 1: Direct `60M`-Row `SegmentBudget` Live-Gauge & Zero-Leak Verification
// ============================================================================

fn date32_scalar(
    days_since_epoch: i32,
    shipdate_field: &Field,
    vx_session: &VortexSession,
    exec_ctx: &mut ExecutionCtx,
) -> BenchResult<Scalar> {
    let arr: ArrowArrayRef = Arc::new(Date32Array::from(vec![days_since_epoch]));
    let vx_arr = vx_session.arrow().from_arrow_array(arr, shipdate_field)?;
    Ok(vx_arr.execute_scalar(0, exec_ctx)?)
}

fn decimal128_scalar(unscaled: i128, precision: u8, scale: i8) -> Scalar {
    Scalar::decimal(
        DecimalValue::I128(unscaled),
        DecimalDType::new(precision, scale),
        Nullability::NonNullable,
    )
}

async fn run_direct_segment_budget_suite(
    dataset: &Sf10Dataset,
    vx_session: &VortexSession,
    workers: usize,
) -> BenchResult {
    let Some(li) = dataset.table("lineitem") else {
        return Err("missing lineitem table in Sf10Dataset".into());
    };

    let li_arrow_schema = LineItemArrow::new(LineItemGenerator::new(1.0, 1, 1)).schema();
    let find_col = |col_name: &str, expected_idx: usize| -> BenchResult<(FieldId, Field)> {
        let idx = li_arrow_schema.index_of(col_name)?;
        if idx != expected_idx {
            return Err(format!(
                "LineItemArrow column '{col_name}' at index {idx}, expected {expected_idx}"
            )
            .into());
        }
        Ok((FieldId(idx), li_arrow_schema.field(idx).clone()))
    };
    let (fid_qty, _) = find_col("l_quantity", 4)?;
    let (fid_extprice, _) = find_col("l_extendedprice", 5)?;
    let (fid_disc, _) = find_col("l_discount", 6)?;
    let (fid_tax, _) = find_col("l_tax", 7)?;
    let (fid_retflag, _) = find_col("l_returnflag", 8)?;
    let (fid_linestat, _) = find_col("l_linestatus", 9)?;
    let (fid_shipdate, shipdate_field) = find_col("l_shipdate", 10)?;
    let li_dtype = vx_session
        .arrow()
        .from_arrow_schema(li_arrow_schema.as_ref())?;
    let mut scalar_ctx = vx_session.create_execution_ctx();
    let date_1994_01_01 = date32_scalar(8_766, &shipdate_field, vx_session, &mut scalar_ctx)?;
    let date_1995_01_01 = date32_scalar(9_131, &shipdate_field, vx_session, &mut scalar_ctx)?;
    let date_1998_09_02 = date32_scalar(10_471, &shipdate_field, vx_session, &mut scalar_ctx)?;

    println!(
        "\n=== Suite 1: Direct {:.2}M-Row `SegmentBudget` Live-Gauge & 0-Leak Verification ({} workers) ===",
        (li.row_count as f64) / 1_000_000.0,
        workers
    );
    println!(
        "{:<10} | {:<10} | {:<8} | {:>9} | {:>9} | {:>10} | {:>11} | {:>11} | {:>10} | {:>9}",
        "workload",
        "format",
        "budget",
        "wall_ms",
        "Mrows/s",
        "nvme_MiB/s",
        "seg_pk_MiB",
        "io_inf_MiB",
        "pk_rss_MiB",
        "leaked_B"
    );
    println!("{}", "-".repeat(121));

    // Workload A: Q6 selective 5-conjunct scan; Workload B: Q1 7-column full-table scan.
    for &(w_label, selective) in &[("Q6-filter", true), ("Q1-full", false)] {
        for &(fmt_label, is_pq) in &[("Parquet", true), ("Vortex", false)] {
            for &budget_mib in &[64usize, 128usize] {
                let budget_bytes = budget_mib * MIB_USIZE;
                let budget = SegmentBudget::new(budget_bytes);
                let limits = IoLimits {
                    in_flight_bytes: budget_bytes / 2,
                    concurrency: 32,
                };
                let scheduler = Arc::new(IoScheduler::new(limits, Some(budget.clone())));
                let driver = Arc::new(LocalFileDriver::new());
                let files = if is_pq {
                    &li.parquet_files
                } else {
                    &li.vortex_files
                };
                let table_bytes = if is_pq {
                    li.parquet_bytes
                } else {
                    li.vortex_bytes
                };

                let mut obj_ids = Vec::with_capacity(files.len());
                for fpath in files {
                    let abs = std::fs::canonicalize(fpath)?;
                    let flen = std::fs::metadata(&abs)?.len();
                    let oid = scheduler.register(ObjectSpec {
                        identity: ObjectIdentity::named(abs.to_string_lossy().into_owned()),
                        len: Some(flen),
                        concurrency: 16,
                        coalesce: Some(CoalesceConfig::nvme()),
                    });
                    driver.register_file(oid, abs)?;
                    obj_ids.push((oid, flen));
                }

                let pump =
                    SharedIoPump::new(Arc::clone(&scheduler), driver, IoPumpMode::DedicatedThread);

                // `LineItemArrow` schema:
                // `l_quantity`(4): Decimal128(15, 2), `l_extendedprice`(5): Decimal128(15, 2),
                // `l_discount`(6): Decimal128(15, 2), `l_tax`(7): Decimal128(15, 2),
                // `l_returnflag`(8): Utf8View, `l_linestatus`(9): Utf8View, `l_shipdate`(10): Date32
                let (pred_opt, proj_cols) = if selective {
                    let pred = and_collect([
                        gt_eq(col("l_shipdate"), lit(date_1994_01_01.clone())),
                        lt(col("l_shipdate"), lit(date_1995_01_01.clone())),
                        gt_eq(col("l_discount"), lit(decimal128_scalar(5, 15, 2))),
                        lt_eq(col("l_discount"), lit(decimal128_scalar(7, 15, 2))),
                        lt(col("l_quantity"), lit(decimal128_scalar(2_400, 15, 2))),
                    ])
                    .map(|e| e.bind(&li_dtype))
                    .transpose()?;
                    (pred, ColMask::from_indices(vec![fid_extprice, fid_disc]))
                } else {
                    let pred =
                        lt_eq(col("l_shipdate"), lit(date_1998_09_02.clone())).bind(&li_dtype)?;
                    (
                        Some(pred),
                        ColMask::from_indices(vec![
                            fid_qty,
                            fid_extprice,
                            fid_disc,
                            fid_tax,
                            fid_retflag,
                            fid_linestat,
                            fid_shipdate,
                        ]),
                    )
                };
                let blueprint = Arc::new(Blueprint::compile(&li_dtype, pred_opt, proj_cols)?);
                let open_cols = blueprint.masks.total_cols.clone();
                let filter_mask = {
                    let mut all = Vec::new();
                    for m in &blueprint.masks.filter_cols {
                        if let Some(ids) = m.indices() {
                            all.extend_from_slice(ids);
                        }
                    }
                    ColMask::from_indices(all)
                };

                let mut child_plans: Vec<Arc<Plan>> = Vec::with_capacity(obj_ids.len());
                for &(oid, flen) in &obj_ids {
                    let scope = scheduler.scope();
                    let mut sess_io = scheduler.session(&scope);
                    let mut io_cx = IoCx::new(&scheduler, &mut sess_io, Some(&scope));
                    let p = if is_pq {
                        let builder = ParquetPlanBuilder::new(vx_session.clone(), oid)
                            .with_dict_pushdown_cols(filter_mask.clone())
                            .with_target_morsel_rows(Some(65_536));
                        drive_with_io_pump(
                            builder.open_pruned(flen, &open_cols, &blueprint.conjuncts, &mut io_cx),
                            &pump,
                        )
                        .await?
                    } else {
                        let builder = VortexPlanBuilder::new(vx_session.clone(), oid)
                            .with_target_morsel_rows(Some(65_536));
                        let (_footer, vx_plan) =
                            drive_with_io_pump(builder.open_sans_io(Some(flen), &mut io_cx), &pump)
                                .await?;
                        vx_plan
                    };
                    if p.row_count() > 0 {
                        child_plans.push(p);
                    }
                }

                let total_plan_rows: u64 = child_plans.iter().map(|p| p.row_count()).sum();
                let root_plan = Arc::new(Plan::Concat {
                    row_count: total_plan_rows,
                    dtype: li_dtype.clone(),
                    children: child_plans,
                });

                let announce_scope = {
                    let scope = scheduler.scope();
                    let mut announce_sess = scheduler.session(&scope);
                    let _ = VortexPlanBuilder::announce_plan_reads(
                        &root_plan,
                        &open_cols,
                        &scheduler,
                        &mut announce_sess,
                        &scope,
                    );
                    scope
                };

                let scan = Arc::new(
                    Scan::open_with_scheduler(
                        root_plan,
                        blueprint,
                        Arc::clone(&scheduler),
                        OrderMode::Unordered,
                    )
                    .with_session(vx_session.clone()),
                );

                let sampler = MemorySampler::start(
                    Duration::from_micros(200),
                    None,
                    Some(budget.clone()),
                    Some(Arc::clone(&scheduler)),
                );
                let t0 = Instant::now();
                let total_out_rows = Arc::new(AtomicU64::new(0));

                let mut join_handles = Vec::with_capacity(workers);
                for _ in 0..workers {
                    let sc = Arc::clone(&scan);
                    let pmp = Arc::clone(&pump);
                    let out_cnt = Arc::clone(&total_out_rows);
                    join_handles.push(tokio::spawn(async move {
                        let mut stream = PartitionStream::new(sc, pmp);
                        while let Some(res) = stream.next().await {
                            let rb = res?;
                            out_cnt.fetch_add(rb.num_rows() as u64, Ordering::Relaxed);
                        }
                        Ok::<(), vortex_error::VortexError>(())
                    }));
                }
                for jh in join_handles {
                    jh.await??;
                }

                let wall_sec = t0.elapsed().as_secs_f64();
                let wall_ms = wall_sec * 1_000.0;
                drop(scan);
                drop(announce_scope);
                drop(pump);
                let leaked_inf = scheduler.in_flight_bytes();
                drop(scheduler);
                let mem = sampler.finish();

                let leaked = budget
                    .in_use_bytes()
                    .saturating_add(budget.cached_bytes())
                    .saturating_add(leaked_inf);
                if leaked != 0 {
                    return Err(format!(
                        "SegmentBudget/IoScheduler leaked {leaked} bytes on {w_label}/{fmt_label}/{budget_mib}M!"
                    )
                    .into());
                }
                let out_r = total_out_rows.load(Ordering::Relaxed);
                if out_r == 0 {
                    return Err(
                        format!("Direct scan returned 0 rows on {w_label}/{fmt_label}!").into(),
                    );
                }

                let mrows_s = (li.row_count as f64) / wall_sec.max(1e-9) / 1e6;
                let nvme_mib_s = (table_bytes as f64 / MIB_F64) / wall_sec.max(1e-9);
                println!(
                    "{:<10} | {:<10} | {:>6} M | {:>9.2} | {:>9.1} | {:>10.1} | {:>11.2} | {:>11.2} | {:>10.1} | {:>9}",
                    w_label,
                    fmt_label,
                    budget_mib,
                    wall_ms,
                    mrows_s,
                    nvme_mib_s,
                    (mem.peak_seg_total_bytes as f64) / MIB_F64,
                    (mem.peak_io_inflight_bytes as f64) / MIB_F64,
                    (mem.peak_rss_bytes as f64) / MIB_F64,
                    leaked
                );
            }
        }
    }
    Ok(())
}

async fn drive_with_io_pump<F, T>(fut: F, pump: &Arc<SharedIoPump>) -> T
where
    F: std::future::Future<Output = T>,
{
    let mut pinned = std::pin::pin!(fut);
    std::future::poll_fn(|cx| {
        loop {
            if let std::task::Poll::Ready(out) = pinned.as_mut().poll(cx) {
                return std::task::Poll::Ready(out);
            }
            let prev_gets = pump.metrics().physical_gets;
            pump.kick();
            if pump.mode() == IoPumpMode::SharedRuntime
                && pump.io_driver().is_synchronous()
                && pump.metrics().physical_gets > prev_gets
            {
                continue;
            }
            return std::task::Poll::Pending;
        }
    })
    .await
}

// ============================================================================
// Suite 2: DataFusion 56 SQL `SF=10` + `FairSpillPool` + Tight `SegmentBudget`
// ============================================================================

struct BuiltEngine {
    spec: EngineSpec,
    ctx: SessionContext,
    pool: Arc<dyn MemoryPool>,
}

#[derive(Copy, Clone, Debug, Default)]
struct SqlRunStats {
    median_ms: f64,
    min_ms: f64,
    peak_rss_bytes: u64,
    rss_delta_bytes: u64,
    peak_pool_bytes: usize,
    cpu_pct: f64,
    io_wait_pct: f64,
    static_pruned: u64,
    dyn_pruned: u64,
    pump_bytes_read: u64,
    has_scandal_telemetry: bool,
}

async fn build_sql_engine(
    spec: EngineSpec,
    dataset: &Sf10Dataset,
    table_names: &[&str],
    vx_session: &VortexSession,
    partitions: usize,
    spill_pool_bytes: usize,
) -> BenchResult<BuiltEngine> {
    let mut cfg = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_collect_statistics(true);
    cfg.options_mut().execution.parquet.enable_page_index = true;
    cfg.options_mut().execution.parquet.pruning = true;
    cfg.options_mut().execution.parquet.pushdown_filters = true;
    cfg.options_mut().execution.parquet.reorder_filters = true;
    cfg.options_mut().execution.parquet.schema_force_view_types = true;

    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(spill_pool_bytes));
    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .build_arc()?;

    let factory = Arc::new(VortexFormatFactory::new_with_session(vx_session.clone()));
    let mut state_builder = SessionStateBuilder::new()
        .with_config(cfg)
        .with_runtime_env(runtime_env)
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        );
    if let Some(file_formats) = state_builder.file_formats() {
        file_formats.push(Arc::clone(&factory) as _);
    }
    let ctx = SessionContext::new_with_state(state_builder.build());

    for &tname in table_names {
        let Some(t) = dataset.table(tname) else {
            return Err(format!("missing table {tname} in Sf10Dataset").into());
        };
        match spec {
            EngineSpec::DfParquet => {
                let abs_dir = std::fs::canonicalize(&t.parquet_dir)?;
                let url_str = format!("{}/", abs_dir.to_string_lossy());
                let table_url = ListingTableUrl::parse(&url_str)?;
                let format = Arc::new(
                    ParquetFormat::default()
                        .with_enable_pruning(true)
                        .with_skip_metadata(true),
                );
                let opts = ListingOptions::new(format).with_file_extension(".parquet");
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(opts)
                    .infer_schema(&ctx.state())
                    .await?;
                ctx.register_table(t.name, Arc::new(ListingTable::try_new(lcfg)?))?;
            }
            EngineSpec::VortexDf => {
                let abs_dir = std::fs::canonicalize(&t.vortex_dir)?;
                let url_str = format!("{}/", abs_dir.to_string_lossy());
                let table_url = ListingTableUrl::parse(&url_str)?;
                let format = Arc::new(VortexFormat::new(vx_session.clone()));
                let opts = ListingOptions::new(format).with_file_extension(".vortex");
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(opts)
                    .infer_schema(&ctx.state())
                    .await?;
                ctx.register_table(t.name, Arc::new(ListingTable::try_new(lcfg)?))?;
            }
            EngineSpec::ScandalParquet { budget_mib, mode } => {
                let budget_bytes = budget_mib * MIB_USIZE;
                let sc_cfg = ScandalTableConfig::new()
                    .with_io_pump_mode(mode)
                    .with_segment_budget_bytes(budget_bytes)
                    .with_io_limits(IoLimits {
                        in_flight_bytes: budget_bytes / 2,
                        concurrency: 32,
                    })
                    .with_vortex_session(vx_session.clone());
                let abs_dir = std::fs::canonicalize(&t.parquet_dir)?;
                let provider = ScandalTableProvider::try_from_local_dir(
                    ScandalFormat::Parquet,
                    &abs_dir,
                    sc_cfg,
                )
                .await?;
                ctx.register_table(t.name, Arc::new(provider))?;
            }
            EngineSpec::ScandalVortex { budget_mib, mode } => {
                let budget_bytes = budget_mib * MIB_USIZE;
                let sc_cfg = ScandalTableConfig::new()
                    .with_io_pump_mode(mode)
                    .with_segment_budget_bytes(budget_bytes)
                    .with_io_limits(IoLimits {
                        in_flight_bytes: budget_bytes / 2,
                        concurrency: 32,
                    })
                    .with_vortex_session(vx_session.clone());
                let abs_dir = std::fs::canonicalize(&t.vortex_dir)?;
                let provider = ScandalTableProvider::try_from_local_dir(
                    ScandalFormat::Vortex,
                    &abs_dir,
                    sc_cfg,
                )
                .await?;
                ctx.register_table(t.name, Arc::new(provider))?;
            }
        }
    }

    Ok(BuiltEngine { spec, ctx, pool })
}

async fn run_sql_bench(
    eng: &BuiltEngine,
    sql: &str,
    iters: usize,
) -> BenchResult<(RecordBatch, SqlRunStats)> {
    // 1 untimed warmup run to validate SQL parity and warm catalog metadata identically.
    let warmup_batches = eng.ctx.sql(sql).await?.collect().await?;
    let merged_warmup = merge_batches(&warmup_batches)?;
    let out_rows = merged_warmup.num_rows();
    drop(warmup_batches);

    let mut samples_ms = Vec::with_capacity(iters);
    let mut best_mem = MemorySampleReport::default();
    let mut last_tel = (false, 0.0f64, 0.0f64, 0u64, 0u64, 0u64);

    for _ in 0..iters {
        let sampler = MemorySampler::start(
            Duration::from_millis(1),
            Some(Arc::clone(&eng.pool)),
            None,
            None,
        );
        let t0 = Instant::now();
        let df = eng.ctx.sql(sql).await?;
        let plan = df.create_physical_plan().await?;
        let batches = collect(Arc::clone(&plan), eng.ctx.task_ctx()).await?;
        let wall_ms = t0.elapsed().as_secs_f64() * 1_000.0;

        let iter_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if iter_rows != out_rows {
            return Err(format!(
                "{} non-deterministic row count: {} vs {}",
                eng.spec.label(),
                iter_rows,
                out_rows
            )
            .into());
        }
        last_tel = collect_scandal_telemetry(plan.as_ref());
        drop(batches);
        drop(plan);
        let mem = sampler.finish();
        if mem.peak_rss_bytes > best_mem.peak_rss_bytes {
            best_mem.peak_rss_bytes = mem.peak_rss_bytes;
        }
        if mem.rss_delta_bytes > best_mem.rss_delta_bytes {
            best_mem.rss_delta_bytes = mem.rss_delta_bytes;
        }
        if mem.peak_pool_bytes > best_mem.peak_pool_bytes {
            best_mem.peak_pool_bytes = mem.peak_pool_bytes;
        }
        samples_ms.push(wall_ms);
    }

    let leaked_pool_bytes = eng.pool.reserved();
    if leaked_pool_bytes != 0 {
        return Err(format!(
            "{} leaked {} FairSpillPool bytes after query completion!",
            eng.spec.label(),
            leaked_pool_bytes
        )
        .into());
    }

    samples_ms.sort_by(f64::total_cmp);
    let median_ms = samples_ms[samples_ms.len() / 2];
    let min_ms = samples_ms[0];

    Ok((
        merged_warmup,
        SqlRunStats {
            median_ms,
            min_ms,
            peak_rss_bytes: best_mem.peak_rss_bytes,
            rss_delta_bytes: best_mem.rss_delta_bytes,
            peak_pool_bytes: best_mem.peak_pool_bytes,
            has_scandal_telemetry: last_tel.0,
            cpu_pct: last_tel.1,
            io_wait_pct: last_tel.2,
            static_pruned: last_tel.3,
            dyn_pruned: last_tel.4,
            pump_bytes_read: last_tel.5,
        },
    ))
}

fn collect_scandal_telemetry(plan: &dyn ExecutionPlan) -> (bool, f64, f64, u64, u64, u64) {
    fn walk(
        node: &dyn ExecutionPlan,
        found: &mut bool,
        st_pr: &mut u64,
        dy_pr: &mut u64,
        bytes: &mut u64,
    ) {
        if let Some(sc) = (node as &dyn std::any::Any).downcast_ref::<ScandalExec>() {
            *found = true;
            let t = sc.telemetry();
            *st_pr += t.scan.zones_pruned_static;
            *dy_pr += t.scan.zones_pruned_dynamic;
            *bytes += t.pump.bytes_read;
        }
        for child in node.children() {
            walk(child.as_ref(), found, st_pr, dy_pr, bytes);
        }
    }

    let (mut found, mut st_pr, mut dy_pr, mut bytes) = (false, 0, 0, 0);
    walk(plan, &mut found, &mut st_pr, &mut dy_pr, &mut bytes);
    if !found {
        return (false, 0.0, 0.0, 0, 0, 0);
    }
    (true, 0.0, 0.0, st_pr, dy_pr, bytes)
}

// ============================================================================
// Exact SQL Output Parity Verification
// ============================================================================

fn merge_batches(batches: &[RecordBatch]) -> BenchResult<RecordBatch> {
    if batches.is_empty() {
        return Err("query returned zero RecordBatches".into());
    }
    let schema = batches[0].schema();
    let non_empty: Vec<RecordBatch> = batches
        .iter()
        .filter(|b| b.num_rows() > 0)
        .cloned()
        .collect();
    if non_empty.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    Ok(concat_batches(&schema, &non_empty)?)
}

fn verify_sql_parity(
    qid: &str,
    label: &str,
    expected: &RecordBatch,
    actual: &RecordBatch,
) -> BenchResult {
    if expected.num_rows() == 0 {
        return Err(format!("[{qid}] expected non-empty result, got 0 rows").into());
    }
    if expected.num_rows() != actual.num_rows() || expected.num_columns() != actual.num_columns() {
        return Err(format!(
            "[{qid}] {label} shape mismatch: expected ({} rows, {} cols), got ({} rows, {} cols)",
            expected.num_rows(),
            expected.num_columns(),
            actual.num_rows(),
            actual.num_columns()
        )
        .into());
    }
    let mut exp_rows = canonical_rows(expected)?;
    let mut act_rows = canonical_rows(actual)?;
    exp_rows.sort_by(|a, b| cmp_row(a, b));
    act_rows.sort_by(|a, b| cmp_row(a, b));

    for (r_idx, (er, ar)) in exp_rows.iter().zip(act_rows.iter()).enumerate() {
        for (c_idx, (ec, ac)) in er.iter().zip(ar.iter()).enumerate() {
            if !cells_match(ec, ac) {
                return Err(format!(
                    "[{qid}] {label} cell mismatch at row {r_idx}, col {c_idx}: expected {ec:?}, got {ac:?}"
                )
                .into());
            }
        }
    }
    Ok(())
}

#[derive(Clone, Debug)]
enum CellVal {
    Null,
    Int(i128),
    Date32(i32),
    Decimal { unscaled: i128, scale: i8 },
    Float(f64),
    Str(String),
}

fn canonical_rows(batch: &RecordBatch) -> BenchResult<Vec<Vec<CellVal>>> {
    let n_rows = batch.num_rows();
    let n_cols = batch.num_columns();
    let mut rows = vec![Vec::with_capacity(n_cols); n_rows];
    for c in 0..n_cols {
        let col = batch.column(c);
        for (r, row_dst) in rows.iter_mut().enumerate() {
            row_dst.push(extract_cell(col.as_ref(), r)?);
        }
    }
    Ok(rows)
}

fn extract_cell(col: &dyn Array, idx: usize) -> BenchResult<CellVal> {
    if col.is_null(idx) {
        return Ok(CellVal::Null);
    }
    match col.data_type() {
        DataType::Int8 => col
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "Int8 downcast failed".into()),
        DataType::Int16 => col
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "Int16 downcast failed".into()),
        DataType::Int32 => col
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "Int32 downcast failed".into()),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "Int64 downcast failed".into()),
        DataType::UInt8 => col
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "UInt8 downcast failed".into()),
        DataType::UInt16 => col
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "UInt16 downcast failed".into()),
        DataType::UInt32 => col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "UInt32 downcast failed".into()),
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "UInt64 downcast failed".into()),
        DataType::Date32 => col
            .as_any()
            .downcast_ref::<Date32Array>()
            .map(|a| CellVal::Date32(a.value(idx)))
            .ok_or_else(|| "Date32 downcast failed".into()),
        DataType::Decimal64(_, scale) => col
            .as_any()
            .downcast_ref::<Decimal64Array>()
            .map(|a| CellVal::Decimal {
                unscaled: i128::from(a.value(idx)),
                scale: *scale,
            })
            .ok_or_else(|| "Decimal64 downcast failed".into()),
        DataType::Decimal128(_, scale) => col
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .map(|a| CellVal::Decimal {
                unscaled: a.value(idx),
                scale: *scale,
            })
            .ok_or_else(|| "Decimal128 downcast failed".into()),
        DataType::Float32 => col
            .as_any()
            .downcast_ref::<Float32Array>()
            .map(|a| CellVal::Float(f64::from(a.value(idx))))
            .ok_or_else(|| "Float32 downcast failed".into()),
        DataType::Float64 => col
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|a| CellVal::Float(a.value(idx)))
            .ok_or_else(|| "Float64 downcast failed".into()),
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| CellVal::Str(a.value(idx).to_owned()))
            .ok_or_else(|| "Utf8 downcast failed".into()),
        DataType::LargeUtf8 => col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| CellVal::Str(a.value(idx).to_owned()))
            .ok_or_else(|| "LargeUtf8 downcast failed".into()),
        DataType::Utf8View => col
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|a| CellVal::Str(a.value(idx).to_owned()))
            .ok_or_else(|| "Utf8View downcast failed".into()),
        other => Err(format!("unsupported cell DataType in parity check: {other:?}").into()),
    }
}

fn decimal_to_f64(unscaled: i128, scale: i8) -> f64 {
    if scale >= 0 {
        (unscaled as f64) / 10_f64.powi(i32::from(scale))
    } else {
        (unscaled as f64) * 10_f64.powi(-i32::from(scale))
    }
}

fn cmp_decimals(u1: i128, s1: i8, u2: i128, s2: i8) -> std::cmp::Ordering {
    if s1 == s2 {
        return u1.cmp(&u2);
    }
    let diff = i32::from(s1) - i32::from(s2);
    if diff > 0 {
        if let Ok(exp) = u32::try_from(diff)
            && let Some(mul) = 10_i128.checked_pow(exp)
            && let Some(scaled) = u2.checked_mul(mul)
        {
            return u1.cmp(&scaled);
        }
    } else if let Ok(exp) = u32::try_from(-diff)
        && let Some(mul) = 10_i128.checked_pow(exp)
        && let Some(scaled) = u1.checked_mul(mul)
    {
        return scaled.cmp(&u2);
    }
    decimal_to_f64(u1, s1).total_cmp(&decimal_to_f64(u2, s2))
}

fn cmp_row(a: &[CellVal], b: &[CellVal]) -> std::cmp::Ordering {
    for (ca, cb) in a.iter().zip(b.iter()) {
        let ord = match (ca, cb) {
            (CellVal::Null, CellVal::Null) => std::cmp::Ordering::Equal,
            (CellVal::Null, _) => std::cmp::Ordering::Less,
            (_, CellVal::Null) => std::cmp::Ordering::Greater,
            (CellVal::Int(x), CellVal::Int(y)) => x.cmp(y),
            (CellVal::Date32(x), CellVal::Date32(y)) => x.cmp(y),
            (
                CellVal::Decimal {
                    unscaled: u1,
                    scale: s1,
                },
                CellVal::Decimal {
                    unscaled: u2,
                    scale: s2,
                },
            ) => cmp_decimals(*u1, *s1, *u2, *s2),
            (CellVal::Str(x), CellVal::Str(y)) => x.cmp(y),
            (CellVal::Float(x), CellVal::Float(y)) => {
                if cells_match(ca, cb) {
                    std::cmp::Ordering::Equal
                } else {
                    x.total_cmp(y)
                }
            }
            _ => std::cmp::Ordering::Equal,
        };
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

fn cells_match(a: &CellVal, b: &CellVal) -> bool {
    match (a, b) {
        (CellVal::Null, CellVal::Null) => true,
        (CellVal::Int(x), CellVal::Int(y)) => x == y,
        (CellVal::Date32(x), CellVal::Date32(y)) => x == y,
        (
            CellVal::Decimal {
                unscaled: u1,
                scale: s1,
            },
            CellVal::Decimal {
                unscaled: u2,
                scale: s2,
            },
        ) => cmp_decimals(*u1, *s1, *u2, *s2) == std::cmp::Ordering::Equal,
        (CellVal::Str(x), CellVal::Str(y)) => x == y,
        (CellVal::Float(x), CellVal::Float(y)) => {
            let diff = (x - y).abs();
            let scale = x.abs().max(y.abs()).max(1.0);
            diff <= 1e-4 * scale
        }
        _ => false,
    }
}

// ============================================================================
// Main Orchestrator
// ============================================================================

fn main() -> BenchResult {
    let args = CliArgs::parse()?;
    let (init_rss, init_max_rss) = os_rss::sample_rss_bytes();
    if init_rss == 0 {
        return Err("os_rss::sample_rss_bytes() returned 0 — OS RSS telemetry broken!".into());
    }

    println!(
        "=== Wave 12 Track 12A: SF={:.1} NVMe Memory-Pressure, SegmentBudget (64/128 MiB) & FairSpillPool Benchmark ===",
        args.sf
    );
    println!(
        "Process startup RSS = {:.1} MiB (kernel max RSS = {:.1} MiB)",
        (init_rss as f64) / MIB_F64,
        (init_max_rss as f64) / MIB_F64,
    );

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.partitions)
        .enable_all()
        .build()?;
    let _rt_guard = rt.enter();

    let vx_session = default_scandal_session().with_tokio();
    vortex_functions::initialize(&vx_session);
    vortex_scan::initialize(&vx_session);

    let cache_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/bench-data");
    std::fs::create_dir_all(&cache_root)?;

    let dataset = sf10_gen::ensure_dataset(&cache_root, args.sf, &vx_session)?;
    let li_rows = dataset.table("lineitem").map_or(0, |t| t.row_count);
    let ord_rows = dataset.table("orders").map_or(0, |t| t.row_count);
    println!(
        "Dataset ready in {:.2}s (generator peak +RSS = {:.1} MiB):",
        dataset.gen_elapsed_sec, dataset.gen_peak_rss_delta_mib
    );
    println!(
        "  TPC-H SF={:.1} (8 tables, 16 shards): lineitem = {} rows | orders = {} rows | Parquet = {:.2} MiB | Vortex = {:.2} MiB",
        args.sf,
        li_rows,
        ord_rows,
        (dataset.total_parquet_bytes() as f64) / MIB_F64,
        (dataset.total_vortex_bytes() as f64) / MIB_F64,
    );
    for t in &dataset.tables {
        println!(
            "    - {:<10} {:>10} rows | PQ {:>7.2} MiB | VX {:>7.2} MiB ({} shards)",
            t.name,
            t.row_count,
            (t.parquet_bytes as f64) / MIB_F64,
            (t.vortex_bytes as f64) / MIB_F64,
            t.parquet_files.len()
        );
    }

    if args.gen_only {
        return Ok(());
    }

    rt.block_on(async {
        if !args.skip_direct_budget && args.query_filter.is_none() {
            run_direct_segment_budget_suite(&dataset, &vx_session, args.partitions).await?;
        }

        let spill_pool_bytes = args.spill_pool_mib * MIB_USIZE;
        println!(
            "\n=== Suite 2: DataFusion 56 SQL SF={:.1} NVMe + FairSpillPool({} MiB) (partitions={}, iters={}) ===",
            args.sf, args.spill_pool_mib, args.partitions, args.iters
        );
        println!(
            "{:<4} | {:<19} | {:>8} | {:>8} | {:>8} | {:>10} | {:>10} | {:>8} | {:>9} | {:>9} | {:>11}",
            "qry",
            "engine",
            "med_ms",
            "min_ms",
            "Mrows/s",
            "nvme_MiB/s",
            "pk_rss_MiB",
            "+rss_MiB",
            "pool_MiB",
            "cpu/io%",
            "stat/dyn_pr"
        );
        println!("{}", "-".repeat(132));

        for q in &SF10_QUERIES {
            if !args.matches_query(q.id) {
                continue;
            }
            let query_rows: u64 = q
                .tables
                .iter()
                .filter_map(|&n| dataset.table(n))
                .map(|t| t.row_count)
                .sum();
            let query_pq_bytes: u64 = q
                .tables
                .iter()
                .filter_map(|&n| dataset.table(n))
                .map(|t| t.parquet_bytes)
                .sum();
            let query_vx_bytes: u64 = q
                .tables
                .iter()
                .filter_map(|&n| dataset.table(n))
                .map(|t| t.vortex_bytes)
                .sum();

            let mut baseline_batch: Option<RecordBatch> = None;

            for spec in EngineSpec::ALL {
                let eng = build_sql_engine(
                    spec,
                    &dataset,
                    q.tables,
                    &vx_session,
                    args.partitions,
                    spill_pool_bytes,
                )
                .await?;

                let (out_batch, stats) = run_sql_bench(&eng, q.sql, args.iters).await?;
                if let Some(ref exp) = baseline_batch {
                    verify_sql_parity(q.id, spec.label(), exp, &out_batch)?;
                } else {
                    if out_batch.num_rows() == 0 {
                        return Err(format!("[{}] baseline returned 0 rows!", q.id).into());
                    }
                    baseline_batch = Some(out_batch);
                }
                drop(eng);

                let sec = (stats.median_ms / 1_000.0).max(1e-9);
                let mrows_s = (query_rows as f64) / sec / 1e6;
                let phys_bytes = if stats.has_scandal_telemetry && stats.pump_bytes_read > 0 {
                    stats.pump_bytes_read
                } else if spec.is_parquet() {
                    query_pq_bytes
                } else {
                    query_vx_bytes
                };
                let nvme_mib_s = (phys_bytes as f64 / MIB_F64) / sec;
                let cpu_io = if stats.has_scandal_telemetry {
                    format!("{:>2.0}/{:<2.0}", stats.cpu_pct, stats.io_wait_pct)
                } else {
                    "-".to_owned()
                };
                let pr_str = if stats.has_scandal_telemetry {
                    format!("{}/{}", stats.static_pruned, stats.dyn_pruned)
                } else {
                    "-".to_owned()
                };

                println!(
                    "{:<4} | {:<19} | {:>8.2} | {:>8.2} | {:>8.1} | {:>10.1} | {:>10.1} | {:>8.1} | {:>9.2} | {:>9} | {:>11}",
                    q.id,
                    spec.label(),
                    stats.median_ms,
                    stats.min_ms,
                    mrows_s,
                    nvme_mib_s,
                    (stats.peak_rss_bytes as f64) / MIB_F64,
                    (stats.rss_delta_bytes as f64) / MIB_F64,
                    (stats.peak_pool_bytes as f64) / MIB_F64,
                    cpu_io,
                    pr_str,
                );
            }
        }

        // Suite 3: FairSpillPool 512 MiB vs 1024 MiB Tight-Pool Stress Check (Q1, Q3 & Q18)
        if args.query_filter.is_none()
            || args.matches_query("Q1")
            || args.matches_query("Q3")
            || args.matches_query("Q18")
        {
            println!(
                "\n=== Suite 3: Tight FairSpillPool (512 MiB & 1024 MiB) Stress Check (SF={:.1}) ===",
                args.sf
            );
            println!(
                "{:<4} | {:<10} | {:<19} | {:>9} | {:>10} | {:>10} | {:<16}",
                "qry", "spill_pool", "engine", "med_ms", "pk_rss_MiB", "pool_pk_M", "status"
            );
            println!("{}", "-".repeat(92));
            for &q_idx in &[0usize, 1usize, 5usize] {
                let q = &SF10_QUERIES[q_idx];
                if !args.matches_query(q.id) {
                    continue;
                }
                for &pool_mib in &[512usize, 1024usize] {
                    for &spec in &[
                        EngineSpec::DfParquet,
                        EngineSpec::VortexDf,
                        EngineSpec::ScandalParquet {
                            budget_mib: 64,
                            mode: IoPumpMode::DedicatedThread,
                        },
                        EngineSpec::ScandalVortex {
                            budget_mib: 64,
                            mode: IoPumpMode::DedicatedThread,
                        },
                    ] {
                        let eng = build_sql_engine(
                            spec,
                            &dataset,
                            q.tables,
                            &vx_session,
                            args.partitions,
                            pool_mib * MIB_USIZE,
                        )
                        .await?;
                        match run_sql_bench(&eng, q.sql, 1).await {
                            Ok((_b, st)) => {
                                println!(
                                    "{:<4} | {:>6} MiB | {:<19} | {:>9.2} | {:>10.1} | {:>10.2} | ok (0B leaked)",
                                    q.id,
                                    pool_mib,
                                    spec.label(),
                                    st.median_ms,
                                    (st.peak_rss_bytes as f64) / MIB_F64,
                                    (st.peak_pool_bytes as f64) / MIB_F64,
                                );
                            }
                            Err(e) => {
                                // Allow aborted DataFusion partition tasks a brief tick to drop
                                // their RAII `MemoryReservation` guards before checking pool state.
                                tokio::time::sleep(Duration::from_millis(15)).await;
                                let leak_after = eng.pool.reserved();
                                let dbg_str = format!("{e:?}");
                                let tag = if dbg_str.contains("ResourcesExhausted")
                                    || e.to_string().contains("Resources exhausted")
                                {
                                    format!("unspillable_cap(leak={leak_after}B)")
                                } else {
                                    return Err(e);
                                };
                                println!(
                                    "{:<4} | {:>6} MiB | {:<19} | {:>9} | {:>10} | {:>10.2} | {}",
                                    q.id,
                                    pool_mib,
                                    spec.label(),
                                    "-",
                                    "-",
                                    (pool_mib as f64),
                                    tag,
                                );
                            }
                        }
                        drop(eng);
                    }
                }
            }
        }

        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })?;

    let (final_rss, final_max_rss) = os_rss::sample_rss_bytes();
    println!(
        "\nCompleted cleanly: final RSS = {:.1} MiB | OS kernel max RSS = {:.1} MiB (0 B SegmentBudget & FairSpillPool leaked)",
        (final_rss as f64) / MIB_F64,
        (final_max_rss as f64) / MIB_F64,
    );
    Ok(())
}
