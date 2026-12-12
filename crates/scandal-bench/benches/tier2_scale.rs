//! Tier-2 Extreme-Scale Standalone Validation (`DESIGN.md` §7.3 & `S2`/`S4`):
//! 1. `wide_10k` (`10,000` columns × `10,000` rows, projecting $K=5$, `S2` ultra-wide gate):
//!    `scandal-parquet` vs `parquet-rs` and `scandal-vortex` vs `vortex-v1`/`vortex-v2` (NVMe & `s3_50ms`),
//!    plus $O(K)$ open+scan scaling comparison against `wide_1k` (`1,000` cols -> `10,000` cols).
//! 2. `lineitem_sf1` (`6,000,000` rows, ~1 GB uncompressed, Zstd-3 Parquet & Vortex):
//!    Full projection (`1 / 4 / 8 / 16T` NVMe + `s3_50ms`), selective `lineitem_sf1_flt`,
//!    and 0-I/O `lineitem_sf1_agg` (`0` leaf reads asserted!).
//! 3. `polarsignals_nested` (`25,000` rows, `List<Struct<id: i32, samples: List<i64>>>`, `S4` doubly-nested):
//!    `scandal-parquet` (100% zero-Arrow `dremel.rs`) vs `parquet-rs` (`1 / 4 / 8 / 16T` NVMe + `s3_50ms`).
//!
//! Supports `--only wide_10k`, `--only lineitem_sf1`, `--only polarsignals`, `--iters N` for fast bail-early checks.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Poll, Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::{
    ArrayRef as ArrowArrayRef, BinaryArray, BooleanArray, FixedSizeListArray, Float32Array,
    Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use futures::TryStreamExt;
use futures::future::{Either, poll_fn, select};
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{ArrowPredicateFn, ArrowReaderOptions, RowFilter};
#[allow(deprecated)]
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::Compression;
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::compile::Blueprint;
use scandal::format::ScanRequest;
use scandal::host::HostIoDriver;
use scandal::io::ReadBatchBuilder;
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, CompareOperator, FloatOrder, NumericalAggregateOpts,
    ScalarCompareMode, and, col, compare_with_mode, eq, gt_eq, lit, lt,
};
use scandal::{
    ByteRead, CoalesceConfig, ColMask, FieldId, IoCx, IoIntent, IoLimits, IoRequest, IoScheduler,
    ObjectIdentity, ObjectSpec, OrderMode, Plan, Priority, Progress, ReadResult, RowSet, Scan,
};
use scandal_bench::{DatasetGen, DatasetKind, RunMetrics, ThrottledMetrics, ThrottledObjectStore};
use scandal_parquet::{ParquetPlanBuilder, ParquetSession};
use scandal_tokio::ObjectStoreDriver;
use scandal_vortex::VortexPlanBuilder;
use vortex::VortexSessionDefault;
use vortex::scalar::Scalar;
use vortex_array::VortexSessionExecute;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_arrow::{
    ArrowExportOptions, ArrowScanExt, ArrowSessionExt, CompactBuffers, ExecuteArrowExt,
};
use vortex_file::{OpenOptionsSessionExt, VortexFile};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const S3_TTFB: Duration = Duration::from_millis(50);
const S3_BW_BYTES_PER_SEC: u64 = 100 * 1024 * 1024;
const SCALE_THREADS: [usize; 4] = [1, 4, 8, 16];

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct ThreadUnparker(Thread);

impl Wake for ThreadUnparker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum QueryMode {
    Project,
    LineitemFilter,
    LineitemZeroIoAgg {
        expected_count: u64,
    },
    /// `S5` filtered vector hydration: `tag < max_tag` over `(id, tag, embedding: FixedSizeList<f32, 1536>)`.
    VectorTagLt {
        max_tag: i32,
    },
    /// `S1` shredded Variant analytics: `event_ts >= min_ts AND tenant_id == target_tenant`.
    VariantTenantFilter {
        target_tenant: i32,
        min_ts: i64,
    },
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
    let only = parse_arg_val("--only");
    let total_iters: usize = parse_arg_val("--iters")
        .and_then(|s| s.parse().ok())
        .unwrap_or(3)
        .max(1);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    // Pre-warm Tokio blocking threads once at startup.
    rt.block_on(async {
        let mut warm = Vec::with_capacity(20);
        for _ in 0..20 {
            warm.push(tokio::task::spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(1));
            }));
        }
        for w in warm {
            let _ = w.await;
        }
    });

    let cache_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .join("target/bench-data");
    let vx_session = VortexSession::default().with_tokio();
    let pq_session = ParquetSession::new();
    let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());

    let run_wide = only.as_deref().is_none_or(|s| s == "wide_10k");
    let run_sf1 = only.as_deref().is_none_or(|s| s == "lineitem_sf1");
    let run_ps = only.as_deref().is_none_or(|s| s == "polarsignals");
    let run_vec = only.as_deref().is_none_or(|s| s == "vector_1536");
    let run_var = only.as_deref().is_none_or(|s| s == "variant_shredded");

    if run_wide {
        run_wide_10k_suite(
            &rt,
            &cache_dir,
            &vx_session,
            &pq_session,
            &local,
            total_iters,
        )?;
    }

    if run_ps {
        run_polarsignals_suite(&rt, &cache_dir, &pq_session, &local, total_iters)?;
    }

    if run_sf1 {
        run_lineitem_sf1_suite(
            &rt,
            &cache_dir,
            &vx_session,
            &pq_session,
            &local,
            total_iters,
        )?;
    }

    if run_vec {
        run_vector_1536_suite(&rt, &cache_dir, &pq_session, &local, total_iters)?;
    }

    if run_var {
        run_variant_shredded_suite(&rt, &cache_dir, &pq_session, &local, total_iters)?;
    }

    Ok(())
}

// ============================================================================
// 1. `wide_10k` (`10,000` columns, `10K` rows, $K = 5$ projection, `S2` gate)
// ============================================================================

fn run_wide_10k_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    vx_session: &VortexSession,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Tier-2 Suite 1: `wide_10k` (`10,000` Columns x `10,000` Rows, K=5 Projected, `S2` Gate) ==="
    );

    let wide1k_paths = DatasetGen::ensure(cache_dir, DatasetKind::Wide1K, vx_session)?;
    let pq_10k_path = DatasetGen::ensure_parquet(cache_dir, DatasetKind::Wide10K)?;
    let abs_pq_10k = std::fs::canonicalize(&pq_10k_path)?;
    let pq_10k_size = std::fs::metadata(&abs_pq_10k)?.len();
    let pq_10k_obj = ObjPath::from_filesystem_path(&abs_pq_10k)
        .map_err(|e| format!("pq_10k obj path: {e:?}"))?;

    let abs_pq_1k = std::fs::canonicalize(&wide1k_paths.parquet)?;
    let pq_1k_size = std::fs::metadata(&abs_pq_1k)?.len();
    let pq_1k_obj =
        ObjPath::from_filesystem_path(&abs_pq_1k).map_err(|e| format!("pq_1k obj path: {e:?}"))?;

    let cols_1k = [0usize, 100, 200, 500, 999];
    let cols_10k = [0usize, 1_000, 3_500, 7_000, 9_999];

    print_table_header();

    // Baseline `wide_1k` vs `wide_10k` on Parquet (`parquet-rs` vs `scandal-pq`, NVMe & S3 50ms)
    let _ = rt.block_on(bench_parquet_rs(
        "wide_1k",
        "nvme",
        Arc::clone(local),
        None,
        &pq_1k_obj,
        &cols_1k,
        QueryMode::Project,
        iters,
    ))?;
    let _ = rt.block_on(bench_scandal_parquet(
        pq_session,
        "wide_1k",
        "nvme",
        Arc::clone(local),
        None,
        &pq_1k_obj,
        Some(&abs_pq_1k),
        pq_1k_size,
        &cols_1k,
        QueryMode::Project,
        16,
        32,
        iters,
    ))?;

    let _ = rt.block_on(bench_parquet_rs(
        "wide_10k",
        "nvme",
        Arc::clone(local),
        None,
        &pq_10k_obj,
        &cols_10k,
        QueryMode::Project,
        iters,
    ))?;
    let _ = rt.block_on(bench_scandal_parquet(
        pq_session,
        "wide_10k",
        "nvme",
        Arc::clone(local),
        None,
        &pq_10k_obj,
        Some(&abs_pq_10k),
        pq_10k_size,
        &cols_10k,
        QueryMode::Project,
        16,
        32,
        iters,
    ))?;

    let th_pq_rs = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let _ = rt.block_on(bench_parquet_rs(
        "wide_10k",
        "s3_50ms",
        Arc::clone(&th_pq_rs) as Arc<dyn ObjectStore>,
        Some(&th_pq_rs),
        &pq_10k_obj,
        &cols_10k,
        QueryMode::Project,
        iters,
    ))?;

    let th_spq = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let _ = rt.block_on(bench_scandal_parquet(
        pq_session,
        "wide_10k",
        "s3_50ms",
        Arc::clone(&th_spq) as Arc<dyn ObjectStore>,
        Some(&th_spq),
        &pq_10k_obj,
        None,
        pq_10k_size,
        &cols_10k,
        QueryMode::Project,
        8,
        64,
        iters,
    ))?;

    // Now test Vortex `wide_1k` vs `wide_10k` (checking FlatBuffers `max_tables` / `max_depth`!).
    let abs_vx_1k = std::fs::canonicalize(&wide1k_paths.vortex)?;
    let vx_1k_size = std::fs::metadata(&abs_vx_1k)?.len();
    let vx_1k_obj =
        ObjPath::from_filesystem_path(&abs_vx_1k).map_err(|e| format!("vx_1k obj path: {e:?}"))?;

    rt.block_on(bench_scandal_vortex(
        vx_session,
        "wide_1k",
        "nvme",
        Arc::clone(local),
        None,
        &vx_1k_obj,
        Some(&abs_vx_1k),
        vx_1k_size,
        &cols_1k,
        QueryMode::Project,
        16,
        64,
        iters,
        10_000,
    ))?;

    match DatasetGen::ensure(cache_dir, DatasetKind::Wide10K, vx_session) {
        Ok(wide10k_paths) => {
            let abs_vx_10k = std::fs::canonicalize(&wide10k_paths.vortex)?;
            let vx_10k_size = std::fs::metadata(&abs_vx_10k)?.len();
            let vx_10k_obj = ObjPath::from_filesystem_path(&abs_vx_10k)
                .map_err(|e| format!("vx_10k obj path: {e:?}"))?;

            for &(use_v2, eng_label) in &[(false, "vortex-v1"), (true, "vortex-v2")] {
                match rt.block_on(bench_native_vortex(
                    vx_session,
                    use_v2,
                    "wide_10k",
                    "nvme",
                    Arc::clone(local),
                    None,
                    &vx_10k_obj,
                    &cols_10k,
                    QueryMode::Project,
                    10_000,
                    iters,
                )) {
                    Ok(()) => {}
                    Err(e) => println!("wide_10k        | {eng_label:<15} | nvme     | ERROR: {e}"),
                }

                let th_vx = Arc::new(ThrottledObjectStore::new(
                    Arc::clone(local),
                    S3_TTFB,
                    S3_BW_BYTES_PER_SEC,
                ));
                match rt.block_on(bench_native_vortex(
                    vx_session,
                    use_v2,
                    "wide_10k",
                    "s3_50ms",
                    Arc::clone(&th_vx) as Arc<dyn ObjectStore>,
                    Some(&th_vx),
                    &vx_10k_obj,
                    &cols_10k,
                    QueryMode::Project,
                    10_000,
                    iters,
                )) {
                    Ok(()) => {}
                    Err(e) => println!("wide_10k        | {eng_label:<15} | s3_50ms  | ERROR: {e}"),
                }
            }

            match rt.block_on(bench_scandal_vortex(
                vx_session,
                "wide_10k",
                "nvme",
                Arc::clone(local),
                None,
                &vx_10k_obj,
                Some(&abs_vx_10k),
                vx_10k_size,
                &cols_10k,
                QueryMode::Project,
                16,
                64,
                iters,
                10_000,
            )) {
                Ok(()) => {}
                Err(e) => println!("wide_10k        | scandal-vortex  | nvme     | ERROR: {e}"),
            }

            let th_svx = Arc::new(ThrottledObjectStore::new(
                Arc::clone(local),
                S3_TTFB,
                S3_BW_BYTES_PER_SEC,
            ));
            match rt.block_on(bench_scandal_vortex(
                vx_session,
                "wide_10k",
                "s3_50ms",
                Arc::clone(&th_svx) as Arc<dyn ObjectStore>,
                Some(&th_svx),
                &vx_10k_obj,
                None,
                vx_10k_size,
                &cols_10k,
                QueryMode::Project,
                8,
                64,
                iters,
                10_000,
            )) {
                Ok(()) => {}
                Err(e) => println!("wide_10k        | scandal-vortex  | s3_50ms  | ERROR: {e}"),
            }
        }
        Err(e) => {
            println!("wide_10k Vortex generation hit upstream error: {e}");
        }
    }

    Ok(())
}

// ============================================================================
// 2. `polarsignals_nested` (`List<Struct<id: i32, samples: List<i64>>>`, `S4`)
// ============================================================================

fn run_polarsignals_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Tier-2 Suite 2: `polarsignals_nested` (`List<Struct<id: i32, samples: List<i64>>>`, 25K Rows, `S4`) ==="
    );
    let pq_path = DatasetGen::ensure_parquet(cache_dir, DatasetKind::PolarsignalsNested)?;
    let abs_pq = std::fs::canonicalize(&pq_path)?;
    let pq_size = std::fs::metadata(&abs_pq)?.len();
    let pq_obj =
        ObjPath::from_filesystem_path(&abs_pq).map_err(|e| format!("ps obj path: {e:?}"))?;
    let cols = [0usize, 1];

    print_table_header();
    let expected_rows = rt.block_on(bench_parquet_rs(
        "polarsignals",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        &cols,
        QueryMode::Project,
        iters,
    ))?;
    let got_nvme = rt.block_on(bench_scandal_parquet(
        pq_session,
        "polarsignals",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        Some(&abs_pq),
        pq_size,
        &cols,
        QueryMode::Project,
        16,
        32,
        iters,
    ))?;
    assert_eq!(got_nvme, expected_rows, "polarsignals NVMe row mismatch");

    let th_rs = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let _ = rt.block_on(bench_parquet_rs(
        "polarsignals",
        "s3_50ms",
        Arc::clone(&th_rs) as Arc<dyn ObjectStore>,
        Some(&th_rs),
        &pq_obj,
        &cols,
        QueryMode::Project,
        iters,
    ))?;

    let th_spq = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let got_s3 = rt.block_on(bench_scandal_parquet(
        pq_session,
        "polarsignals",
        "s3_50ms",
        Arc::clone(&th_spq) as Arc<dyn ObjectStore>,
        Some(&th_spq),
        &pq_obj,
        None,
        pq_size,
        &cols,
        QueryMode::Project,
        8,
        64,
        iters,
    ))?;
    assert_eq!(got_s3, expected_rows, "polarsignals S3 row mismatch");

    println!("\n--- `polarsignals_nested` `scandal-pq` NVMe Thread Scaling (1 / 4 / 8 / 16T) ---");
    print_scaling_header();
    let mut base_ms = 0.0_f64;
    for &threads in &SCALE_THREADS {
        let m = rt.block_on(measure_scandal_parquet_nvme(
            pq_session,
            Arc::clone(local),
            &pq_obj,
            &abs_pq,
            pq_size,
            &cols,
            QueryMode::Project,
            threads,
            iters,
        ))?;
        assert_eq!(usize::try_from(m.rows).unwrap_or(0), expected_rows);
        if threads == 1 {
            base_ms = m.wall_ms;
        }
        print_scaling_row("polarsignals", threads, &m, base_ms);
    }

    Ok(())
}

// ============================================================================
// 3. `lineitem_sf1` (`6,000,000` rows, ~1 GB uncompressed, Zstd-3 Parquet & Vortex)
// ============================================================================

fn run_lineitem_sf1_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    vx_session: &VortexSession,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Tier-2 Suite 3: `lineitem_sf1` (`6,000,000` Rows, Zstd-3 Parquet & Vortex) ==="
    );
    let paths = DatasetGen::ensure(cache_dir, DatasetKind::LineitemSf1, vx_session)?;
    let abs_pq = std::fs::canonicalize(&paths.parquet)?;
    let pq_size = std::fs::metadata(&abs_pq)?.len();
    let pq_obj =
        ObjPath::from_filesystem_path(&abs_pq).map_err(|e| format!("sf1 pq obj: {e:?}"))?;

    let abs_vx = std::fs::canonicalize(&paths.vortex)?;
    let vx_size = std::fs::metadata(&abs_vx)?.len();
    let vx_obj =
        ObjPath::from_filesystem_path(&abs_vx).map_err(|e| format!("sf1 vx obj: {e:?}"))?;

    println!(
        "Generated `lineitem_sf1`: Parquet = {:.2} MiB, Vortex = {:.2} MiB",
        (pq_size as f64) / (1024.0 * 1024.0),
        (vx_size as f64) / (1024.0 * 1024.0)
    );

    let proj_cols = [0usize, 1, 2];

    print_table_header();

    // A. Full Projection (`6,000,000` rows, `[0, 1, 2]`)
    let sf1_rows = rt.block_on(bench_parquet_rs(
        "sf1_proj",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        &proj_cols,
        QueryMode::Project,
        iters,
    ))?;
    assert_eq!(sf1_rows, 6_000_000);

    let got_spq = rt.block_on(bench_scandal_parquet(
        pq_session,
        "sf1_proj",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        Some(&abs_pq),
        pq_size,
        &proj_cols,
        QueryMode::Project,
        16,
        64,
        iters,
    ))?;
    assert_eq!(got_spq, 6_000_000);

    let th_pq_proj = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let _ = rt.block_on(bench_parquet_rs(
        "sf1_proj",
        "s3_50ms",
        Arc::clone(&th_pq_proj) as Arc<dyn ObjectStore>,
        Some(&th_pq_proj),
        &pq_obj,
        &proj_cols,
        QueryMode::Project,
        iters,
    ))?;

    let th_spq_proj = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let _ = rt.block_on(bench_scandal_parquet(
        pq_session,
        "sf1_proj",
        "s3_50ms",
        Arc::clone(&th_spq_proj) as Arc<dyn ObjectStore>,
        Some(&th_spq_proj),
        &pq_obj,
        None,
        pq_size,
        &proj_cols,
        QueryMode::Project,
        8,
        64,
        iters,
    ))?;

    for &use_v2 in &[false, true] {
        rt.block_on(bench_native_vortex(
            vx_session,
            use_v2,
            "sf1_proj",
            "nvme",
            Arc::clone(local),
            None,
            &vx_obj,
            &proj_cols,
            QueryMode::Project,
            6_000_000,
            iters,
        ))?;
        let th_vx = Arc::new(ThrottledObjectStore::new(
            Arc::clone(local),
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));
        rt.block_on(bench_native_vortex(
            vx_session,
            use_v2,
            "sf1_proj",
            "s3_50ms",
            Arc::clone(&th_vx) as Arc<dyn ObjectStore>,
            Some(&th_vx),
            &vx_obj,
            &proj_cols,
            QueryMode::Project,
            6_000_000,
            iters,
        ))?;
    }

    rt.block_on(bench_scandal_vortex(
        vx_session,
        "sf1_proj",
        "nvme",
        Arc::clone(local),
        None,
        &vx_obj,
        Some(&abs_vx),
        vx_size,
        &proj_cols,
        QueryMode::Project,
        16,
        64,
        iters,
        6_000_000,
    ))?;

    let th_svx_proj = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    rt.block_on(bench_scandal_vortex(
        vx_session,
        "sf1_proj",
        "s3_50ms",
        Arc::clone(&th_svx_proj) as Arc<dyn ObjectStore>,
        Some(&th_svx_proj),
        &vx_obj,
        None,
        vx_size,
        &proj_cols,
        QueryMode::Project,
        8,
        64,
        iters,
        6_000_000,
    ))?;

    // B. Selective `lineitem_sf1_flt` (`l_shipdate >= 10400 AND l_discount < 0.03`)
    let flt_rows = rt.block_on(bench_parquet_rs(
        "sf1_flt",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        &proj_cols,
        QueryMode::LineitemFilter,
        iters,
    ))?;
    let got_spq_flt = rt.block_on(bench_scandal_parquet(
        pq_session,
        "sf1_flt",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        Some(&abs_pq),
        pq_size,
        &proj_cols,
        QueryMode::LineitemFilter,
        16,
        64,
        iters,
    ))?;
    assert_eq!(got_spq_flt, flt_rows);

    let th_pq_flt = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let _ = rt.block_on(bench_parquet_rs(
        "sf1_flt",
        "s3_50ms",
        Arc::clone(&th_pq_flt) as Arc<dyn ObjectStore>,
        Some(&th_pq_flt),
        &pq_obj,
        &proj_cols,
        QueryMode::LineitemFilter,
        iters,
    ))?;
    let th_spq_flt = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let _ = rt.block_on(bench_scandal_parquet(
        pq_session,
        "sf1_flt",
        "s3_50ms",
        Arc::clone(&th_spq_flt) as Arc<dyn ObjectStore>,
        Some(&th_spq_flt),
        &pq_obj,
        None,
        pq_size,
        &proj_cols,
        QueryMode::LineitemFilter,
        8,
        64,
        iters,
    ))?;

    for &use_v2 in &[false, true] {
        rt.block_on(bench_native_vortex(
            vx_session,
            use_v2,
            "sf1_flt",
            "nvme",
            Arc::clone(local),
            None,
            &vx_obj,
            &proj_cols,
            QueryMode::LineitemFilter,
            flt_rows,
            iters,
        ))?;
        let th_vx_flt = Arc::new(ThrottledObjectStore::new(
            Arc::clone(local),
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));
        rt.block_on(bench_native_vortex(
            vx_session,
            use_v2,
            "sf1_flt",
            "s3_50ms",
            Arc::clone(&th_vx_flt) as Arc<dyn ObjectStore>,
            Some(&th_vx_flt),
            &vx_obj,
            &proj_cols,
            QueryMode::LineitemFilter,
            flt_rows,
            iters,
        ))?;
    }

    rt.block_on(bench_scandal_vortex(
        vx_session,
        "sf1_flt",
        "nvme",
        Arc::clone(local),
        None,
        &vx_obj,
        Some(&abs_vx),
        vx_size,
        &proj_cols,
        QueryMode::LineitemFilter,
        16,
        64,
        iters,
        flt_rows,
    ))?;
    let th_svx_flt = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    rt.block_on(bench_scandal_vortex(
        vx_session,
        "sf1_flt",
        "s3_50ms",
        Arc::clone(&th_svx_flt) as Arc<dyn ObjectStore>,
        Some(&th_svx_flt),
        &vx_obj,
        None,
        vx_size,
        &proj_cols,
        QueryMode::LineitemFilter,
        8,
        64,
        iters,
        flt_rows,
    ))?;

    // C. 0-I/O Footer Aggregate (`COUNT(*) = 6,000,000`, `MIN = 8,000`, `MAX = 10,505`)
    let agg_mode = QueryMode::LineitemZeroIoAgg {
        expected_count: 6_000_000,
    };
    let _ = rt.block_on(bench_parquet_rs(
        "sf1_agg",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        &[],
        agg_mode,
        iters,
    ))?;
    let _ = rt.block_on(bench_scandal_parquet(
        pq_session,
        "sf1_agg",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        Some(&abs_pq),
        pq_size,
        &[],
        agg_mode,
        1,
        16,
        iters,
    ))?;
    let th_pq_agg = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let _ = rt.block_on(bench_parquet_rs(
        "sf1_agg",
        "s3_50ms",
        Arc::clone(&th_pq_agg) as Arc<dyn ObjectStore>,
        Some(&th_pq_agg),
        &pq_obj,
        &[],
        agg_mode,
        iters,
    ))?;
    let th_spq_agg = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let _ = rt.block_on(bench_scandal_parquet(
        pq_session,
        "sf1_agg",
        "s3_50ms",
        Arc::clone(&th_spq_agg) as Arc<dyn ObjectStore>,
        Some(&th_spq_agg),
        &pq_obj,
        None,
        pq_size,
        &[],
        agg_mode,
        1,
        16,
        iters,
    ))?;

    for &use_v2 in &[false, true] {
        rt.block_on(bench_native_vortex(
            vx_session,
            use_v2,
            "sf1_agg",
            "nvme",
            Arc::clone(local),
            None,
            &vx_obj,
            &[],
            agg_mode,
            6_000_000,
            iters,
        ))?;
        let th_vx_agg = Arc::new(ThrottledObjectStore::new(
            Arc::clone(local),
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));
        rt.block_on(bench_native_vortex(
            vx_session,
            use_v2,
            "sf1_agg",
            "s3_50ms",
            Arc::clone(&th_vx_agg) as Arc<dyn ObjectStore>,
            Some(&th_vx_agg),
            &vx_obj,
            &[],
            agg_mode,
            6_000_000,
            iters,
        ))?;
    }

    rt.block_on(bench_scandal_vortex(
        vx_session,
        "sf1_agg",
        "nvme",
        Arc::clone(local),
        None,
        &vx_obj,
        Some(&abs_vx),
        vx_size,
        &[],
        agg_mode,
        1,
        16,
        iters,
        6_000_000,
    ))?;
    let th_svx_agg = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    rt.block_on(bench_scandal_vortex(
        vx_session,
        "sf1_agg",
        "s3_50ms",
        Arc::clone(&th_svx_agg) as Arc<dyn ObjectStore>,
        Some(&th_svx_agg),
        &vx_obj,
        None,
        vx_size,
        &[],
        agg_mode,
        1,
        16,
        iters,
        6_000_000,
    ))?;

    // D. NVMe Thread Scaling (`1 / 4 / 8 / 16T`) for `sf1_proj` (`scandal-pq` & `scandal-vortex`)
    println!(
        "\n--- `lineitem_sf1` NVMe Thread Scaling (1 / 4 / 8 / 16T, Arrow RecordBatch Output) ---"
    );
    print_scaling_header();
    let mut base_pq = 0.0_f64;
    for &threads in &SCALE_THREADS {
        let m = rt.block_on(measure_scandal_parquet_nvme(
            pq_session,
            Arc::clone(local),
            &pq_obj,
            &abs_pq,
            pq_size,
            &proj_cols,
            QueryMode::Project,
            threads,
            iters,
        ))?;
        assert_eq!(m.rows, 6_000_000);
        if threads == 1 {
            base_pq = m.wall_ms;
        }
        print_scaling_row("sf1_scandal_pq", threads, &m, base_pq);
    }

    let mut base_vx = 0.0_f64;
    for &threads in &SCALE_THREADS {
        let m = rt.block_on(measure_scandal_vortex_nvme(
            vx_session,
            Arc::clone(local),
            &vx_obj,
            &abs_vx,
            vx_size,
            &proj_cols,
            threads,
            iters,
            6_000_000,
        ))?;
        if threads == 1 {
            base_vx = m.wall_ms;
        }
        print_scaling_row("sf1_scandal_vx", threads, &m, base_vx);
    }

    Ok(())
}

// ============================================================================
// Shared Parquet & Vortex Benchmark Drivers
// ============================================================================

#[allow(clippy::too_many_arguments)]
async fn bench_parquet_rs(
    label: &str,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    cols: &[usize],
    mode: QueryMode,
    iters: usize,
) -> BenchResult<usize> {
    let mut samples = Vec::with_capacity(iters);
    let mut rows = 0usize;
    for iter in 0..=iters {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let t0 = Instant::now();
        #[allow(deprecated)]
        let reader = ParquetObjectReader::new(Arc::clone(&store), path.clone());
        let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_options(reader, opts).await?;
        let parquet_schema = builder.parquet_schema().clone();
        match mode {
            QueryMode::LineitemFilter => {
                let p1 = ArrowPredicateFn::new(
                    ProjectionMask::roots(&parquet_schema, [0]),
                    |b: RecordBatch| {
                        let c = b
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .ok_or_else(|| arrow_schema::ArrowError::CastError("Int32".into()))?;
                        Ok(BooleanArray::from_iter(
                            c.iter().map(|v| v.map(|x| x >= 10_400)),
                        ))
                    },
                );
                let p2 = ArrowPredicateFn::new(
                    ProjectionMask::roots(&parquet_schema, [1]),
                    |b: RecordBatch| {
                        let c = b
                            .column(0)
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .ok_or_else(|| arrow_schema::ArrowError::CastError("Float64".into()))?;
                        Ok(BooleanArray::from_iter(
                            c.iter().map(|v| v.map(|x| x < 0.03)),
                        ))
                    },
                );
                builder = builder.with_row_filter(RowFilter::new(vec![Box::new(p1), Box::new(p2)]));
            }
            QueryMode::VectorTagLt { max_tag } => {
                let p = ArrowPredicateFn::new(
                    ProjectionMask::roots(&parquet_schema, [1]),
                    move |b: RecordBatch| {
                        let c = b
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .ok_or_else(|| arrow_schema::ArrowError::CastError("Int32".into()))?;
                        Ok(BooleanArray::from_iter(
                            c.iter().map(|v| v.map(|x| x < max_tag)),
                        ))
                    },
                );
                builder = builder.with_row_filter(RowFilter::new(vec![Box::new(p)]));
            }
            QueryMode::VariantTenantFilter {
                target_tenant,
                min_ts,
            } => {
                let p_ts = ArrowPredicateFn::new(
                    ProjectionMask::roots(&parquet_schema, [0]),
                    move |b: RecordBatch| {
                        let c = b
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .ok_or_else(|| arrow_schema::ArrowError::CastError("Int64".into()))?;
                        Ok(BooleanArray::from_iter(
                            c.iter().map(|v| v.map(|x| x >= min_ts)),
                        ))
                    },
                );
                let p_ten = ArrowPredicateFn::new(
                    ProjectionMask::roots(&parquet_schema, [1]),
                    move |b: RecordBatch| {
                        let c = b
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .ok_or_else(|| arrow_schema::ArrowError::CastError("Int32".into()))?;
                        Ok(BooleanArray::from_iter(
                            c.iter().map(|v| v.map(|x| x == target_tenant)),
                        ))
                    },
                );
                builder =
                    builder.with_row_filter(RowFilter::new(vec![Box::new(p_ts), Box::new(p_ten)]));
            }
            QueryMode::Project | QueryMode::LineitemZeroIoAgg { .. } => {}
        }
        let proj = match mode {
            QueryMode::LineitemZeroIoAgg { .. } => ProjectionMask::roots(&parquet_schema, [0]),
            _ => ProjectionMask::roots(&parquet_schema, cols.iter().copied()),
        };
        let batches: Vec<RecordBatch> =
            builder.with_projection(proj).build()?.try_collect().await?;
        if let QueryMode::LineitemZeroIoAgg { expected_count } = mode {
            let mut count = 0u64;
            let mut min_v = i32::MAX;
            let mut max_v = i32::MIN;
            for b in &batches {
                count += b.num_rows() as u64;
                let col = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or("expected Int32Array")?;
                if let Some(lo) = col.values().iter().copied().min() {
                    min_v = min_v.min(lo);
                }
                if let Some(hi) = col.values().iter().copied().max() {
                    max_v = max_v.max(hi);
                }
            }
            if count != expected_count || min_v != 8_000 || max_v != 10_505 {
                return Err(format!("parquet-rs agg mismatch: ({count}, {min_v}, {max_v})").into());
            }
            rows = usize::try_from(count).unwrap_or(0);
        } else {
            rows = batches.iter().map(RecordBatch::num_rows).sum();
        }
        let elapsed = t0.elapsed();
        let tm = throttled.map(|t| t.metrics());
        if iter > 0 {
            samples.push((elapsed, tm));
        }
    }
    samples.sort_unstable_by_key(|(d, _)| *d);
    let (med_d, med_tm) = samples[samples.len() / 2];
    print_h2h_row(label, "parquet-rs", store_name, rows, med_d, med_tm, None);
    Ok(rows)
}

#[allow(clippy::too_many_arguments)]
async fn bench_scandal_parquet(
    session: &VortexSession,
    label: &str,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    location: &ObjPath,
    local_path: Option<&Path>,
    file_len: u64,
    cols: &[usize],
    mode: QueryMode,
    num_workers: usize,
    io_concurrency: usize,
    iters: usize,
) -> BenchResult<usize> {
    let mut samples = Vec::with_capacity(iters);
    let mut rows = 0usize;
    for iter in 0..=iters {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let m = run_single_scandal_parquet(
            session,
            Arc::clone(&store),
            location,
            local_path,
            file_len,
            cols,
            mode,
            num_workers,
            io_concurrency,
        )
        .await?;
        rows = usize::try_from(m.rows).unwrap_or(0);
        let tm = throttled.map(|t| t.metrics());
        if iter > 0 {
            samples.push((m, tm));
        }
    }
    samples.sort_by(|a, b| a.0.wall_ms.total_cmp(&b.0.wall_ms));
    let (med, med_tm) = samples[samples.len() / 2];
    print_h2h_row(
        label,
        "scandal-pq",
        store_name,
        rows,
        Duration::from_secs_f64(med.wall_ms / 1000.0),
        med_tm,
        Some(&med),
    );
    Ok(rows)
}

#[allow(clippy::too_many_arguments)]
async fn measure_scandal_parquet_nvme(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    location: &ObjPath,
    local_path: &Path,
    file_len: u64,
    cols: &[usize],
    mode: QueryMode,
    num_workers: usize,
    iters: usize,
) -> BenchResult<RunMetrics> {
    let mut samples = Vec::with_capacity(iters);
    for iter in 0..=iters {
        let m = run_single_scandal_parquet(
            session,
            Arc::clone(&store),
            location,
            Some(local_path),
            file_len,
            cols,
            mode,
            num_workers,
            64,
        )
        .await?;
        if iter > 0 {
            samples.push(m);
        }
    }
    samples.sort_by(|a, b| a.wall_ms.total_cmp(&b.wall_ms));
    Ok(samples[samples.len() / 2])
}

fn vector_1536_arrow_schema() -> Arc<Schema> {
    let item_field = Arc::new(Field::new("item", DataType::Float32, false));
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Int32, false),
        Field::new(
            "embedding",
            DataType::FixedSizeList(item_field, 1_536),
            false,
        ),
    ]))
}

fn variant_shredded_arrow_schema() -> Arc<Schema> {
    const NUM_SHREDDED: usize = 36;
    let mut typed_fields = Vec::with_capacity(NUM_SHREDDED);
    for s in 0..NUM_SHREDDED {
        let dt = match s % 3 {
            0 => DataType::Int64,
            1 => DataType::Float64,
            _ => DataType::Utf8,
        };
        typed_fields.push(Field::new(format!("s_{s:02}"), dt, true));
    }
    let typed_fields_arc = Fields::from(typed_fields);
    let variant_fields = Fields::from(vec![
        Field::new("metadata", DataType::Binary, false),
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", DataType::Struct(typed_fields_arc), true),
    ]);
    Arc::new(Schema::new(vec![
        Field::new("event_ts", DataType::Int64, false),
        Field::new("tenant_id", DataType::Int32, false),
        Field::new("variant_payload", DataType::Struct(variant_fields), false),
    ]))
}

fn build_pre_open_blueprint(
    session: &VortexSession,
    proj_mask: &ColMask,
    mode: QueryMode,
) -> BenchResult<Option<Arc<Blueprint>>> {
    match mode {
        QueryMode::Project => Ok(None),
        QueryMode::LineitemZeroIoAgg { .. } => {
            use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
            let lineitem_dt = DatasetGen::lineitem_dtype();
            let mut aggs = vec![AggRequest::row_count()];
            if let Ok(r) = AggRequest::top_field(
                &lineitem_dt,
                FieldId(0),
                Min.bind(NumericalAggregateOpts::default()),
            ) {
                aggs.push(r);
            }
            if let Ok(r) = AggRequest::top_field(
                &lineitem_dt,
                FieldId(0),
                Max.bind(NumericalAggregateOpts::default()),
            ) {
                aggs.push(r);
            }
            Ok(Some(Arc::new(Blueprint::compile_aggregates(None, aggs))))
        }
        QueryMode::LineitemFilter => {
            let dt = DatasetGen::lineitem_dtype();
            let flt = and(
                gt_eq(col("l_shipdate"), lit(10_400_i32)),
                compare_with_mode(
                    CompareOperator::Lt,
                    ScalarCompareMode::new(FloatOrder::Ieee754),
                    col("l_discount"),
                    lit(0.03_f64),
                ),
            )
            .bind(&dt)?;
            Ok(Some(Arc::new(Blueprint::compile(
                &dt,
                Some(flt),
                proj_mask.clone(),
            )?)))
        }
        QueryMode::VectorTagLt { max_tag } => {
            let dt = session
                .arrow()
                .from_arrow_schema(vector_1536_arrow_schema().as_ref())?;
            let flt = lt(col("tag"), lit(max_tag)).bind(&dt)?;
            Ok(Some(Arc::new(Blueprint::compile(
                &dt,
                Some(flt),
                proj_mask.clone(),
            )?)))
        }
        QueryMode::VariantTenantFilter {
            target_tenant,
            min_ts,
        } => {
            let dt = session
                .arrow()
                .from_arrow_schema(variant_shredded_arrow_schema().as_ref())?;
            let flt = and(
                gt_eq(col("event_ts"), lit(min_ts)),
                eq(col("tenant_id"), lit(target_tenant)),
            )
            .bind(&dt)?;
            Ok(Some(Arc::new(Blueprint::compile(
                &dt,
                Some(flt),
                proj_mask.clone(),
            )?)))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_single_scandal_parquet(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    location: &ObjPath,
    local_path: Option<&Path>,
    file_len: u64,
    cols: &[usize],
    mode: QueryMode,
    num_workers: usize,
    io_concurrency: usize,
) -> BenchResult<RunMetrics> {
    let t0 = Instant::now();
    let is_local = local_path.is_some();
    let is_agg = matches!(mode, QueryMode::LineitemZeroIoAgg { .. });
    let limits = if is_local {
        let mut l = IoLimits::nvme();
        l.concurrency = 4_096;
        l
    } else {
        IoLimits::object_storage()
    };
    let coalesce = if is_local {
        None
    } else {
        Some(CoalesceConfig::object_storage())
    };
    let scheduler = Arc::new(IoScheduler::new(limits, None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique(location.as_ref()),
        if is_local {
            4_096
        } else {
            io_concurrency.max(1)
        },
        coalesce,
        Some(file_len),
    ));

    let proj_mask = ColMask::from_indices(cols.iter().copied().map(FieldId).collect());
    let pre_blueprint = build_pre_open_blueprint(session, &proj_mask, mode)?;

    #[cfg(unix)]
    let local_fd: Option<(Arc<File>, u64)> = match local_path {
        Some(p) => Some((Arc::new(File::open(p)?), file_len)),
        None => None,
    };
    #[cfg(not(unix))]
    let local_fd: Option<(Arc<File>, u64)> = None;

    let open_scope = scheduler.scope();
    let mut open_sess = scheduler.session(&open_scope);
    let plan = {
        let mut io_cx = IoCx::new(&scheduler, &mut open_sess, Some(&open_scope));
        let morsel_target = if is_agg {
            None
        } else if matches!(mode, QueryMode::VectorTagLt { .. }) {
            // Keep 500-row vector pages intact per morsel so 3 MB pages never split across workers!
            Some(500)
        } else if matches!(mode, QueryMode::VariantTenantFilter { .. }) {
            Some(2_000)
        } else if is_local && file_len < (2 << 20) {
            Some(5_000)
        } else {
            Some(65_536)
        };
        let skip_off_idx = is_agg || (!is_local && mode == QueryMode::Project);
        let mut pb = ParquetPlanBuilder::new(session.clone(), obj_id)
            .with_target_morsel_rows(morsel_target)
            .with_skip_offset_index(skip_off_idx);
        if is_local {
            pb = pb.with_tail_prefetch(64 * 1024);
        }
        let open_cols = pre_blueprint
            .as_ref()
            .map_or(&proj_mask, |bp| &bp.masks.total_cols);
        let open_conjuncts = pre_blueprint
            .as_ref()
            .map_or(&[][..], |bp| bp.conjuncts.as_slice());
        let open_fut = pb.open_pruned(file_len, open_cols, open_conjuncts, &mut io_cx);
        drive_open_future(
            open_fut,
            &scheduler,
            &store,
            location,
            #[cfg(unix)]
            local_fd.as_ref(),
            io_concurrency,
        )
        .await?
    };
    let blueprint = match pre_blueprint {
        Some(bp) => bp,
        None => Arc::new(Blueprint::compile(plan.dtype(), None, proj_mask)?),
    };

    if let QueryMode::LineitemZeroIoAgg { expected_count } = mode {
        let scan = Arc::new(Scan::open_with_scheduler(
            plan,
            ScanRequest::new(blueprint),
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));
        let mut w = scan.worker();
        loop {
            match w.step()? {
                Progress::Batch(_) | Progress::Yield => {}
                Progress::Blocked(_) => {
                    return Err("expected 0 leaf I/O on 0-I/O lineitem_agg!".into());
                }
                Progress::Done => break,
            }
        }
        let scalars = w.finish_aggregates()?;
        if scalars.first() != Some(&Scalar::from(expected_count))
            || scalars.get(1) != Some(&Scalar::primitive(8_000_i32, Nullability::Nullable))
            || scalars.get(2) != Some(&Scalar::primitive(10_505_i32, Nullability::Nullable))
        {
            return Err(format!("scandal-pq agg mismatch: {scalars:?}").into());
        }
        let elapsed = t0.elapsed();
        return Ok(RunMetrics {
            wall_ms: elapsed.as_secs_f64() * 1000.0,
            rows: expected_count,
            rows_per_sec: (expected_count as f64) / elapsed.as_secs_f64().max(1e-9),
            cpu_util_pct: 100.0,
            io_wait_pct: 0.0,
            frontier_wait_pct: 0.0,
            budget_wait_pct: 0.0,
        });
    }

    let morsel_cap = count_plan_morsels(&plan).max(1);
    let workers_n = num_workers.max(1).min(morsel_cap);

    let retain_scope = scheduler.scope();
    let mut retain_sess = scheduler.session(&retain_scope);
    let is_heavy_filtered = matches!(
        mode,
        QueryMode::VectorTagLt { .. } | QueryMode::VariantTenantFilter { .. }
    );
    if !is_local {
        // For massive 600 MB filtered vector / 38-leaf Variant scans on S3, announce ONLY filter
        // columns upfront so Stage 2 late materialization fetches strictly matching payload pages!
        let unioned_flt: ColMask;
        let ann_cols = if is_heavy_filtered {
            unioned_flt = union_col_masks(&blueprint.masks.filter_cols);
            &unioned_flt
        } else {
            &blueprint.masks.total_cols
        };
        let mut reqs = Vec::new();
        collect_announce_reads(&plan, ann_cols, &mut reqs)?;
        if !reqs.is_empty() {
            let mut builder = ReadBatchBuilder::with_capacity(0);
            for r in reqs {
                builder.add_announce(r.target);
            }
            let _ = retain_sess.submit_batch(builder, Priority::Demand);
            scheduler.flush(&mut retain_sess, Some(&retain_scope));
        }
    } else {
        let unioned_flt: ColMask;
        let pf_cols =
            if is_heavy_filtered || (!blueprint.conjuncts.is_empty() && file_len >= (4 << 20)) {
                unioned_flt = union_col_masks(&blueprint.masks.filter_cols);
                &unioned_flt
            } else {
                &blueprint.masks.total_cols
            };
        let mut reqs = Vec::new();
        collect_announce_reads(&plan, pf_cols, &mut reqs)?;
        for r in reqs {
            let _ = retain_sess.submit(r.target, IoIntent::Prefetch);
        }
        scheduler.flush(&mut retain_sess, Some(&retain_scope));
    }

    let scan = Arc::new(Scan::open_with_scheduler(
        plan,
        ScanRequest::new(blueprint),
        Arc::clone(&scheduler),
        OrderMode::Unordered,
    ));

    let stop_prefetch = Arc::new(AtomicBool::new(false));
    #[cfg(unix)]
    let prefetcher_handles = if is_local && let Some((ref f, flen)) = local_fd {
        let mut prime = Vec::with_capacity(32);
        if flen <= (2 << 20) {
            loop {
                prime.clear();
                scheduler.take_reads(32, &mut prime);
                if prime.is_empty() {
                    break;
                }
                for pr in prime.drain(..) {
                    let res = exec_local_pread(f, flen, pr.read);
                    scheduler.complete(pr.id, res);
                }
            }
            Vec::new()
        } else {
            scheduler.take_reads(workers_n.saturating_mul(2).clamp(8, 32), &mut prime);
            for pr in prime.drain(..) {
                let res = exec_local_pread(f, flen, pr.read);
                scheduler.complete(pr.id, res);
            }
            if morsel_cap > 1 {
                let mut pumps = Vec::with_capacity(2);
                for _ in 0..2 {
                    let sched_pf = Arc::clone(&scheduler);
                    let file_pf = Arc::clone(f);
                    let stop_pf = Arc::clone(&stop_prefetch);
                    pumps.push(tokio::task::spawn_blocking(move || {
                        let mut pf_reads = Vec::with_capacity(8);
                        while !stop_pf.load(Ordering::Relaxed) {
                            pf_reads.clear();
                            sched_pf.take_reads(8, &mut pf_reads);
                            if pf_reads.is_empty() {
                                std::thread::yield_now();
                                if stop_pf.load(Ordering::Relaxed) {
                                    break;
                                }
                                pf_reads.clear();
                                sched_pf.take_reads(8, &mut pf_reads);
                                if pf_reads.is_empty() {
                                    break;
                                }
                            }
                            for pr in pf_reads.drain(..) {
                                let res = exec_local_pread(&file_pf, flen, pr.read);
                                sched_pf.complete(pr.id, res);
                            }
                        }
                    }));
                }
                pumps
            } else {
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };

    let max_io = io_concurrency.max(1);
    let mut total_rows = 0u64;
    let mut total_cpu = 0u64;
    let mut total_io = 0u64;

    if is_local && workers_n == 1 {
        let (rows_emitted, cpu_ns, wait_ns, arrow_rows) =
            run_pq_worker_blocking(&scan, session, local_fd.as_ref())?;
        total_rows = u64::try_from(arrow_rows).unwrap_or(rows_emitted);
        total_cpu = cpu_ns;
        total_io = wait_ns;
    } else {
        let mut handles = Vec::with_capacity(workers_n);
        for _ in 0..workers_n {
            let scan_w = Arc::clone(&scan);
            let sess_w = session.clone();
            let fd_w = local_fd.clone();
            handles.push(tokio::task::spawn_blocking(move || {
                run_pq_worker_blocking(&scan_w, &sess_w, fd_w.as_ref())
            }));
        }

        if local_fd.is_none() {
            let mut in_flight = FuturesUnordered::new();
            let mut phys_reads = Vec::new();
            loop {
                let drv_waiter = scan.scheduler().driver_waiter();
                while in_flight.len() < max_io {
                    phys_reads.clear();
                    scan.scheduler()
                        .take_reads(max_io - in_flight.len(), &mut phys_reads);
                    if phys_reads.is_empty() {
                        break;
                    }
                    for pr in phys_reads.drain(..) {
                        let store_c = Arc::clone(&store);
                        let loc_c = location.clone();
                        in_flight.push(async move {
                            let res = exec_object_store_read(&store_c, &loc_c, pr.read).await;
                            (pr.id, res)
                        });
                    }
                }

                if !in_flight.is_empty() {
                    let waiter_fut = poll_fn(|cx| {
                        if drv_waiter.register(cx.waker().clone()) {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    });
                    futures::pin_mut!(waiter_fut);
                    match select(in_flight.next(), waiter_fut).await {
                        Either::Left((Some((id, res)), _)) => {
                            scan.scheduler().complete(id, res);
                        }
                        Either::Left((None, _)) | Either::Right(((), _)) => {}
                    }
                } else if handles.iter().all(tokio::task::JoinHandle::is_finished) {
                    break;
                } else {
                    tokio::task::yield_now().await;
                }
            }
        } else {
            #[cfg(unix)]
            if let Some((ref file, flen)) = local_fd {
                let mut drv_reads = Vec::with_capacity(16);
                while !handles.iter().all(tokio::task::JoinHandle::is_finished) {
                    drv_reads.clear();
                    scan.scheduler().take_reads(16, &mut drv_reads);
                    if !drv_reads.is_empty() {
                        for pr in drv_reads.drain(..) {
                            let res = exec_local_pread(file, flen, pr.read);
                            scan.scheduler().complete(pr.id, res);
                        }
                    } else {
                        tokio::task::yield_now().await;
                    }
                }
            }
        }

        for h in handles {
            let (rows_emitted, cpu_ns, wait_ns, arrow_rows) = h.await??;
            total_rows += u64::try_from(arrow_rows).unwrap_or(rows_emitted);
            total_cpu += cpu_ns;
            total_io += wait_ns;
        }
    }

    stop_prefetch.store(true, Ordering::Relaxed);
    #[cfg(unix)]
    for pf in prefetcher_handles {
        let _ = pf.await;
    }
    drop(retain_scope);

    let elapsed = t0.elapsed();
    let total_ns = total_cpu.saturating_add(total_io).max(1) as f64;
    Ok(RunMetrics {
        wall_ms: elapsed.as_secs_f64() * 1000.0,
        rows: total_rows,
        rows_per_sec: (total_rows as f64) / elapsed.as_secs_f64().max(1e-9),
        cpu_util_pct: (total_cpu as f64) * 100.0 / total_ns,
        io_wait_pct: (total_io as f64) * 100.0 / total_ns,
        frontier_wait_pct: 0.0,
        budget_wait_pct: 0.0,
    })
}

fn run_pq_worker_blocking(
    scan: &Scan,
    session: &VortexSession,
    local_fd: Option<&(Arc<File>, u64)>,
) -> vortex::error::VortexResult<(u64, u64, u64, usize)> {
    let mut w = scan.worker();
    let mut exec_ctx = session.create_execution_ctx();
    let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
    let unparker = Arc::new(ThreadUnparker(std::thread::current()));
    let waker = Waker::from(unparker);
    let mut arrow_rows = 0usize;
    let mut inline_reads = Vec::new();
    let mut cpu_ns = 0_u64;
    let mut wait_ns = 0_u64;
    loop {
        let step_t0 = Instant::now();
        let step = w.step()?;
        cpu_ns =
            cpu_ns.saturating_add(u64::try_from(step_t0.elapsed().as_nanos()).unwrap_or(u64::MAX));
        match step {
            Progress::Batch(arr) => {
                let arrow = arr.execute_arrow_with_options(None, &export_opts, &mut exec_ctx)?;
                let rb = RecordBatch::from(arrow.as_struct().clone());
                arrow_rows = arrow_rows.saturating_add(rb.num_rows());
            }
            Progress::Yield => {}
            Progress::Blocked(waiter) => {
                let block_t0 = Instant::now();
                #[cfg(unix)]
                if let Some((file, flen)) = local_fd {
                    inline_reads.clear();
                    scan.scheduler().take_reads(8, &mut inline_reads);
                    if !inline_reads.is_empty() {
                        for pr in inline_reads.drain(..) {
                            let res = exec_local_pread(file, *flen, pr.read);
                            scan.scheduler().complete(pr.id, res);
                        }
                        wait_ns = wait_ns.saturating_add(
                            u64::try_from(block_t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                        );
                        continue;
                    }
                }
                let _ = (local_fd, &mut inline_reads);
                if !waiter.register(waker.clone()) {
                    std::thread::park();
                }
                wait_ns = wait_ns.saturating_add(
                    u64::try_from(block_t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                );
            }
            Progress::Done => break,
        }
    }
    Ok((w.stats().rows_emitted, cpu_ns, wait_ns, arrow_rows))
}

#[allow(clippy::too_many_arguments)]
async fn bench_native_vortex(
    session: &VortexSession,
    use_v2: bool,
    label: &str,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    cols: &[usize],
    mode: QueryMode,
    expected_rows: usize,
    iters: usize,
) -> BenchResult {
    let engine = if use_v2 { "vortex-v2" } else { "vortex-v1" };
    let mut samples = Vec::with_capacity(iters);
    let mut out_rows = 0usize;

    for iter in 0..=iters {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let t0 = Instant::now();
        let file: VortexFile = session
            .open_options()
            .open_object_store(&store, path.clone())
            .await?;

        let active_cols: &[usize] = match mode {
            QueryMode::LineitemZeroIoAgg { .. } => &[0],
            _ => cols,
        };
        let sf = file
            .dtype()
            .as_struct_fields_opt()
            .ok_or("expected struct VortexFile")?;
        let names: Vec<_> = active_cols
            .iter()
            .filter_map(|&idx| sf.field_name(idx).cloned())
            .collect();
        let proj = vortex::expr::select(names, vortex::expr::root()).bind(file.dtype())?;
        let schema = Arc::new(session.arrow().to_arrow_schema(proj.dtype())?);
        let filter_bound = if mode == QueryMode::LineitemFilter {
            use vortex::expr::{and, get_item, gt_eq, lit, lt, root};
            let expr = and(
                gt_eq(get_item("l_shipdate", root()), lit(10_400_i32)),
                lt(get_item("l_discount", root()), lit(0.03_f64)),
            );
            Some(expr.bind(file.dtype())?)
        } else {
            None
        };

        let batches: Vec<RecordBatch> = if use_v2 {
            let scan = vortex::scan::prepare::ScanBuilder::new(session.clone(), file.scan_file())
                .with_projection(proj)
                .with_some_filter(filter_bound);
            let driver =
                vortex::scan::execution::driver::ScanDriver::new(session.handle(), 16, false);
            driver
                .run_record_batches(scan, Some(schema))
                .try_collect()
                .await?
        } else {
            let mut scan = file.scan()?.with_projection(proj);
            if let Some(f) = filter_bound {
                scan = scan.with_filter(f);
            }
            scan.into_record_batch_stream(schema)?.try_collect().await?
        };

        if let QueryMode::LineitemZeroIoAgg { expected_count } = mode {
            let mut count = 0u64;
            let mut min_v = i32::MAX;
            let mut max_v = i32::MIN;
            for b in &batches {
                count += b.num_rows() as u64;
                let arr = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or("expected Int32Array")?;
                if let Some(lo) = arr.values().iter().copied().min() {
                    min_v = min_v.min(lo);
                }
                if let Some(hi) = arr.values().iter().copied().max() {
                    max_v = max_v.max(hi);
                }
            }
            if count != expected_count || min_v != 8_000 || max_v != 10_505 {
                return Err(format!("{engine} agg mismatch: ({count}, {min_v}, {max_v})").into());
            }
            out_rows = usize::try_from(count).unwrap_or(0);
        } else {
            out_rows = batches.iter().map(RecordBatch::num_rows).sum();
            if out_rows != expected_rows {
                return Err(format!(
                    "{engine} row mismatch on {label}: got {out_rows}, expected {expected_rows}"
                )
                .into());
            }
        }
        let elapsed = t0.elapsed();
        let tm = throttled.map(|t| t.metrics());
        if iter > 0 {
            samples.push((elapsed, tm));
        }
    }
    samples.sort_unstable_by_key(|(d, _)| *d);
    let (med_d, med_tm) = samples[samples.len() / 2];
    print_h2h_row(label, engine, store_name, out_rows, med_d, med_tm, None);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn bench_scandal_vortex(
    session: &VortexSession,
    label: &str,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    local_fs_path: Option<&Path>,
    file_size: u64,
    cols: &[usize],
    mode: QueryMode,
    num_workers: usize,
    io_concurrency: usize,
    iters: usize,
    expected_rows: usize,
) -> BenchResult {
    let mut samples = Vec::with_capacity(iters);
    for iter in 0..=iters {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let m = run_single_scandal_vortex(
            session,
            Arc::clone(&store),
            path,
            local_fs_path,
            file_size,
            cols,
            mode,
            num_workers,
            io_concurrency,
            expected_rows,
        )
        .await?;
        let tm = throttled.map(|t| t.metrics());
        if iter > 0 {
            samples.push((m, tm));
        }
    }
    samples.sort_by(|a, b| a.0.wall_ms.total_cmp(&b.0.wall_ms));
    let (med, med_tm) = samples[samples.len() / 2];
    print_h2h_row(
        label,
        "scandal-vortex",
        store_name,
        expected_rows,
        Duration::from_secs_f64(med.wall_ms / 1000.0),
        med_tm,
        Some(&med),
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn measure_scandal_vortex_nvme(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    path: &ObjPath,
    local_fs_path: &Path,
    file_size: u64,
    cols: &[usize],
    num_workers: usize,
    iters: usize,
    expected_rows: usize,
) -> BenchResult<RunMetrics> {
    let mut samples = Vec::with_capacity(iters);
    for iter in 0..=iters {
        let m = run_single_scandal_vortex(
            session,
            Arc::clone(&store),
            path,
            Some(local_fs_path),
            file_size,
            cols,
            QueryMode::Project,
            num_workers,
            128,
            expected_rows,
        )
        .await?;
        if iter > 0 {
            samples.push(m);
        }
    }
    samples.sort_by(|a, b| a.wall_ms.total_cmp(&b.wall_ms));
    Ok(samples[samples.len() / 2])
}

#[allow(clippy::too_many_arguments)]
async fn run_single_scandal_vortex(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    path: &ObjPath,
    local_fs_path: Option<&Path>,
    file_size: u64,
    cols: &[usize],
    mode: QueryMode,
    num_workers: usize,
    io_concurrency: usize,
    expected_rows: usize,
) -> BenchResult<RunMetrics> {
    let t0 = Instant::now();
    let is_cloud = local_fs_path.is_none();
    let is_agg = matches!(mode, QueryMode::LineitemZeroIoAgg { .. });

    let limits = if is_cloud {
        IoLimits::object_storage()
    } else {
        IoLimits::nvme()
    };
    let scheduler = Arc::new(IoScheduler::new(limits, None));
    let spec = if is_cloud {
        ObjectSpec::object_storage(path.as_ref(), None)
    } else {
        ObjectSpec::new(
            ObjectIdentity::named(path.as_ref()),
            128,
            None,
            Some(file_size),
        )
    };
    let obj_id = scheduler.register(spec);
    let mut builder = if is_cloud {
        VortexPlanBuilder::new(session.clone(), obj_id).with_target_morsel_rows(None)
    } else {
        VortexPlanBuilder::new(session.clone(), obj_id)
    };
    if is_agg {
        builder = builder.with_initial_read_size(65_536);
    } else if is_cloud && file_size >= (4 << 20) {
        builder = builder.with_initial_read_size(4 << 20);
    }

    let proj_mask = ColMask::from_indices(cols.iter().copied().map(FieldId).collect());
    let pre_blueprint = build_pre_open_blueprint(session, &proj_mask, mode)?;

    #[cfg(unix)]
    let opened_local_fd: Option<Arc<File>> = match local_fs_path {
        Some(p) => Some(Arc::new(File::open(p)?)),
        None => None,
    };
    #[cfg(not(unix))]
    let opened_local_fd: Option<Arc<File>> = None;

    let (dtype, plan) = {
        let scope = scheduler.scope();
        let mut io_sess = scheduler.session(&scope);
        let known_sz = local_fs_path.map(|_| file_size);
        let open_conjuncts = pre_blueprint
            .as_ref()
            .map_or(&[][..], |bp| bp.conjuncts.as_slice());
        let mut open_fut = Box::pin(async {
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
            builder
                .open_pruned_sans_io(known_sz, open_conjuncts, &mut io_cx)
                .await
        });
        let (footer, plan) = loop {
            let drv_waiter = scheduler.driver_waiter();
            let poll_res = poll_fn(|cx| match open_fut.as_mut().poll(cx) {
                Poll::Ready(r) => Poll::Ready(Some(r)),
                Poll::Pending => Poll::Ready(None),
            })
            .await;
            if let Some(res) = poll_res {
                break res?;
            }
            #[cfg(unix)]
            if let Some(ref f) = opened_local_fd {
                let mut reads = Vec::new();
                scheduler.take_reads(usize::MAX, &mut reads);
                for pr in reads {
                    let res = exec_local_pread(f, file_size, pr.read);
                    scheduler.complete(pr.id, res);
                }
                continue;
            }
            let pumped = ObjectStoreDriver::new(Arc::clone(&store), None)
                .drive_async(&scheduler, io_concurrency)
                .await;
            if pumped == 0 {
                poll_fn(|cx| {
                    if drv_waiter.register(cx.waker().clone()) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
                .await;
            }
        };
        (footer.layout().dtype().clone(), plan)
    };
    let blueprint = match pre_blueprint {
        Some(bp) => bp,
        None => Arc::new(Blueprint::compile(&dtype, None, proj_mask)?),
    };

    if let QueryMode::LineitemZeroIoAgg { expected_count } = mode {
        let scan = Arc::new(Scan::open_with_scheduler(
            plan,
            ScanRequest::new(blueprint),
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));
        let mut w = scan.worker();
        loop {
            match w.step()? {
                Progress::Batch(_) | Progress::Yield => {}
                Progress::Blocked(_) => {
                    return Err("expected 0 leaf I/O on 0-I/O Vortex lineitem_agg!".into());
                }
                Progress::Done => break,
            }
        }
        let scalars = w.finish_aggregates()?;
        if scalars.first() != Some(&Scalar::from(expected_count))
            || scalars.get(1) != Some(&Scalar::primitive(8_000_i32, Nullability::Nullable))
            || scalars.get(2) != Some(&Scalar::primitive(10_505_i32, Nullability::Nullable))
        {
            return Err(format!("scandal-vortex agg mismatch: {scalars:?}").into());
        }
        let elapsed = t0.elapsed();
        return Ok(RunMetrics {
            wall_ms: elapsed.as_secs_f64() * 1000.0,
            rows: expected_count,
            rows_per_sec: (expected_count as f64) / elapsed.as_secs_f64().max(1e-9),
            cpu_util_pct: 100.0,
            io_wait_pct: 0.0,
            frontier_wait_pct: 0.0,
            budget_wait_pct: 0.0,
        });
    }

    let stage_scope = scheduler.scope();
    let mut stage_sess = scheduler.session(&stage_scope);
    if is_cloud && mode == QueryMode::Project {
        let _ = VortexPlanBuilder::announce_plan_reads(
            &plan,
            &blueprint.masks.total_cols,
            &scheduler,
            &mut stage_sess,
            &stage_scope,
        )?;
    } else {
        let _ = VortexPlanBuilder::prefetch_plan_reads(
            &plan,
            &blueprint.masks.total_cols,
            &scheduler,
            &mut stage_sess,
            &stage_scope,
        )?;
    }

    let arrow_target_field = build_arrow_target_field_fast(session, &dtype, cols)?;
    let effective_workers = num_workers.max(1).min(count_plan_morsels(&plan).max(1));
    let scan = Arc::new(Scan::open_with_scheduler(
        plan,
        ScanRequest::new(blueprint),
        Arc::clone(&scheduler),
        OrderMode::Unordered,
    ));

    let mut run_metrics = if let Some(local_fd) = opened_local_fd {
        run_vx_nvme_scan(
            scan,
            arrow_target_field,
            scheduler,
            local_fd,
            file_size,
            session.clone(),
            effective_workers,
        )
        .await?
    } else {
        run_vx_cloud_scan(
            scan,
            Arc::clone(&store),
            path.clone(),
            session.clone(),
            arrow_target_field,
            effective_workers,
            io_concurrency,
        )
        .await?
    };
    drop(stage_scope);

    if usize::try_from(run_metrics.rows).unwrap_or(0) != expected_rows {
        return Err(format!(
            "scandal-vortex row mismatch: got {}, expected {expected_rows}",
            run_metrics.rows
        )
        .into());
    }
    let total_elapsed = t0.elapsed();
    run_metrics.wall_ms = total_elapsed.as_secs_f64() * 1000.0;
    run_metrics.rows_per_sec = (run_metrics.rows as f64) / total_elapsed.as_secs_f64().max(1e-9);
    Ok(run_metrics)
}

/// Strictly $O(K)$ Arrow `Field::Struct` construction by index (avoids $O(N \cdot K)$ linear name lookup on 10K-col tables!).
fn build_arrow_target_field_fast(
    session: &VortexSession,
    dtype: &DType,
    cols: &[usize],
) -> BenchResult<Arc<Field>> {
    if let Some(sf) = dtype.as_struct_fields_opt() {
        let mut names = Vec::with_capacity(cols.len());
        let mut dtypes = Vec::with_capacity(cols.len());
        for &idx in cols {
            let name = sf.field_name(idx).ok_or("col index out of bounds")?.clone();
            let dt = sf.field_by_index(idx).ok_or("col dtype out of bounds")?;
            names.push(name);
            dtypes.push(dt);
        }
        let proj_dt = DType::Struct(
            StructFields::new(FieldNames::from(names), dtypes),
            Nullability::NonNullable,
        );
        let schema = session.arrow().to_arrow_schema(&proj_dt)?;
        Ok(Arc::new(Field::new_struct(
            "",
            schema.fields().clone(),
            false,
        )))
    } else {
        let schema = session.arrow().to_arrow_schema(dtype)?;
        Ok(Arc::new(Field::new_struct(
            "",
            schema.fields().clone(),
            false,
        )))
    }
}

async fn run_vx_nvme_scan(
    scan: Arc<Scan>,
    target_field: Arc<Field>,
    scheduler: Arc<IoScheduler>,
    file: Arc<File>,
    file_len: u64,
    session: VortexSession,
    workers_n: usize,
) -> BenchResult<RunMetrics> {
    let t0 = Instant::now();
    let stop_prefetch = Arc::new(AtomicBool::new(false));
    let num_pumps = if file_len >= (4 << 20) { 4 } else { 2 };
    let mut pump_handles = Vec::with_capacity(num_pumps);
    for _ in 0..num_pumps {
        let sched_io = Arc::clone(&scheduler);
        let file_io = Arc::clone(&file);
        let stop_io = Arc::clone(&stop_prefetch);
        pump_handles.push(tokio::task::spawn_blocking(move || {
            #[cfg(not(unix))]
            let _ = (&file_io, file_len);
            let mut reads = Vec::with_capacity(8);
            while !stop_io.load(Ordering::Relaxed) {
                reads.clear();
                sched_io.take_reads(4, &mut reads);
                if reads.is_empty() {
                    std::thread::yield_now();
                    reads.clear();
                    sched_io.take_reads(4, &mut reads);
                    if reads.is_empty() {
                        break;
                    }
                }
                #[cfg(unix)]
                for pr in reads.drain(..) {
                    let res = exec_local_pread(&file_io, file_len, pr.read);
                    sched_io.complete(pr.id, res);
                }
            }
        }));
    }

    let mut arrow_total_rows = 0usize;
    let mut stats = Vec::with_capacity(workers_n);
    if workers_n == 1 {
        let (cpu_ns, wait_ns, r) =
            run_vx_worker_blocking(&scan, &session, &target_field, &file, file_len)?;
        arrow_total_rows = r;
        stats.push((cpu_ns, wait_ns));
    } else {
        let mut handles = Vec::with_capacity(workers_n);
        for _ in 0..workers_n {
            let scan_w = Arc::clone(&scan);
            let sess_w = session.clone();
            let field_w = Arc::clone(&target_field);
            let file_w = Arc::clone(&file);
            handles.push(tokio::task::spawn_blocking(move || {
                run_vx_worker_blocking(&scan_w, &sess_w, &field_w, &file_w, file_len)
            }));
        }
        for h in handles {
            let (cpu_ns, wait_ns, r) = h.await??;
            arrow_total_rows += r;
            stats.push((cpu_ns, wait_ns));
        }
    }

    stop_prefetch.store(true, Ordering::Relaxed);
    for ph in pump_handles {
        let _ = ph.await;
    }

    let elapsed = t0.elapsed();
    let total_rows = u64::try_from(arrow_total_rows).unwrap_or(0);
    let mut total_cpu = 0u64;
    let mut total_io = 0u64;
    for (cpu_ns, wait_ns) in stats {
        total_cpu += cpu_ns;
        total_io += wait_ns;
    }
    let total_ns = total_cpu.saturating_add(total_io).max(1) as f64;
    Ok(RunMetrics {
        wall_ms: elapsed.as_secs_f64() * 1000.0,
        rows: total_rows,
        rows_per_sec: (total_rows as f64) / elapsed.as_secs_f64().max(1e-9),
        cpu_util_pct: (total_cpu as f64) * 100.0 / total_ns,
        io_wait_pct: (total_io as f64) * 100.0 / total_ns,
        frontier_wait_pct: 0.0,
        budget_wait_pct: 0.0,
    })
}

fn run_vx_worker_blocking(
    scan: &Scan,
    session: &VortexSession,
    target_field: &Field,
    file: &File,
    file_len: u64,
) -> vortex::error::VortexResult<(u64, u64, usize)> {
    let mut w = scan.worker();
    let mut exec_ctx = session.create_execution_ctx();
    let unparker = Arc::new(ThreadUnparker(std::thread::current()));
    let waker = Waker::from(unparker);
    let mut arrow_rows = 0usize;
    let mut inline_reads = Vec::with_capacity(2);
    let mut cpu_ns = 0_u64;
    let mut wait_ns = 0_u64;
    #[cfg(not(unix))]
    let _ = (file, file_len);
    loop {
        let step_t0 = Instant::now();
        let step = w.step()?;
        cpu_ns =
            cpu_ns.saturating_add(u64::try_from(step_t0.elapsed().as_nanos()).unwrap_or(u64::MAX));
        match step {
            Progress::Batch(arr) => {
                let arrow = arr.execute_arrow(Some(target_field), &mut exec_ctx)?;
                let rb = RecordBatch::from(arrow.as_struct().clone());
                arrow_rows += rb.num_rows();
            }
            Progress::Yield => {}
            Progress::Blocked(waiter) => {
                let block_t0 = Instant::now();
                inline_reads.clear();
                scan.scheduler().take_reads(2, &mut inline_reads);
                if !inline_reads.is_empty() {
                    #[cfg(unix)]
                    for pr in inline_reads.drain(..) {
                        let res = exec_local_pread(file, file_len, pr.read);
                        scan.scheduler().complete(pr.id, res);
                    }
                    wait_ns = wait_ns.saturating_add(
                        u64::try_from(block_t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                    );
                    continue;
                }
                if !waiter.register(waker.clone()) {
                    std::thread::park();
                }
                wait_ns = wait_ns.saturating_add(
                    u64::try_from(block_t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                );
            }
            Progress::Done => break,
        }
    }
    Ok((cpu_ns, wait_ns, arrow_rows))
}

async fn run_vx_cloud_scan(
    scan: Arc<Scan>,
    store: Arc<dyn ObjectStore>,
    location: ObjPath,
    session: VortexSession,
    target_field: Arc<Field>,
    num_workers: usize,
    io_concurrency: usize,
) -> BenchResult<RunMetrics> {
    let t0 = Instant::now();
    let workers_n = num_workers.max(1);
    let max_io = io_concurrency.max(1);
    let mut handles = Vec::with_capacity(workers_n);
    for _ in 0..workers_n {
        let scan_w = Arc::clone(&scan);
        let sess_w = session.clone();
        let field_w = Arc::clone(&target_field);
        handles.push(tokio::task::spawn_blocking(
            move || -> vortex::error::VortexResult<(u64, u64, usize)> {
                let mut w = scan_w.worker();
                let mut exec_ctx = sess_w.create_execution_ctx();
                let unparker = Arc::new(ThreadUnparker(std::thread::current()));
                let waker = Waker::from(unparker);
                let mut arrow_rows = 0usize;
                let mut cpu_ns = 0_u64;
                let mut wait_ns = 0_u64;
                loop {
                    let step_t0 = Instant::now();
                    let step = w.step()?;
                    cpu_ns = cpu_ns.saturating_add(
                        u64::try_from(step_t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                    );
                    match step {
                        Progress::Batch(arr) => {
                            let arrow = arr.execute_arrow(Some(field_w.as_ref()), &mut exec_ctx)?;
                            let rb = RecordBatch::from(arrow.as_struct().clone());
                            arrow_rows += rb.num_rows();
                        }
                        Progress::Yield => {}
                        Progress::Blocked(waiter) => {
                            let block_t0 = Instant::now();
                            if !waiter.register(waker.clone()) {
                                std::thread::park();
                            }
                            wait_ns = wait_ns.saturating_add(
                                u64::try_from(block_t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                            );
                        }
                        Progress::Done => break,
                    }
                }
                Ok((cpu_ns, wait_ns, arrow_rows))
            },
        ));
    }

    let mut in_flight = FuturesUnordered::new();
    let mut phys_reads = Vec::new();
    loop {
        let drv_waiter = scan.scheduler().driver_waiter();
        while in_flight.len() < max_io {
            phys_reads.clear();
            scan.scheduler()
                .take_reads(max_io - in_flight.len(), &mut phys_reads);
            if phys_reads.is_empty() {
                break;
            }
            for pr in phys_reads.drain(..) {
                let store_c = Arc::clone(&store);
                let loc_c = location.clone();
                in_flight.push(async move {
                    let res = exec_object_store_read(&store_c, &loc_c, pr.read).await;
                    (pr.id, res)
                });
            }
        }
        if !in_flight.is_empty() {
            let waiter_fut = poll_fn(|cx| {
                if drv_waiter.register(cx.waker().clone()) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            });
            futures::pin_mut!(waiter_fut);
            match select(in_flight.next(), waiter_fut).await {
                Either::Left((Some((id, res)), _)) => {
                    scan.scheduler().complete(id, res);
                }
                Either::Left((None, _)) | Either::Right(((), _)) => {}
            }
        } else if handles.iter().all(tokio::task::JoinHandle::is_finished) {
            break;
        } else {
            tokio::task::yield_now().await;
        }
    }

    let mut arrow_total_rows = 0usize;
    let mut total_cpu = 0u64;
    let mut total_io = 0u64;
    for h in handles {
        let (cpu_ns, wait_ns, r) = h.await??;
        arrow_total_rows += r;
        total_cpu += cpu_ns;
        total_io += wait_ns;
    }

    let elapsed = t0.elapsed();
    let total_rows = u64::try_from(arrow_total_rows).unwrap_or(0);
    let total_ns = total_cpu.saturating_add(total_io).max(1) as f64;
    Ok(RunMetrics {
        wall_ms: elapsed.as_secs_f64() * 1000.0,
        rows: total_rows,
        rows_per_sec: (total_rows as f64) / elapsed.as_secs_f64().max(1e-9),
        cpu_util_pct: (total_cpu as f64) * 100.0 / total_ns,
        io_wait_pct: (total_io as f64) * 100.0 / total_ns,
        frontier_wait_pct: 0.0,
        budget_wait_pct: 0.0,
    })
}

async fn drive_open_future<F>(
    fut: F,
    scheduler: &Arc<IoScheduler>,
    store: &Arc<dyn ObjectStore>,
    location: &ObjPath,
    #[cfg(unix)] local_fd: Option<&(Arc<File>, u64)>,
    max_io: usize,
) -> vortex::error::VortexResult<Arc<Plan>>
where
    F: std::future::Future<Output = vortex::error::VortexResult<Arc<Plan>>>,
{
    futures::pin_mut!(fut);
    let mut in_flight = FuturesUnordered::new();
    let mut phys_reads = Vec::new();
    loop {
        let step = poll_fn(|cx| match fut.as_mut().poll(cx) {
            Poll::Ready(res) => Poll::Ready(Some(res)),
            Poll::Pending => Poll::Ready(None),
        })
        .await;
        if let Some(res) = step {
            return res;
        }

        #[cfg(unix)]
        if let Some((file, flen)) = local_fd {
            phys_reads.clear();
            scheduler.take_reads(max_io.max(1), &mut phys_reads);
            if !phys_reads.is_empty() {
                for pr in phys_reads.drain(..) {
                    let res = exec_local_pread(file, *flen, pr.read);
                    scheduler.complete(pr.id, res);
                }
                continue;
            }
        }

        while in_flight.len() < max_io.max(1) {
            phys_reads.clear();
            scheduler.take_reads(max_io.max(1) - in_flight.len(), &mut phys_reads);
            if phys_reads.is_empty() {
                break;
            }
            for pr in phys_reads.drain(..) {
                let store_c = Arc::clone(store);
                let loc_c = location.clone();
                in_flight.push(async move {
                    let res = exec_object_store_read(&store_c, &loc_c, pr.read).await;
                    (pr.id, res)
                });
            }
        }

        if let Some((id, res)) = in_flight.next().await {
            scheduler.complete(id, res);
        } else {
            tokio::task::yield_now().await;
        }
    }
}

fn count_plan_morsels(plan: &Plan) -> usize {
    match plan {
        Plan::Concat { children, .. } => children.iter().map(|c| count_plan_morsels(c)).sum(),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => count_plan_morsels(data),
        _ => 1,
    }
}

fn union_col_masks(masks: &[ColMask]) -> ColMask {
    let mut ids = Vec::new();
    for m in masks {
        match m.indices() {
            Some(s) => ids.extend_from_slice(s),
            None => return ColMask::all(),
        }
    }
    ColMask::from_indices(ids)
}

fn collect_announce_reads(
    plan: &Plan,
    cols: &ColMask,
    out: &mut Vec<IoRequest>,
) -> vortex::error::VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let rows = RowSet::from_range(0..leaf.row_count());
            leaf.reads(&rows, out);
        }
        Plan::Struct { row_count, fields } => {
            let rows = RowSet::from_range(0..*row_count);
            let masks = cols.to_field_masks(fields.dtype());
            for (_, child) in fields.fields(&masks)? {
                collect_leaf_reads(&child, &rows, out);
            }
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_announce_reads(data, cols, out)?;
        }
        Plan::Concat { children, .. } => {
            for c in children {
                collect_announce_reads(c, cols, out)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            let c_rows = RowSet::from_range(0..codes.row_count());
            collect_leaf_reads(codes, &c_rows, out);
            let v_rows = RowSet::from_range(0..values.row_count());
            collect_leaf_reads(values, &v_rows, out);
        }
        _ => {}
    }
    Ok(())
}

fn collect_leaf_reads(plan: &Plan, rows: &RowSet, out: &mut Vec<IoRequest>) {
    match plan {
        Plan::Leaf(leaf) => leaf.reads(rows, out),
        Plan::Dict { codes, values, .. } => {
            collect_leaf_reads(codes, rows, out);
            let v_rows = RowSet::from_range(0..values.row_count());
            collect_leaf_reads(values, &v_rows, out);
        }
        _ => {}
    }
}

#[cfg(unix)]
fn exec_local_pread(
    file: &File,
    file_len: u64,
    read: ByteRead,
) -> Result<ReadResult, Arc<vortex::error::VortexError>> {
    let (offset, length, align, obj_len) = match read {
        ByteRead::Range {
            offset,
            len,
            alignment,
        } => (offset, usize::try_from(len).unwrap_or(0), alignment, None),
        ByteRead::Suffix { len } => {
            let l = u64::from(len).min(file_len);
            (
                file_len.saturating_sub(l),
                usize::try_from(l).unwrap_or(0),
                read.alignment(),
                Some(file_len),
            )
        }
    };
    let vec = scandal_bench::runner::pread_exact_uninit(file, length, offset)
        .map_err(|e| Arc::new(vortex::error::vortex_err!("pread error: {e}")))?;
    let bb = vortex::buffer::ByteBuffer::from(vec).aligned(align);
    Ok(ReadResult::new(BufferHandle::new_host(bb), obj_len))
}

async fn exec_object_store_read(
    store: &Arc<dyn ObjectStore>,
    loc: &ObjPath,
    read: ByteRead,
) -> Result<ReadResult, Arc<vortex::error::VortexError>> {
    match read {
        ByteRead::Range {
            offset,
            len,
            alignment,
        } => {
            let end = offset.saturating_add(u64::from(len));
            let bytes = store
                .get_range(loc, offset..end)
                .await
                .map_err(|e| Arc::new(vortex::error::vortex_err!("{e}")))?;
            let bb = vortex::buffer::ByteBuffer::from(bytes).aligned(alignment);
            Ok(ReadResult::new(BufferHandle::new_host(bb), None))
        }
        ByteRead::Suffix { len } => {
            let meta = store
                .head(loc)
                .await
                .map_err(|e| Arc::new(vortex::error::vortex_err!("{e}")))?;
            let start = meta.size.saturating_sub(u64::from(len));
            let bytes = store
                .get_range(loc, start..meta.size)
                .await
                .map_err(|e| Arc::new(vortex::error::vortex_err!("{e}")))?;
            let bb = vortex::buffer::ByteBuffer::from(bytes).aligned(read.alignment());
            Ok(ReadResult::new(BufferHandle::new_host(bb), Some(meta.size)))
        }
    }
}

fn print_table_header() {
    println!(
        "{:<15} | {:<15} | {:<8} | {:>9} | {:>12} | {:>5} | {:>10} | {:>6} | {:>6} | {:>6}",
        "query", "engine", "store", "wall_ms", "rows/s", "gets", "bytes", "max_if", "cpu%", "io_w%"
    );
    println!("{}", "-".repeat(114));
}

fn print_h2h_row(
    query: &str,
    engine: &str,
    store: &str,
    rows: usize,
    elapsed: Duration,
    throttled: Option<ThrottledMetrics>,
    metrics: Option<&RunMetrics>,
) {
    let wall_ms = elapsed.as_secs_f64() * 1000.0;
    let rows_per_s = (rows as f64) / elapsed.as_secs_f64().max(1e-9);
    let (gets, bytes, max_if) = match throttled {
        Some(m) => (m.gets, m.bytes, m.max_in_flight),
        None => (0, 0, 0),
    };
    let (cpu_str, io_str) = match metrics {
        Some(m) => (
            format!("{:>5.1}%", m.cpu_util_pct),
            format!("{:>5.1}%", m.io_wait_pct),
        ),
        None => ("   n/a".to_string(), "   n/a".to_string()),
    };
    println!(
        "{:<15} | {:<15} | {:<8} | {:>9.2} | {:>12.0} | {:>5} | {:>10} | {:>6} | {:>6} | {:>6}",
        query, engine, store, wall_ms, rows_per_s, gets, bytes, max_if, cpu_str, io_str
    );
}

fn print_scaling_header() {
    println!(
        "{:<15} | {:>7} | {:>9} | {:>12} | {:>8} | {:>7} | {:>7} | {:>9}",
        "query", "threads", "wall_ms", "rows/s", "speedup", "cpu%", "io_w%", "front_w%"
    );
    println!("{}", "-".repeat(92));
}

fn print_scaling_row(label: &str, threads: usize, m: &RunMetrics, base_ms: f64) {
    let speedup = if m.wall_ms > 0.0 {
        base_ms / m.wall_ms
    } else {
        1.0
    };
    println!(
        "{:<15} | {:>7} | {:>9.2} | {:>12.0} | {:>7.2}x | {:>6.1}% | {:>6.1}% | {:>8.1}%",
        label,
        threads,
        m.wall_ms,
        m.rows_per_sec,
        speedup,
        m.cpu_util_pct,
        m.io_wait_pct,
        m.frontier_wait_pct
    );
}

// ============================================================================
// 4. `S5` Filtered Vector Hydration (`100K` x `f32[1536]`, ~614 MB raw)
// ============================================================================

fn ensure_vector_1536_parquet(cache_dir: &Path) -> BenchResult<PathBuf> {
    std::fs::create_dir_all(cache_dir)?;
    let pq_path = cache_dir.join("vector_1536_100k.parquet");
    if let Ok(meta) = std::fs::metadata(&pq_path)
        && meta.len() >= (200 << 20)
    {
        return Ok(pq_path);
    }

    const TOTAL_ROWS: usize = 100_000;
    const RG_ROWS: usize = 10_000;
    const PAGE_ROWS: usize = 500;
    const DIM: i32 = 1_536;
    const DIM_USIZE: usize = 1_536;

    let item_field = Arc::new(Field::new("item", DataType::Float32, false));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Int32, false),
        Field::new(
            "embedding",
            DataType::FixedSizeList(Arc::clone(&item_field), DIM),
            false,
        ),
    ]));

    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(RG_ROWS))
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_write_batch_size(PAGE_ROWS)
        .build();

    let tmp_path = cache_dir.join("vector_1536_100k.parquet.tmp");
    let file = File::create(&tmp_path)?;
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))?;

    for rg_start in (0..TOTAL_ROWS).step_by(RG_ROWS) {
        let mut ids = Vec::with_capacity(RG_ROWS);
        let mut tags = Vec::with_capacity(RG_ROWS);
        let mut elems = Vec::with_capacity(RG_ROWS * DIM_USIZE);

        for local in 0..RG_ROWS {
            let r = rg_start + local;
            let page_idx = r / PAGE_ROWS;
            // Cluster tags into 20-page cycles (`[0..50)`, `[50..100)`, ..., `[950..1000)`) so
            // `tag < 10` (`1.0%`) and `tag < 1` (`0.1%`) skip 95% of 3 MB vector pages via
            // `OffsetIndex` AND gather only 20% / 2% of vectors inside surviving pages!
            let tag = i32::try_from((page_idx % 20) * 50 + (r % 50)).unwrap_or(i32::MAX);
            ids.push(r as i64);
            tags.push(tag);
            let base = u32::try_from(r)
                .unwrap_or(u32::MAX)
                .wrapping_mul(2_654_435_761);
            for d in 0..DIM_USIZE {
                let bits = base.wrapping_add(
                    u32::try_from(d)
                        .unwrap_or(u32::MAX)
                        .wrapping_mul(2_246_822_519),
                );
                elems.push((bits >> 8) as f32 * (1.0 / 16_777_216.0));
            }
        }

        let fsl = FixedSizeListArray::new(
            Arc::clone(&item_field),
            DIM,
            Arc::new(Float32Array::from(elems)),
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)) as ArrowArrayRef,
                Arc::new(Int32Array::from(tags)) as ArrowArrayRef,
                Arc::new(fsl) as ArrowArrayRef,
            ],
        )?;
        for p_off in (0..RG_ROWS).step_by(PAGE_ROWS) {
            writer.write(&batch.slice(p_off, PAGE_ROWS))?;
        }
    }
    writer.close()?;
    std::fs::rename(&tmp_path, &pq_path)?;
    Ok(pq_path)
}

fn run_vector_1536_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Tier-2 Suite 4: `vector_1536_flt` (`100K` x `FixedSizeList<f32, 1536>` ~614 MB raw, `S5` Gate) ==="
    );
    let pq_path = ensure_vector_1536_parquet(cache_dir)?;
    let abs_pq = std::fs::canonicalize(&pq_path)?;
    let pq_size = std::fs::metadata(&abs_pq)?.len();
    let pq_obj = ObjPath::from_filesystem_path(&abs_pq).map_err(|e| format!("vec obj: {e:?}"))?;
    let cols = [0usize, 1, 2];

    print_table_header();

    for (label, max_tag, expected_rows) in [
        ("vec1536_1pct", 10_i32, 1_000usize),
        ("vec1536_01pct", 1_i32, 100usize),
    ] {
        let mode = QueryMode::VectorTagLt { max_tag };
        let r_pq_nvme = rt.block_on(bench_parquet_rs(
            label,
            "nvme",
            Arc::clone(local),
            None,
            &pq_obj,
            &cols,
            mode,
            iters,
        ))?;
        let r_sc_nvme = rt.block_on(bench_scandal_parquet(
            pq_session,
            label,
            "nvme",
            Arc::clone(local),
            None,
            &pq_obj,
            Some(&abs_pq),
            pq_size,
            &cols,
            mode,
            16,
            64,
            iters,
        ))?;
        assert_eq!(r_pq_nvme, expected_rows);
        assert_eq!(r_sc_nvme, expected_rows);

        let th_pq = Arc::new(ThrottledObjectStore::new(
            Arc::clone(local),
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));
        let r_pq_s3 = rt.block_on(bench_parquet_rs(
            label,
            "s3_50ms",
            Arc::clone(&th_pq) as Arc<dyn ObjectStore>,
            Some(&th_pq),
            &pq_obj,
            &cols,
            mode,
            iters,
        ))?;
        let th_sc = Arc::new(ThrottledObjectStore::new(
            Arc::clone(local),
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));
        let r_sc_s3 = rt.block_on(bench_scandal_parquet(
            pq_session,
            label,
            "s3_50ms",
            Arc::clone(&th_sc) as Arc<dyn ObjectStore>,
            Some(&th_sc),
            &pq_obj,
            None,
            pq_size,
            &cols,
            mode,
            16,
            64,
            iters,
        ))?;
        assert_eq!(r_pq_s3, expected_rows);
        assert_eq!(r_sc_s3, expected_rows);
    }

    Ok(())
}

// ============================================================================
// 5. `S1` Shredded Variant (`200K` rows, 36 distinct shredded schemas)
// ============================================================================

fn ensure_variant_shredded_parquet(cache_dir: &Path) -> BenchResult<PathBuf> {
    std::fs::create_dir_all(cache_dir)?;
    let pq_path = cache_dir.join("variant_shredded_200k.parquet");
    if let Ok(meta) = std::fs::metadata(&pq_path)
        && meta.len() >= (1 << 20)
    {
        return Ok(pq_path);
    }

    const TOTAL_ROWS: usize = 200_000;
    const RG_ROWS: usize = 20_000;
    const PAGE_ROWS: usize = 2_000;
    const NUM_SHREDDED: usize = 36;

    let mut typed_fields = Vec::with_capacity(NUM_SHREDDED);
    for s in 0..NUM_SHREDDED {
        let dt = match s % 3 {
            0 => DataType::Int64,
            1 => DataType::Float64,
            _ => DataType::Utf8,
        };
        typed_fields.push(Field::new(format!("s_{s:02}"), dt, true));
    }
    let typed_fields_arc = Fields::from(typed_fields);
    let variant_fields = Fields::from(vec![
        Field::new("metadata", DataType::Binary, false),
        Field::new("value", DataType::Binary, true),
        Field::new(
            "typed_value",
            DataType::Struct(typed_fields_arc.clone()),
            true,
        ),
    ]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("event_ts", DataType::Int64, false),
        Field::new("tenant_id", DataType::Int32, false),
        Field::new(
            "variant_payload",
            DataType::Struct(variant_fields.clone()),
            false,
        ),
    ]));

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(RG_ROWS))
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_write_batch_size(PAGE_ROWS)
        .build();

    let tmp_path = cache_dir.join("variant_shredded_200k.parquet.tmp");
    let file = File::create(&tmp_path)?;
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))?;

    let dict_meta_hdr: &[u8] = b"\x01\x01\x00\x04type";
    for rg_start in (0..TOTAL_ROWS).step_by(RG_ROWS) {
        let mut ts_vec = Vec::with_capacity(RG_ROWS);
        let mut tenant_vec = Vec::with_capacity(RG_ROWS);
        let mut meta_vec: Vec<&[u8]> = Vec::with_capacity(RG_ROWS);
        let mut val_vec: Vec<Option<Vec<u8>>> = Vec::with_capacity(RG_ROWS);

        let mut i64_cols: Vec<Vec<Option<i64>>> =
            (0..12).map(|_| Vec::with_capacity(RG_ROWS)).collect();
        let mut f64_cols: Vec<Vec<Option<f64>>> =
            (0..12).map(|_| Vec::with_capacity(RG_ROWS)).collect();
        let mut str_cols: Vec<Vec<Option<String>>> =
            (0..12).map(|_| Vec::with_capacity(RG_ROWS)).collect();

        for local in 0..RG_ROWS {
            let r = rg_start + local;
            ts_vec.push(r as i64);
            tenant_vec.push(i32::try_from((r * 7 + r / PAGE_ROWS) % 100).unwrap_or(0));
            meta_vec.push(dict_meta_hdr);
            if r % 19 == 0 {
                val_vec.push(Some(format!("{{\"unshredded\":{r}}}").into_bytes()));
            } else {
                val_vec.push(None);
            }
            // Rotate across 36 distinct shredded schemas!
            let active_s = (r / 64 + r % 7) % NUM_SHREDDED;
            for s in 0..NUM_SHREDDED {
                let slot = s / 3;
                match s % 3 {
                    0 => {
                        if s == active_s {
                            i64_cols[slot].push(Some((r as i64) * 10 + (s as i64)));
                        } else {
                            i64_cols[slot].push(None);
                        }
                    }
                    1 => {
                        if s == active_s {
                            f64_cols[slot].push(Some((r as f64) * 0.125));
                        } else {
                            f64_cols[slot].push(None);
                        }
                    }
                    _ => {
                        if s == active_s {
                            str_cols[slot].push(Some(format!("ev_{s:02}_{r}")));
                        } else {
                            str_cols[slot].push(None);
                        }
                    }
                }
            }
        }

        let mut typed_arrays: Vec<ArrowArrayRef> = Vec::with_capacity(NUM_SHREDDED);
        for s in 0..NUM_SHREDDED {
            let slot = s / 3;
            match s % 3 {
                0 => typed_arrays.push(Arc::new(Int64Array::from(i64_cols[slot].clone()))),
                1 => typed_arrays.push(Arc::new(Float64Array::from(f64_cols[slot].clone()))),
                _ => typed_arrays.push(Arc::new(StringArray::from(str_cols[slot].clone()))),
            }
        }
        let typed_struct = StructArray::new(typed_fields_arc.clone(), typed_arrays, None);
        let variant_struct = StructArray::new(
            variant_fields.clone(),
            vec![
                Arc::new(BinaryArray::from_vec(meta_vec)) as ArrowArrayRef,
                Arc::new(BinaryArray::from_opt_vec(
                    val_vec.iter().map(|o| o.as_deref()).collect(),
                )) as ArrowArrayRef,
                Arc::new(typed_struct) as ArrowArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts_vec)) as ArrowArrayRef,
                Arc::new(Int32Array::from(tenant_vec)) as ArrowArrayRef,
                Arc::new(variant_struct) as ArrowArrayRef,
            ],
        )?;
        for p_off in (0..RG_ROWS).step_by(PAGE_ROWS) {
            writer.write(&batch.slice(p_off, PAGE_ROWS))?;
        }
    }
    writer.close()?;
    std::fs::rename(&tmp_path, &pq_path)?;
    Ok(pq_path)
}

fn run_variant_shredded_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Tier-2 Suite 5: `variant_shredded` (`200K` Rows, 36 Shredded Schemas / 38 Leaves, `S1` Gate) ==="
    );
    let pq_path = ensure_variant_shredded_parquet(cache_dir)?;
    let abs_pq = std::fs::canonicalize(&pq_path)?;
    let pq_size = std::fs::metadata(&abs_pq)?.len();
    let pq_obj = ObjPath::from_filesystem_path(&abs_pq).map_err(|e| format!("var obj: {e:?}"))?;

    print_table_header();

    // 1. Selective filter (`event_ts >= 180_000 AND tenant_id == 7`, ~200 rows) + 38-leaf shredded hydration:
    let flt_cols = [0usize, 1, 2];
    let flt_mode = QueryMode::VariantTenantFilter {
        target_tenant: 7,
        min_ts: 180_000,
    };
    let r_flt_pq_nvme = rt.block_on(bench_parquet_rs(
        "var_shred_flt",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        &flt_cols,
        flt_mode,
        iters,
    ))?;
    let r_flt_sc_nvme = rt.block_on(bench_scandal_parquet(
        pq_session,
        "var_shred_flt",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        Some(&abs_pq),
        pq_size,
        &flt_cols,
        flt_mode,
        16,
        64,
        iters,
    ))?;
    assert_eq!(r_flt_pq_nvme, r_flt_sc_nvme);

    let th_flt_pq = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let r_flt_pq_s3 = rt.block_on(bench_parquet_rs(
        "var_shred_flt",
        "s3_50ms",
        Arc::clone(&th_flt_pq) as Arc<dyn ObjectStore>,
        Some(&th_flt_pq),
        &pq_obj,
        &flt_cols,
        flt_mode,
        iters,
    ))?;
    let th_flt_sc = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let r_flt_sc_s3 = rt.block_on(bench_scandal_parquet(
        pq_session,
        "var_shred_flt",
        "s3_50ms",
        Arc::clone(&th_flt_sc) as Arc<dyn ObjectStore>,
        Some(&th_flt_sc),
        &pq_obj,
        None,
        pq_size,
        &flt_cols,
        flt_mode,
        16,
        64,
        iters,
    ))?;
    assert_eq!(r_flt_pq_s3, r_flt_sc_s3);

    // 2. Full 200K-row 36-schema shredded Variant projection (`(event_ts, variant_payload)`):
    let proj_cols = [0usize, 2];
    let r_proj_pq_nvme = rt.block_on(bench_parquet_rs(
        "var_shred_proj",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        &proj_cols,
        QueryMode::Project,
        iters,
    ))?;
    let r_proj_sc_nvme = rt.block_on(bench_scandal_parquet(
        pq_session,
        "var_shred_proj",
        "nvme",
        Arc::clone(local),
        None,
        &pq_obj,
        Some(&abs_pq),
        pq_size,
        &proj_cols,
        QueryMode::Project,
        16,
        64,
        iters,
    ))?;
    assert_eq!(r_proj_pq_nvme, 200_000);
    assert_eq!(r_proj_sc_nvme, 200_000);

    let th_proj_pq = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let _ = rt.block_on(bench_parquet_rs(
        "var_shred_proj",
        "s3_50ms",
        Arc::clone(&th_proj_pq) as Arc<dyn ObjectStore>,
        Some(&th_proj_pq),
        &pq_obj,
        &proj_cols,
        QueryMode::Project,
        iters,
    ))?;
    let th_proj_sc = Arc::new(ThrottledObjectStore::new(
        Arc::clone(local),
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));
    let _ = rt.block_on(bench_scandal_parquet(
        pq_session,
        "var_shred_proj",
        "s3_50ms",
        Arc::clone(&th_proj_sc) as Arc<dyn ObjectStore>,
        Some(&th_proj_sc),
        &pq_obj,
        None,
        pq_size,
        &proj_cols,
        QueryMode::Project,
        16,
        64,
        iters,
    ))?;

    Ok(())
}
