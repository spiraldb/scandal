//! Head-to-head Cloud S3 (`50 ms` TTFB, `100 MiB/s`) nested `List` & `List<Struct<List>>` benchmark:
//!
//! Compares on identical nested datasets:
//! 1. `scandal-vx (adaptive)`: ScanDAL over Vortex `ListLayout` with default `LateMaterializationMode::Adaptive`
//!    (1-RTT speculative `offsets + elements` prefetch & filter+list fusion when profitable; 2-RTT on
//!    large selective payloads).
//! 2. `scandal-vx (always-late)`: ScanDAL over Vortex `ListLayout` with `LateMaterializationMode::AlwaysLate`
//!    (strict sequential `offsets -> elements` baseline).
//! 3. `scandal-pq (shredded)`: ScanDAL over Parquet `ShreddedPack` (Dremel 1-RTT).
//! 4. `parquet-rs`: Native `parquet::arrow::async_reader` baseline.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::builder::{BinaryBuilder, Int32Builder, Int64Builder, ListBuilder, StructBuilder};
use arrow_array::{
    ArrayRef as ArrowArrayRef, Int32Array, RecordBatch, StructArray as ArrowStructArray,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use parquet::arrow::arrow_reader::{ArrowPredicateFn, ArrowReaderOptions, RowFilter};
#[allow(deprecated)]
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::compile::Blueprint;
use scandal::format::ScanRequest;
use scandal::kernel::LateMaterializationMode;
use scandal::plan::{col, lit, lt};
use scandal::{
    ColMask, FieldId, IoCx, IoLimits, IoScheduler, ObjectSpec, OrderMode, Scan, ScanOptions,
};
use scandal_bench::ThrottledObjectStore;
use scandal_bench::compat::PartitionStream;
use scandal_parquet::{ParquetPlanBuilder, ParquetSession};
use scandal_tokio::{ObjectStoreDriver, SharedIoPump};
use scandal_vortex::{VortexPlanBuilder, open_footer_sans_io};
use vortex::VortexSessionDefault;
use vortex_array::dtype::FieldPath;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBufferMut;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_layout::LayoutStrategy;
use vortex_layout::layouts::list::writer::ListLayoutStrategy;
use vortex_layout::layouts::table::TableStrategy;
use vortex_session::VortexSession;

const S3_TTFB: Duration = Duration::from_millis(50);
const S3_BW_BYTES_PER_SEC: u64 = 100 * 1024 * 1024;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct BenchStat {
    med_ms: f64,
    gets: u64,
    mib: f64,
    rows: usize,
}

fn median_f64(vals: &mut [f64]) -> f64 {
    vals.sort_by(f64::total_cmp);
    vals[vals.len() / 2]
}

fn write_parquet_file(path: &Path, batch: &RecordBatch, rg_rows: usize) -> BenchResult {
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(rg_rows))
        .build();
    let tmp = path.with_extension("parquet.tmp");
    let file = std::fs::File::create(&tmp)?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
    let mut off = 0usize;
    while off < batch.num_rows() {
        let len = (batch.num_rows() - off).min(rg_rows);
        writer.write(&batch.slice(off, len))?;
        off += len;
    }
    writer.close()?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

async fn write_vortex_list_file(
    session: &VortexSession,
    path: &Path,
    batch: &RecordBatch,
    strategy: Arc<dyn LayoutStrategy>,
) -> BenchResult {
    let struct_field = Field::new_struct("root", batch.schema().fields().clone(), false);
    let struct_arrow: ArrowArrayRef = Arc::new(ArrowStructArray::from(batch.clone()));
    let vx_arr = session
        .arrow()
        .from_arrow_array(struct_arrow, &struct_field)?;
    let mut buf = ByteBufferMut::empty();
    session
        .write_options()
        .disable_editions()
        .with_strategy(strategy)
        .write(&mut buf, vx_arr.to_array_stream())
        .await?;
    let tmp = path.with_extension("vortex.tmp");
    std::fs::write(&tmp, buf.freeze().as_ref())?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Workload 1 & 2 dataset: `(tag: i32, items: List<i32>)` (`10,000` rows × 64 i32s = `640K` elems).
fn build_list_i32_batch(num_rows: usize, list_len: usize) -> BenchResult<RecordBatch> {
    let mut tags = Vec::with_capacity(num_rows);
    let mut list_b = ListBuilder::new(Int32Builder::with_capacity(num_rows * list_len));
    for r in 0..num_rows {
        tags.push(i32::try_from(r)?);
        let base = i32::try_from(r * list_len)?;
        for j in 0..list_len {
            list_b.values().append_value(base + i32::try_from(j)?);
        }
        list_b.append(true);
    }
    let list_arr = Arc::new(list_b.finish()) as ArrowArrayRef;
    let schema = Arc::new(Schema::new(vec![
        Field::new("tag", DataType::Int32, false),
        Field::new("items", list_arr.data_type().clone(), false),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(tags)), list_arr],
    )?)
}

/// Workload 3 dataset: `(tag: i32, frames: List<Struct<id: i32, samples: List<i64>>>)` (`4,096` rows).
fn build_doubly_nested_batch(num_rows: usize) -> BenchResult<RecordBatch> {
    let mut tags = Vec::with_capacity(num_rows);
    let struct_fields: Fields = vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "samples",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            true,
        ),
    ]
    .into();
    let struct_b = StructBuilder::new(
        struct_fields,
        vec![
            Box::new(Int32Builder::new()),
            Box::new(ListBuilder::new(Int64Builder::new())),
        ],
    );
    let mut outer_b = ListBuilder::new(struct_b);
    for r in 0..num_rows {
        tags.push(i32::try_from(r)?);
        let n_frames = 4 + (r % 5);
        for f in 0..n_frames {
            let sb = outer_b.values();
            sb.field_builder::<Int32Builder>(0)
                .ok_or("missing id builder")?
                .append_value(i32::try_from(r * 16 + f)?);
            let samples_b = sb
                .field_builder::<ListBuilder<Int64Builder>>(1)
                .ok_or("missing samples builder")?;
            let n_samples = 8 + ((r + f) % 9);
            for s in 0..n_samples {
                samples_b
                    .values()
                    .append_value(i64::try_from(r * 100 + f * 10 + s)?);
            }
            samples_b.append(true);
            sb.append(true);
        }
        outer_b.append(true);
    }
    let nested_arr = Arc::new(outer_b.finish()) as ArrowArrayRef;
    let schema = Arc::new(Schema::new(vec![
        Field::new("tag", DataType::Int32, false),
        Field::new("frames", nested_arr.data_type().clone(), false),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(tags)), nested_arr],
    )?)
}

/// Workload 4 dataset: `(tag: i32, blobs: List<Binary>)` (`4,096` rows × 4 × 1 KiB = ~16 MiB
/// incompressible payload so selective queries genuinely exercise the multi-MiB late-mat guard).
fn build_large_payload_list_batch(num_rows: usize) -> BenchResult<RecordBatch> {
    let mut tags = Vec::with_capacity(num_rows);
    let mut list_b = ListBuilder::new(BinaryBuilder::with_capacity(num_rows * 4, num_rows * 4096));
    let mut buf = [0u8; 1024];
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    for r in 0..num_rows {
        // Clustered tags inside a single 4096-row outer block (`tag < 40` = ~1% selectivity,
        // landing in chunk 0 of 16 × 1 MiB incompressible element chunks): tests that Adaptive
        // fuses `tag + offsets` into Wave 1 while deferring the 16 MiB multi-chunk `blobs`
        // elements to Wave 2 (reading only ~1 MiB instead of 16 MiB).
        tags.push(i32::try_from(r)?);
        for _ in 0..4usize {
            for chunk in buf.as_chunks_mut::<8>().0 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *chunk = state.to_le_bytes();
            }
            list_b.values().append_value(buf);
        }
        list_b.append(true);
    }
    let list_arr = Arc::new(list_b.finish()) as ArrowArrayRef;
    let schema = Arc::new(Schema::new(vec![
        Field::new("tag", DataType::Int32, false),
        Field::new("blobs", list_arr.data_type().clone(), false),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(tags)), list_arr],
    )?)
}

async fn bench_scandal_vortex(
    session: &VortexSession,
    store: &Arc<ThrottledObjectStore>,
    obj_path: &ObjPath,
    file_len: u64,
    filter_lt: Option<i32>,
    late_mat_mode: LateMaterializationMode,
    iters: usize,
) -> BenchResult<BenchStat> {
    let os: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
    // Warmup footer once (matching steady-state metadata-cached methodology).
    let warmup_sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let warmup_obj = warmup_sched.register(ObjectSpec::object_storage(
        format!("s3://bench/{obj_path}"),
        Some(file_len),
    ));
    let warmup_drv = Arc::new(ObjectStoreDriver::new(
        Arc::clone(&os),
        tokio::runtime::Handle::try_current().ok(),
    ));
    warmup_drv.register_path(warmup_obj, obj_path.clone());
    let warmup_pump = SharedIoPump::new(
        Arc::clone(&warmup_sched),
        Arc::clone(&warmup_drv) as Arc<dyn scandal::host::HostIoDriver>,
    );
    let footer = {
        let scope = warmup_sched.scope();
        let mut io_sess = warmup_sched.session(&scope);
        let mut io_cx = IoCx::new(&warmup_sched, &mut io_sess, Some(&scope));
        let mut fut = Box::pin(open_footer_sans_io(
            warmup_obj,
            Some(file_len),
            None,
            session,
            &mut io_cx,
        ));
        futures::future::poll_fn(|cx| {
            let poll = fut.as_mut().poll(cx);
            if poll.is_pending() {
                warmup_pump.kick();
            }
            poll
        })
        .await?
        .0
    };
    warmup_pump.shutdown();

    let mut times = Vec::with_capacity(iters);
    let mut last_gets = 0u64;
    let mut last_mib = 0.0;
    let mut last_rows = 0usize;

    for _ in 0..iters {
        store.reset_metrics();
        let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj_id = sched.register(ObjectSpec::object_storage(
            format!("s3://bench/{obj_path}"),
            Some(file_len),
        ));
        let drv = Arc::new(ObjectStoreDriver::new(
            Arc::clone(&os),
            tokio::runtime::Handle::try_current().ok(),
        ));
        drv.register_path(obj_id, obj_path.clone());
        let pump = SharedIoPump::new(
            Arc::clone(&sched),
            Arc::clone(&drv) as Arc<dyn scandal::host::HostIoDriver>,
        );

        let t0 = Instant::now();
        let plan = VortexPlanBuilder::new(session.clone(), obj_id).build_footer(&footer)?;
        let pred = match filter_lt {
            Some(bound) => Some(lt(col("tag"), lit(bound)).bind(plan.dtype())?),
            None => None,
        };
        let bp = Arc::new(Blueprint::compile(
            plan.dtype(),
            pred,
            ColMask::from_indices(vec![FieldId(1)]),
        )?);
        let scan = Arc::new(
            Scan::open_with_scheduler(
                plan,
                ScanRequest::new(bp),
                Arc::clone(&sched),
                OrderMode::Unordered,
            )
            .with_session(session.clone())
            .with_options(ScanOptions::new().with_late_materialization_mode(late_mat_mode)),
        );
        let mut stream = PartitionStream::new(scan, Arc::clone(&pump));
        let mut rows = 0usize;
        while let Some(rb) = stream.try_next().await? {
            rows += rb.num_rows();
        }
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1_000.0;
        pump.shutdown();

        let snap = store.metrics();
        times.push(elapsed_ms);
        last_gets = snap.gets;
        last_mib = (snap.bytes as f64) / (1024.0 * 1024.0);
        last_rows = rows;
    }

    Ok(BenchStat {
        med_ms: median_f64(&mut times),
        gets: last_gets,
        mib: last_mib,
        rows: last_rows,
    })
}

#[allow(deprecated)]
async fn bench_scandal_parquet(
    pq_session: &VortexSession,
    store: &Arc<ThrottledObjectStore>,
    obj_path: &ObjPath,
    file_len: u64,
    filter_lt: Option<i32>,
    iters: usize,
) -> BenchResult<BenchStat> {
    let os: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
    // Warmup Parquet footer + PageIndex once.
    let reader =
        ParquetObjectReader::new(Arc::clone(&os), obj_path.clone()).with_file_size(file_len);
    let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
    let arrow_meta = ParquetRecordBatchStreamBuilder::new_with_options(reader, opts).await?;
    let metadata = Arc::clone(arrow_meta.metadata());

    let mut times = Vec::with_capacity(iters);
    let mut last_gets = 0u64;
    let mut last_mib = 0.0;
    let mut last_rows = 0usize;

    for _ in 0..iters {
        store.reset_metrics();
        let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj_id = sched.register(ObjectSpec::object_storage(
            format!("s3://bench/{obj_path}"),
            Some(file_len),
        ));
        let drv = Arc::new(ObjectStoreDriver::new(
            Arc::clone(&os),
            tokio::runtime::Handle::try_current().ok(),
        ));
        drv.register_path(obj_id, obj_path.clone());
        let pump = SharedIoPump::new(
            Arc::clone(&sched),
            Arc::clone(&drv) as Arc<dyn scandal::host::HostIoDriver>,
        );

        let t0 = Instant::now();
        let plan =
            ParquetPlanBuilder::new(pq_session.clone(), obj_id).build(Arc::clone(&metadata))?;
        let pred = match filter_lt {
            Some(bound) => Some(lt(col("tag"), lit(bound)).bind(plan.dtype())?),
            None => None,
        };
        let bp = Arc::new(Blueprint::compile(
            plan.dtype(),
            pred,
            ColMask::from_indices(vec![FieldId(1)]),
        )?);
        let scan = Arc::new(
            Scan::open_with_scheduler(
                plan,
                ScanRequest::new(bp),
                Arc::clone(&sched),
                OrderMode::Unordered,
            )
            .with_session(pq_session.clone()),
        );
        let mut stream = PartitionStream::new(scan, Arc::clone(&pump));
        let mut rows = 0usize;
        while let Some(rb) = stream.try_next().await? {
            rows += rb.num_rows();
        }
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1_000.0;
        pump.shutdown();

        let snap = store.metrics();
        times.push(elapsed_ms);
        last_gets = snap.gets;
        last_mib = (snap.bytes as f64) / (1024.0 * 1024.0);
        last_rows = rows;
    }

    Ok(BenchStat {
        med_ms: median_f64(&mut times),
        gets: last_gets,
        mib: last_mib,
        rows: last_rows,
    })
}

#[allow(deprecated)]
async fn bench_parquet_rs(
    store: &Arc<ThrottledObjectStore>,
    obj_path: &ObjPath,
    file_len: u64,
    filter_lt: Option<i32>,
    iters: usize,
) -> BenchResult<BenchStat> {
    let os: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
    // Warmup metadata once.
    let warmup_reader =
        ParquetObjectReader::new(Arc::clone(&os), obj_path.clone()).with_file_size(file_len);
    let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
    let warmup_builder =
        ParquetRecordBatchStreamBuilder::new_with_options(warmup_reader, opts).await?;
    let meta = Arc::clone(warmup_builder.metadata());

    let mut times = Vec::with_capacity(iters);
    let mut last_gets = 0u64;
    let mut last_mib = 0.0;
    let mut last_rows = 0usize;

    for _ in 0..iters {
        store.reset_metrics();
        let t0 = Instant::now();
        let reader =
            ParquetObjectReader::new(Arc::clone(&os), obj_path.clone()).with_file_size(file_len);
        let arrow_meta = parquet::arrow::arrow_reader::ArrowReaderMetadata::try_new(
            Arc::clone(&meta),
            ArrowReaderOptions::new(),
        )?;
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta);
        let schema_descr = builder.parquet_schema().clone();
        let proj = ProjectionMask::roots(&schema_descr, [1]);
        builder = builder.with_projection(proj);
        if let Some(bound) = filter_lt {
            let filter_proj = ProjectionMask::roots(&schema_descr, [0]);
            let pred = ArrowPredicateFn::new(filter_proj, move |batch: RecordBatch| {
                let tags = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        arrow_schema::ArrowError::ComputeError("expected Int32Array".to_owned())
                    })?;
                Ok(arrow_array::BooleanArray::from_iter(
                    tags.iter().map(|v| v.map(|x| x < bound)),
                ))
            });
            builder = builder.with_row_filter(RowFilter::new(vec![Box::new(pred)]));
        }
        let mut stream = builder.build()?;
        let mut rows = 0usize;
        while let Some(rb) = stream.try_next().await? {
            rows += rb.num_rows();
        }
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1_000.0;

        let snap = store.metrics();
        times.push(elapsed_ms);
        last_gets = snap.gets;
        last_mib = (snap.bytes as f64) / (1024.0 * 1024.0);
        last_rows = rows;
    }

    Ok(BenchStat {
        med_ms: median_f64(&mut times),
        gets: last_gets,
        mib: last_mib,
        rows: last_rows,
    })
}

fn main() -> BenchResult {
    let iters: usize = std::env::args()
        .skip_while(|a| a != "--iters")
        .nth(1)
        .and_then(|v| v.parse().ok())
        .unwrap_or(3);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let cache_dir = PathBuf::from("target/bench-data/nested_s3_v1");
    std::fs::create_dir_all(&cache_dir)?;

    let vx_session = VortexSession::default().with_tokio();
    let pq_session = ParquetSession::new();

    // Build strategies that write genuine Vortex `ListLayout` (including nested `List<Struct<List>>`).
    let build_list_strategy =
        |col_name: &str, row_block: usize, block_bytes: Option<u64>| -> Arc<dyn LayoutStrategy> {
            let elem_strat = WriteStrategyBuilder::from_session(&vx_session)
                .with_row_block_size(row_block)
                .with_data_block_target_bytes(block_bytes)
                .build();
            let off_strat = WriteStrategyBuilder::from_session(&vx_session)
                .with_row_block_size(row_block)
                .with_data_block_target_bytes(None)
                .build();
            let list_strat: Arc<dyn LayoutStrategy> = Arc::new(
                ListLayoutStrategy::default()
                    .with_elements(elem_strat)
                    .with_offsets(off_strat),
            );
            WriteStrategyBuilder::from_session(&vx_session)
                .with_row_block_size(row_block)
                .with_data_block_target_bytes(block_bytes)
                .with_field_writer(FieldPath::from_name(col_name), list_strat)
                .build()
        };

    let build_doubly_nested_strategy = || -> Arc<dyn LayoutStrategy> {
        let leaf_strat = WriteStrategyBuilder::from_session(&vx_session)
            .with_row_block_size(8_192)
            .with_data_block_target_bytes(None)
            .build();
        let inner_list: Arc<dyn LayoutStrategy> = Arc::new(
            ListLayoutStrategy::default()
                .with_elements(Arc::clone(&leaf_strat))
                .with_offsets(Arc::clone(&leaf_strat)),
        );
        let struct_elem: Arc<dyn LayoutStrategy> = Arc::new(
            TableStrategy::new(Arc::clone(&leaf_strat), Arc::clone(&leaf_strat))
                .with_field_writers([(FieldPath::from_name("samples"), inner_list)]),
        );
        let outer_list: Arc<dyn LayoutStrategy> = Arc::new(
            ListLayoutStrategy::default()
                .with_elements(struct_elem)
                .with_offsets(Arc::clone(&leaf_strat)),
        );
        WriteStrategyBuilder::from_session(&vx_session)
            .with_row_block_size(8_192)
            .with_data_block_target_bytes(None)
            .with_field_writer(FieldPath::from_name("frames"), outer_list)
            .build()
    };

    let list_batch = build_list_i32_batch(10_000, 64)?;
    let dbl_batch = build_doubly_nested_batch(4_096)?;
    let big_batch = build_large_payload_list_batch(4_096)?;

    let list_pq = cache_dir.join("list_i32.parquet");
    let list_vx = cache_dir.join("list_i32.vortex");
    let dbl_pq = cache_dir.join("doubly_nested.parquet");
    let dbl_vx = cache_dir.join("doubly_nested.vortex");
    let big_pq = cache_dir.join("large_payload.parquet");
    let big_vx = cache_dir.join("large_payload.vortex");

    rt.block_on(async {
        write_parquet_file(&list_pq, &list_batch, 10_000)?;
        write_vortex_list_file(
            &vx_session,
            &list_vx,
            &list_batch,
            build_list_strategy("items", 10_000, None),
        )
        .await?;
        write_parquet_file(&dbl_pq, &dbl_batch, 4_096)?;
        write_vortex_list_file(
            &vx_session,
            &dbl_vx,
            &dbl_batch,
            build_doubly_nested_strategy(),
        )
        .await?;
        write_parquet_file(&big_pq, &big_batch, 4_096)?;
        write_vortex_list_file(
            &vx_session,
            &big_vx,
            &big_batch,
            build_list_strategy("blobs", 4_096, Some(1024 * 1024)),
        )
        .await?;

        let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let s3 = Arc::new(ThrottledObjectStore::new(
            local,
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));

        println!("=== Nested Cloud S3 Benchmark (50 ms TTFB, 100 MiB/s, iters={iters}) ===\n");
        println!(
            "{:<24} | {:<23} | {:>9} | {:>6} | {:>8} | {:>7}",
            "workload", "engine", "med_ms", "gets", "s3_mib", "rows"
        );
        println!("{}", "-".repeat(92));

        let cases: Vec<(&str, &Path, &Path, Option<i32>)> = vec![
            ("list_i32_full", &list_vx, &list_pq, None),
            ("list_i32_flt2pct", &list_vx, &list_pq, Some(200)),
            ("doubly_nested_full", &dbl_vx, &dbl_pq, None),
            ("large_payload_flt1pct", &big_vx, &big_pq, Some(40)),
        ];

        for (name, vx_path, pq_path, flt) in cases {
            let abs_vx = std::fs::canonicalize(vx_path)?;
            let vx_len = std::fs::metadata(&abs_vx)?.len();
            let vx_obj = ObjPath::from_filesystem_path(&abs_vx)?;

            let abs_pq = std::fs::canonicalize(pq_path)?;
            let pq_len = std::fs::metadata(&abs_pq)?.len();
            let pq_obj = ObjPath::from_filesystem_path(&abs_pq)?;

            let s_vx_late = bench_scandal_vortex(
                &vx_session,
                &s3,
                &vx_obj,
                vx_len,
                flt,
                LateMaterializationMode::AlwaysLate,
                iters,
            )
            .await?;
            let s_vx_adap = bench_scandal_vortex(
                &vx_session,
                &s3,
                &vx_obj,
                vx_len,
                flt,
                LateMaterializationMode::Adaptive,
                iters,
            )
            .await?;
            let s_pq_sc =
                bench_scandal_parquet(&pq_session, &s3, &pq_obj, pq_len, flt, iters).await?;
            let s_pq_rs = bench_parquet_rs(&s3, &pq_obj, pq_len, flt, iters).await?;

            assert_eq!(
                s_vx_late.rows, s_pq_rs.rows,
                "{name}: vx_late parity mismatch"
            );
            assert_eq!(
                s_vx_adap.rows, s_pq_rs.rows,
                "{name}: vx_adap parity mismatch"
            );
            assert_eq!(s_pq_sc.rows, s_pq_rs.rows, "{name}: pq_sc parity mismatch");

            for (eng, st) in [
                ("scandal-vx (always-late)", &s_vx_late),
                ("scandal-vx (adaptive)", &s_vx_adap),
                ("scandal-pq (shredded)", &s_pq_sc),
                ("parquet-rs", &s_pq_rs),
            ] {
                println!(
                    "{:<24} | {:<23} | {:>9.2} | {:>6} | {:>8.2} | {:>7}",
                    name, eng, st.med_ms, st.gets, st.mib, st.rows
                );
            }
            println!(
                "  -> adaptive vs always-late: {:.2}x | adaptive vs parquet-rs: {:.2}x\n",
                s_vx_late.med_ms / s_vx_adap.med_ms,
                s_pq_rs.med_ms / s_vx_adap.med_ms,
            );
        }

        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })
}
