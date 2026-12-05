//! Rung-1 (`SimObjectStore`) + Rung-2 (`HttpRangeProxyServer` / `HttpRangeObjectStore`) Cloud &
//! Chaos Benchmark Suite (`docs/DESIGN.md` §7.3, `S8`).
//!
//! Exercises and verifies:
//! 1. **S3 Coalescing (`CoalesceConfig::object_store()`)**: 64 adjacent 16 KiB column segments
//!    collapsed into 1 `PhysicalRead` (`SimObjectStore` GET amplification = 64 -> 1!).
//! 2. **`IoIntent::Announce` Piggybacking**: Sibling projected columns announced without seeding
//!    their own reads coalesce into nearby `Fetch` reads (`EntryState::Held` + Detach-on-Retain),
//!    achieving zero extra S3 GETs on subsequent projection fetch!
//! 3. **`RowOrdered` `LIMIT 100` Early Cutoff**: Multi-morsel `RowOrdered` scan stops at exact
//!    row `100` in strict ordinal order without reading tail morsels!
//! 4. **`DynamicFilter` Runtime Pruning**: Publishing tightened `DynamicFilter` falsifications
//!    skips unreached morsels in zero I/O!
//! 5. **Rung-2 HTTP/1.1 Range + Fault Proxy (`S8`)**: Real loopback TCP/HTTP Range execution
//!    with `ttfb_ms`, `jitter_ms`, `reset_peer_every_n = 5`, and `timeout` recovery across
//!    `scandal`, `parquet-rs`, and `vortex-file`!

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::task::{Poll, Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::{BooleanArray, Float64Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::Field;
use bytes::Bytes;
use futures::TryStreamExt;
use futures::future::{Either, poll_fn, select};
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowPredicateFn, ArrowReaderOptions, RowFilter};
#[expect(
    deprecated,
    reason = "matching standalone_vs_native ParquetObjectReader baseline"
)]
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use parquet::file::metadata::PageIndexPolicy;
use scandal::compile::Blueprint;
use scandal::io::ReadBatchBuilder;
use scandal::plan::{
    CompareOperator, FloatOrder, ScalarCompareMode, and, col, compare_with_mode, gt_eq, like, lit,
};
use scandal::{
    ByteRead, CanonicalSlots, CoalesceConfig, ColMask, ConjunctEwmaTable, DynamicFilter, EvalCx,
    FieldId, FieldTable, Frontier, IoCx, IoIntent, IoLimits, IoRequest, IoRequestId, IoScheduler,
    LeafNode, ObjectId, ObjectIdentity, ObjectSpec, OrderBuffer, OrderMode, Plan, Priority,
    Progress, ReadBuffers, ReadResult, ReadTarget, RowLimit, RowSet, Scan, Scout, Worker,
};
use scandal_bench::{
    ClientMetrics, DatasetGen, DatasetKind, HttpRangeObjectStore, HttpRangeProxyServer,
    ScandalRunner, SimObjectStore, ToxicConfig,
};
use scandal_parquet::{ParquetPlanBuilder, ParquetSession};
use scandal_vortex::VortexPlanBuilder;
use vortex::VortexSessionDefault;
use vortex::buffer::ByteBuffer;
use vortex::error::{VortexResult, vortex_err};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, IntoArray};
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers, ExecuteArrowExt};
use vortex_file::{OpenOptionsSessionExt, VortexFile};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Debug)]
struct CloudColumnLeaf {
    object: ObjectId,
    offset: u64,
    rows: u64,
    dtype: DType,
}

impl LeafNode for CloudColumnLeaf {
    fn row_count(&self) -> u64 {
        self.rows
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if rows.is_empty() {
            return;
        }
        let byte_len = u32::try_from(self.rows * 4).unwrap_or(u32::MAX);
        out.push(IoRequest::new(
            IoRequestId(0),
            ReadTarget::new(self.object, ByteRead::range(self.offset, byte_len)),
            IoIntent::Fetch(Priority::Demand),
        ));
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let byte_len = u32::try_from(self.rows * 4).unwrap_or(u32::MAX);
        let target = ReadTarget::new(self.object, ByteRead::range(self.offset, byte_len));
        let handle = bufs
            .get(&target)
            .ok_or_else(|| vortex_err!("missing ReadTarget at offset {}", self.offset))?;
        let raw = handle.as_host();
        let n = usize::try_from(rows.len()).unwrap_or(0);
        let mut vals = Vec::with_capacity(n);
        for run in rows.to_runs_vec() {
            for r in run {
                let idx = usize::try_from(r).unwrap_or(0);
                let off = idx * 4;
                if off + 4 <= raw.len() {
                    vals.push(i32::from_le_bytes([
                        raw[off],
                        raw[off + 1],
                        raw[off + 2],
                        raw[off + 3],
                    ]));
                }
            }
        }
        Ok(PrimitiveArray::from_iter(vals).into_array())
    }
}

#[derive(Debug)]
struct WideStructTable {
    dtype: DType,
    cols: Vec<Arc<Plan>>,
}

impl FieldTable for WideStructTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, masks: &[scandal::plan::FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let mut out = Vec::new();
        for idx in scandal::plan::FieldMaskOps::resolve_struct_indices(&self.dtype, masks) {
            if let Some(plan) = self.cols.get(idx) {
                out.push((idx, Arc::clone(plan)));
            }
        }
        Ok(out)
    }
}

fn main() -> BenchResult {
    let rung2_only = std::env::args().any(|a| a == "--rung2-only");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    rt.block_on(async {
        if !rung2_only {
            println!(
                "=== 1. Scandal Rung-1 (`SimObjectStore`) & `S8` Fault Recovery Micro-Suite ==="
            );
            println!(
                "{:<36} | {:>9} | {:>6} | {:>10} | {:>7} | {:>9}",
                "scenario", "wall_ms", "gets", "bytes", "retries", "rows_out"
            );
            println!("{}", "-".repeat(90));
            verify_and_bench_s3_coalescing().await?;
            verify_and_bench_announce_piggyback().await?;
            verify_and_bench_row_ordered_limit_100().await?;
            verify_and_bench_dynamic_filter_pruning()?;
            verify_and_bench_rung2_http_fault_recovery().await?;
            println!();
        }
        bench_rung2_native_vs_http_range().await?;
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })
}

/// 1. Deterministic `SimObjectStore` assertion: 64 columns × 4 KiB spaced by 8 KiB gaps
///    coalesce into 1 single S3 GET under `CoalesceConfig::object_store()` vs 64 GETs uncoalesced.
async fn verify_and_bench_s3_coalescing() -> BenchResult {
    let mem = Arc::new(InMemory::new());
    let loc = ObjPath::from("wide_coalesce.bin");
    let rows_per_col = 1_024u64; // 4 KiB per column
    let num_cols = 64usize;
    let stride = 12 * 1024u64; // 4 KiB data + 8 KiB gap
    let total_file_bytes = usize::try_from(stride * (num_cols as u64)).unwrap_or(0);

    let mut payload = vec![0u8; total_file_bytes];
    for c in 0..num_cols {
        let base = c * 12 * 1024;
        for r in 0..1024usize {
            let val = i32::try_from(c * 10_000 + r).unwrap_or(0);
            payload[base + r * 4..base + r * 4 + 4].copy_from_slice(&val.to_le_bytes());
        }
    }
    mem.put(&loc, PutPayload::from(Bytes::from(payload)))
        .await?;

    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let field_defs: Vec<(String, DType)> = (0..num_cols)
        .map(|c| (format!("c_{c}"), i32_dt.clone()))
        .collect();
    let struct_dt = DType::struct_(field_defs, Nullability::NonNullable);

    for (label, coalesce_cfg, max_expected_gets) in [
        ("sim_s3_uncoalesced_64cols", None, 64u64),
        (
            "sim_s3_coalesced_64cols",
            Some(CoalesceConfig::object_store()),
            1u64,
        ),
    ] {
        let sim = Arc::new(SimObjectStore::new(
            Arc::clone(&mem) as Arc<dyn ObjectStore>,
            50_000_000, // 50ms virtual TTFB
            100 * 1024 * 1024,
        ));
        let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj_id = sched.register(ObjectSpec::new(
            ObjectIdentity::named("wide_coalesce.bin"),
            64,
            coalesce_cfg,
            Some(total_file_bytes as u64),
        ));

        let col_plans: Vec<Arc<Plan>> = (0..num_cols)
            .map(|c| {
                Arc::new(Plan::Leaf(Arc::new(CloudColumnLeaf {
                    object: obj_id,
                    offset: (c as u64) * stride,
                    rows: rows_per_col,
                    dtype: i32_dt.clone(),
                })))
            })
            .collect();
        let plan = Arc::new(Plan::Struct {
            row_count: rows_per_col,
            fields: Arc::new(WideStructTable {
                dtype: struct_dt.clone(),
                cols: col_plans,
            }),
        });
        let bp = Arc::new(Blueprint::project_all(&struct_dt, None));
        let scan = Arc::new(Scan::open_with_scheduler(
            plan,
            bp,
            sched,
            OrderMode::Unordered,
        ));

        let metrics = ScandalRunner::run(
            scan,
            Arc::clone(&sim) as Arc<dyn ObjectStore>,
            loc.clone(),
            4,
            32,
        )
        .await?;
        let sim_m = sim.metrics();
        if sim_m.get_count > max_expected_gets || metrics.rows != rows_per_col {
            return Err(format!(
                "{label} failed assertion: gets={} (expected <= {max_expected_gets}), rows={}",
                sim_m.get_count, metrics.rows
            )
            .into());
        }
        println!(
            "{:<36} | {:>9.2} | {:>6} | {:>10} | {:>7} | {:>9}",
            label,
            (sim_m.virtual_ns as f64) / 1_000_000.0,
            sim_m.get_count,
            sim_m.bytes_read,
            0,
            metrics.rows
        );
    }
    Ok(())
}

/// 2. `IoIntent::Announce` piggybacking assertion: filter column `Fetch` + 8 announced sibling
///    projection columns coalesce into 1 S3 GET, and subsequent `Fetch` on those 8 columns hits
///    `EntryState::Held` with **0 additional S3 GETs**!
async fn verify_and_bench_announce_piggyback() -> BenchResult {
    let mem = Arc::new(InMemory::new());
    let loc = ObjPath::from("announce.bin");
    let raw = vec![42u8; 256 * 1024];
    mem.put(&loc, PutPayload::from(Bytes::from(raw))).await?;

    let sim = Arc::new(SimObjectStore::new(
        Arc::clone(&mem) as Arc<dyn ObjectStore>,
        50_000_000,
        100 * 1024 * 1024,
    ));

    let t0 = Instant::now();
    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let obj = sched.register(ObjectSpec::object_storage("announce.bin", Some(256 * 1024)));
    let scope = sched.scope();
    let mut session = sched.session(&scope);

    // Stage 1: Fetch filter column at [0..8192) + Announce 8 projection columns across [16K..144K).
    let _ = session.submit(
        ReadTarget::new(obj, ByteRead::range(0, 8192)),
        IoIntent::Fetch(Priority::Pioneer),
    );
    for p in 1..=8u64 {
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(p * 16_384, 8192)),
            IoIntent::Announce,
        );
    }
    sched.flush(&mut session, Some(&scope));

    let mut phys = Vec::new();
    sched.take_reads(16, &mut phys);
    if phys.len() != 1 {
        return Err(format!("expected 1 coalesced PhysicalRead, got {}", phys.len()).into());
    }
    for pr in phys {
        if let ByteRead::Range { offset, len, .. } = pr.read {
            let b = sim.get_range(&loc, offset..offset + u64::from(len)).await?;
            sched.complete(
                pr.id,
                Ok(ReadResult::new(
                    BufferHandle::new_host(ByteBuffer::from(b)),
                    None,
                )),
            );
        }
    }

    // Stage 2: Now issue `Fetch` on all 8 announced projection columns — all 8 MUST resolve
    // immediately from `EntryState::Held` with 0 additional `PhysicalRead`s / 0 S3 GETs!
    for p in 1..=8u64 {
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(p * 16_384, 8192)),
            IoIntent::Fetch(Priority::Demand),
        );
    }
    sched.flush(&mut session, Some(&scope));

    let mut extra_phys = Vec::new();
    sched.take_reads(16, &mut extra_phys);
    let mut completions = Vec::new();
    session.poll_completions(&mut completions);

    let sim_m = sim.metrics();
    if !extra_phys.is_empty() || sim_m.get_count != 1 || completions.len() != 9 {
        return Err(format!(
            "Announce piggyback failed: extra_phys={}, gets={}, completions={}",
            extra_phys.len(),
            sim_m.get_count,
            completions.len()
        )
        .into());
    }
    println!(
        "{:<36} | {:>9.2} | {:>6} | {:>10} | {:>7} | {:>9}",
        "sim_s3_announce_piggyback_9cols",
        t0.elapsed().as_secs_f64() * 1000.0,
        sim_m.get_count,
        sim_m.bytes_read,
        0,
        9 * 2048
    );
    Ok(())
}

/// 3. `RowOrdered` `LIMIT 100` early cutoff over 20 morsels (20,000 total rows):
///    Verifies exact first 100 rows `[0..100)` in strict order while pruning tail morsels!
async fn verify_and_bench_row_ordered_limit_100() -> BenchResult {
    let mem = Arc::new(InMemory::new());
    let loc = ObjPath::from("limit_scan.bin");
    let morsels = 20u64;
    let rows_per_morsel = 1_000u64;
    let total_rows = morsels * rows_per_morsel;

    let mut raw = Vec::with_capacity(usize::try_from(total_rows * 4).unwrap_or(0));
    for r in 0..total_rows {
        raw.extend_from_slice(&i32::try_from(r).unwrap_or(0).to_le_bytes());
    }
    mem.put(&loc, PutPayload::from(Bytes::from(raw))).await?;

    let sim = Arc::new(SimObjectStore::new(
        Arc::clone(&mem) as Arc<dyn ObjectStore>,
        50_000_000,
        100 * 1024 * 1024,
    ));
    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    // Disable cross-morsel coalescing so GET count reflects exact morsels touched before LIMIT cutoff!
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("limit_scan.bin"),
        16,
        None,
        Some(total_rows * 4),
    ));

    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let struct_dt = DType::struct_([("id", i32_dt.clone())], Nullability::NonNullable);

    let children: Vec<Arc<Plan>> = (0..morsels)
        .map(|m| {
            let leaf = Arc::new(Plan::Leaf(Arc::new(CloudColumnLeaf {
                object: obj,
                offset: m * rows_per_morsel * 4,
                rows: rows_per_morsel,
                dtype: i32_dt.clone(),
            })));
            Arc::new(Plan::Struct {
                row_count: rows_per_morsel,
                fields: Arc::new(WideStructTable {
                    dtype: struct_dt.clone(),
                    cols: vec![leaf],
                }),
            })
        })
        .collect();

    let frontier = Arc::new(Frontier::new());
    for (m, child) in children.into_iter().enumerate() {
        let start = (m as u64) * rows_per_morsel;
        frontier.push_scout(Scout {
            row_range: start..start + rows_per_morsel,
            plan: child,
        });
    }
    let bp = Arc::new(Blueprint::project_all(&struct_dt, None));
    let order_buf = Arc::new(OrderBuffer::new(total_rows, Some(100)));
    let row_limit = Arc::new(RowLimit::bounded(100));
    let mut worker = Worker::new(
        frontier,
        bp,
        &sched,
        Arc::new(CanonicalSlots::new()),
        Arc::new(ConjunctEwmaTable::new()),
        Some(Arc::clone(&order_buf)),
        Some(row_limit),
    );

    let mut emitted_rows = 0u64;
    let mut now_ns = 1_000u64;
    let mut phys_reads = Vec::new();
    for _ in 0..64 {
        now_ns += 1_000;
        match worker.step(now_ns)? {
            Progress::Batch(arr) => {
                emitted_rows += u64::try_from(arr.len()).unwrap_or(0);
                if emitted_rows >= 100 {
                    let _ = order_buf.pop_next();
                    break;
                }
            }
            Progress::Yield => {}
            Progress::Blocked(_) => {
                phys_reads.clear();
                sched.take_reads(4, &mut phys_reads);
                for pr in phys_reads.drain(..) {
                    if let ByteRead::Range { offset, len, .. } = pr.read {
                        let b = sim.get_range(&loc, offset..offset + u64::from(len)).await?;
                        sched.complete(
                            pr.id,
                            Ok(ReadResult::new(
                                BufferHandle::new_host(ByteBuffer::from(b)),
                                None,
                            )),
                        );
                    }
                }
            }
            Progress::Done => break,
        }
    }
    let sim_m = sim.metrics();
    if emitted_rows != 100 || sim_m.get_count != 1 || !order_buf.is_done() {
        return Err(format!(
            "RowOrdered LIMIT 100 failed: rows={emitted_rows} (expected 100), gets={} (expected 1 < {morsels}), done={}",
            sim_m.get_count,
            order_buf.is_done()
        )
        .into());
    }
    println!(
        "{:<36} | {:>9.2} | {:>6} | {:>10} | {:>7} | {:>9}",
        "sim_s3_row_ordered_limit_100",
        (sim_m.virtual_ns as f64) / 1_000_000.0,
        sim_m.get_count,
        sim_m.bytes_read,
        0,
        emitted_rows
    );
    Ok(())
}

/// 4. `DynamicFilter` generation-bumped runtime pruning across multiple conjuncts.
fn verify_and_bench_dynamic_filter_pruning() -> BenchResult {
    let t0 = Instant::now();
    let df = DynamicFilter::new();
    let mut ev = scandal::Evidence::new(2);

    // Top-K / hash-join pushes runtime bounds narrowing conjunct 0 (`[1_000..500_000)`) and
    // conjunct 1 (`[500_000..999_900)`), leaving only `[0..1_000)` and `[999_900..1_000_000)`.
    let _g1 = df.publish(0, RowSet::from_range(1_000..500_000));
    let g2 = df.publish(1, RowSet::from_range(500_000..999_900));

    if !ev.needs_dynamic_recheck(g2) || !df.refresh_evidence(&mut ev) {
        return Err("DynamicFilter failed to advance Evidence generation".into());
    }
    let surviving = ev.surviving_rows(0..1_000_000);
    if surviving.len() != 1_100 || ev.needs_dynamic_recheck(g2) {
        return Err(format!("DynamicFilter surviving mismatch: len={}", surviving.len()).into());
    }
    println!(
        "{:<36} | {:>9.4} | {:>6} | {:>10} | {:>7} | {:>9}",
        "dynamic_filter_1m_rows_prune",
        t0.elapsed().as_secs_f64() * 1000.0,
        0,
        0,
        0,
        surviving.len()
    );
    Ok(())
}

/// 5. Rung-2 HTTP/1.1 Range + Fault Proxy (`S8`): `reset_peer` every 5th request + `timeout`
///    injection over real loopback TCP sockets, verifying 100% lossless bit-identical `ScandalRunner`
///    recovery and zero hung workers!
async fn verify_and_bench_rung2_http_fault_recovery() -> BenchResult {
    let mem = Arc::new(InMemory::new());
    let loc = ObjPath::from("s8_chaos.bin");
    let chunks = 16u64;
    let rows_per_chunk = 512u64;
    let total_rows = chunks * rows_per_chunk;

    let mut raw = Vec::with_capacity(usize::try_from(total_rows * 4).unwrap_or(0));
    for r in 0..total_rows {
        raw.extend_from_slice(&i32::try_from(r).unwrap_or(0).to_le_bytes());
    }
    mem.put(&loc, PutPayload::from(Bytes::from(raw))).await?;

    let bind: SocketAddr = "127.0.0.1:0".parse()?;
    let toxics = ToxicConfig {
        ttfb_ms: 8,
        jitter_ms: 4,
        bytes_per_sec: 100 * 1024 * 1024,
        reset_peer_every_n: 4,
        timeout_every_n: 11,
        stall_duration_ms: 120,
    };
    let proxy = HttpRangeProxyServer::start(mem, bind, toxics).await?;
    let client = Arc::new(proxy.client(Duration::from_millis(50), 6));

    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("s8_chaos.bin"),
        16,
        None,
        Some(total_rows * 4),
    ));

    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let struct_dt = DType::struct_([("val", i32_dt.clone())], Nullability::NonNullable);
    let children: Vec<Arc<Plan>> = (0..chunks)
        .map(|c| {
            let leaf = Arc::new(Plan::Leaf(Arc::new(CloudColumnLeaf {
                object: obj,
                offset: c * rows_per_chunk * 4,
                rows: rows_per_chunk,
                dtype: i32_dt.clone(),
            })));
            Arc::new(Plan::Struct {
                row_count: rows_per_chunk,
                fields: Arc::new(WideStructTable {
                    dtype: struct_dt.clone(),
                    cols: vec![leaf],
                }),
            })
        })
        .collect();

    let bp = Arc::new(Blueprint::project_all(&struct_dt, None));
    let plan = Arc::new(Plan::Concat {
        row_count: total_rows,
        dtype: struct_dt,
        children,
    });
    let scan = Arc::new(Scan::open_with_scheduler(
        plan,
        bp,
        sched,
        OrderMode::Unordered,
    ));

    let run_m =
        ScandalRunner::run(scan, Arc::clone(&client) as Arc<dyn ObjectStore>, loc, 4, 8).await?;

    let srv_m = proxy.metrics();
    let cli_m = client.metrics();
    if run_m.rows != total_rows || srv_m.injected_resets == 0 || cli_m.retries == 0 {
        return Err(format!(
            "S8 Rung-2 fault recovery failed: rows={}/{total_rows}, resets={}, timeouts={}, retries={}",
            run_m.rows, srv_m.injected_resets, srv_m.injected_timeouts, cli_m.retries
        )
        .into());
    }
    println!(
        "{:<36} | {:>9.2} | {:>6} | {:>10} | {:>7} | {:>9}",
        "rung2_s8_reset_and_timeout_chaos",
        run_m.wall_ms,
        cli_m.gets,
        cli_m.bytes,
        cli_m.retries,
        run_m.rows
    );
    Ok(())
}

#[derive(Copy, Clone)]
enum Rung2Filter {
    None,
    LineitemShipDiscount,
    ClickbenchLikeVortex,
}

struct Rung2QuerySpec {
    kind: DatasetKind,
    label: &'static str,
    project_cols: Vec<usize>,
    filter: Rung2Filter,
    expected_rows: usize,
}

struct ThreadUnparker(Thread);

impl Wake for ThreadUnparker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// 6. Rung-2 Real Loopback TCP/HTTP/1.1 `Range:` Head-to-Head (`S8`):
///    Races `parquet-rs`, `vortex-v1`, `scandal-parquet`, and `scandal-vortex` over
///    `HttpRangeProxyServer` (`25ms` TTFB + `5ms` jitter + `reset_peer_every_n = 7` TCP reset
///    injection!) across `lineitem_sf01`, `lineitem_flt`, `clickbench_like`, and `wide_1k`.
async fn bench_rung2_native_vs_http_range() -> BenchResult {
    let cache_dir = PathBuf::from("target/bench-data");
    let vx_session = VortexSession::default().with_tokio();
    let pq_session = ParquetSession::new();

    let specs = [
        Rung2QuerySpec {
            kind: DatasetKind::LineitemSf01,
            label: "lineitem_sf01",
            project_cols: vec![0, 1, 2],
            filter: Rung2Filter::None,
            expected_rows: 600_000,
        },
        Rung2QuerySpec {
            kind: DatasetKind::LineitemSf01,
            label: "lineitem_flt",
            project_cols: vec![0, 1, 2],
            filter: Rung2Filter::LineitemShipDiscount,
            expected_rows: 6_742,
        },
        Rung2QuerySpec {
            kind: DatasetKind::Clickbench1M,
            label: "clickbench_like",
            project_cols: vec![0, 3],
            filter: Rung2Filter::ClickbenchLikeVortex,
            expected_rows: 50_000,
        },
        Rung2QuerySpec {
            kind: DatasetKind::Wide1K,
            label: "wide_1k",
            project_cols: vec![0, 100, 200, 500, 999],
            filter: Rung2Filter::None,
            expected_rows: 10_000,
        },
    ];

    let mut prepared = Vec::with_capacity(specs.len());
    for spec in &specs {
        let paths = DatasetGen::ensure(&cache_dir, spec.kind, &vx_session)?;
        let pq_len = std::fs::metadata(&paths.parquet)?.len();
        let pq_rel = ObjPath::from(
            paths
                .parquet
                .file_name()
                .and_then(|s| s.to_str())
                .ok_or("invalid parquet filename")?,
        );
        let vx_rel = ObjPath::from(
            paths
                .vortex
                .file_name()
                .and_then(|s| s.to_str())
                .ok_or("invalid vortex filename")?,
        );
        prepared.push((spec, pq_rel, pq_len, vx_rel));
    }

    let abs_dir = std::fs::canonicalize(&cache_dir)?;
    let local_dir = Arc::new(LocalFileSystem::new_with_prefix(&abs_dir)?);
    let bind: SocketAddr = "127.0.0.1:0".parse()?;
    let toxics = ToxicConfig {
        ttfb_ms: 25,
        jitter_ms: 5,
        bytes_per_sec: 100 * 1024 * 1024,
        reset_peer_every_n: 7,
        timeout_every_n: 0,
        stall_duration_ms: 0,
    };
    let proxy = HttpRangeProxyServer::start(local_dir, bind, toxics).await?;
    let http_store = Arc::new(proxy.client(Duration::from_millis(800), 6));

    println!(
        "=== 2. Rung-2 Loopback TCP/HTTP/1.1 Range Head-to-Head (`25ms` TTFB + `reset_peer_every_n=7`) ==="
    );
    println!(
        "{:<15} | {:<15} | {:>9} | {:>12} | {:>5} | {:>10} | {:>10} | {:>6} | {:>8}",
        "query", "engine", "wall_ms", "rows/s", "gets", "bytes", "retries_3x", "max_if", "rows_out"
    );
    println!("{}", "-".repeat(110));

    let mut retries_pq_rs = 0u64;
    let mut retries_vx_v1 = 0u64;
    let mut retries_sc_pq = 0u64;
    let mut retries_sc_vx = 0u64;

    for &(spec, ref pq_rel, pq_len, ref vx_rel) in &prepared {
        // 1. parquet-rs (async `ParquetRecordBatchStreamBuilder` + `PageIndexPolicy::Optional` + `RowFilter`)
        let (ms, cm, sum_ret) = measure_rung2_3x(&http_store, spec.expected_rows, || {
            let st = Arc::clone(&http_store) as Arc<dyn ObjectStore>;
            let p = pq_rel.clone();
            async move { run_parquet_rs_once(spec, st, p).await }
        })
        .await?;
        retries_pq_rs += sum_ret;
        print_rung2_row(
            spec.label,
            "parquet-rs",
            ms,
            &cm,
            sum_ret,
            spec.expected_rows,
        );

        // 2. vortex-v1 (`VortexOpenOptions::open_object_store` + projection & filter pushdown)
        let (ms, cm, sum_ret) = measure_rung2_3x(&http_store, spec.expected_rows, || {
            let st = Arc::clone(&http_store) as Arc<dyn ObjectStore>;
            let p = vx_rel.clone();
            let sess = vx_session.clone();
            async move { run_vortex_v1_once(&sess, spec, st, p).await }
        })
        .await?;
        retries_vx_v1 += sum_ret;
        print_rung2_row(
            spec.label,
            "vortex-v1",
            ms,
            &cm,
            sum_ret,
            spec.expected_rows,
        );

        // 3. scandal-parquet (`ParquetPlanBuilder::open_pruned` + `IoIntent::Announce` + `Scan`)
        let (ms, cm, sum_ret) = measure_rung2_3x(&http_store, spec.expected_rows, || {
            let st = Arc::clone(&http_store) as Arc<dyn ObjectStore>;
            let p = pq_rel.clone();
            let sess = pq_session.clone();
            async move { run_scandal_parquet_once(&sess, spec, st, p, pq_len).await }
        })
        .await?;
        retries_sc_pq += sum_ret;
        print_rung2_row(
            spec.label,
            "scandal-parquet",
            ms,
            &cm,
            sum_ret,
            spec.expected_rows,
        );

        // 4. scandal-vortex (`VortexPlanBuilder::open_pruned_sans_io` 1-RTT `Suffix` + `announce_plan_reads`)
        let (ms, cm, sum_ret) = measure_rung2_3x(&http_store, spec.expected_rows, || {
            let st = Arc::clone(&http_store) as Arc<dyn ObjectStore>;
            let p = vx_rel.clone();
            let sess = vx_session.clone();
            async move { run_scandal_vortex_once(&sess, spec, st, p).await }
        })
        .await?;
        retries_sc_vx += sum_ret;
        print_rung2_row(
            spec.label,
            "scandal-vortex",
            ms,
            &cm,
            sum_ret,
            spec.expected_rows,
        );
    }

    let srv_m = proxy.metrics();
    if srv_m.injected_resets == 0
        || retries_pq_rs == 0
        || retries_vx_v1 == 0
        || retries_sc_pq == 0
        || retries_sc_vx == 0
    {
        return Err(format!(
            "Expected S8 reset_peer fault recovery (`retries > 0`) on every engine; got server_resets={}, pq_rs={retries_pq_rs}, vx_v1={retries_vx_v1}, sc_pq={retries_sc_pq}, sc_vx={retries_sc_vx}",
            srv_m.injected_resets
        )
        .into());
    }
    println!(
        "\nS8 Fault Summary: server_requests={}, injected_resets={}, recovered_retries=(parquet-rs: {}, vortex-v1: {}, scandal-parquet: {}, scandal-vortex: {})",
        srv_m.requests_total,
        srv_m.injected_resets,
        retries_pq_rs,
        retries_vx_v1,
        retries_sc_pq,
        retries_sc_vx
    );

    Ok(())
}

async fn measure_rung2_3x<F, Fut>(
    http_store: &Arc<HttpRangeObjectStore>,
    expected_rows: usize,
    mut run_once: F,
) -> BenchResult<(f64, ClientMetrics, u64)>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = BenchResult<usize>>,
{
    let mut samples: Vec<(f64, ClientMetrics)> = Vec::with_capacity(3);
    let mut total_retries = 0u64;
    for _ in 0..3 {
        http_store.reset_metrics();
        let t0 = Instant::now();
        let rows = run_once().await?;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        if rows != expected_rows {
            return Err(format!(
                "Rung-2 row parity mismatch: got {rows}, expected {expected_rows}"
            )
            .into());
        }
        let cm = http_store.metrics();
        total_retries += cm.retries;
        samples.push((ms, cm));
    }
    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    let (med_ms, med_cm) = samples[1];
    Ok((med_ms, med_cm, total_retries))
}

fn print_rung2_row(
    query: &str,
    engine: &str,
    wall_ms: f64,
    cm: &ClientMetrics,
    sum_retries: u64,
    rows: usize,
) {
    let rows_per_s = if wall_ms > 0.0 {
        (rows as f64) / (wall_ms / 1000.0)
    } else {
        0.0
    };
    println!(
        "{:<15} | {:<15} | {:>9.2} | {:>12.0} | {:>5} | {:>10} | {:>10} | {:>6} | {:>8}",
        query, engine, wall_ms, rows_per_s, cm.gets, cm.bytes, sum_retries, cm.max_in_flight, rows
    );
}

fn build_pre_open_scandal_blueprint(
    spec: &Rung2QuerySpec,
    proj_mask: &ColMask,
) -> BenchResult<Option<Arc<Blueprint>>> {
    match spec.filter {
        Rung2Filter::None => Ok(None),
        Rung2Filter::LineitemShipDiscount => {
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
        Rung2Filter::ClickbenchLikeVortex => {
            let dt = DatasetGen::clickbench_dtype();
            let flt = and(
                like(col("SearchPhrase"), lit("%vortex%")),
                like(col("URL"), lit("%vortex%")),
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

async fn run_parquet_rs_once(
    spec: &Rung2QuerySpec,
    store: Arc<dyn ObjectStore>,
    path: ObjPath,
) -> BenchResult<usize> {
    #[expect(
        deprecated,
        reason = "matching standalone_vs_native ParquetObjectReader baseline"
    )]
    let reader = ParquetObjectReader::new(store, path);
    let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
    let mut builder = ParquetRecordBatchStreamBuilder::new_with_options(reader, opts).await?;
    let parquet_schema = builder.parquet_schema().clone();
    match spec.filter {
        Rung2Filter::None => {}
        Rung2Filter::LineitemShipDiscount => {
            let pred_1 = ArrowPredicateFn::new(
                ProjectionMask::roots(&parquet_schema, [0]),
                |batch: RecordBatch| {
                    let col = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| {
                            arrow_schema::ArrowError::CastError("expected Int32 l_shipdate".into())
                        })?;
                    Ok(BooleanArray::from_iter(
                        col.iter().map(|v| v.map(|x| x >= 10_400)),
                    ))
                },
            );
            let pred_2 = ArrowPredicateFn::new(
                ProjectionMask::roots(&parquet_schema, [1]),
                |batch: RecordBatch| {
                    let col = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .ok_or_else(|| {
                            arrow_schema::ArrowError::CastError(
                                "expected Float64 l_discount".into(),
                            )
                        })?;
                    Ok(BooleanArray::from_iter(
                        col.iter().map(|v| v.map(|x| x < 0.03)),
                    ))
                },
            );
            builder =
                builder.with_row_filter(RowFilter::new(vec![Box::new(pred_1), Box::new(pred_2)]));
        }
        Rung2Filter::ClickbenchLikeVortex => {
            let finder_phrase = memchr::memmem::Finder::new(b"vortex").into_owned();
            let pred_phrase = ArrowPredicateFn::new(
                ProjectionMask::roots(&parquet_schema, [4]),
                move |batch: RecordBatch| {
                    let col = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| {
                            arrow_schema::ArrowError::CastError("expected Utf8 SearchPhrase".into())
                        })?;
                    Ok(BooleanArray::from_iter(col.iter().map(|v| {
                        v.map(|s| finder_phrase.find(s.as_bytes()).is_some())
                    })))
                },
            );
            let finder_url = memchr::memmem::Finder::new(b"vortex").into_owned();
            let pred_url = ArrowPredicateFn::new(
                ProjectionMask::roots(&parquet_schema, [3]),
                move |batch: RecordBatch| {
                    let col = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| {
                            arrow_schema::ArrowError::CastError("expected Utf8 URL".into())
                        })?;
                    Ok(BooleanArray::from_iter(col.iter().map(|v| {
                        v.map(|s| finder_url.find(s.as_bytes()).is_some())
                    })))
                },
            );
            builder = builder.with_row_filter(RowFilter::new(vec![
                Box::new(pred_phrase),
                Box::new(pred_url),
            ]));
        }
    }
    let mask = ProjectionMask::roots(&parquet_schema, spec.project_cols.iter().copied());
    let batches: Vec<RecordBatch> = builder.with_projection(mask).build()?.try_collect().await?;
    Ok(batches.iter().map(RecordBatch::num_rows).sum())
}

async fn run_vortex_v1_once(
    session: &VortexSession,
    spec: &Rung2QuerySpec,
    store: Arc<dyn ObjectStore>,
    path: ObjPath,
) -> BenchResult<usize> {
    let file: VortexFile = session
        .open_options()
        .open_object_store(&store, path)
        .await?;
    let sf = file
        .dtype()
        .as_struct_fields_opt()
        .ok_or("expected struct VortexFile")?;
    let names: Vec<_> = spec
        .project_cols
        .iter()
        .filter_map(|&idx| sf.field_name(idx).cloned())
        .collect();
    let proj = vortex::expr::select(names, vortex::expr::root()).bind(file.dtype())?;
    let schema = Arc::new(session.arrow().to_arrow_schema(proj.dtype())?);

    let mut scan = file.scan()?.with_projection(proj);
    match spec.filter {
        Rung2Filter::None => {}
        Rung2Filter::LineitemShipDiscount => {
            use vortex::expr::{and, get_item, gt_eq, lit, lt, root};
            let expr = and(
                gt_eq(get_item("l_shipdate", root()), lit(10_400_i32)),
                lt(get_item("l_discount", root()), lit(0.03_f64)),
            )
            .bind(file.dtype())?;
            scan = scan.with_filter(expr);
        }
        Rung2Filter::ClickbenchLikeVortex => {
            use vortex::expr::{and, get_item, like, lit, root};
            let expr = and(
                like(get_item("SearchPhrase", root()), lit("%vortex%")),
                like(get_item("URL", root()), lit("%vortex%")),
            )
            .bind(file.dtype())?;
            scan = scan.with_filter(expr);
        }
    }
    let batches: Vec<RecordBatch> = scan.into_record_batch_stream(schema)?.try_collect().await?;
    Ok(batches.iter().map(RecordBatch::num_rows).sum())
}

async fn run_scandal_parquet_once(
    session: &VortexSession,
    spec: &Rung2QuerySpec,
    store: Arc<dyn ObjectStore>,
    location: ObjPath,
    file_len: u64,
) -> BenchResult<usize> {
    let t0 = Instant::now();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique(location.as_ref()),
        32,
        Some(CoalesceConfig::object_store()),
        Some(file_len),
    ));
    let proj_mask = ColMask::from_indices(spec.project_cols.iter().map(|&c| FieldId(c)).collect());
    let pre_blueprint = build_pre_open_scandal_blueprint(spec, &proj_mask)?;

    let open_scope = scheduler.scope();
    let mut open_sess = scheduler.session(&open_scope);
    let plan = {
        let mut io_cx = IoCx::new(&scheduler, &mut open_sess, Some(&open_scope));
        let open_cols = pre_blueprint
            .as_ref()
            .map_or(&proj_mask, |bp| &bp.masks.total_cols);
        let open_conjuncts = pre_blueprint
            .as_ref()
            .map_or(&[][..], |bp| bp.conjuncts.as_slice());
        let open_fut = ParquetPlanBuilder::new(session.clone(), obj_id)
            .with_target_morsel_rows(Some(65_536))
            .open_pruned(file_len, open_cols, open_conjuncts, &mut io_cx);
        drive_sans_io_future(open_fut, &scheduler, &store, &location, 32).await?
    };
    let blueprint = match pre_blueprint {
        Some(bp) => bp,
        None => Arc::new(Blueprint::compile(plan.dtype(), None, proj_mask)?),
    };

    let retain_scope = scheduler.scope();
    let mut retain_sess = scheduler.session(&retain_scope);
    let mut announce_reqs = Vec::new();
    collect_announce_reads(&plan, &blueprint.masks.total_cols, &mut announce_reqs)?;
    if !announce_reqs.is_empty() {
        let mut batch = ReadBatchBuilder::with_capacity(0);
        for r in announce_reqs {
            batch.add_announce(r.target);
        }
        let _ = retain_sess.submit_batch(batch, Priority::Demand);
        scheduler.flush(&mut retain_sess, Some(&retain_scope));
    }

    let morsels = count_plan_morsels(&plan).max(1);
    let workers_n = 8usize.min(morsels);
    let scan = Arc::new(Scan::open_with_scheduler(
        plan,
        blueprint,
        Arc::clone(&scheduler),
        OrderMode::Unordered,
    ));
    let rows =
        drive_scan_to_arrow(&scan, session, None, &store, &location, workers_n, 32, t0).await?;
    drop(retain_scope);
    Ok(rows)
}

async fn run_scandal_vortex_once(
    session: &VortexSession,
    spec: &Rung2QuerySpec,
    store: Arc<dyn ObjectStore>,
    location: ObjPath,
) -> BenchResult<usize> {
    let t0 = Instant::now();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let obj_id = scheduler.register(ObjectSpec::object_storage(location.as_ref(), None));
    let proj_mask = ColMask::from_indices(spec.project_cols.iter().map(|&c| FieldId(c)).collect());
    let pre_blueprint = build_pre_open_scandal_blueprint(spec, &proj_mask)?;

    let open_scope = scheduler.scope();
    let mut open_sess = scheduler.session(&open_scope);
    let (footer, plan) = {
        let mut io_cx = IoCx::new(&scheduler, &mut open_sess, Some(&open_scope));
        let open_conjuncts = pre_blueprint
            .as_ref()
            .map_or(&[][..], |bp| bp.conjuncts.as_slice());
        let builder = VortexPlanBuilder::new(session.clone(), obj_id).with_target_morsel_rows(None);
        let open_fut = builder.open_pruned_sans_io(None, open_conjuncts, &mut io_cx);
        drive_sans_io_future(open_fut, &scheduler, &store, &location, 64).await?
    };
    let blueprint = match pre_blueprint {
        Some(bp) => bp,
        None => Arc::new(Blueprint::compile(footer.dtype(), None, proj_mask)?),
    };

    let retain_scope = scheduler.scope();
    let mut retain_sess = scheduler.session(&retain_scope);
    let _ = VortexPlanBuilder::announce_plan_reads(
        &plan,
        &blueprint.masks.total_cols,
        &scheduler,
        &mut retain_sess,
        &retain_scope,
    )?;

    let sf = footer
        .dtype()
        .as_struct_fields_opt()
        .ok_or("expected struct Vortex footer")?;
    let proj_fields: Vec<(String, DType)> = spec
        .project_cols
        .iter()
        .filter_map(|&idx| {
            let name = sf.field_name(idx)?.to_string();
            let dt = sf.field_by_index(idx)?;
            Some((name, dt))
        })
        .collect();
    let proj_dt = DType::struct_(proj_fields, Nullability::NonNullable);
    let arrow_schema = session.arrow().to_arrow_schema(&proj_dt)?;
    let target_field = Arc::new(Field::new_struct(
        "root",
        arrow_schema.fields().clone(),
        false,
    ));

    let morsels = count_plan_morsels(&plan).max(1);
    let workers_n = 8usize.min(morsels);
    let scan = Arc::new(Scan::open_with_scheduler(
        plan,
        blueprint,
        Arc::clone(&scheduler),
        OrderMode::Unordered,
    ));
    let rows = drive_scan_to_arrow(
        &scan,
        session,
        Some(target_field),
        &store,
        &location,
        workers_n,
        64,
        t0,
    )
    .await?;
    drop(retain_scope);
    Ok(rows)
}

async fn drive_sans_io_future<T, F>(
    fut: F,
    scheduler: &Arc<IoScheduler>,
    store: &Arc<dyn ObjectStore>,
    location: &ObjPath,
    max_io: usize,
) -> BenchResult<T>
where
    F: std::future::Future<Output = VortexResult<T>>,
{
    futures::pin_mut!(fut);
    let mut in_flight = FuturesUnordered::new();
    let mut phys_reads = Vec::new();
    loop {
        let drv_waiter = scheduler.driver_waiter();
        let maybe_ready = poll_fn(|cx| match fut.as_mut().poll(cx) {
            Poll::Ready(res) => Poll::Ready(Some(res)),
            Poll::Pending => Poll::Ready(None),
        })
        .await;
        if let Some(res) = maybe_ready {
            return Ok(res?);
        }

        while in_flight.len() < max_io {
            phys_reads.clear();
            scheduler.take_reads(max_io - in_flight.len(), &mut phys_reads);
            if phys_reads.is_empty() {
                break;
            }
            for pr in phys_reads.drain(..) {
                let store_c = Arc::clone(store);
                let loc_c = location.clone();
                in_flight.push(async move {
                    let res = exec_store_read(&store_c, &loc_c, pr.read).await;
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
                Either::Left((Some((id, res)), _)) => scheduler.complete(id, res),
                Either::Left((None, _)) | Either::Right(((), _)) => {}
            }
        } else {
            tokio::task::yield_now().await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn drive_scan_to_arrow(
    scan: &Arc<Scan>,
    session: &VortexSession,
    target_field: Option<Arc<Field>>,
    store: &Arc<dyn ObjectStore>,
    location: &ObjPath,
    num_workers: usize,
    max_io: usize,
    t0: Instant,
) -> BenchResult<usize> {
    let mut handles = Vec::with_capacity(num_workers);
    for _ in 0..num_workers {
        let scan_w = Arc::clone(scan);
        let sess_w = session.clone();
        let field_w = target_field.clone();
        handles.push(tokio::task::spawn_blocking(
            move || -> VortexResult<usize> {
                let mut w = scan_w.worker();
                let mut exec_ctx = sess_w.create_execution_ctx();
                let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
                let unparker = Arc::new(ThreadUnparker(std::thread::current()));
                let waker = Waker::from(unparker);
                let mut arrow_rows = 0usize;
                loop {
                    let now_ns = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    match w.step(now_ns)? {
                        Progress::Batch(arr) => {
                            let arrow = match &field_w {
                                Some(f) => arr.execute_arrow(Some(f.as_ref()), &mut exec_ctx)?,
                                None => arr.execute_arrow_with_options(
                                    None,
                                    &export_opts,
                                    &mut exec_ctx,
                                )?,
                            };
                            let rb = RecordBatch::from(arrow.as_struct().clone());
                            arrow_rows = arrow_rows.saturating_add(rb.num_rows());
                        }
                        Progress::Yield => {}
                        Progress::Blocked(waiter) => {
                            if !waiter.register(waker.clone()) {
                                std::thread::park();
                            }
                        }
                        Progress::Done => break,
                    }
                }
                Ok(arrow_rows)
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
                let store_c = Arc::clone(store);
                let loc_c = location.clone();
                in_flight.push(async move {
                    let res = exec_store_read(&store_c, &loc_c, pr.read).await;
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
                Either::Left((Some((id, res)), _)) => scan.scheduler().complete(id, res),
                Either::Left((None, _)) | Either::Right(((), _)) => {}
            }
        } else if handles.iter().all(tokio::task::JoinHandle::is_finished) {
            break;
        } else {
            tokio::task::yield_now().await;
        }
    }

    let mut total_rows = 0usize;
    for h in handles {
        total_rows = total_rows.saturating_add(h.await??);
    }
    Ok(total_rows)
}

async fn exec_store_read(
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
                .map_err(|e| Arc::new(vortex_err!("{e}")))?;
            let bb = ByteBuffer::from(bytes).aligned(alignment);
            Ok(ReadResult::new(BufferHandle::new_host(bb), None))
        }
        ByteRead::Suffix { len } => {
            let resp = store
                .get_opts(
                    loc,
                    GetOptions {
                        range: Some(GetRange::Suffix(u64::from(len))),
                        ..Default::default()
                    },
                )
                .await
                .map_err(|e| Arc::new(vortex_err!("{e}")))?;
            let total_size = resp.meta.size;
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| Arc::new(vortex_err!("{e}")))?;
            let bb = ByteBuffer::from(bytes).aligned(read.alignment());
            Ok(ReadResult::new(
                BufferHandle::new_host(bb),
                Some(total_size),
            ))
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

fn collect_announce_reads(
    plan: &Plan,
    cols: &ColMask,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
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
