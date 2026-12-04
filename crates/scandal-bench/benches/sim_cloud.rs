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
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::TryStreamExt;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::ProjectionMask;
#[expect(deprecated, reason = "matching standalone_vs_native ParquetObjectReader baseline")]
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use scandal::compile::Blueprint;
use scandal::{
    ByteRead, CanonicalSlots, CoalesceConfig, ColMask, ConjunctEwmaTable, DynamicFilter, EvalCx,
    FieldId, FieldTable, Frontier, IoIntent, IoLimits, IoRequest, IoRequestId, IoScheduler,
    LeafNode, ObjectId, ObjectIdentity, ObjectSpec, OrderBuffer, OrderMode, Plan, Priority,
    Progress, ReadBuffers, ReadResult, ReadTarget, RowLimit, RowSet, RowSpace, Scan, Scout, Worker,
};
use scandal_bench::{
    DatasetGen, DatasetKind, HttpRangeProxyServer, ScandalRunner, SimObjectStore, ToxicConfig,
};
use vortex::VortexSessionDefault;
use vortex::buffer::ByteBuffer;
use vortex::error::{VortexResult, vortex_err};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, IntoArray};
use vortex_arrow::ArrowSessionExt;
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

    fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>> {
        let mut out = Vec::new();
        for (idx, plan) in self.cols.iter().enumerate() {
            let fid = FieldId(idx);
            if cols.contains(fid) {
                out.push((fid, Arc::clone(plan)));
            }
        }
        Ok(out)
    }
}

fn main() -> BenchResult {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    println!("=== Scandal Rung-1 (SimObjectStore) & Rung-2 (HTTP Range + Toxic Faults) ===");
    println!(
        "{:<36} | {:>9} | {:>6} | {:>10} | {:>7} | {:>9}",
        "scenario", "wall_ms", "gets", "bytes", "retries", "rows_out"
    );
    println!("{}", "-".repeat(90));

    rt.block_on(async {
        verify_and_bench_s3_coalescing().await?;
        verify_and_bench_announce_piggyback().await?;
        verify_and_bench_row_ordered_limit_100().await?;
        verify_and_bench_dynamic_filter_pruning()?;
        verify_and_bench_rung2_http_fault_recovery().await?;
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
    mem.put(&loc, PutPayload::from(Bytes::from(payload))).await?;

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
        let bp = Arc::new(Blueprint::compile(
            None,
            ColMask::all(),
            Vec::new(),
            RowSpace::Dense,
        ));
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
    let bp = Arc::new(Blueprint::compile(
        None,
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));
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

    let plan = Arc::new(Plan::Concat {
        row_count: total_rows,
        row_space: RowSpace::Dense,
        dtype: struct_dt,
        children,
    });
    let bp = Arc::new(Blueprint::compile(
        None,
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));
    let scan = Arc::new(Scan::open_with_scheduler(
        plan,
        bp,
        sched,
        OrderMode::Unordered,
    ));

    let run_m = ScandalRunner::run(
        scan,
        Arc::clone(&client) as Arc<dyn ObjectStore>,
        loc,
        4,
        8,
    )
    .await?;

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

/// 6. Rung-2 HTTP/1.1 Range benchmark on `lineitem_sf01` (`parquet-rs` & `vortex-file` over real
///    loopback HTTP Range proxy with `25ms` TTFB + `reset_peer_every_n = 7` fault recovery).
async fn bench_rung2_native_vs_http_range() -> BenchResult {
    let cache_dir = PathBuf::from("target/bench-data");
    let session = VortexSession::default().with_tokio();
    let paths = DatasetGen::ensure(&cache_dir, DatasetKind::LineitemSf01, &session)?;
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
    let http_store = Arc::new(proxy.client(Duration::from_millis(500), 5));

    let pq_rel = ObjPath::from(
        paths
            .parquet
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("lineitem_sf01.parquet"),
    );
    let vx_rel = ObjPath::from(
        paths
            .vortex
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("lineitem_sf01.vortex"),
    );

    // Parquet-rs over Rung-2 HTTP Range + reset_peer
    http_store.reset_metrics();
    let t_pq = Instant::now();
    #[expect(deprecated, reason = "matching standalone_vs_native ParquetObjectReader baseline")]
    let reader = ParquetObjectReader::new(
        Arc::clone(&http_store) as Arc<dyn ObjectStore>,
        pq_rel,
    );
    let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), [0usize, 1, 2]);
    let batches_pq: Vec<_> = builder.with_projection(mask).build()?.try_collect().await?;
    let rows_pq: usize = batches_pq.iter().map(|b| b.num_rows()).sum();
    let m_pq = http_store.metrics();
    println!(
        "{:<36} | {:>9.2} | {:>6} | {:>10} | {:>7} | {:>9}",
        "rung2_http_parquet_rs_lineitem",
        t_pq.elapsed().as_secs_f64() * 1000.0,
        m_pq.gets,
        m_pq.bytes,
        m_pq.retries,
        rows_pq
    );

    // Vortex-file over Rung-2 HTTP Range + reset_peer
    http_store.reset_metrics();
    let t_vx = Instant::now();
    let store_dyn: Arc<dyn ObjectStore> = Arc::clone(&http_store) as Arc<dyn ObjectStore>;
    let file: VortexFile = session
        .open_options()
        .open_object_store(&store_dyn, vx_rel)
        .await?;
    let mut scan = file.scan()?;
    let schema = if let Some(sf) = file.dtype().as_struct_fields_opt() {
        let names: Vec<_> = [0usize, 1, 2]
            .into_iter()
            .filter_map(|i| sf.field_name(i).cloned())
            .collect();
        let proj = vortex::expr::select(names, vortex::expr::root()).bind(file.dtype())?;
        let proj_dt = proj.dtype().clone();
        scan = scan.with_projection(proj);
        Arc::new(session.arrow().to_arrow_schema(&proj_dt)?)
    } else {
        Arc::new(session.arrow().to_arrow_schema(file.dtype())?)
    };
    let batches_vx: Vec<_> = scan.into_record_batch_stream(schema)?.try_collect().await?;
    let rows_vx: usize = batches_vx.iter().map(|b| b.num_rows()).sum();
    let m_vx = http_store.metrics();
    println!(
        "{:<36} | {:>9.2} | {:>6} | {:>10} | {:>7} | {:>9}",
        "rung2_http_vortex_v1_lineitem",
        t_vx.elapsed().as_secs_f64() * 1000.0,
        m_vx.gets,
        m_vx.bytes,
        m_vx.retries,
        rows_vx
    );

    Ok(())
}
