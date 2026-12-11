//! Standalone A/B Benchmark for Slice 4 Multi-Layer `Evidence`, `ConjunctSatisfaction`,
//! Projected-Filter Read Coalescing, and `index_bytes / leaf_bytes` ROI Gating (`#533`).
//!
//! Evaluates `6,000,000` rows (`75` multi-zone RowGroup leases × `10` zones × `8,000` rows/zone
//! = `750` zones) through real [`scandal::io::IoScheduler`] + [`LocalFileDriver`] (NVMe `pread`)
//! and [`ObjectStoreDriver`] over [`ThrottledObjectStore`] (`35 ms` S3 TTFB, `2.5 GB/s`,
//! `CoalesceConfig::object_store()`), verifying **100% exact output digest parity** across:
//! 1. **`Baseline` (`satisfied_mask: u64`)**: whole-lease satisfaction only.
//! 2. **`PartialLattice` (`ConjunctSatisfaction::{None, All, Partial(RowSet)}`)**: zero-alloc
//!    `None`/`All` fast path + per-zone `RowSet` difference on straddling leases, comparing
//!    **Coalesced** vs **Fragmented** reads when a filter column is also projected.
//! 3. **`RoiMultiLayer`**: Tier-0 in-memory min/max -> Tier-1 I/O-backed zone index gated by
//!    `index_bytes / leaf_bytes < threshold` (`0.00`, `0.05`, `0.25`, `0.50`, `inf`) -> Tier-2
//!    EWMA ROI-ordered leaf conjuncts.

#![expect(
    clippy::cast_precision_loss,
    reason = "benchmark throughput & ratio reporting"
)]

use std::future::poll_fn;
use std::io::Write;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use memchr::memmem;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, IoScope, IoSession, ObjectId, ObjectIdentity,
    ObjectSpec, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::kernel::RowSet;
use scandal::morsel::ConjunctEwmaTable;
use scandal_bench::ThrottledObjectStore;
use scandal_tokio::ObjectStoreDriver;
use vortex_array::buffer::BufferHandle;

const ZONE_ROWS: usize = 8_000;
const ZONES_PER_LEASE: usize = 10;
const LEASE_ROWS: usize = ZONE_ROWS * ZONES_PER_LEASE; // 80,000 rows/lease
const NUM_LEASES: usize = 75;
const TOTAL_ZONES: usize = NUM_LEASES * ZONES_PER_LEASE; // 750 zones
const TOTAL_ROWS: usize = NUM_LEASES * LEASE_ROWS; // 6,000,000 rows
const UTF8_STR_BYTES: usize = 32; // 256 KiB / zone for c_comment

const SHIPDATE_LO: i32 = 105;
const SHIPDATE_HI: i32 = 895;
const TOKEN_TARGET: i32 = 7;
const COMMENT_NEEDLE: &[u8] = b"urgent_escalation_ticket";

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Proposed Slice 4 per-conjunct satisfaction lattice: zero heap allocation on `None` and `All`,
/// allocating `RowSet` strictly when a multi-zone lease straddles satisfied and uncertain zones.
#[derive(Clone, Debug)]
enum ConjunctSatisfaction {
    None,
    All,
    Partial(RowSet),
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Strategy {
    Baseline,
    PartialCoalesced,
    PartialFragmented,
    RoiMultiLayer(u32), // threshold in basis points (e.g. 500 = 0.05, u32::MAX = inf)
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum BackendKind {
    Nvme,
    SimS3,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct OutputDigest {
    rows: u64,
    sum_a: i128,
    xor_b: u64,
}

impl OutputDigest {
    fn merge(&mut self, other: Self) {
        self.rows += other.rows;
        self.sum_a = self.sum_a.wrapping_add(other.sum_a);
        self.xor_b ^= other.xor_b;
    }
}

#[derive(Clone, Copy, Debug)]
struct BenchMetrics {
    wall_ms: f64,
    decode_cpu_ms: f64,
    bytes_read: u64,
    physical_gets: usize,
    digest: OutputDigest,
}

#[derive(Clone, Copy, Debug)]
struct ZoneMeta {
    rand_min: i32,
    rand_max: i32,
    ship_min: i32,
    ship_max: i32,
}

#[derive(Clone, Debug)]
struct ColumnLayout {
    zone_offsets: Vec<u64>,
    zone_byte_len: u32,
}

impl ColumnLayout {
    fn target(&self, obj: ObjectId, global_zone: usize) -> ReadTarget {
        ReadTarget::new(
            obj,
            ByteRead::range(self.zone_offsets[global_zone], self.zone_byte_len),
        )
    }
}

struct PreparedDataset {
    file_path: PathBuf,
    file_len: u64,
    raw_bytes: Bytes,
    zones: Vec<ZoneMeta>,
    col_rand: ColumnLayout,
    col_shipdate: ColumnLayout,
    col_qty: ColumnLayout,
    col_price: ColumnLayout,
    col_token_int: ColumnLayout,
    col_comment: ColumnLayout,
    idx_token_heavy: ColumnLayout, // 10 KiB/zone (ratio = 0.3125 vs 32 KiB Int32 leaf)
    idx_comment_slim: ColumnLayout, //  8 KiB/zone (ratio = 0.03125 vs 256 KiB Utf8 leaf)
    crossover_leaf: ColumnLayout,  // 64 KiB/zone leaf (50% zone selectivity)
    crossover_indices: Vec<(f64, ColumnLayout)>, // (ratio, index layout)
}

fn parse_arg_usize(flag: &str, default: usize) -> usize {
    let args: Vec<String> = std::env::args().collect();
    for pair in args.windows(2) {
        if pair[0] == flag
            && let Ok(v) = pair[1].parse::<usize>()
        {
            return v.max(1);
        }
    }
    default
}

#[inline]
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn append_column_region(
    out: &mut Vec<u8>,
    zone_byte_len: usize,
    mut fill_zone: impl FnMut(usize, &mut [u8]),
) -> ColumnLayout {
    // Pad each column region to 4 KiB alignment on disk.
    let rem = out.len() % 4096;
    if rem != 0 {
        out.resize(out.len() + (4096 - rem), 0);
    }
    let mut offsets = Vec::with_capacity(TOTAL_ZONES);
    let total_region = TOTAL_ZONES * zone_byte_len;
    let base = out.len();
    out.resize(base + total_region, 0);
    for z in 0..TOTAL_ZONES {
        let start = base + z * zone_byte_len;
        offsets.push(u64::try_from(start).unwrap_or(0));
        fill_zone(z, &mut out[start..start + zone_byte_len]);
    }
    ColumnLayout {
        zone_offsets: offsets,
        zone_byte_len: u32::try_from(zone_byte_len).unwrap_or(u32::MAX),
    }
}

fn build_or_load_dataset(dir: &Path) -> BenchResult<Arc<PreparedDataset>> {
    std::fs::create_dir_all(dir)?;
    let file_path = dir.join("evidence_roi_6m_v1.bin");

    // Precompute deterministic zone metadata and build the columnar segment file (~360 MiB).
    let mut zones = vec![
        ZoneMeta {
            rand_min: i32::MAX,
            rand_max: i32::MIN,
            ship_min: i32::MAX,
            ship_max: i32::MIN,
        };
        TOTAL_ZONES
    ];

    let est_bytes = 380 * 1024 * 1024;
    let mut buf = Vec::with_capacity(est_bytes);

    // 1. `c_rand: i32` (32 KiB/zone) — uniform random in 0..1_000_000 (0% zones satisfied/falsified).
    let col_rand = append_column_region(&mut buf, ZONE_ROWS * 4, |z, dst| {
        let mut lo = i32::MAX;
        let mut hi = i32::MIN;
        let base_row = z * ZONE_ROWS;
        for i in 0..ZONE_ROWS {
            let h = splitmix64((base_row + i) as u64 ^ 0x1111_2222);
            let v = ((h % 1_000_000) as u32).cast_signed();
            lo = lo.min(v);
            hi = hi.max(v);
            dst[i * 4..(i + 1) * 4].copy_from_slice(&v.to_le_bytes());
        }
        zones[z].rand_min = lo;
        zones[z].rand_max = hi;
    });

    // 2. `c_shipdate: i32` (32 KiB/zone) — sorted within each 80K-row append lease across 0..1000:
    //    - Zone 0: [0..99]       -> falsified (< 105)
    //    - Zone 1: [100..199]    -> uncertain lower boundary (straddles 105)
    //    - Zones 2..8: [200..799]-> 6 interior zones (75% of live!) 100% SATISFIED!
    //    - Zone 8: [800..899]    -> uncertain upper boundary (straddles 895)
    //    - Zone 9: [900..999]    -> falsified (> 895)
    let col_shipdate = append_column_region(&mut buf, ZONE_ROWS * 4, |z, dst| {
        let local_z = z % ZONES_PER_LEASE;
        let zone_base_day = i32::try_from(local_z * 100).unwrap_or(0);
        let mut lo = i32::MAX;
        let mut hi = i32::MIN;
        for i in 0..ZONE_ROWS {
            let day_off = i32::try_from((i * 100) / ZONE_ROWS).unwrap_or(0);
            let v = zone_base_day + day_off;
            lo = lo.min(v);
            hi = hi.max(v);
            dst[i * 4..(i + 1) * 4].copy_from_slice(&v.to_le_bytes());
        }
        zones[z].ship_min = lo;
        zones[z].ship_max = hi;
    });

    // 3. `c_qty: i64` (64 KiB/zone)
    let col_qty = append_column_region(&mut buf, ZONE_ROWS * 8, |z, dst| {
        let base_row = z * ZONE_ROWS;
        for i in 0..ZONE_ROWS {
            let v = i64::try_from((base_row + i) % 50 + 1).unwrap_or(1);
            dst[i * 8..(i + 1) * 8].copy_from_slice(&v.to_le_bytes());
        }
    });

    // 4. `c_price: i64` (64 KiB/zone)
    let col_price = append_column_region(&mut buf, ZONE_ROWS * 8, |z, dst| {
        let base_row = z * ZONE_ROWS;
        for i in 0..ZONE_ROWS {
            let h = splitmix64((base_row + i) as u64 ^ 0x5555_6666);
            let v = (h % 100_000).cast_signed();
            dst[i * 8..(i + 1) * 8].copy_from_slice(&v.to_le_bytes());
        }
    });

    // 5. Workload D `c_token_int: i32` (32 KiB/zone):
    //    Tier-0 min/max is [0, 999] everywhere (unprunable by min/max!), while `TOKEN_TARGET` (7)
    //    appears in 85% of zones (`z % 20 < 17`) — a low-selectivity filter with a heavy 10 KiB index!
    let col_token_int = append_column_region(&mut buf, ZONE_ROWS * 4, |z, dst| {
        let has_target = (z % 20) < 17;
        for i in 0..ZONE_ROWS {
            let v = if i == 0 {
                0_i32
            } else if i == ZONE_ROWS - 1 {
                999_i32
            } else if has_target && (i % 64 == 11) {
                TOKEN_TARGET
            } else {
                let raw = i32::try_from((i % 990) + 8).unwrap_or(8);
                if raw == TOKEN_TARGET { 8 } else { raw }
            };
            dst[i * 4..(i + 1) * 4].copy_from_slice(&v.to_le_bytes());
        }
    });

    // 6. Workload D `c_comment` fixed-32B Utf8 slots (256 KiB/zone):
    //    `COMMENT_NEEDLE` appears in ONLY 10% of zones (`z % 10 == 3`) — high selectivity on a wide leaf!
    let col_comment = append_column_region(&mut buf, ZONE_ROWS * UTF8_STR_BYTES, |z, dst| {
        let has_needle = (z % 10) == 3;
        let filler = b"standard_order_processing_ok____";
        for i in 0..ZONE_ROWS {
            let slot = &mut dst[i * UTF8_STR_BYTES..(i + 1) * UTF8_STR_BYTES];
            slot.copy_from_slice(filler);
            if has_needle && (i % 128 == 7) {
                slot[..COMMENT_NEEDLE.len()].copy_from_slice(COMMENT_NEEDLE);
            }
        }
    });

    // 7. Tier-1 I/O-backed Bloom/Zone Index segments for Workload D:
    //    First 8 bytes encode exact Split-Block membership signature; rest is realistic SBBF bitset payload.
    let idx_token_heavy = append_column_region(&mut buf, 10 * 1024, |z, dst| {
        let might_contain: u8 = u8::from((z % 20) < 17);
        dst.fill(0xAA);
        dst[0] = might_contain;
    });
    let idx_comment_slim = append_column_region(&mut buf, 8 * 1024, |z, dst| {
        let might_contain: u8 = u8::from((z % 10) == 3);
        dst.fill(0x55);
        dst[0] = might_contain;
    });

    // 8. Workload D-Crossover: 64 KiB/zone leaf (`i64`, 50% of zones contain needle `z % 2 == 0`)
    //    paired with I/O index segments at ratios {0.02, 0.08, 0.15, 0.25, 0.40, 0.60}.
    let crossover_leaf = append_column_region(&mut buf, ZONE_ROWS * 8, |z, dst| {
        let has_hit = z.is_multiple_of(2);
        for i in 0..ZONE_ROWS {
            let v: i64 = if i == 0 {
                0
            } else if i == ZONE_ROWS - 1 {
                1_000_000
            } else if has_hit && (i % 32 == 5) {
                42_4242
            } else {
                i64::try_from((i % 900_000) + 10).unwrap_or(10)
            };
            dst[i * 8..(i + 1) * 8].copy_from_slice(&v.to_le_bytes());
        }
    });

    let ratios = [
        (0.02, 1_312_usize),
        (0.08, 5_248_usize),
        (0.15, 9_832_usize),
        (0.25, 16_384_usize),
        (0.40, 26_216_usize),
        (0.60, 39_320_usize),
    ];
    let mut crossover_indices = Vec::with_capacity(ratios.len());
    for (ratio, idx_bytes) in ratios {
        let layout = append_column_region(&mut buf, idx_bytes, |z, dst| {
            dst.fill(0x3C);
            dst[0] = u8::from(z.is_multiple_of(2));
        });
        crossover_indices.push((ratio, layout));
    }

    let file_len = u64::try_from(buf.len()).unwrap_or(0);
    let need_write = match std::fs::metadata(&file_path) {
        Ok(m) => m.len() != file_len,
        Err(_) => true,
    };
    if need_write {
        let mut f = std::fs::File::create(&file_path)?;
        f.write_all(&buf)?;
        f.sync_all()?;
    }

    Ok(Arc::new(PreparedDataset {
        file_path,
        file_len,
        raw_bytes: Bytes::from(buf),
        zones,
        col_rand,
        col_shipdate,
        col_qty,
        col_price,
        col_token_int,
        col_comment,
        idx_token_heavy,
        idx_comment_slim,
        crossover_leaf,
        crossover_indices,
    }))
}

struct ActiveHarness {
    scheduler: Arc<IoScheduler>,
    driver: Arc<dyn HostIoDriver>,
    local_driver: Option<Arc<LocalFileDriver>>,
    s3_driver: Option<Arc<ObjectStoreDriver>>,
    obj_id: ObjectId,
    workers: usize,
}

impl ActiveHarness {
    async fn new(ds: &PreparedDataset, backend: BackendKind, s3_store: &Arc<InMemory>) -> Self {
        match backend {
            BackendKind::Nvme => {
                let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::named("evidence_roi_nvme"),
                    256,
                    None,
                    Some(ds.file_len),
                ));
                let local = Arc::new(LocalFileDriver::new());
                let _ = local.register_file(obj_id, &ds.file_path);
                let dyn_drv: Arc<dyn HostIoDriver> = Arc::clone(&local) as Arc<dyn HostIoDriver>;
                Self {
                    scheduler,
                    driver: dyn_drv,
                    local_driver: Some(local),
                    s3_driver: None,
                    obj_id,
                    workers: 8,
                }
            }
            BackendKind::SimS3 => {
                let throttled: Arc<dyn object_store::ObjectStore> =
                    Arc::new(ThrottledObjectStore::new(
                        Arc::clone(s3_store) as Arc<dyn object_store::ObjectStore>,
                        Duration::from_millis(35),
                        2_500_000_000,
                    ));
                let scheduler = Arc::new(IoScheduler::new(
                    IoLimits {
                        concurrency: 128,
                        in_flight_bytes: 512 * 1024 * 1024,
                    },
                    None,
                ));
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::named("evidence_roi_s3"),
                    128,
                    Some(CoalesceConfig::object_store()),
                    Some(ds.file_len),
                ));
                let obj_drv = Arc::new(ObjectStoreDriver::new(
                    throttled,
                    Some(tokio::runtime::Handle::current()),
                ));
                obj_drv.register_path(obj_id, ObjPath::from("evidence_roi_6m_v1.bin"));
                let dyn_drv: Arc<dyn HostIoDriver> = Arc::clone(&obj_drv) as Arc<dyn HostIoDriver>;
                Self {
                    scheduler,
                    driver: dyn_drv,
                    local_driver: None,
                    s3_driver: Some(obj_drv),
                    obj_id,
                    workers: 32,
                }
            }
        }
    }

    fn stats(&self) -> (usize, u64) {
        if let Some(ref l) = self.local_driver {
            (l.total_gets(), l.total_bytes())
        } else if let Some(ref s) = self.s3_driver {
            (s.total_gets(), s.total_bytes())
        } else {
            (0, 0)
        }
    }
}

async fn fetch_targets(
    targets: &[ReadTarget],
    scheduler: &Arc<IoScheduler>,
    driver: &Arc<dyn HostIoDriver>,
    session: &mut IoSession,
    scope: &IoScope,
) -> BenchResult<Vec<BufferHandle>> {
    if targets.is_empty() {
        return Ok(Vec::new());
    }
    let mut builder = ReadBatchBuilder::with_capacity(targets.len());
    for &t in targets {
        builder.add_fetch(t);
    }
    let batch = session.submit_batch(builder, Priority::Demand);
    scheduler.flush(session, Some(scope));

    if driver.is_synchronous() {
        loop {
            match batch.poll() {
                ReadBatchStep::Ready(Ok(bufs)) => return Ok(bufs),
                ReadBatchStep::Ready(Err(e)) => return Err(format!("{e}").into()),
                ReadBatchStep::Blocked(_) => {
                    let _ = driver.drive_sync(scheduler, 64);
                }
            }
        }
    }

    loop {
        let waiter = match batch.poll() {
            ReadBatchStep::Ready(Ok(bufs)) => return Ok(bufs),
            ReadBatchStep::Ready(Err(e)) => return Err(format!("{e}").into()),
            ReadBatchStep::Blocked(w) => w,
        };
        // Spawn any newly queued `PhysicalRead`s concurrently onto Tokio so parallel workers pipeline S3 RTTs!
        let mut pending = Vec::new();
        scheduler.take_reads(64, &mut pending);
        for pr in pending {
            let drv = Arc::clone(driver);
            let sched = Arc::clone(scheduler);
            tokio::spawn(async move {
                let id = pr.id;
                let res = drv.execute_read(pr).await;
                sched.complete(id, res);
            });
        }
        poll_fn(|cx| {
            if waiter.register(cx.waker().clone()) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

#[inline]
fn eval_i32_lt(buf: &[u8], zone_base: u64, upper: i32, out_ranges: &mut Vec<Range<u64>>) {
    let mut run_start: Option<u64> = None;
    for i in 0..ZONE_ROWS {
        let off = i * 4;
        let v = i32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]]);
        let row = zone_base + (i as u64);
        if v < upper {
            if run_start.is_none() {
                run_start = Some(row);
            }
        } else if let Some(s) = run_start.take() {
            out_ranges.push(s..row);
        }
    }
    if let Some(s) = run_start {
        out_ranges.push(s..(zone_base + ZONE_ROWS as u64));
    }
}

#[inline]
fn eval_i32_between(
    buf: &[u8],
    zone_base: u64,
    lo: i32,
    hi: i32,
    out_ranges: &mut Vec<Range<u64>>,
) {
    let mut run_start: Option<u64> = None;
    for i in 0..ZONE_ROWS {
        let off = i * 4;
        let v = i32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]]);
        let row = zone_base + (i as u64);
        if v >= lo && v <= hi {
            if run_start.is_none() {
                run_start = Some(row);
            }
        } else if let Some(s) = run_start.take() {
            out_ranges.push(s..row);
        }
    }
    if let Some(s) = run_start {
        out_ranges.push(s..(zone_base + ZONE_ROWS as u64));
    }
}

#[inline]
fn accumulate_i64_pair(qty_buf: &[u8], price_buf: &[u8], local_rows: &RowSet) -> OutputDigest {
    let mut dig = OutputDigest::default();
    for run in local_rows.to_runs_vec() {
        for r in run {
            let idx = usize::try_from(r).unwrap_or(0) * 8;
            let q = i64::from_le_bytes([
                qty_buf[idx],
                qty_buf[idx + 1],
                qty_buf[idx + 2],
                qty_buf[idx + 3],
                qty_buf[idx + 4],
                qty_buf[idx + 5],
                qty_buf[idx + 6],
                qty_buf[idx + 7],
            ]);
            let p = u64::from_le_bytes([
                price_buf[idx],
                price_buf[idx + 1],
                price_buf[idx + 2],
                price_buf[idx + 3],
                price_buf[idx + 4],
                price_buf[idx + 5],
                price_buf[idx + 6],
                price_buf[idx + 7],
            ]);
            dig.rows += 1;
            dig.sum_a = dig.sum_a.wrapping_add(i128::from(q));
            dig.xor_b ^= p;
        }
    }
    dig
}

#[inline]
fn accumulate_i32_and_i64(ship_buf: &[u8], qty_buf: &[u8], local_rows: &RowSet) -> OutputDigest {
    let mut dig = OutputDigest::default();
    for run in local_rows.to_runs_vec() {
        for r in run {
            let row = usize::try_from(r).unwrap_or(0);
            let s_idx = row * 4;
            let q_idx = row * 8;
            let s = i32::from_le_bytes([
                ship_buf[s_idx],
                ship_buf[s_idx + 1],
                ship_buf[s_idx + 2],
                ship_buf[s_idx + 3],
            ]);
            let q = u64::from_le_bytes([
                qty_buf[q_idx],
                qty_buf[q_idx + 1],
                qty_buf[q_idx + 2],
                qty_buf[q_idx + 3],
                qty_buf[q_idx + 4],
                qty_buf[q_idx + 5],
                qty_buf[q_idx + 6],
                qty_buf[q_idx + 7],
            ]);
            dig.rows += 1;
            dig.sum_a = dig.sum_a.wrapping_add(i128::from(s));
            dig.xor_b ^= q;
        }
    }
    dig
}

#[inline]
fn slice_rowset_local(rs: &RowSet, start: u64, len: u64) -> RowSet {
    let clipped = rs.intersect(&RowSet::from_range(start..start + len));
    let shifted: Vec<Range<u64>> = clipped
        .to_runs_vec()
        .into_iter()
        .map(|r| (r.start - start)..(r.end - start))
        .collect();
    RowSet::from_sorted_disjoint_runs(shifted)
}

#[derive(Copy, Clone, Debug)]
enum Workload {
    AUnsortedZeroSatisfied,
    BClusteredUnprojected,
    CClusteredProjected,
    DMultiLayerMixed,
    DCrossover { idx_pos: usize, probe_index: bool },
}

async fn run_single_iteration(
    ds: &Arc<PreparedDataset>,
    backend: BackendKind,
    s3_store: &Arc<InMemory>,
    workload: Workload,
    strategy: Strategy,
    num_leases: usize,
) -> BenchResult<BenchMetrics> {
    let harness = ActiveHarness::new(ds, backend, s3_store).await;
    let next_lease = Arc::new(AtomicUsize::new(0));
    let total_cpu_ns = Arc::new(AtomicU64::new(0));
    let ewma = Arc::new(ConjunctEwmaTable::new());

    let t0 = Instant::now();
    let mut futs = FuturesUnordered::new();

    for _ in 0..harness.workers {
        let ds = Arc::clone(ds);
        let sched = Arc::clone(&harness.scheduler);
        let drv = Arc::clone(&harness.driver);
        let cursor = Arc::clone(&next_lease);
        let cpu_acc = Arc::clone(&total_cpu_ns);
        let ewma_tbl = Arc::clone(&ewma);
        let obj_id = harness.obj_id;

        futs.push(tokio::spawn(async move {
            let scope = sched.scope();
            let mut session = sched.session(&scope);
            let mut worker_digest = OutputDigest::default();
            let mut local_cpu_ns = 0_u64;
            let finder = memmem::Finder::new(COMMENT_NEEDLE);

            loop {
                let lease_idx = cursor.fetch_add(1, Ordering::Relaxed);
                if lease_idx >= num_leases {
                    break;
                }
                let base_z = lease_idx * ZONES_PER_LEASE;

                match workload {
                    Workload::AUnsortedZeroSatisfied => {
                        let cpu_t = Instant::now();
                        let mut live_zones = Vec::with_capacity(ZONES_PER_LEASE);
                        let mut sat_ranges = Vec::new();
                        let mut all_sat = true;
                        for lz in 0..ZONES_PER_LEASE {
                            let gz = base_z + lz;
                            let zm = ds.zones[gz];
                            if zm.rand_min >= 500_000 {
                                continue;
                            }
                            live_zones.push(lz);
                            if zm.rand_max < 500_000 {
                                let s = (lz * ZONE_ROWS) as u64;
                                sat_ranges.push(s..s + ZONE_ROWS as u64);
                            } else {
                                all_sat = false;
                            }
                        }
                        let satisfaction = match strategy {
                            Strategy::Baseline => {
                                if all_sat {
                                    ConjunctSatisfaction::All
                                } else {
                                    ConjunctSatisfaction::None
                                }
                            }
                            _ => {
                                if all_sat {
                                    ConjunctSatisfaction::All
                                } else if sat_ranges.is_empty() {
                                    ConjunctSatisfaction::None
                                } else {
                                    ConjunctSatisfaction::Partial(RowSet::from_ranges(sat_ranges))
                                }
                            }
                        };
                        local_cpu_ns += u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);

                        let targets: Vec<ReadTarget> = live_zones
                            .iter()
                            .map(|&lz| ds.col_rand.target(obj_id, base_z + lz))
                            .collect();
                        let rand_bufs =
                            fetch_targets(&targets, &sched, &drv, &mut session, &scope).await?;

                        let cpu_t = Instant::now();
                        let mut matched_ranges = Vec::new();
                        if !matches!(satisfaction, ConjunctSatisfaction::All) {
                            for (&lz, h) in live_zones.iter().zip(&rand_bufs) {
                                eval_i32_lt(
                                    h.as_host().as_slice(),
                                    (lz * ZONE_ROWS) as u64,
                                    500_000,
                                    &mut matched_ranges,
                                );
                            }
                        }
                        let mut surviving = RowSet::from_ranges(matched_ranges);
                        if let ConjunctSatisfaction::Partial(sat) = satisfaction {
                            surviving = surviving.union(&sat);
                        }
                        local_cpu_ns += u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);

                        let mut proj_targets = Vec::with_capacity(live_zones.len() * 2);
                        let mut active_lz = Vec::with_capacity(live_zones.len());
                        for &lz in &live_zones {
                            let z_start = (lz * ZONE_ROWS) as u64;
                            let z_set = RowSet::from_range(z_start..z_start + ZONE_ROWS as u64);
                            if !surviving.intersect(&z_set).is_empty() {
                                active_lz.push(lz);
                                proj_targets.push(ds.col_qty.target(obj_id, base_z + lz));
                                proj_targets.push(ds.col_price.target(obj_id, base_z + lz));
                            }
                        }
                        let proj_bufs =
                            fetch_targets(&proj_targets, &sched, &drv, &mut session, &scope)
                                .await?;
                        let cpu_t = Instant::now();
                        for (idx, &lz) in active_lz.iter().enumerate() {
                            let z_start = (lz * ZONE_ROWS) as u64;
                            let local = slice_rowset_local(&surviving, z_start, ZONE_ROWS as u64);
                            let q_buf = proj_bufs[idx * 2].as_host();
                            let p_buf = proj_bufs[idx * 2 + 1].as_host();
                            worker_digest.merge(accumulate_i64_pair(
                                q_buf.as_slice(),
                                p_buf.as_slice(),
                                &local,
                            ));
                        }
                        local_cpu_ns += u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);
                    }

                    Workload::BClusteredUnprojected => {
                        let cpu_t = Instant::now();
                        let mut live_zones = Vec::new();
                        let mut boundary_zones = Vec::new();
                        let mut sat_ranges = Vec::new();
                        let mut all_sat = true;
                        for lz in 0..ZONES_PER_LEASE {
                            let gz = base_z + lz;
                            let zm = ds.zones[gz];
                            if zm.ship_max < SHIPDATE_LO || zm.ship_min > SHIPDATE_HI {
                                continue;
                            }
                            live_zones.push(lz);
                            if zm.ship_min >= SHIPDATE_LO && zm.ship_max <= SHIPDATE_HI {
                                let s = (lz * ZONE_ROWS) as u64;
                                sat_ranges.push(s..s + ZONE_ROWS as u64);
                            } else {
                                all_sat = false;
                                boundary_zones.push(lz);
                            }
                        }
                        let satisfaction = match strategy {
                            Strategy::Baseline => {
                                if all_sat {
                                    ConjunctSatisfaction::All
                                } else {
                                    ConjunctSatisfaction::None
                                }
                            }
                            _ => {
                                if all_sat {
                                    ConjunctSatisfaction::All
                                } else if sat_ranges.is_empty() {
                                    ConjunctSatisfaction::None
                                } else {
                                    ConjunctSatisfaction::Partial(RowSet::from_ranges(sat_ranges))
                                }
                            }
                        };
                        local_cpu_ns += u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);

                        let filter_zones: &[usize] = match satisfaction {
                            ConjunctSatisfaction::All => &[],
                            ConjunctSatisfaction::None => &live_zones,
                            ConjunctSatisfaction::Partial(_) => &boundary_zones,
                        };
                        let filter_targets: Vec<ReadTarget> = filter_zones
                            .iter()
                            .map(|&lz| ds.col_shipdate.target(obj_id, base_z + lz))
                            .collect();
                        let ship_bufs =
                            fetch_targets(&filter_targets, &sched, &drv, &mut session, &scope)
                                .await?;

                        let cpu_t = Instant::now();
                        let mut matched_ranges = Vec::new();
                        for (&lz, h) in filter_zones.iter().zip(&ship_bufs) {
                            eval_i32_between(
                                h.as_host().as_slice(),
                                (lz * ZONE_ROWS) as u64,
                                SHIPDATE_LO,
                                SHIPDATE_HI,
                                &mut matched_ranges,
                            );
                        }
                        let surviving = match satisfaction {
                            ConjunctSatisfaction::All => {
                                let runs: Vec<Range<u64>> = live_zones
                                    .iter()
                                    .map(|&lz| {
                                        let s = (lz * ZONE_ROWS) as u64;
                                        s..s + ZONE_ROWS as u64
                                    })
                                    .collect();
                                RowSet::from_ranges(runs)
                            }
                            ConjunctSatisfaction::None => RowSet::from_ranges(matched_ranges),
                            ConjunctSatisfaction::Partial(sat) => {
                                RowSet::from_ranges(matched_ranges).union(&sat)
                            }
                        };
                        local_cpu_ns += u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);

                        let mut proj_targets = Vec::with_capacity(live_zones.len() * 2);
                        let mut active_lz = Vec::with_capacity(live_zones.len());
                        for &lz in &live_zones {
                            let z_start = (lz * ZONE_ROWS) as u64;
                            let z_set = RowSet::from_range(z_start..z_start + ZONE_ROWS as u64);
                            if !surviving.intersect(&z_set).is_empty() {
                                active_lz.push(lz);
                                proj_targets.push(ds.col_qty.target(obj_id, base_z + lz));
                                proj_targets.push(ds.col_price.target(obj_id, base_z + lz));
                            }
                        }
                        let proj_bufs =
                            fetch_targets(&proj_targets, &sched, &drv, &mut session, &scope)
                                .await?;
                        let cpu_t = Instant::now();
                        for (idx, &lz) in active_lz.iter().enumerate() {
                            let z_start = (lz * ZONE_ROWS) as u64;
                            let local = slice_rowset_local(&surviving, z_start, ZONE_ROWS as u64);
                            let q_buf = proj_bufs[idx * 2].as_host();
                            let p_buf = proj_bufs[idx * 2 + 1].as_host();
                            worker_digest.merge(accumulate_i64_pair(
                                q_buf.as_slice(),
                                p_buf.as_slice(),
                                &local,
                            ));
                        }
                        local_cpu_ns += u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);
                    }

                    Workload::CClusteredProjected => {
                        let cpu_t = Instant::now();
                        let mut live_zones = Vec::new();
                        let mut boundary_zones = Vec::new();
                        let mut interior_zones = Vec::new();
                        let mut sat_ranges = Vec::new();
                        for lz in 0..ZONES_PER_LEASE {
                            let gz = base_z + lz;
                            let zm = ds.zones[gz];
                            if zm.ship_max < SHIPDATE_LO || zm.ship_min > SHIPDATE_HI {
                                continue;
                            }
                            live_zones.push(lz);
                            if zm.ship_min >= SHIPDATE_LO && zm.ship_max <= SHIPDATE_HI {
                                interior_zones.push(lz);
                                let s = (lz * ZONE_ROWS) as u64;
                                sat_ranges.push(s..s + ZONE_ROWS as u64);
                            } else {
                                boundary_zones.push(lz);
                            }
                        }
                        local_cpu_ns += u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);

                        match strategy {
                            Strategy::Baseline => {
                                // Reads all live zones of `c_shipdate`, evaluates predicate on ALL live zones,
                                // then reads `c_qty` and reuses cached `c_shipdate`!
                                let ship_targets: Vec<ReadTarget> = live_zones
                                    .iter()
                                    .map(|&lz| ds.col_shipdate.target(obj_id, base_z + lz))
                                    .collect();
                                let ship_bufs = fetch_targets(
                                    &ship_targets,
                                    &sched,
                                    &drv,
                                    &mut session,
                                    &scope,
                                )
                                .await?;

                                let cpu_t = Instant::now();
                                let mut matched_ranges = Vec::new();
                                for (&lz, h) in live_zones.iter().zip(&ship_bufs) {
                                    eval_i32_between(
                                        h.as_host().as_slice(),
                                        (lz * ZONE_ROWS) as u64,
                                        SHIPDATE_LO,
                                        SHIPDATE_HI,
                                        &mut matched_ranges,
                                    );
                                }
                                let surviving = RowSet::from_ranges(matched_ranges);
                                local_cpu_ns +=
                                    u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);

                                let qty_targets: Vec<ReadTarget> = live_zones
                                    .iter()
                                    .map(|&lz| ds.col_qty.target(obj_id, base_z + lz))
                                    .collect();
                                let qty_bufs =
                                    fetch_targets(&qty_targets, &sched, &drv, &mut session, &scope)
                                        .await?;
                                let cpu_t = Instant::now();
                                for (idx, &lz) in live_zones.iter().enumerate() {
                                    let z_start = (lz * ZONE_ROWS) as u64;
                                    let local =
                                        slice_rowset_local(&surviving, z_start, ZONE_ROWS as u64);
                                    if !local.is_empty() {
                                        worker_digest.merge(accumulate_i32_and_i64(
                                            ship_bufs[idx].as_host().as_slice(),
                                            qty_bufs[idx].as_host().as_slice(),
                                            &local,
                                        ));
                                    }
                                }
                                local_cpu_ns +=
                                    u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);
                            }
                            Strategy::PartialFragmented => {
                                // Fragmented read: fetches ONLY boundary zones `{z1, z8}` in Filter,
                                // then fetches interior zones `z2..z7` + `c_qty` in Project (2 separate waves / fragmented ranges)!
                                let bnd_targets: Vec<ReadTarget> = boundary_zones
                                    .iter()
                                    .map(|&lz| ds.col_shipdate.target(obj_id, base_z + lz))
                                    .collect();
                                let bnd_bufs =
                                    fetch_targets(&bnd_targets, &sched, &drv, &mut session, &scope)
                                        .await?;

                                let cpu_t = Instant::now();
                                let mut matched_ranges = Vec::new();
                                for (&lz, h) in boundary_zones.iter().zip(&bnd_bufs) {
                                    eval_i32_between(
                                        h.as_host().as_slice(),
                                        (lz * ZONE_ROWS) as u64,
                                        SHIPDATE_LO,
                                        SHIPDATE_HI,
                                        &mut matched_ranges,
                                    );
                                }
                                let surviving = RowSet::from_ranges(matched_ranges)
                                    .union(&RowSet::from_ranges(sat_ranges));
                                local_cpu_ns +=
                                    u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);

                                let mut proj_targets =
                                    Vec::with_capacity(interior_zones.len() + live_zones.len());
                                for &lz in &interior_zones {
                                    proj_targets.push(ds.col_shipdate.target(obj_id, base_z + lz));
                                }
                                for &lz in &live_zones {
                                    proj_targets.push(ds.col_qty.target(obj_id, base_z + lz));
                                }
                                let proj_bufs = fetch_targets(
                                    &proj_targets,
                                    &sched,
                                    &drv,
                                    &mut session,
                                    &scope,
                                )
                                .await?;
                                let cpu_t = Instant::now();
                                let int_ship = &proj_bufs[..interior_zones.len()];
                                let qty_bufs = &proj_bufs[interior_zones.len()..];
                                for (idx, &lz) in live_zones.iter().enumerate() {
                                    let z_start = (lz * ZONE_ROWS) as u64;
                                    let local =
                                        slice_rowset_local(&surviving, z_start, ZONE_ROWS as u64);
                                    if local.is_empty() {
                                        continue;
                                    }
                                    let ship_h = if let Some(b_pos) =
                                        boundary_zones.iter().position(|&b| b == lz)
                                    {
                                        &bnd_bufs[b_pos]
                                    } else {
                                        let i_pos = interior_zones
                                            .iter()
                                            .position(|&b| b == lz)
                                            .unwrap_or(0);
                                        &int_ship[i_pos]
                                    };
                                    worker_digest.merge(accumulate_i32_and_i64(
                                        ship_h.as_host().as_slice(),
                                        qty_bufs[idx].as_host().as_slice(),
                                        &local,
                                    ));
                                }
                                local_cpu_ns +=
                                    u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);
                            }
                            _ => {
                                // `PartialCoalesced`: coalesces `c_shipdate` read once across `live_rows`
                                // (cached for Project!), while evaluating `BETWEEN` strictly on `boundary_zones`!
                                let ship_targets: Vec<ReadTarget> = live_zones
                                    .iter()
                                    .map(|&lz| ds.col_shipdate.target(obj_id, base_z + lz))
                                    .collect();
                                let ship_bufs = fetch_targets(
                                    &ship_targets,
                                    &sched,
                                    &drv,
                                    &mut session,
                                    &scope,
                                )
                                .await?;

                                let cpu_t = Instant::now();
                                let mut matched_ranges = Vec::new();
                                for (idx, &lz) in live_zones.iter().enumerate() {
                                    if boundary_zones.contains(&lz) {
                                        eval_i32_between(
                                            ship_bufs[idx].as_host().as_slice(),
                                            (lz * ZONE_ROWS) as u64,
                                            SHIPDATE_LO,
                                            SHIPDATE_HI,
                                            &mut matched_ranges,
                                        );
                                    }
                                }
                                let surviving = RowSet::from_ranges(matched_ranges)
                                    .union(&RowSet::from_ranges(sat_ranges));
                                local_cpu_ns +=
                                    u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);

                                let qty_targets: Vec<ReadTarget> = live_zones
                                    .iter()
                                    .map(|&lz| ds.col_qty.target(obj_id, base_z + lz))
                                    .collect();
                                let qty_bufs =
                                    fetch_targets(&qty_targets, &sched, &drv, &mut session, &scope)
                                        .await?;
                                let cpu_t = Instant::now();
                                for (idx, &lz) in live_zones.iter().enumerate() {
                                    let z_start = (lz * ZONE_ROWS) as u64;
                                    let local =
                                        slice_rowset_local(&surviving, z_start, ZONE_ROWS as u64);
                                    if !local.is_empty() {
                                        worker_digest.merge(accumulate_i32_and_i64(
                                            ship_bufs[idx].as_host().as_slice(),
                                            qty_bufs[idx].as_host().as_slice(),
                                            &local,
                                        ));
                                    }
                                }
                                local_cpu_ns +=
                                    u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);
                            }
                        }
                    }

                    Workload::DMultiLayerMixed => {
                        let threshold_bps = match strategy {
                            Strategy::RoiMultiLayer(bps) => bps,
                            _ => 0,
                        };
                        let thresh = if threshold_bps == u32::MAX {
                            f64::INFINITY
                        } else {
                            f64::from(threshold_bps) / 10_000.0
                        };

                        let mut live_zones: Vec<usize> = (0..ZONES_PER_LEASE).collect();

                        // Tier-1 ROI Gate:
                        // - Conjunct 0 (`c_token_int`, 32 KiB leaf, 10 KiB index -> ratio 0.3125)
                        // - Conjunct 1 (`c_comment`,  256 KiB leaf,  8 KiB index -> ratio 0.03125)
                        let r_tok = f64::from(ds.idx_token_heavy.zone_byte_len)
                            / f64::from(ds.col_token_int.zone_byte_len);
                        let r_cmt = f64::from(ds.idx_comment_slim.zone_byte_len)
                            / f64::from(ds.col_comment.zone_byte_len);
                        let probe_tok = r_tok < thresh;
                        let probe_cmt = r_cmt < thresh;

                        if probe_cmt || probe_tok {
                            let mut idx_targets = Vec::new();
                            if probe_cmt {
                                for &lz in &live_zones {
                                    idx_targets
                                        .push(ds.idx_comment_slim.target(obj_id, base_z + lz));
                                }
                            }
                            if probe_tok {
                                for &lz in &live_zones {
                                    idx_targets
                                        .push(ds.idx_token_heavy.target(obj_id, base_z + lz));
                                }
                            }
                            let idx_bufs =
                                fetch_targets(&idx_targets, &sched, &drv, &mut session, &scope)
                                    .await?;
                            let cpu_t = Instant::now();
                            let n = live_zones.len();
                            let mut next_live = Vec::with_capacity(n);
                            for (pos, &lz) in live_zones.iter().enumerate() {
                                let cmt_ok = !probe_cmt || idx_bufs[pos].as_host()[0] != 0;
                                let tok_off = if probe_cmt { n + pos } else { pos };
                                let tok_ok = !probe_tok || idx_bufs[tok_off].as_host()[0] != 0;
                                if cmt_ok && tok_ok {
                                    next_live.push(lz);
                                }
                            }
                            live_zones = next_live;
                            local_cpu_ns += u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);
                        }

                        if live_zones.is_empty() {
                            continue;
                        }

                        // Tier-2 EWMA ROI-ordered leaf conjunct evaluation (`ConjunctEwmaTable::ordered_conjuncts`).
                        let order = ewma_tbl.ordered_conjuncts(2, 0);

                        let mut active_rows = RowSet::from_ranges(
                            live_zones
                                .iter()
                                .map(|&lz| {
                                    let s = (lz * ZONE_ROWS) as u64;
                                    s..s + ZONE_ROWS as u64
                                })
                                .collect::<Vec<_>>(),
                        );

                        for &cid in &order {
                            if active_rows.is_empty() {
                                break;
                            }
                            let mut step_zones = Vec::new();
                            for &lz in &live_zones {
                                let s = (lz * ZONE_ROWS) as u64;
                                if !active_rows
                                    .intersect(&RowSet::from_range(s..s + ZONE_ROWS as u64))
                                    .is_empty()
                                {
                                    step_zones.push(lz);
                                }
                            }
                            if cid == 0 {
                                let t_io = Instant::now();
                                let targets: Vec<ReadTarget> = step_zones
                                    .iter()
                                    .map(|&lz| ds.col_token_int.target(obj_id, base_z + lz))
                                    .collect();
                                let bufs =
                                    fetch_targets(&targets, &sched, &drv, &mut session, &scope)
                                        .await?;
                                let cpu_t = Instant::now();
                                let mut hits = Vec::new();
                                for (&lz, h) in step_zones.iter().zip(&bufs) {
                                    let raw = h.as_host();
                                    let z_base = (lz * ZONE_ROWS) as u64;
                                    let local_live =
                                        slice_rowset_local(&active_rows, z_base, ZONE_ROWS as u64);
                                    for run in local_live.to_runs_vec() {
                                        for r in run {
                                            let off = usize::try_from(r).unwrap_or(0) * 4;
                                            let v = i32::from_le_bytes([
                                                raw[off],
                                                raw[off + 1],
                                                raw[off + 2],
                                                raw[off + 3],
                                            ]);
                                            if v == TOKEN_TARGET {
                                                let g = z_base + r;
                                                hits.push(g..g + 1);
                                            }
                                        }
                                    }
                                }
                                let in_rows = active_rows.len();
                                active_rows = RowSet::from_ranges(hits);
                                local_cpu_ns +=
                                    u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);
                                let sel_ppm = active_rows
                                    .len()
                                    .saturating_mul(1_000_000)
                                    .checked_div(in_rows)
                                    .unwrap_or(1_000_000);
                                ewma_tbl.record(
                                    0,
                                    0,
                                    u64::try_from(t_io.elapsed().as_nanos()).unwrap_or(1),
                                    sel_ppm,
                                );
                            } else {
                                let t_io = Instant::now();
                                let targets: Vec<ReadTarget> = step_zones
                                    .iter()
                                    .map(|&lz| ds.col_comment.target(obj_id, base_z + lz))
                                    .collect();
                                let bufs =
                                    fetch_targets(&targets, &sched, &drv, &mut session, &scope)
                                        .await?;
                                let cpu_t = Instant::now();
                                let mut hits = Vec::new();
                                for (&lz, h) in step_zones.iter().zip(&bufs) {
                                    let raw = h.as_host();
                                    let z_base = (lz * ZONE_ROWS) as u64;
                                    let local_live =
                                        slice_rowset_local(&active_rows, z_base, ZONE_ROWS as u64);
                                    for run in local_live.to_runs_vec() {
                                        for r in run {
                                            let off =
                                                usize::try_from(r).unwrap_or(0) * UTF8_STR_BYTES;
                                            if finder
                                                .find(&raw[off..off + UTF8_STR_BYTES])
                                                .is_some()
                                            {
                                                let g = z_base + r;
                                                hits.push(g..g + 1);
                                            }
                                        }
                                    }
                                }
                                let in_rows = active_rows.len();
                                active_rows = RowSet::from_ranges(hits);
                                local_cpu_ns +=
                                    u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);
                                let sel_ppm = active_rows
                                    .len()
                                    .saturating_mul(1_000_000)
                                    .checked_div(in_rows)
                                    .unwrap_or(1_000_000);
                                ewma_tbl.record(
                                    1,
                                    0,
                                    u64::try_from(t_io.elapsed().as_nanos()).unwrap_or(1),
                                    sel_ppm,
                                );
                            }
                        }

                        if active_rows.is_empty() {
                            continue;
                        }
                        let mut active_lz = Vec::new();
                        let mut proj_targets = Vec::new();
                        for &lz in &live_zones {
                            let s = (lz * ZONE_ROWS) as u64;
                            if !active_rows
                                .intersect(&RowSet::from_range(s..s + ZONE_ROWS as u64))
                                .is_empty()
                            {
                                active_lz.push(lz);
                                proj_targets.push(ds.col_qty.target(obj_id, base_z + lz));
                                proj_targets.push(ds.col_price.target(obj_id, base_z + lz));
                            }
                        }
                        let proj_bufs =
                            fetch_targets(&proj_targets, &sched, &drv, &mut session, &scope)
                                .await?;
                        let cpu_t = Instant::now();
                        for (idx, &lz) in active_lz.iter().enumerate() {
                            let z_start = (lz * ZONE_ROWS) as u64;
                            let local = slice_rowset_local(&active_rows, z_start, ZONE_ROWS as u64);
                            worker_digest.merge(accumulate_i64_pair(
                                proj_bufs[idx * 2].as_host().as_slice(),
                                proj_bufs[idx * 2 + 1].as_host().as_slice(),
                                &local,
                            ));
                        }
                        local_cpu_ns += u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);
                    }

                    Workload::DCrossover {
                        idx_pos,
                        probe_index,
                    } => {
                        let mut live_zones: Vec<usize> = (0..ZONES_PER_LEASE).collect();
                        if probe_index {
                            let idx_layout = &ds.crossover_indices[idx_pos].1;
                            let idx_targets: Vec<ReadTarget> = live_zones
                                .iter()
                                .map(|&lz| idx_layout.target(obj_id, base_z + lz))
                                .collect();
                            let idx_bufs =
                                fetch_targets(&idx_targets, &sched, &drv, &mut session, &scope)
                                    .await?;
                            let cpu_t = Instant::now();
                            live_zones = live_zones
                                .into_iter()
                                .zip(&idx_bufs)
                                .filter_map(|(lz, b)| (b.as_host()[0] != 0).then_some(lz))
                                .collect();
                            local_cpu_ns += u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);
                        }
                        if live_zones.is_empty() {
                            continue;
                        }
                        let leaf_targets: Vec<ReadTarget> = live_zones
                            .iter()
                            .map(|&lz| ds.crossover_leaf.target(obj_id, base_z + lz))
                            .collect();
                        let leaf_bufs =
                            fetch_targets(&leaf_targets, &sched, &drv, &mut session, &scope)
                                .await?;
                        let cpu_t = Instant::now();
                        for h in &leaf_bufs {
                            let raw = h.as_host();
                            for i in 0..ZONE_ROWS {
                                let off = i * 8;
                                let v = i64::from_le_bytes([
                                    raw[off],
                                    raw[off + 1],
                                    raw[off + 2],
                                    raw[off + 3],
                                    raw[off + 4],
                                    raw[off + 5],
                                    raw[off + 6],
                                    raw[off + 7],
                                ]);
                                if v == 42_4242 {
                                    worker_digest.rows += 1;
                                    worker_digest.sum_a += i128::from(v);
                                }
                            }
                        }
                        local_cpu_ns += u64::try_from(cpu_t.elapsed().as_nanos()).unwrap_or(0);
                    }
                }
            }

            cpu_acc.fetch_add(local_cpu_ns, Ordering::Relaxed);
            Ok::<OutputDigest, Box<dyn std::error::Error + Send + Sync>>(worker_digest)
        }));
    }

    let mut final_digest = OutputDigest::default();
    while let Some(joined) = futs.next().await {
        let d = joined??;
        final_digest.merge(d);
    }
    let wall_ms = t0.elapsed().as_secs_f64() * 1_000.0;
    let decode_cpu_ms = (total_cpu_ns.load(Ordering::Relaxed) as f64) / 1_000_000.0;
    let (physical_gets, bytes_read) = harness.stats();

    Ok(BenchMetrics {
        wall_ms,
        decode_cpu_ms,
        bytes_read,
        physical_gets,
        digest: final_digest,
    })
}

async fn measure_median(
    ds: &Arc<PreparedDataset>,
    backend: BackendKind,
    s3_store: &Arc<InMemory>,
    workload: Workload,
    strategy: Strategy,
    num_leases: usize,
    iters: usize,
) -> BenchResult<BenchMetrics> {
    // Discard 1 warmup iteration.
    let _ = run_single_iteration(ds, backend, s3_store, workload, strategy, num_leases).await?;

    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        samples.push(
            run_single_iteration(ds, backend, s3_store, workload, strategy, num_leases).await?,
        );
    }
    samples.sort_by(|a, b| a.wall_ms.total_cmp(&b.wall_ms));
    Ok(samples[samples.len() / 2])
}

fn ensure_parity(label: &str, expected: OutputDigest, actual: OutputDigest) -> BenchResult {
    if expected != actual {
        return Err(
            format!("Digest mismatch on {label}: expected {expected:?}, got {actual:?}").into(),
        );
    }
    Ok(())
}

fn main() -> BenchResult {
    let nvme_iters = parse_arg_usize("--nvme-iters", 5);
    let s3_iters = parse_arg_usize("--s3-iters", 3);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    rt.block_on(async move {
        let data_dir = PathBuf::from("target/bench-data/evidence_roi_v1");
        let ds = build_or_load_dataset(&data_dir)?;

        let s3_store = Arc::new(InMemory::new());
        s3_store
            .put(
                &ObjPath::from("evidence_roi_6m_v1.bin"),
                ds.raw_bytes.clone().into(),
            )
            .await?;

        println!(
            "=== Slice 4 Evidence & Multi-Layer ROI Benchmark (`{TOTAL_ROWS}` rows = `{NUM_LEASES}` leases × `{ZONES_PER_LEASE}` zones × `{ZONE_ROWS}` rows) ==="
        );
        println!("NVMe iters = {nvme_iters}, SimS3 (35 ms TTFB, 2.5 GB/s) iters = {s3_iters}\n");

        for (backend, b_label, leases, iters) in [
            (BackendKind::Nvme, "NVMe (LocalFileDriver, 8 workers)", NUM_LEASES, nvme_iters),
            (
                BackendKind::SimS3,
                "35ms S3 (ThrottledObjectStore, CoalesceConfig::object_store, 32 workers)",
                32_usize,
                s3_iters,
            ),
        ] {
            println!("### Backend: {b_label} (`{}` rows)", leases * LEASE_ROWS);
            println!(
                "| Workload | Strategy | Wall ms | Speedup vs Base | MiB Read | GETs | Decode CPU ms | Rows |"
            );
            println!(
                "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |"
            );

            // Workload A: Worst-case 0% satisfied
            let wa_base = measure_median(
                &ds,
                backend,
                &s3_store,
                Workload::AUnsortedZeroSatisfied,
                Strategy::Baseline,
                leases,
                iters,
            )
            .await?;
            let wa_part = measure_median(
                &ds,
                backend,
                &s3_store,
                Workload::AUnsortedZeroSatisfied,
                Strategy::PartialCoalesced,
                leases,
                iters,
            )
            .await?;
            ensure_parity("Workload A", wa_base.digest, wa_part.digest)?;
            for (sname, m) in [("Baseline (u64)", wa_base), ("PartialLattice", wa_part)] {
                println!(
                    "| A: 0% Satisfied (Worst-Case) | {sname} | {:.2} | {:.3}x | {:.2} | {} | {:.2} | {} |",
                    m.wall_ms,
                    wa_base.wall_ms / m.wall_ms,
                    (m.bytes_read as f64) / (1024.0 * 1024.0),
                    m.physical_gets,
                    m.decode_cpu_ms,
                    m.digest.rows
                );
            }

            // Workload B: Clustered range, filter col NOT projected
            let wb_base = measure_median(
                &ds,
                backend,
                &s3_store,
                Workload::BClusteredUnprojected,
                Strategy::Baseline,
                leases,
                iters,
            )
            .await?;
            let wb_part = measure_median(
                &ds,
                backend,
                &s3_store,
                Workload::BClusteredUnprojected,
                Strategy::PartialCoalesced,
                leases,
                iters,
            )
            .await?;
            ensure_parity("Workload B", wb_base.digest, wb_part.digest)?;
            for (sname, m) in [("Baseline (u64)", wb_base), ("PartialLattice", wb_part)] {
                println!(
                    "| B: Clustered Unproj (6/8 sat) | {sname} | {:.2} | {:.3}x | {:.2} | {} | {:.2} | {} |",
                    m.wall_ms,
                    wb_base.wall_ms / m.wall_ms,
                    (m.bytes_read as f64) / (1024.0 * 1024.0),
                    m.physical_gets,
                    m.decode_cpu_ms,
                    m.digest.rows
                );
            }

            // Workload C: Clustered range, filter col IS projected
            let wc_base = measure_median(
                &ds,
                backend,
                &s3_store,
                Workload::CClusteredProjected,
                Strategy::Baseline,
                leases,
                iters,
            )
            .await?;
            let wc_frag = measure_median(
                &ds,
                backend,
                &s3_store,
                Workload::CClusteredProjected,
                Strategy::PartialFragmented,
                leases,
                iters,
            )
            .await?;
            let wc_coal = measure_median(
                &ds,
                backend,
                &s3_store,
                Workload::CClusteredProjected,
                Strategy::PartialCoalesced,
                leases,
                iters,
            )
            .await?;
            ensure_parity("Workload C (frag)", wc_base.digest, wc_frag.digest)?;
            ensure_parity("Workload C (coal)", wc_base.digest, wc_coal.digest)?;
            for (sname, m) in [
                ("Baseline (u64)", wc_base),
                ("Partial (Fragmented)", wc_frag),
                ("Partial (Coalesced)", wc_coal),
            ] {
                println!(
                    "| C: Clustered Proj (6/8 sat) | {sname} | {:.2} | {:.3}x | {:.2} | {} | {:.2} | {} |",
                    m.wall_ms,
                    wc_base.wall_ms / m.wall_ms,
                    (m.bytes_read as f64) / (1024.0 * 1024.0),
                    m.physical_gets,
                    m.decode_cpu_ms,
                    m.digest.rows
                );
            }

            // Workload D1: Multi-Layer ROI Gate sweep (`0.00`, `0.05`, `0.25`, `0.50`, `inf`)
            let wd_base = measure_median(
                &ds,
                backend,
                &s3_store,
                Workload::DMultiLayerMixed,
                Strategy::RoiMultiLayer(0),
                leases,
                iters,
            )
            .await?;
            for (t_label, bps) in [
                ("RoiGate tau=0.00 (NoIdx)", 0_u32),
                ("RoiGate tau=0.05", 500_u32),
                ("RoiGate tau=0.25", 2_500_u32),
                ("RoiGate tau=0.50", 5_000_u32),
                ("RoiGate tau=inf (Always)", u32::MAX),
            ] {
                let m = if bps == 0 {
                    wd_base
                } else {
                    let run = measure_median(
                        &ds,
                        backend,
                        &s3_store,
                        Workload::DMultiLayerMixed,
                        Strategy::RoiMultiLayer(bps),
                        leases,
                        iters,
                    )
                    .await?;
                    ensure_parity(t_label, wd_base.digest, run.digest)?;
                    run
                };
                println!(
                    "| D1: Multi-Layer Mixed (i32+Utf8) | {t_label} | {:.2} | {:.3}x | {:.2} | {} | {:.2} | {} |",
                    m.wall_ms,
                    wd_base.wall_ms / m.wall_ms,
                    (m.bytes_read as f64) / (1024.0 * 1024.0),
                    m.physical_gets,
                    m.decode_cpu_ms,
                    m.digest.rows
                );
            }

            // Workload D2: Direct `index_bytes / leaf_bytes` crossover sweep (50% zone selectivity)
            let x_no_idx = measure_median(
                &ds,
                backend,
                &s3_store,
                Workload::DCrossover {
                    idx_pos: 0,
                    probe_index: false,
                },
                Strategy::Baseline,
                leases,
                iters,
            )
            .await?;
            println!(
                "| D2: Crossover (50% zone hit) | DirectLeaf (NoIndex) | {:.2} | 1.000x | {:.2} | {} | {:.2} | {} |",
                x_no_idx.wall_ms,
                (x_no_idx.bytes_read as f64) / (1024.0 * 1024.0),
                x_no_idx.physical_gets,
                x_no_idx.decode_cpu_ms,
                x_no_idx.digest.rows
            );
            for (pos, &(ratio, _)) in ds.crossover_indices.iter().enumerate() {
                let m = measure_median(
                    &ds,
                    backend,
                    &s3_store,
                    Workload::DCrossover {
                        idx_pos: pos,
                        probe_index: true,
                    },
                    Strategy::RoiMultiLayer(u32::MAX),
                    leases,
                    iters,
                )
                .await?;
                ensure_parity("D2 Crossover", x_no_idx.digest, m.digest)?;
                println!(
                    "| D2: Crossover (50% zone hit) | ProbeIdx (idx/leaf={ratio:.2}) | {:.2} | {:.3}x | {:.2} | {} | {:.2} | {} |",
                    m.wall_ms,
                    x_no_idx.wall_ms / m.wall_ms,
                    (m.bytes_read as f64) / (1024.0 * 1024.0),
                    m.physical_gets,
                    m.decode_cpu_ms,
                    m.digest.rows
                );
            }
            println!();
        }

        Ok(())
    })
}
