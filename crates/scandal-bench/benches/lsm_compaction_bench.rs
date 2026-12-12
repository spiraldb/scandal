//! LSMBench-style End-to-End 4-Way Vortex Compaction Benchmark (`lsm_compaction_bench`):
//!
//! Compares **Zero-Recompression [`VortexPassthroughWriter`]** (`MergeProgress::PassthroughZone`
//! verbatim compressed segment splicing + `WriteStrategyBuilder` only on overlapping hot windows)
//! head-to-head against **Full Decode + Re-Compress** (decoding all 4 sorted SST runs via upstream
//! `vortex-file`, running 4-way `LoserTree` merge, and re-encoding every output zone through
//! `WriteStrategyBuilder`).
//!
//! Evaluates **4-way sorted SST compaction** (`524,288` total input rows = `64` zones × `8,192` rows,
//! realistic multi-encoding analytical/LSM schema: `key: i64` FoR+BitPacked, `seq: i64` FoR+BitPacked,
//! `metric: f64` ALP decimal floats, `payload: Utf8` FSST/Zstd log lines) across:
//! - **`20%` Disjoint / `80%` Overlapping** (`12` passthrough zones, `52` hot-overlap zones),
//! - **`50%` Disjoint / `50%` Overlapping** (`32` passthrough zones, `32` hot-overlap zones),
//! - **`80%` Disjoint / `20%` Overlapping** (`52` passthrough zones, `12` hot-overlap zones),
//!
//! across **`KeepAll`** (append/event-log compaction) and **`LastWriteWins`** (KV/upsert compaction).
//!
//! Every benchmarked configuration writes real `.vortex` files to disk and verifies **100% row-for-row
//! & bit-exact value parity** between both compacted `.vortex` files using upstream `vortex-file`!

use std::future::poll_fn;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::kernel::{LoserTree, MergeOutput, MergePolicy, SortOrder};
use scandal::merge::{CombineMode, Merge};
use scandal::format::ScanTuning;
use scandal::plan::{ColMask, FieldId, IoCx, LazyNode};
use scandal_bench::open::full_request;
use scandal_vortex::{
    PassthroughRunSource, VortexMergeExt, VortexMergeRun, VortexPassthroughWriter,
    VortexFileNode,
};
use vortex::VortexSessionDefault;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ChunkedArray, PrimitiveArray, StructArray, VarBinViewArray};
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
    key_xor: u64,
    seq_sum: i128,
    metric_bits_xor: u64,
    payload_bytes_fnv: u64,
}

#[derive(Clone, Debug)]
struct PreparedWorkload {
    disjoint_pct: usize,
    expected_disjoint_zones: usize,
    sst_paths: Vec<PathBuf>,
    sst_sizes: Vec<u64>,
    total_input_bytes: u64,
}

#[derive(Copy, Clone, Debug)]
struct CompactionBenchRow {
    wall_ms: f64,
    input_mib_per_s: f64,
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
        let data_dir = PathBuf::from("target/bench-data/lsm_compaction_4way_v1");
        std::fs::create_dir_all(&data_dir)?;

        // Prepare 4-way sorted SST workloads for 20%, 50%, and 80% disjoint zone ratios:
        // Total = 64 zones (16 per SST × 4 SSTs = 524,288 rows):
        // - 20% disjoint ->  3 disjoint zones/run = 12 disjoint (18.75%) + 52 overlapping (81.25%)
        // - 50% disjoint ->  8 disjoint zones/run = 32 disjoint (50.00%) + 32 overlapping (50.00%)
        // - 80% disjoint -> 13 disjoint zones/run = 52 disjoint (81.25%) + 12 overlapping (18.75%)
        let configs = [(20usize, 3usize), (50usize, 8usize), (80usize, 13usize)];
        let mut workloads = Vec::with_capacity(configs.len());
        for (pct_label, disj_per_run) in configs {
            workloads.push(ensure_workload(&session, &data_dir, pct_label, disj_per_run).await?);
        }

        println!(
            "=== End-to-End 4-Way Vortex LSM Compaction (`524,288` rows = `64` zones × `8,192` rows, `--iters {iters}`) ==="
        );
        println!(
            "Schema: `key: i64` (FoR+BP), `seq: i64` (FoR+BP), `metric: f64` (ALP), `payload: Utf8` (FSST) + `ZonedLayout`"
        );
        println!(
            "{:<9} | {:<7} | {:<24} | {:>9} | {:>11} | {:>7} | {:>11} | {:>11} | {:>8}",
            "disjoint",
            "policy",
            "compactor",
            "wall_ms",
            "in_MiB/s",
            "pt_zns",
            "pt_spliced",
            "out_size",
            "speedup"
        );
        println!("{}", "-".repeat(118));

        for policy in [MergePolicy::KeepAll, MergePolicy::LastWriteWins] {
            let policy_label = match policy {
                MergePolicy::KeepAll => "KeepAll",
                MergePolicy::LastWriteWins => "LWW",
                MergePolicy::Combine => "Combine",
            };

            for wl in &workloads {
                let full_out_path = temp_dir
                    .path()
                    .join(format!("full_recompress_{policy_label}_{}.vortex", wl.disjoint_pct));
                let pt_out_path = temp_dir
                    .path()
                    .join(format!("passthrough_{policy_label}_{}.vortex", wl.disjoint_pct));

                let baseline = bench_full_decode_recompress(
                    &session,
                    wl,
                    policy,
                    &full_out_path,
                    iters,
                )
                .await?;
                let passthrough = bench_zero_recompress_passthrough(
                    &session,
                    wl,
                    policy,
                    &pt_out_path,
                    iters,
                )
                .await?;

                // Verify 100% row-for-row & bit-exact parity via upstream `vortex-file`!
                verify_upstream_vortex_parity(&session, &full_out_path, &pt_out_path, policy_label, wl.disjoint_pct)
                    .await?;

                if passthrough.passthrough_zones != wl.expected_disjoint_zones {
                    return Err(format!(
                        "[{policy_label} {}% disjoint] expected {} passthrough zones, got {}",
                        wl.disjoint_pct, wl.expected_disjoint_zones, passthrough.passthrough_zones
                    )
                    .into());
                }
                if passthrough.passthrough_bytes == 0 {
                    return Err(format!(
                        "[{policy_label} {}% disjoint] expected non-zero verbatim passthrough bytes",
                        wl.disjoint_pct
                    )
                    .into());
                }

                let speedup = baseline.wall_ms / passthrough.wall_ms.max(0.001);
                println!(
                    "{:>6}%   | {:<7} | {:<24} | {:>9.2} | {:>11.1} | {:>7} | {:>9.2} M | {:>9.2} M | {:>7.2}x",
                    wl.disjoint_pct,
                    policy_label,
                    "full-decode+recompress",
                    baseline.wall_ms,
                    baseline.input_mib_per_s,
                    0,
                    0.0,
                    bytes_to_mib(baseline.output_bytes),
                    1.0,
                );
                println!(
                    "{:>6}%   | {:<7} | {:<24} | {:>9.2} | {:>11.1} | {:>7} | {:>9.2} M | {:>9.2} M | {:>7.2}x",
                    wl.disjoint_pct,
                    policy_label,
                    "VortexPassthroughWriter",
                    passthrough.wall_ms,
                    passthrough.input_mib_per_s,
                    passthrough.passthrough_zones,
                    bytes_to_mib(passthrough.passthrough_bytes),
                    bytes_to_mib(passthrough.output_bytes),
                    speedup,
                );
            }
            println!("{}", "-".repeat(118));
        }

        Ok(())
    })
}

fn bytes_to_mib(bytes: u64) -> f64 {
    (bytes as f64) / (1024.0 * 1024.0)
}

/// Builds zone-isolated Vortex SST strategy (`WriteStrategyBuilder` with `ZONE_ROWS = 8,192` and
/// `dict_max_bytes = 0`) so each 8,192-row zone compresses (`ALP`, `FSST`, `FoR`, `BitPacking`)
/// into its own self-contained compressed segment + exact `ZonedLayout` statistics.
fn build_sst_write_strategy(
    session: &VortexSession,
    zone_rows: usize,
) -> Arc<dyn vortex_layout::LayoutStrategy> {
    WriteStrategyBuilder::from_session(session)
        .with_row_block_size(zone_rows)
        .with_data_block_target_bytes(None)
        .with_dict_max_bytes(0)
        .build()
}

fn synthesize_zone_struct(
    base_key: i64,
    key_step: i64,
    run_idx: usize,
    zone_idx: usize,
) -> BenchResult<ArrayRef> {
    let mut keys = BufferMut::<i64>::with_capacity(ZONE_ROWS);
    let mut seqs = BufferMut::<i64>::with_capacity(ZONE_ROWS);
    let mut metrics = BufferMut::<f64>::with_capacity(ZONE_ROWS);
    let mut payloads = VarBinViewBuilder::with_capacity_in(
        DType::Utf8(Nullability::NonNullable),
        ZONE_ROWS,
        BufferAllocatorRef::static_ref().clone(),
    );

    let run_i64 = i64::try_from(run_idx).unwrap_or(0);
    let zone_i64 = i64::try_from(zone_idx).unwrap_or(0);
    for r in 0..ZONE_ROWS {
        let r_i64 = i64::try_from(r).unwrap_or(0);
        let k = base_key + r_i64 * key_step;
        let seq = run_i64 * 10_000_000 + zone_i64 * 100_000 + r_i64;
        // ALP-friendly 2-decimal telemetry metric.
        let metric = ((k % 100_000) as f64) * 0.01 + (run_i64 as f64) * 0.25;
        let line = format!(
            "svc=checkout-gateway env=prod-us-east1 shard={:02} region=iad status=200 trace={:012x} run={run_idx}",
            (k % 32).abs(),
            (k as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
        );
        keys.push(k);
        seqs.push(seq);
        metrics.push(metric);
        payloads.append_value(line.as_bytes());
    }

    let key_arr = PrimitiveArray::new(keys.freeze(), Validity::NonNullable).into_array();
    let seq_arr = PrimitiveArray::new(seqs.freeze(), Validity::NonNullable).into_array();
    let metric_arr = PrimitiveArray::new(metrics.freeze(), Validity::NonNullable).into_array();
    let payload_arr = payloads.finish();
    let names = FieldNames::from(["key", "seq", "metric", "payload"]);
    Ok(StructArray::try_new(
        names,
        vec![key_arr, seq_arr, metric_arr, payload_arr],
        ZONE_ROWS,
        Validity::NonNullable,
    )?
    .into_array())
}

async fn ensure_workload(
    session: &VortexSession,
    dir: &Path,
    disjoint_pct: usize,
    disjoint_per_run: usize,
) -> BenchResult<PreparedWorkload> {
    let overlap_per_run = ZONES_PER_RUN - disjoint_per_run;
    let mut sst_paths = Vec::with_capacity(NUM_RUNS);
    let mut sst_sizes = Vec::with_capacity(NUM_RUNS);
    let mut all_cached = true;

    for run_idx in 0..NUM_RUNS {
        let p = dir.join(format!("sst_disj{disjoint_pct}_r{run_idx}.vortex"));
        if !p.exists() {
            all_cached = false;
        }
        sst_paths.push(p);
    }

    if !all_cached {
        for (run_idx, path) in sst_paths.iter().enumerate() {
            let mut zone_chunks = Vec::with_capacity(ZONES_PER_RUN);
            // 1. Disjoint cold key ranges partitioned cleanly across runs (`[0 .. 4 * disj * 100k)`):
            //    interleaved by zone so disjoint passthrough zones alternate across all 4 SSTs!
            for z in 0..disjoint_per_run {
                let global_slot = z * NUM_RUNS + run_idx;
                let base_key = i64::try_from(global_slot).unwrap_or(0) * 100_000;
                zone_chunks.push(synthesize_zone_struct(base_key, 2, run_idx, z)?);
            }

            // 2. Overlapping hot-key window (`>= 50_000_000`) where all 4 SSTs overlap across
            //    `overlap_per_run` zones with ~50% key collisions + staggered offsets (`run_idx * 512`).
            let hot_base_root = 50_000_000_i64;
            for oz in 0..overlap_per_run {
                let base_key =
                    hot_base_root + i64::try_from(oz * ZONE_ROWS * 2 + run_idx * 512).unwrap_or(0);
                zone_chunks.push(synthesize_zone_struct(
                    base_key,
                    2,
                    run_idx,
                    disjoint_per_run + oz,
                )?);
            }

            let dt = zone_chunks[0].dtype().clone();
            let stream =
                ArrayStreamAdapter::new(dt, futures::stream::iter(zone_chunks.into_iter().map(Ok)));
            let strategy = build_sst_write_strategy(session, ZONE_ROWS);
            let mut file = tokio::fs::File::create(path).await?;
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut file, stream)
                .await?;
        }
    }

    let mut total_input_bytes = 0_u64;
    for p in &sst_paths {
        let len = std::fs::metadata(p)?.len();
        sst_sizes.push(len);
        total_input_bytes = total_input_bytes.saturating_add(len);
    }

    Ok(PreparedWorkload {
        disjoint_pct,
        expected_disjoint_zones: disjoint_per_run * NUM_RUNS,
        sst_paths,
        sst_sizes,
        total_input_bytes,
    })
}

/// Baseline Compactor: Full Decode + 4-Way `LoserTree` Merge + Full Re-Compress via `WriteStrategyBuilder`.
async fn bench_full_decode_recompress(
    session: &VortexSession,
    wl: &PreparedWorkload,
    policy: MergePolicy,
    out_path: &Path,
    iters: usize,
) -> BenchResult<CompactionBenchRow> {
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        let t0 = Instant::now();

        // 1. Open & decode all 4 SST runs concurrently via upstream `vortex-file`.
        let mut join_set = Vec::with_capacity(NUM_RUNS);
        for path in &wl.sst_paths {
            let sess = session.clone();
            let p = path.clone();
            join_set.push(tokio::spawn(async move {
                decode_sst_columns_for_baseline(&sess, &p).await
            }));
        }
        let mut decoded_runs = Vec::with_capacity(NUM_RUNS);
        for h in join_set {
            decoded_runs.push(h.await??);
        }

        // 2. Run 4-way `LoserTree` merge into `ZONE_ROWS`-sized `StructArray` chunks and stream
        //    through `WriteStrategyBuilder` (`ALP` + `FSST` + `FoR` + `ZonedLayout`) to `out_path`.
        let merged_chunks = loser_tree_merge_decoded_runs(&decoded_runs, policy)?;
        let out_dtype = merged_chunks[0].dtype().clone();
        let strategy = WriteStrategyBuilder::from_session(session)
            .with_row_block_size(ZONE_ROWS)
            .with_data_block_target_bytes(None)
            .build();
        let stream = ArrayStreamAdapter::new(
            out_dtype,
            futures::stream::iter(merged_chunks.into_iter().map(Ok)),
        );
        let mut out_file = tokio::fs::File::create(out_path).await?;
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out_file, stream)
            .await?;

        let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let out_len = std::fs::metadata(out_path)?.len();
        if iter > 0 {
            let in_mib_s = bytes_to_mib(wl.total_input_bytes) / (wall_ms / 1000.0).max(1e-6);
            samples.push(CompactionBenchRow {
                wall_ms,
                input_mib_per_s: in_mib_s,
                passthrough_zones: 0,
                passthrough_bytes: 0,
                output_bytes: out_len,
            });
        }
    }

    samples.sort_by(|a, b| a.wall_ms.total_cmp(&b.wall_ms));
    Ok(samples[samples.len() / 2])
}

struct DecodedRunCols {
    keys: Vec<i64>,
    seqs: Vec<i64>,
    metrics: Vec<f64>,
    payloads: VarBinViewArray,
}

async fn decode_sst_columns_for_baseline(
    session: &VortexSession,
    path: &Path,
) -> BenchResult<DecodedRunCols> {
    let vxf = session.open_options().open_path(path).await?;
    let chunks: Vec<ArrayRef> = vxf.scan()?.into_array_stream()?.try_collect().await?;
    let dt = chunks[0].dtype().clone();
    let mut ctx = session.create_execution_ctx();
    let canon = ChunkedArray::try_new(chunks, dt)?
        .into_array()
        .execute::<Canonical>(&mut ctx)?
        .into_array();
    let st = canon.execute::<StructArray>(&mut ctx)?;
    let keys = st
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?
        .as_slice::<i64>()
        .to_vec();
    let seqs = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?
        .as_slice::<i64>()
        .to_vec();
    let metrics = st
        .unmasked_field(2)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?
        .as_slice::<f64>()
        .to_vec();
    let payloads = st
        .unmasked_field(3)
        .clone()
        .execute::<VarBinViewArray>(&mut ctx)?;
    Ok(DecodedRunCols {
        keys,
        seqs,
        metrics,
        payloads,
    })
}

fn loser_tree_merge_decoded_runs(
    runs: &[DecodedRunCols],
    policy: MergePolicy,
) -> BenchResult<Vec<ArrayRef>> {
    let mut cursors = vec![0usize; runs.len()];
    let heads: Vec<Option<i64>> = runs.iter().map(|r| r.keys.first().copied()).collect();
    let mut tree = LoserTree::new(heads, policy, Ord::cmp);
    let mut out_chunks = Vec::new();

    let mut k_buf = BufferMut::<i64>::with_capacity(ZONE_ROWS);
    let mut s_buf = BufferMut::<i64>::with_capacity(ZONE_ROWS);
    let mut m_buf = BufferMut::<f64>::with_capacity(ZONE_ROWS);
    let mut p_buf = VarBinViewBuilder::with_capacity_in(
        DType::Utf8(Nullability::NonNullable),
        ZONE_ROWS,
        BufferAllocatorRef::static_ref().clone(),
    );

    let flush = |k_b: &mut BufferMut<i64>,
                 s_b: &mut BufferMut<i64>,
                 m_b: &mut BufferMut<f64>,
                 p_b: &mut VarBinViewBuilder|
     -> BenchResult<ArrayRef> {
        let len = k_b.len();
        let ka = PrimitiveArray::new(
            std::mem::replace(k_b, BufferMut::with_capacity(ZONE_ROWS)).freeze(),
            Validity::NonNullable,
        )
        .into_array();
        let sa = PrimitiveArray::new(
            std::mem::replace(s_b, BufferMut::with_capacity(ZONE_ROWS)).freeze(),
            Validity::NonNullable,
        )
        .into_array();
        let ma = PrimitiveArray::new(
            std::mem::replace(m_b, BufferMut::with_capacity(ZONE_ROWS)).freeze(),
            Validity::NonNullable,
        )
        .into_array();
        let pa = std::mem::replace(
            p_b,
            VarBinViewBuilder::with_capacity_in(
                DType::Utf8(Nullability::NonNullable),
                ZONE_ROWS,
                BufferAllocatorRef::static_ref().clone(),
            ),
        )
        .finish();
        let names = FieldNames::from(["key", "seq", "metric", "payload"]);
        Ok(
            StructArray::try_new(names, vec![ka, sa, ma, pa], len, Validity::NonNullable)?
                .into_array(),
        )
    };

    loop {
        let step = tree.next_step(
            |s| {
                cursors[s] += 1;
                runs[s].keys.get(cursors[s]).copied()
            },
            Ord::cmp,
        );
        let chosen = match step {
            MergeOutput::Single { stream_idx, .. } | MergeOutput::LastWrite { stream_idx, .. } => {
                Some((stream_idx, cursors[stream_idx] - 1))
            }
            MergeOutput::Combined { streams, .. } => {
                streams.last().copied().map(|s| (s, cursors[s] - 1))
            }
            MergeOutput::Done => None,
        };
        let Some((s_idx, r_idx)) = chosen else {
            break;
        };
        k_buf.push(runs[s_idx].keys[r_idx]);
        s_buf.push(runs[s_idx].seqs[r_idx]);
        m_buf.push(runs[s_idx].metrics[r_idx]);
        p_buf.append_value(runs[s_idx].payloads.bytes_at(r_idx).as_slice());

        if k_buf.len() >= ZONE_ROWS {
            out_chunks.push(flush(&mut k_buf, &mut s_buf, &mut m_buf, &mut p_buf)?);
        }
    }
    if !k_buf.is_empty() {
        out_chunks.push(flush(&mut k_buf, &mut s_buf, &mut m_buf, &mut p_buf)?);
    }
    Ok(out_chunks)
}

/// Scandal Zero-Recompression Compactor: Driver 3 `Merge` + [`VortexPassthroughWriter`].
async fn bench_zero_recompress_passthrough(
    session: &VortexSession,
    wl: &PreparedWorkload,
    policy: MergePolicy,
    out_path: &Path,
    iters: usize,
) -> BenchResult<CompactionBenchRow> {
    let sort_order = SortOrder::ascending_sql();
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        let t0 = Instant::now();
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let driver = LocalFileDriver::new();

        let mut oids = Vec::with_capacity(NUM_RUNS);
        let mut specs = Vec::with_capacity(NUM_RUNS);
        for i in 0..NUM_RUNS {
            let spec = ObjectSpec::new(
                ObjectIdentity::unique(wl.sst_paths[i].to_string_lossy().as_ref()),
                128,
                None,
                Some(wl.sst_sizes[i]),
            );
            let oid = scheduler.register(spec.clone());
            driver.register_file(oid, &wl.sst_paths[i])?;
            oids.push(oid);
            specs.push(spec);
        }

        // Open all 4 SST footers concurrently in 1 coalesced `IoScheduler` wave!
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

        let mut merge = Merge::<i64>::open_vortex_runs(
            merge_runs,
            FieldId(0),
            ColMask::all(),
            sort_order,
            policy,
            Arc::clone(&scheduler),
        )?
        .with_combine_mode(CombineMode::SumNumeric);

        let writer = VortexPassthroughWriter::try_with_zone_block_rows(
            session.clone(),
            pt_sources,
            dtype,
            ZONE_ROWS,
        )?;
        let out_file = tokio::fs::File::create(out_path).await?;
        let res = writer
            .compact(&mut merge, &scheduler, &driver, out_file)
            .await?;

        let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
        if iter > 0 {
            let in_mib_s = bytes_to_mib(wl.total_input_bytes) / (wall_ms / 1000.0).max(1e-6);
            samples.push(CompactionBenchRow {
                wall_ms,
                input_mib_per_s: in_mib_s,
                passthrough_zones: res.write_stats.passthrough_zones,
                passthrough_bytes: res.write_stats.passthrough_bytes_copied,
                output_bytes: res.write_stats.output_bytes,
            });
        }
    }

    samples.sort_by(|a, b| a.wall_ms.total_cmp(&b.wall_ms));
    Ok(samples[samples.len() / 2])
}

async fn verify_upstream_vortex_parity(
    session: &VortexSession,
    baseline_path: &Path,
    passthrough_path: &Path,
    policy_label: &str,
    disjoint_pct: usize,
) -> BenchResult {
    let base_digest = compute_vortex_file_digest(session, baseline_path).await?;
    let pt_digest = compute_vortex_file_digest(session, passthrough_path).await?;
    if base_digest.count == 0 {
        return Err(format!("[{policy_label} {disjoint_pct}%] compacted output was empty!").into());
    }
    if base_digest != pt_digest {
        return Err(format!(
            "[{policy_label} {disjoint_pct}%] upstream vortex-file parity mismatch!\n  baseline:    {base_digest:?}\n  passthrough: {pt_digest:?}"
        )
        .into());
    }
    Ok(())
}

async fn compute_vortex_file_digest(
    session: &VortexSession,
    path: &Path,
) -> BenchResult<RowDigest> {
    let vxf = session.open_options().open_path(path).await?;
    let chunks: Vec<ArrayRef> = vxf.scan()?.into_array_stream()?.try_collect().await?;
    let mut ctx = session.create_execution_ctx();
    let mut digest = RowDigest {
        count: 0,
        key_xor: 0,
        seq_sum: 0,
        metric_bits_xor: 0,
        payload_bytes_fnv: 0xcbf2_9ce4_8422_2325,
    };

    let mut prev_key: Option<i64> = None;
    for chunk in chunks {
        let canon = chunk.execute::<Canonical>(&mut ctx)?.into_array();
        digest_chunk(&canon, &mut ctx, &mut prev_key, &mut digest)?;
    }
    Ok(digest)
}

fn digest_chunk(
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
            return Err(format!("compacted output violated sort order: {k} < {pk}").into());
        }
        *prev_key = Some(k);
        let row_pos = (digest.count + i) as u64;
        digest.key_xor ^= (k as u64).rotate_left((row_pos % 63) as u32);
        digest.seq_sum += i128::from(ss[i]);
        digest.metric_bits_xor ^= ms[i].to_bits().rotate_right((row_pos % 61) as u32);
        for &b in payloads.bytes_at(i).as_slice() {
            digest.payload_bytes_fnv ^= u64::from(b);
            digest.payload_bytes_fnv = digest.payload_bytes_fnv.wrapping_mul(0x0100_0000_01b3);
        }
    }
    digest.count += st.len();
    Ok(())
}
