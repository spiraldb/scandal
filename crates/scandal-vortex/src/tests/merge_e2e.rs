//! End-to-end Phase 3 `Merge` (LSM Compaction / Merge-on-Read) tests over $K$ real
//! sorted Vortex files (`LoserTree`, `PassthroughZone`, 2-stage winning-row late materialization).
//!
//! Exercises:
//! 1. **3-way sorted Vortex LSM compaction** across 10 zones (`5,120` rows) mixing 6 disjoint cold
//!    zones (`PassthroughZone` with **0 key I/O and 0 payload I/O**) and a 3-run connected
//!    overlapping hot-key cluster (`[5_000..6_024)`).
//! 2. **All 3 `DuplicateKeyPolicy` modes**:
//!    - `KeepAll` (exact `(key, stream_idx)` stable interleaving)
//!    - `LastWriteWins` (skips Stage-2 payload segment GETs & decode on superseded runs, asserting
//!      `skipped_payload_runs >= 1` and strictly fewer GETs/bytes than `KeepAll` and full `Scan`)
//!    - `Combine` under both `PayloadCombineMode::SumNumeric` (`SummingMergeTree` counter folding) and
//!      `PayloadCombineMode::LatestNonNull` (nullable partial-row MoR upserts).
//! 3. **Soundness guards**: `has_nulls == true` blocks unsafe `PassthroughZone` emission, and
//!    `SortDirection::Descending` + `String` sort keys merge accurately through `IoScheduler`.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::many_single_char_names,
    clippy::new_ret_no_self,
    clippy::panic,
    clippy::redundant_clone,
    clippy::tests_outside_test_module,
    clippy::type_complexity,
    clippy::unwrap_used,
    clippy::use_debug
)]

use std::collections::BTreeMap;
use std::future::poll_fn;
use std::ops::Range;
use std::sync::Arc;
use std::task::Poll;

use futures::TryStreamExt;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::session::DTypeSession;
use vortex_array::dtype::{DType, FieldNames, Nullability};
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::{BitBufferMut, BufferMut, ByteBuffer, ByteBufferMut};
use vortex_error::{VortexError, VortexResult, vortex_ensure, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_file::{
    OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings,
};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

use crate::{
    VortexCompositeMergeExt, VortexMergeExt, VortexPassthroughWriter, VortexPlanBuilder, VortexRun,
};
use scandal::host::MemoryObjectDriver;
use scandal::io::{
    ByteRead, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, PhysicalReadResult,
};
use scandal::kernel::{
    CompositeKeySpec, DuplicateKeyPolicy, NullsOrder, RowKey, SortDirection, SortKeyColumn,
    SortOrder,
};
use scandal::operator::merge::{
    Merge, MergeKey, MergeProgress, MergeState, MergeStats, PayloadCombineMode,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext, Plan};

const ZONE_ROWS: usize = 512;

fn make_vortex_session() -> VortexSession {
    let session = VortexSession::empty()
        .with::<DTypeSession>()
        .with::<ArraySession>()
        .with::<KernelSession>()
        .with::<LayoutSession>()
        .with::<ScalarFnSession>()
        .with::<StatsSession>()
        .with::<AggregateFnSession>()
        .with::<MemorySession>()
        .with::<RuntimeSession>();
    vortex_expr::initialize(&session);
    vortex_functions::initialize(&session);
    vortex_layout::initialize(&session);
    vortex_scan::initialize(&session);
    register_default_encodings(&session);
    session
}

fn write_vortex_zoned(
    session: &VortexSession,
    struct_arr: StructArray,
    zone_rows: usize,
) -> VortexResult<ByteBuffer> {
    let sess = session.clone();
    vx_block_on(|handle| async move {
        let sess = sess.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(zone_rows)
            .with_data_block_target_bytes(None)
            .build();
        let mut out = ByteBufferMut::empty();
        sess.write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, struct_arr.into_array().to_array_stream())
            .await?;
        Ok(out.freeze())
    })
}

#[derive(Copy, Clone, Debug, Default)]
struct PumpMetrics {
    gets: usize,
    bytes: u64,
}

fn pump_multi_object_scheduler(
    scheduler: &IoScheduler,
    objects: &FxHashMap<String, ByteBuffer>,
) -> PumpMetrics {
    let mut reads = Vec::new();
    scheduler.take_reads(usize::MAX, &mut reads);
    let mut m = PumpMetrics::default();

    for pr in reads {
        let Some(file_bytes) = objects.get(pr.identity.location.as_ref()) else {
            scheduler.complete(
                pr.id,
                Err(Arc::new(vortex_err!(
                    "unknown object {}",
                    pr.identity.location
                ))),
            );
            continue;
        };
        m.gets += 1;
        let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);
        let res: Result<PhysicalReadResult, Arc<VortexError>> = match pr.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                alignment,
            } => {
                m.bytes += u64::from(len);
                let s = usize::try_from(offset).unwrap_or(usize::MAX);
                let e = s.saturating_add(usize::try_from(len).unwrap_or(0));
                if e <= file_bytes.len() {
                    let sliced = file_bytes.slice(s..e).aligned(alignment);
                    Ok(PhysicalReadResult::new(
                        BufferHandle::new_host(sliced),
                        Some(total_len),
                    ))
                } else {
                    Err(Arc::new(vortex_err!("range {s}..{e} out of bounds")))
                }
            }
            ByteRead::Suffix { len_bytes: len } => {
                let take = usize::try_from(len).unwrap_or(0).min(file_bytes.len());
                m.bytes += u64::try_from(take).unwrap_or(0);
                let s = file_bytes.len() - take;
                let sliced = file_bytes
                    .slice(s..file_bytes.len())
                    .aligned(pr.read.alignment());
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(sliced),
                    Some(total_len),
                ))
            }
        };
        scheduler.complete(pr.id, res);
    }
    m
}

fn open_vortex_runs_on_shared_scheduler(
    session: &VortexSession,
    files: &[(String, ByteBuffer)],
) -> VortexResult<(
    Arc<IoScheduler>,
    FxHashMap<String, ByteBuffer>,
    Vec<VortexRun>,
    PumpMetrics,
)> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let mut obj_map = FxHashMap::default();
    let mut obj_ids: Vec<ObjectId> = Vec::new();

    for (name, bytes) in files {
        let sz = u64::try_from(bytes.len()).unwrap_or(0);
        // `coalesce: None` + tiny 512B initial footer read ensures data segments are NOT preloaded,
        // measuring exact key vs payload segment GETs and zero-I/O `PassthroughZone` savings!
        let oid = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named(name.clone()),
            64,
            None,
            Some(sz),
        ));
        obj_map.insert(name.clone(), bytes.clone());
        obj_ids.push(oid);
    }

    let mut open_pump = PumpMetrics::default();
    let mut runs = Vec::with_capacity(files.len());
    for oid in obj_ids {
        let scope = scheduler.scope();
        let mut io_sess = scope.session();
        let builder = VortexPlanBuilder::new(session.clone(), oid)
            .with_initial_read_size(512)
            .with_target_morsel_rows(None);
        let mut fut = Box::pin(async {
            let mut node_io = IoContext::new(&scope, &mut io_sess);
            builder.open_run(&mut node_io).await
        });
        let run = vx_block_on(|_h| async {
            loop {
                let maybe = poll_fn(|cx| match fut.as_mut().poll(cx) {
                    Poll::Ready(r) => Poll::Ready(Some(r)),
                    Poll::Pending => Poll::Ready(None),
                })
                .await;
                if let Some(res) = maybe {
                    return res;
                }
                let step_m = pump_multi_object_scheduler(&scheduler, &obj_map);
                open_pump.gets += step_m.gets;
                open_pump.bytes += step_m.bytes;
            }
        })?;
        runs.push(run);
    }

    Ok((scheduler, obj_map, runs, open_pump))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct LsmRow {
    key: i64,
    seq: i64,
    delta: i64,
    payload: Option<String>,
}

#[allow(deprecated)]
fn build_lsm_struct_array(rows: &[LsmRow], nullable_payload: bool) -> VortexResult<StructArray> {
    let n = rows.len();
    let mut keys = BufferMut::<i64>::with_capacity(n);
    let mut seqs = BufferMut::<i64>::with_capacity(n);
    let mut deltas = BufferMut::<i64>::with_capacity(n);
    let str_dt = DType::Utf8(if nullable_payload {
        Nullability::Nullable
    } else {
        Nullability::NonNullable
    });
    let mut payloads = VarBinViewBuilder::with_capacity(str_dt, n);

    for r in rows {
        keys.push(r.key);
        seqs.push(r.seq);
        deltas.push(r.delta);
        match &r.payload {
            Some(s) => payloads.append_value(s.as_bytes()),
            None => payloads.append_null(),
        }
    }

    let names: FieldNames = ["key", "seq", "delta", "payload"].into_iter().collect();
    let cols: Vec<ArrayRef> = vec![
        PrimitiveArray::new(keys.freeze(), Validity::NonNullable).into_array(),
        PrimitiveArray::new(seqs.freeze(), Validity::NonNullable).into_array(),
        PrimitiveArray::new(deltas.freeze(), Validity::NonNullable).into_array(),
        payloads.finish(),
    ];
    StructArray::try_new(names, cols, n, Validity::NonNullable)
}

fn decode_lsm_rows(arr: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<LsmRow>> {
    let st = arr.clone().execute::<StructArray>(ctx)?;
    let n = st.len();
    let k_prim = st
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let s_prim = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let d_prim = st
        .unmasked_field(2)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let p_arr = st.unmasked_field(3).clone();
    let p_mask = p_arr.validity()?.execute_mask(n, ctx)?;
    let p_vbv = p_arr.execute::<VarBinViewArray>(ctx)?;

    let k_slice = k_prim.as_slice::<i64>();
    let s_slice = s_prim.as_slice::<i64>();
    let d_slice = d_prim.as_slice::<i64>();
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let payload = if p_mask.value(i) {
            let b = p_vbv.bytes_at(i);
            Some(
                std::str::from_utf8(b.as_slice())
                    .map_err(|e| vortex_err!("{e}"))?
                    .to_owned(),
            )
        } else {
            None
        };
        out.push(LsmRow {
            key: k_slice[i],
            seq: s_slice[i],
            delta: d_slice[i],
            payload,
        });
    }
    Ok(out)
}

/// Scans a single `PassthroughZone` `(plan, source_row_range)` strictly in the test oracle harness
/// AFTER `Merge` completes so `Merge`'s own `PumpMetrics` remain 100% unpolluted!
fn materialize_passthrough_for_oracle(
    plan: Arc<Plan>,
    source_row_range: Range<u64>,
    scheduler: &Arc<IoScheduler>,
    objects: &FxHashMap<String, ByteBuffer>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<LsmRow>> {
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(plan.dtype()));
    let scan =
        Scan::open_with_scheduler(plan, request, Arc::clone(scheduler), ScanOrder::RowOrdered)?;
    let mut w = scan.worker();
    let mut all_rows = Vec::new();
    loop {
        match w.step()? {
            ScanWorkerProgress::Compute(work) => {
                w.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => all_rows.extend(decode_lsm_rows(&arr, ctx)?),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                let _ = pump_multi_object_scheduler(scheduler, objects);
            }
            ScanWorkerProgress::Done => break,
        }
    }
    let start = usize::try_from(source_row_range.start).unwrap_or(0);
    let end = usize::try_from(source_row_range.end).unwrap_or(all_rows.len());
    Ok(all_rows[start..end].to_vec())
}

enum EmittedSegment {
    Passthrough {
        source_idx: usize,
        plan: Arc<Plan>,
        source_row_range: Range<u64>,
    },
    MergedBatch(Vec<LsmRow>),
}

fn drive_merge_to_completion<K: MergeKey>(
    merge: &mut Merge<K>,
    scheduler: &Arc<IoScheduler>,
    objects: &FxHashMap<String, ByteBuffer>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<(Vec<EmittedSegment>, PumpMetrics, MergeStats)> {
    let mut segments = Vec::new();
    let mut merge_io = PumpMetrics::default();
    for _ in 0..4_096 {
        match merge.step()? {
            MergeProgress::Compute(work) => {
                merge.complete(work.execute())?;
                continue;
            }
            MergeProgress::PassthroughZone {
                source_idx,
                plan,
                source_row_range,
            } => {
                segments.push(EmittedSegment::Passthrough {
                    source_idx,
                    plan,
                    source_row_range,
                });
            }
            MergeProgress::Batch(arr) => {
                segments.push(EmittedSegment::MergedBatch(decode_lsm_rows(&arr, ctx)?));
            }
            MergeProgress::Yield => {}
            MergeProgress::Blocked(_) => {
                let step_m = pump_multi_object_scheduler(scheduler, objects);
                vortex_ensure!(
                    step_m.gets > 0,
                    "Merge returned Blocked(Waiter) with 0 queued PhysicalReads"
                );
                merge_io.gets += step_m.gets;
                merge_io.bytes += step_m.bytes;
            }
            MergeProgress::Done => {
                vortex_ensure!(
                    merge.state() == MergeState::Done,
                    "Expected MergeState::Done"
                );
                return Ok((segments, merge_io, merge.stats()));
            }
        }
    }
    Err(vortex_err!("Merge exceeded step budget"))
}

fn measure_full_3file_scan_io(
    session: &VortexSession,
    files: &[(String, ByteBuffer)],
) -> VortexResult<PumpMetrics> {
    let (scheduler, obj_map, runs, _open_m) = open_vortex_runs_on_shared_scheduler(session, files)?;
    let mut total = PumpMetrics::default();
    for vr in runs {
        let plan = vr.plan_on(&scheduler)?;
        let request = ScanRequest::new(None, scandal::plan::Emit::project_all(plan.dtype()));
        let scan = Scan::open_with_scheduler(
            plan,
            request,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?;
        let mut w = scan.worker();
        loop {
            match w.step()? {
                ScanWorkerProgress::Compute(work) => {
                    w.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(_) | ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    let m = pump_multi_object_scheduler(&scheduler, &obj_map);
                    total.gets += m.gets;
                    total.bytes += m.bytes;
                }
                ScanWorkerProgress::Done => break,
            }
        }
    }
    Ok(total)
}

#[test]
fn three_way_vortex_lsm_compaction_passthrough_and_policies() -> VortexResult<()> {
    let session = make_vortex_session();
    let mut ctx = session.create_execution_ctx();

    let make_zone = |base_key: i64, run_id: i64, nullable_even_on_run2: bool| -> Vec<LsmRow> {
        (0..ZONE_ROWS as i64)
            .map(|i| {
                let k = base_key + i;
                let payload = if nullable_even_on_run2 && run_id == 2 && k % 2 == 0 {
                    None
                } else {
                    // Wide 128B payload so skipping superseded/passthrough payloads saves major I/O!
                    Some(format!("run={run_id};key={k:06};blob={}", "X".repeat(104)))
                };
                LsmRow {
                    key: k,
                    seq: run_id * 1_000_000 + k,
                    delta: (run_id + 1) * 10,
                    payload,
                }
            })
            .collect()
    };

    // Run 0 (oldest, 4 zones = 2,048 rows):
    //   Z0 [0..512)       -> Passthrough #1
    //   Z1 [1000..1512)   -> Passthrough #2
    //   Z2 [5000..5512)   -> 100% overwritten by Run 2 Z0 in LastWriteWins!
    //   Z3 [10000..10512) -> Passthrough #5
    let mut run0_rows = Vec::new();
    for base in [0_i64, 1_000, 5_000, 10_000] {
        run0_rows.extend(make_zone(base, 0, true));
    }

    // Run 1 (middle, 3 zones = 1,536 rows):
    //   Z0 [3000..3512)   -> Passthrough #3
    //   Z1 [5256..5768)   -> Overlaps [5000..6024) cluster (half superseded by Run 2 Z0, half by Run 2 Z1!)
    //   Z2 [20000..20512) -> Passthrough #6
    let mut run1_rows = Vec::new();
    for base in [3_000_i64, 5_256, 20_000] {
        run1_rows.extend(make_zone(base, 1, true));
    }

    // Run 2 (newest, 3 zones = 1,536 rows):
    //   Z0 [5000..5512)   -> Overwrites all of Run 0 Z2 + [5256..5512) of Run 1 Z1!
    //   Z1 [5512..6024)   -> Overwrites [5512..5768) of Run 1 Z1!
    //   Z2 [30000..30512) -> Passthrough #7
    let mut run2_rows = Vec::new();
    for base in [5_000_i64, 5_512, 30_000] {
        run2_rows.extend(make_zone(base, 2, true));
    }

    let files = vec![
        (
            "lsm_run0.vortex".to_owned(),
            write_vortex_zoned(
                &session,
                build_lsm_struct_array(&run0_rows, true)?,
                ZONE_ROWS,
            )?,
        ),
        (
            "lsm_run1.vortex".to_owned(),
            write_vortex_zoned(
                &session,
                build_lsm_struct_array(&run1_rows, true)?,
                ZONE_ROWS,
            )?,
        ),
        (
            "lsm_run2.vortex".to_owned(),
            write_vortex_zoned(
                &session,
                build_lsm_struct_array(&run2_rows, true)?,
                ZONE_ROWS,
            )?,
        ),
    ];

    let full_scan_io = measure_full_3file_scan_io(&session, &files)?;

    // Build exact brute-force ground-truth oracles across all 3 runs!
    let all_tagged: Vec<(usize, &LsmRow)> = run0_rows
        .iter()
        .map(|r| (0usize, r))
        .chain(run1_rows.iter().map(|r| (1usize, r)))
        .chain(run2_rows.iter().map(|r| (2usize, r)))
        .collect();

    let mut oracle_keep_all: Vec<LsmRow> = {
        let mut v = all_tagged.clone();
        v.sort_by_key(|(s, r)| (r.key, *s));
        v.into_iter().map(|(_, r)| r.clone()).collect()
    };
    let _ = &mut oracle_keep_all;

    let mut by_key: BTreeMap<i64, Vec<(usize, &LsmRow)>> = BTreeMap::new();
    for (s, r) in &all_tagged {
        by_key.entry(r.key).or_default().push((*s, *r));
    }
    let oracle_lww: Vec<LsmRow> = by_key
        .values()
        .filter_map(|entries| {
            entries
                .iter()
                .max_by_key(|(s, _)| *s)
                .map(|(_, r)| (*r).clone())
        })
        .collect();
    let oracle_combine_sum: Vec<LsmRow> = by_key
        .iter()
        .map(|(&key, entries)| {
            let mut sorted = entries.clone();
            sorted.sort_by_key(|(s, _)| *s);
            let seq_sum: i64 = sorted.iter().map(|(_, r)| r.seq).sum();
            let delta_sum: i64 = sorted.iter().map(|(_, r)| r.delta).sum();
            let payload = sorted.iter().rev().find_map(|(_, r)| r.payload.clone());
            LsmRow {
                key,
                seq: seq_sum,
                delta: delta_sum,
                payload,
            }
        })
        .collect();
    let oracle_combine_latest: Vec<LsmRow> = by_key
        .iter()
        .map(|(&key, entries)| {
            let mut sorted = entries.clone();
            sorted.sort_by_key(|(s, _)| *s);
            let newest = sorted
                .last()
                .map(|(_, r)| *r)
                .ok_or_else(|| vortex_err!("empty"))?;
            let payload = sorted.iter().rev().find_map(|(_, r)| r.payload.clone());
            Ok(LsmRow {
                key,
                seq: newest.seq,
                delta: newest.delta,
                payload,
            })
        })
        .collect::<VortexResult<Vec<_>>>()?;

    let mut keep_all_io = PumpMetrics::default();

    for (label, duplicate_key_policy, payload_combine_mode, expected_rows) in [
        (
            "KeepAll",
            DuplicateKeyPolicy::KeepAll,
            PayloadCombineMode::SumNumeric,
            &oracle_keep_all,
        ),
        (
            "LastWriteWins",
            DuplicateKeyPolicy::LastWriteWins,
            PayloadCombineMode::SumNumeric,
            &oracle_lww,
        ),
        (
            "Combine(SumNumeric)",
            DuplicateKeyPolicy::Combine,
            PayloadCombineMode::SumNumeric,
            &oracle_combine_sum,
        ),
        (
            "Combine(LatestNonNull)",
            DuplicateKeyPolicy::Combine,
            PayloadCombineMode::LatestNonNull,
            &oracle_combine_latest,
        ),
    ] {
        let (scheduler, obj_map, runs, _open_m) =
            open_vortex_runs_on_shared_scheduler(&session, &files)?;
        let mut merge = Merge::<i64>::builder_vortex_runs(
            runs,
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            duplicate_key_policy,
            Arc::clone(&scheduler),
        )?
        .with_payload_combine_mode(payload_combine_mode)
        .start()?;

        let (segments, io_m, stats) =
            drive_merge_to_completion(&mut merge, &scheduler, &obj_map, &mut ctx)?;

        eprintln!(
            "[merge_e2e] {label:<22} | passthrough_zones={}/10 ({} rows) | merged_windows={} ({} rows, superseded={}, combined_groups={}, skipped_payload_runs={}) | merge_gets={}/{} ({:.2}x fewer) | merge_bytes={}/{} ({:.2}x fewer)",
            stats.passthrough_zones,
            stats.passthrough_rows,
            stats.merged_windows,
            stats.rows_emitted,
            stats.superseded_rows,
            stats.combined_groups,
            stats.skipped_payload_runs,
            io_m.gets,
            full_scan_io.gets,
            (full_scan_io.gets as f64) / (io_m.gets.max(1) as f64),
            io_m.bytes,
            full_scan_io.bytes,
            (full_scan_io.bytes as f64) / (io_m.bytes.max(1) as f64),
        );

        // 1. Verify exact 6/10 non-overlapping zones (`3,072` rows) emitted as zero-decode `PassthroughZone`
        //    in strict global sorted sequence around the single merged `[5000..6024)` cluster!
        vortex_ensure!(
            stats.passthrough_zones == 6 && stats.passthrough_rows == 3_072,
            "{label}: expected 6 passthrough zones (3,072 rows), got {} ({})",
            stats.passthrough_zones,
            stats.passthrough_rows
        );
        vortex_ensure!(
            stats.merged_windows == 1,
            "{label}: expected 1 connected overlapping window, got {}",
            stats.merged_windows
        );
        vortex_ensure!(
            segments.len() == 7
                && matches!(
                    segments[0],
                    EmittedSegment::Passthrough { source_idx: 0, .. }
                )
                && matches!(
                    segments[1],
                    EmittedSegment::Passthrough { source_idx: 0, .. }
                )
                && matches!(
                    segments[2],
                    EmittedSegment::Passthrough { source_idx: 1, .. }
                )
                && matches!(segments[3], EmittedSegment::MergedBatch(_))
                && matches!(
                    segments[4],
                    EmittedSegment::Passthrough { source_idx: 0, .. }
                )
                && matches!(
                    segments[5],
                    EmittedSegment::Passthrough { source_idx: 1, .. }
                )
                && matches!(
                    segments[6],
                    EmittedSegment::Passthrough { source_idx: 2, .. }
                ),
            "{label}: unexpected PassthroughZone / MergedBatch emission sequence"
        );

        if duplicate_key_policy == DuplicateKeyPolicy::KeepAll {
            keep_all_io = io_m;
        }
        if duplicate_key_policy == DuplicateKeyPolicy::LastWriteWins {
            // Run 0 Zone 2 (`[5000..5512)`) AND Run 1 Zone 1 (`[5256..5768)`) are 100% overwritten
            // by Run 2 (`[5000..6024)`), so BOTH older runs skip 100% of Stage-2 payload I/O!
            vortex_ensure!(
                stats.superseded_rows == 1_024 && stats.skipped_payload_runs == 2,
                "LastWriteWins expected 1,024 superseded rows and 2 skipped payload runs, got superseded={}, skipped_runs={}",
                stats.superseded_rows,
                stats.skipped_payload_runs
            );
            vortex_ensure!(
                io_m.gets < keep_all_io.gets && io_m.bytes < keep_all_io.bytes,
                "LastWriteWins must perform strictly fewer GETs/bytes than KeepAll: lww={io_m:?} vs keep_all={keep_all_io:?}"
            );
            vortex_ensure!(
                io_m.gets * 2 < full_scan_io.gets && io_m.bytes * 2 < full_scan_io.bytes,
                "LastWriteWins + PassthroughZone must cut GETs & bytes >2x vs full scan: lww={io_m:?} vs full={full_scan_io:?}"
            );
        }
        if duplicate_key_policy == DuplicateKeyPolicy::Combine {
            vortex_ensure!(
                stats.combined_groups == 768,
                "{label}: expected 768 multi-run combined key groups (512 + 256), got {}",
                stats.combined_groups
            );
        }

        // 2. Reconstruct complete logical output (expanding PassthroughZones in oracle harness)
        //    and assert 100% row-for-row, column-for-column parity!
        let mut actual_all = Vec::with_capacity(expected_rows.len());
        for seg in segments {
            match seg {
                EmittedSegment::Passthrough {
                    plan,
                    source_row_range,
                    ..
                } => {
                    actual_all.extend(materialize_passthrough_for_oracle(
                        plan,
                        source_row_range,
                        &scheduler,
                        &obj_map,
                        &mut ctx,
                    )?);
                }
                EmittedSegment::MergedBatch(rows) => actual_all.extend(rows),
            }
        }
        vortex_ensure!(
            actual_all == *expected_rows,
            "{label}: compacted output mismatch against brute-force oracle (len {} vs {})",
            actual_all.len(),
            expected_rows.len()
        );
    }

    Ok(())
}

#[test]
fn merge_nullable_keys_guard_passthrough_and_descending_strings() -> VortexResult<()> {
    let session = make_vortex_session();
    let mut ctx = session.create_execution_ctx();

    // 1. Soundness guard: a zone with `has_nulls == true` MUST NOT emit `PassthroughZone` even when
    //    its non-null `[min..=max]` (`[0..99]`) is strictly `<` Run 1's `[500..599]`, because under
    //    `NullsOrder::Last` those nulls sort AFTER `599`!
    let mut k0 = BufferMut::<i64>::with_capacity(64);
    let mut v0 = BitBufferMut::with_capacity(64);
    for i in 0..64_i64 {
        if i < 60 {
            k0.push(i);
            v0.append(true);
        } else {
            k0.push(0);
            v0.append(false);
        }
    }
    let names_null: FieldNames = ["k", "v"].into_iter().collect();
    let st0 = StructArray::try_new(
        names_null.clone(),
        vec![
            PrimitiveArray::new(k0.freeze(), Validity::from(v0.freeze())).into_array(),
            PrimitiveArray::from_iter(0..64_i64).into_array(),
        ],
        64,
        Validity::NonNullable,
    )?;
    let st1 = StructArray::try_new(
        names_null,
        vec![
            PrimitiveArray::new(
                BufferMut::<i64>::from_iter(500..564_i64).freeze(),
                Validity::AllValid,
            )
            .into_array(),
            PrimitiveArray::from_iter(1000..1064_i64).into_array(),
        ],
        64,
        Validity::NonNullable,
    )?;

    let null_files = vec![
        (
            "null_r0.vortex".to_owned(),
            write_vortex_zoned(&session, st0, 64)?,
        ),
        (
            "null_r1.vortex".to_owned(),
            write_vortex_zoned(&session, st1, 64)?,
        ),
    ];
    let (sched_n, map_n, runs_n, _) = open_vortex_runs_on_shared_scheduler(&session, &null_files)?;
    let mut merge_n = Merge::<i64>::builder_vortex_runs(
        runs_n,
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(), // NullsOrder::Last!
        DuplicateKeyPolicy::KeepAll,
        Arc::clone(&sched_n),
    )?
    .start()?;
    let mut out_keys: Vec<Option<i64>> = Vec::new();
    loop {
        match merge_n.step()? {
            MergeProgress::Compute(work) => {
                merge_n.complete(work.execute())?;
                continue;
            }
            MergeProgress::PassthroughZone { .. } => {
                return Err(vortex_err!(
                    "Zone with has_nulls=true must NEVER emit PassthroughZone!"
                ));
            }
            MergeProgress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut ctx)?;
                out_keys.extend(<i64 as MergeKey>::extract_column(
                    st.unmasked_field(0),
                    &mut ctx,
                )?);
            }
            MergeProgress::Yield => {}
            MergeProgress::Blocked(_) => {
                let _ = pump_multi_object_scheduler(&sched_n, &map_n);
            }
            MergeProgress::Done => break,
        }
    }
    vortex_ensure!(
        merge_n.stats().passthrough_zones == 0 && out_keys.len() == 128,
        "Expected 0 passthrough zones and 128 merged rows"
    );
    // Verify the 4 NULLs from Run 0 sorted AFTER Run 1's `563` (`NullsOrder::Last`)!
    vortex_ensure!(
        out_keys[..60].iter().all(Option::is_some)
            && out_keys[60..124].iter().all(Option::is_some)
            && out_keys[124..].iter().all(Option::is_none),
        "NULL sort keys must order last under SortOrder::ascending_sql()"
    );

    // 2. Descending String sort keys across 2 multi-zone Vortex runs (`PassthroughZone` + `LastWriteWins`)!
    #[allow(deprecated)]
    let build_desc_str_run = |keys: &[String], tag: i64| -> VortexResult<StructArray> {
        let mut kb =
            VarBinViewBuilder::with_capacity(DType::Utf8(Nullability::NonNullable), keys.len());
        for s in keys {
            kb.append_value(s.as_bytes());
        }
        let names: FieldNames = ["skey", "tag"].into_iter().collect();
        StructArray::try_new(
            names,
            vec![
                kb.finish(),
                PrimitiveArray::from_iter(vec![tag; keys.len()]).into_array(),
            ],
            keys.len(),
            Validity::NonNullable,
        )
    };

    // Descending order: `"z_..."` comes FIRST, `"a_..."` comes LAST!
    let r0_keys: Vec<String> = (0..64)
        .rev()
        .map(|i| format!("z_high_{i:03}")) // Disjoint descending prefix -> Passthrough!
        .chain((0..64).rev().map(|i| format!("m_mid_{i:03}"))) // Overlaps r1!
        .collect();
    let r1_keys: Vec<String> = (32..96)
        .rev()
        .map(|i| format!("m_mid_{i:03}"))
        .chain((0..64).rev().map(|i| format!("a_low_{i:03}"))) // Disjoint descending tail -> Passthrough!
        .collect();

    let desc_files = vec![
        (
            "desc_r0.vortex".to_owned(),
            write_vortex_zoned(&session, build_desc_str_run(&r0_keys, 10)?, 64)?,
        ),
        (
            "desc_r1.vortex".to_owned(),
            write_vortex_zoned(&session, build_desc_str_run(&r1_keys, 20)?, 64)?,
        ),
    ];
    let desc_order = SortOrder {
        direction: SortDirection::Descending,
        nulls: NullsOrder::Last,
        ..SortOrder::ascending_sql()
    };
    let (sched_d, map_d, runs_d, _) = open_vortex_runs_on_shared_scheduler(&session, &desc_files)?;
    let mut merge_d = Merge::<String>::builder_vortex_runs(
        runs_d,
        FieldOrdinal(0),
        ColumnSelection::all(),
        desc_order,
        DuplicateKeyPolicy::LastWriteWins,
        Arc::clone(&sched_d),
    )?
    .start()?;

    let mut passthrough_cnt = 0usize;
    let mut merged_rows = 0usize;
    loop {
        match merge_d.step()? {
            MergeProgress::Compute(work) => {
                merge_d.complete(work.execute())?;
                continue;
            }
            MergeProgress::PassthroughZone {
                source_row_range, ..
            } => {
                passthrough_cnt += 1;
                vortex_ensure!(
                    source_row_range.end - source_row_range.start == 64,
                    "Expected 64-row zone"
                );
            }
            MergeProgress::Batch(arr) => {
                merged_rows += arr.len();
            }
            MergeProgress::Yield => {}
            MergeProgress::Blocked(_) => {
                let _ = pump_multi_object_scheduler(&sched_d, &map_d);
            }
            MergeProgress::Done => break,
        }
    }
    // 2 disjoint zones (`z_high_*` and `a_low_*`, 128 rows) passthrough; 96 unique `m_mid_*` keys merged (`32` superseded)!
    vortex_ensure!(
        passthrough_cnt == 2 && merged_rows == 96 && merge_d.stats().superseded_rows == 32,
        "Descending String merge mismatch: passthrough={passthrough_cnt}, merged_rows={merged_rows}, superseded={}",
        merge_d.stats().superseded_rows
    );

    Ok(())
}

#[test]
fn partial_superseded_window_skips_dead_chunk_payload_io_and_filters_live_chunk() -> VortexResult<()>
{
    let session = make_vortex_session();
    let mut ctx = session.create_execution_ctx();

    // Run 0 (older) has 2 adjacent overlapping zones (`[0..512)` keys `0..512`, and `[512..1024)` keys `512..1024`).
    // Run 1 (newer) overwrites ALL of `[0..512)` (`0..512`) plus ONLY even keys in `[512..1024)`!
    // Therefore inside the single `[0..1024)` overlapping cluster:
    // - Run 0's first chunk (`[0..512)`) has 0 winning rows -> its 3 payload segments MUST NOT be fetched!
    // - Run 0's second chunk (`[512..1024)`) decodes ONLY the 256 odd surviving rows!
    let r0: Vec<LsmRow> = (0..1024_i64)
        .map(|k| LsmRow {
            key: k,
            seq: 1_000 + k,
            delta: k * 3,
            payload: Some(format!("old-{k:04}-{}", "A".repeat(96))),
        })
        .collect();
    let r1: Vec<LsmRow> = (0..512_i64)
        .chain((512..1024_i64).step_by(2))
        .map(|k| LsmRow {
            key: k,
            seq: 2_000 + k,
            delta: k * 5,
            payload: Some(format!("new-{k:04}-{}", "B".repeat(96))),
        })
        .collect();

    let files = vec![
        (
            "part_r0.vortex".to_owned(),
            write_vortex_zoned(&session, build_lsm_struct_array(&r0, false)?, ZONE_ROWS)?,
        ),
        (
            "part_r1.vortex".to_owned(),
            write_vortex_zoned(&session, build_lsm_struct_array(&r1, false)?, ZONE_ROWS)?,
        ),
    ];

    let (sched_ka, map_ka, runs_ka, _) = open_vortex_runs_on_shared_scheduler(&session, &files)?;
    let mut merge_ka = Merge::<i64>::builder_vortex_runs(
        runs_ka,
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        DuplicateKeyPolicy::KeepAll,
        Arc::clone(&sched_ka),
    )?
    .start()?;
    let (_, io_ka, _) = drive_merge_to_completion(&mut merge_ka, &sched_ka, &map_ka, &mut ctx)?;

    let (sched_lww, map_lww, runs_lww, _) = open_vortex_runs_on_shared_scheduler(&session, &files)?;
    let mut merge_lww = Merge::<i64>::builder_vortex_runs(
        runs_lww,
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        DuplicateKeyPolicy::LastWriteWins,
        Arc::clone(&sched_lww),
    )?
    .start()?;
    let (segs_lww, io_lww, stats_lww) =
        drive_merge_to_completion(&mut merge_lww, &sched_lww, &map_lww, &mut ctx)?;

    // Run 0 chunk 0's 3 payload column segments (`seq`, `delta`, `payload`) were completely skipped!
    eprintln!(
        "[merge_e2e] PartialWindow          | keep_all=({} GETs, {} B) vs lww=({} GETs, {} B) | superseded={} | emitted={}",
        io_ka.gets,
        io_ka.bytes,
        io_lww.gets,
        io_lww.bytes,
        stats_lww.superseded_rows,
        stats_lww.rows_emitted,
    );
    vortex_ensure!(
        io_ka.gets - io_lww.gets == 3 && io_lww.bytes < io_ka.bytes,
        "Expected exact 3 skipped payload GETs on dead chunk 0: lww={io_lww:?} vs keep_all={io_ka:?}"
    );
    vortex_ensure!(
        stats_lww.superseded_rows == 768 && stats_lww.rows_emitted == 1024,
        "Expected 768 superseded rows (512 + 256) and 1024 emitted rows, got {stats_lww:?}"
    );

    let mut actual = Vec::new();
    for seg in segs_lww {
        if let EmittedSegment::MergedBatch(b) = seg {
            actual.extend(b);
        }
    }
    vortex_ensure!(actual.len() == 1024, "Expected 1024 merged rows");
    for (idx, row) in actual.iter().enumerate() {
        let k = idx as i64;
        let expected_seq = if k < 512 || k % 2 == 0 {
            2_000 + k
        } else {
            1_000 + k
        };
        vortex_ensure!(
            row.key == k && row.seq == expected_seq,
            "Mismatch at key {k}: got {row:?}"
        );
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CompositeLsmRow {
    tenant_id: Option<String>,
    ts: Option<i64>,
    seq: Option<i64>,
    amount_cents: i64,
    payload: Option<String>,
}

fn cmp_composite_oracle(a: &CompositeLsmRow, b: &CompositeLsmRow) -> std::cmp::Ordering {
    // `(tenant_id ASC NULLS LAST, ts DESC NULLS FIRST, seq ASC NULLS LAST)`
    use std::cmp::Ordering;
    let c0 = match (&a.tenant_id, &b.tenant_id) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater, // NULLS LAST
        (Some(_), None) => Ordering::Less,
        (Some(sa), Some(sb)) => sa.cmp(sb), // ASC
    };
    if c0 != Ordering::Equal {
        return c0;
    }
    let c1 = match (a.ts, b.ts) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less, // NULLS FIRST
        (Some(_), None) => Ordering::Greater,
        (Some(ta), Some(tb)) => tb.cmp(&ta), // DESC!
    };
    if c1 != Ordering::Equal {
        return c1;
    }
    match (a.seq, b.seq) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater, // NULLS LAST
        (Some(_), None) => Ordering::Less,
        (Some(qa), Some(qb)) => qa.cmp(&qb), // ASC
    }
}

fn build_composite_struct_array(rows: &[CompositeLsmRow]) -> VortexResult<StructArray> {
    use vortex_array::arrays::DecimalArray;
    use vortex_array::dtype::DecimalDType;

    let dec_dtype = DecimalDType::new(14, 2);
    let tenant_arr = VarBinViewArray::from_iter(
        rows.iter().map(|r| r.tenant_id.as_deref()),
        DType::Utf8(Nullability::Nullable),
    )
    .into_array();
    let ts_arr = PrimitiveArray::from_option_iter(rows.iter().map(|r| r.ts)).into_array();
    let seq_arr = PrimitiveArray::from_option_iter(rows.iter().map(|r| r.seq)).into_array();
    let amt_arr =
        DecimalArray::from_iter(rows.iter().map(|r| r.amount_cents), dec_dtype).into_array();
    let payload_arr = VarBinViewArray::from_iter(
        rows.iter().map(|r| r.payload.as_deref()),
        DType::Utf8(Nullability::Nullable),
    )
    .into_array();

    StructArray::try_new(
        FieldNames::from(["tenant_id", "ts", "seq", "amount", "payload"]),
        vec![tenant_arr, ts_arr, seq_arr, amt_arr, payload_arr],
        rows.len(),
        Validity::NonNullable,
    )
}

fn decode_composite_rows(
    arr: &ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<CompositeLsmRow>> {
    use vortex_array::arrays::DecimalArray;
    use vortex_array::arrays::decimal::DecimalArrayExt;

    let st = arr.clone().execute::<StructArray>(ctx)?;
    let n = st.len();
    let t_col = st.unmasked_field(0).clone();
    let t_mask = t_col.validity()?.execute_mask(n, ctx)?;
    let t_vbv = t_col.execute::<VarBinViewArray>(ctx)?;

    let ts_col = st.unmasked_field(1).clone();
    let ts_mask = ts_col.validity()?.execute_mask(n, ctx)?;
    let ts_prim = ts_col.execute::<PrimitiveArray>(ctx)?;
    let ts_sl = ts_prim.as_slice::<i64>();

    let seq_col = st.unmasked_field(2).clone();
    let seq_mask = seq_col.validity()?.execute_mask(n, ctx)?;
    let seq_prim = seq_col.execute::<PrimitiveArray>(ctx)?;
    let seq_sl = seq_prim.as_slice::<i64>();

    let amt_dec = st.unmasked_field(3).clone().execute::<DecimalArray>(ctx)?;
    let amt_buf = amt_dec.buffer::<i64>();
    let amt_sl = amt_buf.as_slice();

    let p_col = st.unmasked_field(4).clone();
    let p_mask = p_col.validity()?.execute_mask(n, ctx)?;
    let p_vbv = p_col.execute::<VarBinViewArray>(ctx)?;

    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let tenant_id = if t_mask.value(i) {
            Some(
                std::str::from_utf8(t_vbv.bytes_at(i).as_slice())
                    .map_err(|e| vortex_err!("{e}"))?
                    .to_owned(),
            )
        } else {
            None
        };
        let ts = ts_mask.value(i).then(|| ts_sl[i]);
        let seq = seq_mask.value(i).then(|| seq_sl[i]);
        let payload = if p_mask.value(i) {
            Some(
                std::str::from_utf8(p_vbv.bytes_at(i).as_slice())
                    .map_err(|e| vortex_err!("{e}"))?
                    .to_owned(),
            )
        } else {
            None
        };
        out.push(CompositeLsmRow {
            tenant_id,
            ts,
            seq,
            amount_cents: amt_sl[i],
            payload,
        });
    }
    Ok(out)
}

#[test]
fn composite_vortex_row_merge_policies_mixed_nulls_and_passthrough_soundness() -> VortexResult<()> {
    let session = make_vortex_session();
    let mut ctx = session.create_execution_ctx();
    let zone_rows = 64usize;

    let key_spec = CompositeKeySpec::try_new([
        SortKeyColumn::ascending(FieldOrdinal(0)).with_nulls(NullsOrder::Last),
        SortKeyColumn::descending(FieldOrdinal(1)).with_nulls(NullsOrder::First),
        SortKeyColumn::ascending(FieldOrdinal(2)).with_nulls(NullsOrder::Last),
    ])?;

    // Design 3 sorted runs (`zone_rows = 64`) specifically testing EVERY composite edge case:
    // - Run 0 Zone 0: `tenant_id = "00_cold_a"` (64 rows) -> strictly disjoint leading key -> MUST emit `PassthroughZone`!
    // - Run 0 Zone 1: `tenant_id = "10_tie"` with `ts` in `[199..=136]` (DESC!)
    // - Run 1 Zone 0: `tenant_id = "10_tie"` with `ts` in `[300..=237]` (DESC!)
    //   CRITICAL SOUNDNESS TRAP: Run 0 Zone 1 and Run 1 Zone 0 have DISJOINT secondary keys (`ts`),
    //   and Run 0 is stream 0 while Run 1 is stream 1, EXCEPT in `ts DESC` order Run 1's `ts=300..237`
    //   sorts BEFORE Run 0's `ts=199..136`! Because leading key `"10_tie"` ties across both zones,
    //   `PassthroughZone` MUST NOT prematurely emit Run 0 Zone 1 before Run 1 Zone 0!
    // - Overlapping hot window (`tenant_id = "20_hot"` + trailing `tenant_id = NULL` with mixed
    //   `ts = NULL` (`NULLS FIRST`) and `seq = NULL` (`NULLS LAST`)) across all 3 runs with
    //   duplicate composite keys so `KeepAll`, `LastWriteWins`, and `Combine` (`Decimal` sum + `LatestNonNull` payload)
    //   are all differentially verified!
    // - Run 2 Zone 2: `tenant_id = "90_cold_z"` (64 rows, non-null) -> strictly after `"20_hot"` and BEFORE
    //   Run 0/1's `NULL` tenant (`NULLS LAST`) -> wait: Run 0 & 1 have `NULL` in their final zone, so
    //   let's place `"90_cold_z"` BEFORE any `NULL` zone, and give Run 2 a disjoint `"05_cold_b"` zone too!

    let mut r0 = Vec::new();
    // Run 0 Zone 0 (64 rows): disjoint `"00_cold_a"` -> PassthroughZone!
    for i in 0..64_i64 {
        r0.push(CompositeLsmRow {
            tenant_id: Some("00_cold_a".to_owned()),
            ts: Some(1_000 - i),
            seq: Some(i),
            amount_cents: 100 + i,
            payload: Some(format!("r0-cold-{i}")),
        });
    }
    // Run 0 Zone 1 (64 rows): `"10_tie"` with `ts = 199..=136` (sorts AFTER Run 1's `ts = 300..=237`!)
    for i in 0..64_i64 {
        r0.push(CompositeLsmRow {
            tenant_id: Some("10_tie".to_owned()),
            ts: Some(199 - i),
            seq: Some(1),
            amount_cents: 500,
            payload: Some(format!("r0-tie-{i}")),
        });
    }
    // Run 0 Zone 2 (64 rows): `"20_hot"` + trailing `tenant_id = NULL` (`NULLS LAST`)
    for i in 0..48_i64 {
        r0.push(CompositeLsmRow {
            tenant_id: Some("20_hot".to_owned()),
            ts: if i < 4 { None } else { Some(500 - i * 2) },
            seq: if i % 7 == 0 { None } else { Some(i % 3) },
            amount_cents: 1_000 + i * 10,
            payload: Some(format!("r0-hot-{i}")),
        });
    }
    for i in 0..16_i64 {
        r0.push(CompositeLsmRow {
            tenant_id: None,
            ts: if i < 2 { None } else { Some(100 - i) },
            seq: Some(i),
            amount_cents: 50,
            payload: Some(format!("r0-nulltenant-{i}")),
        });
    }
    r0.sort_by(cmp_composite_oracle);

    let mut r1 = Vec::new();
    // Run 1 Zone 0 (64 rows): `"10_tie"` with `ts = 300..=237` (disjoint secondary key, tying leading key!)
    for i in 0..64_i64 {
        r1.push(CompositeLsmRow {
            tenant_id: Some("10_tie".to_owned()),
            ts: Some(300 - i),
            seq: Some(1),
            amount_cents: 700,
            payload: Some(format!("r1-tie-{i}")),
        });
    }
    // Run 1 Zone 1 (64 rows): `"20_hot"` + `tenant_id = NULL` overlapping Run 0 Zone 2!
    for i in 0..48_i64 {
        r1.push(CompositeLsmRow {
            tenant_id: Some("20_hot".to_owned()),
            ts: if i < 4 { None } else { Some(500 - i * 2) },
            seq: if i % 7 == 0 { None } else { Some(i % 3) },
            amount_cents: 2_000 + i * 10,
            payload: if i % 2 == 0 {
                None // partial-row NULL in newer run to exercise `LatestNonNull`!
            } else {
                Some(format!("r1-hot-{i}"))
            },
        });
    }
    for i in 0..16_i64 {
        r1.push(CompositeLsmRow {
            tenant_id: None,
            ts: if i < 2 { None } else { Some(100 - i) },
            seq: Some(i),
            amount_cents: 75,
            payload: Some(format!("r1-nulltenant-{i}")),
        });
    }
    r1.sort_by(cmp_composite_oracle);

    let mut r2 = Vec::new();
    // Run 2 Zone 0 (64 rows): disjoint `"05_cold_b"` -> PassthroughZone!
    for i in 0..64_i64 {
        r2.push(CompositeLsmRow {
            tenant_id: Some("05_cold_b".to_owned()),
            ts: Some(9_000 - i),
            seq: Some(0),
            amount_cents: 300 + i,
            payload: Some(format!("r2-coldb-{i}")),
        });
    }
    // Run 2 Zone 1 (64 rows): `"20_hot"` overlapping Run 0 & Run 1 (every even index collides!)
    for i in 0..64_i64 {
        r2.push(CompositeLsmRow {
            tenant_id: Some("20_hot".to_owned()),
            ts: if i < 2 { None } else { Some(500 - i * 4) },
            seq: if (i * 2) % 7 == 0 && i < 24 {
                None
            } else {
                Some((i * 2) % 3)
            },
            amount_cents: 4_000 + i,
            payload: Some(format!("r2-hot-{i}")),
        });
    }
    r2.sort_by(cmp_composite_oracle);

    // Ensure within each run, keys are unique so LWW/Combine within-run assumption holds!
    let dedup_run = |mut v: Vec<CompositeLsmRow>| {
        v.sort_by(cmp_composite_oracle);
        let mut unique = Vec::with_capacity(v.len());
        for (idx, mut row) in v.into_iter().enumerate() {
            if unique
                .last()
                .is_some_and(|prev| cmp_composite_oracle(prev, &row) == std::cmp::Ordering::Equal)
            {
                row.seq = Some(10_000 + idx as i64);
            }
            unique.push(row);
        }
        unique.sort_by(cmp_composite_oracle);
        unique
    };
    // Keep exact 64-row zone boundaries for `"00_cold_a"`, `"05_cold_b"`, and `"10_tie"`!
    let r0 = {
        let mut z0 = r0[0..64].to_vec();
        let mut z1 = r0[64..128].to_vec();
        let mut z2 = dedup_run(r0[128..].to_vec());
        z0.append(&mut z1);
        z0.append(&mut z2);
        z0
    };
    let r1 = {
        let mut z0 = r1[0..64].to_vec();
        let mut z1 = dedup_run(r1[64..].to_vec());
        z0.append(&mut z1);
        z0
    };
    let r2 = {
        let mut z0 = r2[0..64].to_vec();
        let mut z1 = dedup_run(r2[64..].to_vec());
        z0.append(&mut z1);
        z0
    };

    let files = vec![
        (
            "comp_r0.vortex".to_owned(),
            write_vortex_zoned(&session, build_composite_struct_array(&r0)?, zone_rows)?,
        ),
        (
            "comp_r1.vortex".to_owned(),
            write_vortex_zoned(&session, build_composite_struct_array(&r1)?, zone_rows)?,
        ),
        (
            "comp_r2.vortex".to_owned(),
            write_vortex_zoned(&session, build_composite_struct_array(&r2)?, zone_rows)?,
        ),
    ];

    let build_oracle = |duplicate_key_policy: DuplicateKeyPolicy,
                        payload_combine_mode: PayloadCombineMode|
     -> Vec<CompositeLsmRow> {
        let all_runs = [&r0, &r1, &r2];
        let mut tagged: Vec<(usize, CompositeLsmRow)> = Vec::new();
        for (s_idx, run) in all_runs.iter().enumerate() {
            for row in *run {
                tagged.push((s_idx, row.clone()));
            }
        }
        tagged.sort_by(|(sa, ra), (sb, rb)| cmp_composite_oracle(ra, rb).then_with(|| sa.cmp(sb)));

        match duplicate_key_policy {
            DuplicateKeyPolicy::KeepAll => tagged.into_iter().map(|(_, r)| r).collect(),
            DuplicateKeyPolicy::LastWriteWins => {
                let mut out: Vec<CompositeLsmRow> = Vec::new();
                for (_, row) in tagged {
                    if let Some(last) = out.last_mut()
                        && cmp_composite_oracle(last, &row) == std::cmp::Ordering::Equal
                    {
                        *last = row;
                    } else {
                        out.push(row);
                    }
                }
                out
            }
            DuplicateKeyPolicy::Combine => {
                let mut out: Vec<CompositeLsmRow> = Vec::new();
                for (_, row) in tagged {
                    if let Some(last) = out.last_mut()
                        && cmp_composite_oracle(last, &row) == std::cmp::Ordering::Equal
                    {
                        match payload_combine_mode {
                            PayloadCombineMode::SumNumeric => {
                                last.amount_cents += row.amount_cents;
                                if row.payload.is_some() {
                                    last.payload = row.payload;
                                }
                            }
                            PayloadCombineMode::LatestNonNull => {
                                last.amount_cents = row.amount_cents;
                                if row.payload.is_some() {
                                    last.payload = row.payload;
                                }
                            }
                        }
                    } else {
                        out.push(row);
                    }
                }
                out
            }
        }
    };

    for (duplicate_key_policy, payload_combine_mode) in [
        (DuplicateKeyPolicy::KeepAll, PayloadCombineMode::SumNumeric),
        (
            DuplicateKeyPolicy::LastWriteWins,
            PayloadCombineMode::SumNumeric,
        ),
        (DuplicateKeyPolicy::Combine, PayloadCombineMode::SumNumeric),
        (
            DuplicateKeyPolicy::Combine,
            PayloadCombineMode::LatestNonNull,
        ),
    ] {
        let (sched, obj_map, runs, _) = open_vortex_runs_on_shared_scheduler(&session, &files)?;
        let dtype = runs[0].footer().dtype().clone();

        let mut merge = Merge::<RowKey>::builder_vortex_composite_runs(
            runs.clone(),
            key_spec.clone(),
            ColumnSelection::all(),
            duplicate_key_policy,
            Arc::clone(&sched),
        )?
        .with_payload_combine_mode(payload_combine_mode)
        .start()?;

        let mem_driver = MemoryObjectDriver::new();
        for (i, (_, buf)) in files.iter().enumerate() {
            mem_driver.insert(
                runs[i].object_id(),
                bytes::Bytes::copy_from_slice(buf.as_slice()),
            );
        }

        let writer = VortexPassthroughWriter::try_with_zone_block_rows(
            session.clone(),
            runs,
            dtype,
            zone_rows,
        )?;
        let temp_file = tempfile::NamedTempFile::new().map_err(|e| vortex_err!("{e}"))?;
        let out_path = temp_file.path().to_path_buf();

        let res = vx_block_on(|handle| {
            let sess = session.clone().with_handle(handle);
            let _ = sess;
            let out_p = out_path.clone();
            async move {
                let mut out_buf = ByteBufferMut::empty();
                let res = writer
                    .compact(&mut merge, &mem_driver, &mut out_buf)
                    .await?;
                std::fs::write(&out_p, out_buf.freeze().as_slice())
                    .map_err(|e| vortex_err!("{e}"))?;
                Ok::<_, VortexError>(res)
            }
        })?;
        let _ = &obj_map;

        // Exactly the 2 disjoint leading-key zones (`"00_cold_a"` and `"05_cold_b"`) MUST be
        // emitted as zero-decode `PassthroughZone`s, while `"10_tie"` (tying leading key with
        // inverted `ts DESC` secondary order!) MUST be merged!
        vortex_ensure!(
            res.write_stats.passthrough_zones == 2 && res.write_stats.passthrough_bytes_copied > 0,
            "[{duplicate_key_policy:?}/{payload_combine_mode:?}] expected exactly 2 composite PassthroughZones, got {:?}",
            res.write_stats
        );

        let compacted_rows = vx_block_on(|handle| {
            let sess = session.clone().with_handle(handle);
            let out_p = out_path.clone();
            async move {
                let vxf = sess.open_options().open_path(&out_p).await?;
                let chunks: Vec<ArrayRef> = vxf.scan()?.into_array_stream()?.try_collect().await?;
                let mut local_ctx = sess.create_execution_ctx();
                let mut decoded = Vec::new();
                for ch in chunks {
                    decoded.extend(decode_composite_rows(&ch, &mut local_ctx)?);
                }
                Ok::<_, VortexError>(decoded)
            }
        })?;
        let _ = &mut ctx;

        let expected = build_oracle(duplicate_key_policy, payload_combine_mode);
        vortex_ensure!(
            compacted_rows == expected,
            "[{duplicate_key_policy:?}/{payload_combine_mode:?}] composite compaction output diverged from oracle (got {} rows, expected {} rows)",
            compacted_rows.len(),
            expected.len()
        );
    }

    Ok(())
}

/// Regression test exercising `VortexPassthroughWriter` on 2,048-row composite `(tenant_id ASC, ts DESC)`
/// SST runs where low-cardinality `tenant_id` triggers `DictLayout` (`ScalarFn(GetItem, Shared)`)
/// inside `WriteStrategyBuilder` during hot-zone recompression.
#[test]
fn composite_low_cardinality_dict_layout_passthrough_writer_roundtrip() -> VortexResult<()> {
    let session = make_vortex_session();
    let zone_rows = 8_192usize;
    let key_spec = CompositeKeySpec::try_new(vec![
        SortKeyColumn::new(FieldOrdinal(0), SortOrder::ascending_sql()),
        SortKeyColumn::new(
            FieldOrdinal(1),
            SortOrder {
                direction: SortDirection::Descending,
                nulls: NullsOrder::First,
                null_eq: true,
                nan_eq: true,
            },
        ),
    ])?;

    let make_run = |cold_slot: usize, run_idx: usize| -> Vec<CompositeLsmRow> {
        let mut rows = Vec::with_capacity(zone_rows * 2);
        // Zone 0: disjoint cold tenant range -> PassthroughZone.
        for r in 0..zone_rows {
            let sub = r / 256;
            let within = (r % 256) as i64;
            rows.push(CompositeLsmRow {
                tenant_id: Some(format!("tenant-cold-{cold_slot:02}-sub-{sub:02}")),
                ts: Some(1_700_000_000 - within * 10),
                seq: Some((run_idx as i64) * 100_000 + (r as i64)),
                amount_cents: ((r + 1) * 10) as i64,
                payload: Some(format!("cold-r{run_idx}-{r}")),
            });
        }
        // Zone 1: overlapping low-cardinality hot tenants (`4` unique strings across 1,024 rows)
        // forcing `BtrBlocks` / `WriteStrategyBuilder` to choose `DictLayout`!
        for r in 0..zone_rows {
            let pos = r + run_idx * 64;
            let tenant_num = pos / 256;
            let within = (pos % 256) as i64;
            rows.push(CompositeLsmRow {
                tenant_id: Some(format!("tenant-hot-{tenant_num:05}")),
                ts: Some(1_700_000_000 - within * 10),
                seq: Some((run_idx as i64) * 100_000 + 10_000 + (r as i64)),
                amount_cents: ((r + 1) * 25) as i64,
                payload: Some(format!("hot-r{run_idx}-{r}")),
            });
        }
        rows
    };

    let r0 = make_run(0, 0);
    let r1 = make_run(1, 1);
    let files = vec![
        (
            "dict_comp_r0.vortex".to_owned(),
            write_vortex_zoned(&session, build_composite_struct_array(&r0)?, zone_rows)?,
        ),
        (
            "dict_comp_r1.vortex".to_owned(),
            write_vortex_zoned(&session, build_composite_struct_array(&r1)?, zone_rows)?,
        ),
    ];

    for duplicate_key_policy in [
        DuplicateKeyPolicy::KeepAll,
        DuplicateKeyPolicy::LastWriteWins,
    ] {
        let (sched, _map, runs, _) = open_vortex_runs_on_shared_scheduler(&session, &files)?;
        let dtype = runs[0].footer().dtype().clone();

        let mut merge = Merge::<RowKey>::builder_vortex_composite_runs(
            runs.clone(),
            key_spec.clone(),
            ColumnSelection::all(),
            duplicate_key_policy,
            Arc::clone(&sched),
        )?
        .start()?;
        let mem_driver = MemoryObjectDriver::new();
        for (i, (_, buf)) in files.iter().enumerate() {
            mem_driver.insert(
                runs[i].object_id(),
                bytes::Bytes::copy_from_slice(buf.as_slice()),
            );
        }

        let temp_file = tempfile::NamedTempFile::new().map_err(|e| vortex_err!("{e}"))?;
        let out_path = temp_file.path().to_path_buf();
        let sess_for_write = session.clone();

        let res = vx_block_on(|handle| {
            let sess = sess_for_write.with_handle(handle);
            let out_p = out_path.clone();
            async move {
                let writer = VortexPassthroughWriter::try_with_zone_block_rows(
                    sess, runs, dtype, zone_rows,
                )?;
                let mut out_buf = ByteBufferMut::empty();
                let res = writer
                    .compact(&mut merge, &mem_driver, &mut out_buf)
                    .await?;
                std::fs::write(&out_p, out_buf.freeze().as_slice())
                    .map_err(|e| vortex_err!("{e}"))?;
                Ok::<_, VortexError>(res)
            }
        })?;

        vortex_ensure!(
            res.write_stats.passthrough_zones == 2 && res.write_stats.passthrough_bytes_copied > 0,
            "expected 2 passthrough zones on dict composite test, got {:?}",
            res.write_stats
        );

        let compacted_count = vx_block_on(|handle| {
            let sess = session.clone().with_handle(handle);
            let out_p = out_path.clone();
            async move {
                let vxf = sess.open_options().open_path(&out_p).await?;
                let chunks: Vec<ArrayRef> = vxf.scan()?.into_array_stream()?.try_collect().await?;
                Ok::<_, VortexError>(chunks.iter().map(ArrayRef::len).sum::<usize>())
            }
        })?;

        let expected_count = match duplicate_key_policy {
            DuplicateKeyPolicy::KeepAll => zone_rows * 4,
            // 2 * 1024 cold rows + (1024 + 64) unique hot rows!
            DuplicateKeyPolicy::LastWriteWins | DuplicateKeyPolicy::Combine => {
                zone_rows * 2 + zone_rows + 64
            }
        };
        vortex_ensure!(
            compacted_count == expected_count,
            "[{duplicate_key_policy:?}] expected {expected_count} rows, got {compacted_count}"
        );
    }

    Ok(())
}
