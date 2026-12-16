//! End-to-end Phase 2 `SortedProbe` tests over real sorted Vortex files (`F12`, `R9`, `R10`, `S8`).
//!
//! Validates:
//! - Real multi-zone Vortex files (`FoR`/`BitPacked` integers, `ALP` floats with `-0.0` patches &
//!   irrational outlier dummy-fill exclusion, `FSST` strings across sparse & dense seams, and
//!   `RunEnd` / overlapping multi-file `KeyOrdered` runs).
//! - Selective sorted key streams (`0.1%`, `1%`, `10%`) + cross-batch duplicate key runs (`KeyRunEncoder`).
//! - Sans-IO `IoScheduler` execution (`LoadingZones` -> `NeedInput` -> `Blocked(Waiter)` -> `Batch` -> `Done`),
//!   exact 0-false-positive / 0-false-negative parity against brute-force oracles, and verified
//!   zone & physical GET/byte skipping vs full `Scan`.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cloned_ref_to_slice_refs,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::many_single_char_names,
    clippy::panic,
    clippy::redundant_clone,
    clippy::tests_outside_test_module,
    clippy::type_complexity,
    clippy::unwrap_used,
    clippy::use_debug,
    clippy::useless_vec
)]

use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{DictArray, PrimitiveArray, RunEnd, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::FieldNames;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{VortexError, VortexResult, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::LayoutStrategy;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::table::TableStrategy;
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

use crate::{
    VortexCompositeSortedProbeExt, VortexKeySpans, VortexPlanBuilder, VortexRun,
    VortexSortedProbeExt,
};
use scandal::io::{
    ByteRead, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalReadResult,
};
use scandal::kernel::{
    CompositeKeySpec, NullsOrder, RowKey, SortDirection, SortKeyColumn, SortOrder, ZoneKeySpan,
};
use scandal::operator::probe::{
    MatchMode, ProbeKey, SortedProbe, SortedProbeOrderMode, SortedProbeProgress, SortedProbeStats,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext};

const ZONE_ROWS: usize = 1_024;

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

fn write_vortex_chunked(
    session: &VortexSession,
    struct_arr: StructArray,
    row_block_size: usize,
) -> VortexResult<ByteBuffer> {
    let sess = session.clone();
    vx_block_on(|handle| async move {
        let sess = sess.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(row_block_size)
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
struct PumpStats {
    gets: usize,
    bytes: u64,
}

fn pump_scheduler_counted(scheduler: &IoScheduler, file_bytes: &ByteBuffer) -> PumpStats {
    let mut reads = Vec::new();
    scheduler.take_reads(usize::MAX, &mut reads);
    let mut stats = PumpStats::default();
    let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);

    for pr in reads {
        stats.gets += 1;
        let res: Result<PhysicalReadResult, Arc<VortexError>> = match pr.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                alignment,
            } => {
                stats.bytes += u64::from(len);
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
                stats.bytes += u64::try_from(take).unwrap_or(0);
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
    stats
}

fn open_vortex_uncoalesced(
    session: &VortexSession,
    file_bytes: &ByteBuffer,
    target_morsel_rows: Option<u64>,
) -> VortexResult<(Arc<IoScheduler>, VortexRun, PumpStats)> {
    let file_size = u64::try_from(file_bytes.len()).unwrap_or(0);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    // Direct uncoalesced spec (`coalesce: None`) + small 512 B initial tail read so data segments
    // are NOT preloaded during open, measuring exact segment GETs & bytes saved by SortedProbe!
    let spec = ObjectSpec::new(
        ObjectIdentity::named("sorted.vortex"),
        128,
        None,
        Some(file_size),
    );
    let obj_id = scheduler.register(spec);
    let builder = VortexPlanBuilder::new(session.clone(), obj_id)
        .with_target_morsel_rows(target_morsel_rows)
        .with_initial_read_size(512);

    let mut open_io = PumpStats::default();
    let run = futures::executor::block_on(async {
        let scope = scheduler.scope();
        let mut io_sess = scope.session();
        let mut fut = Box::pin(async {
            let mut node_io = IoContext::new(&scope, &mut io_sess);
            builder.open_run(&mut node_io).await
        });
        loop {
            let polled = poll_fn(|cx| match fut.as_mut().poll(cx) {
                Poll::Ready(r) => Poll::Ready(Some(r)),
                Poll::Pending => Poll::Ready(None),
            })
            .await;
            if let Some(res) = polled {
                break res;
            }
            let p = pump_scheduler_counted(&scheduler, file_bytes);
            open_io.gets += p.gets;
            open_io.bytes += p.bytes;
        }
    })?;

    Ok((scheduler, run, open_io))
}

fn measure_full_scan_io(
    session: &VortexSession,
    file_bytes: &ByteBuffer,
    proj_cols: ColumnSelection,
) -> VortexResult<(usize, PumpStats)> {
    let (scheduler, file, mut io_stats) =
        open_vortex_uncoalesced(session, file_bytes, Some(ZONE_ROWS as u64))?;
    let plan = file.plan_on(&scheduler)?;
    let request = ScanRequest::project_columns(plan.dtype(), None, proj_cols)?;
    let scan =
        Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut total_rows = 0usize;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => total_rows += arr.len(),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                let p = pump_scheduler_counted(&scheduler, file_bytes);
                io_stats.gets += p.gets;
                io_stats.bytes += p.bytes;
            }
            ScanWorkerProgress::Done => break,
        }
    }
    Ok((total_rows, io_stats))
}

fn run_sorted_probe_batches<K: ProbeKey>(
    sorted_probe: &mut SortedProbe<K>,
    key_batches: &[Vec<K>],
    file_bytes: &ByteBuffer,
) -> VortexResult<(Vec<ArrayRef>, PumpStats, Vec<u64>)> {
    let mut out_batches = Vec::new();
    let mut io_stats = PumpStats::default();
    let mut seek_row_hints = Vec::new();
    let mut batch_idx = 0usize;
    let mut finished = false;

    loop {
        match sorted_probe.step()? {
            SortedProbeProgress::Compute(work) => {
                sorted_probe.complete(work.execute())?;
                continue;
            }
            SortedProbeProgress::Batch(arr) => out_batches.push(arr),
            SortedProbeProgress::Yield => {}
            SortedProbeProgress::Blocked(_) => {
                let p = pump_scheduler_counted(sorted_probe.scheduler(), file_bytes);
                assert!(p.gets > 0, "SortedProbe Blocked must have queued I/O reads");
                io_stats.gets += p.gets;
                io_stats.bytes += p.bytes;
            }
            SortedProbeProgress::NeedInput => {
                assert!(!finished, "requested more keys after finish_input");
                seek_row_hints.push(sorted_probe.earliest_run_cursor().seek_row_hint);
                if batch_idx < key_batches.len() {
                    sorted_probe.push_input(&key_batches[batch_idx])?;
                    batch_idx += 1;
                } else {
                    sorted_probe.finish_input();
                    finished = true;
                }
            }
            SortedProbeProgress::Done => break,
        }
    }
    Ok((out_batches, io_stats, seek_row_hints))
}

#[test]
fn sorted_run_rejects_same_shape_file_on_another_scheduler() -> VortexResult<()> {
    let session = make_vortex_session();
    let open = |base: i64| {
        let keys = PrimitiveArray::from_iter(base..base + ZONE_ROWS as i64);
        let rows = StructArray::try_new(
            FieldNames::from(["k"]),
            vec![keys.into_array()],
            ZONE_ROWS,
            Validity::NonNullable,
        )?;
        let bytes = write_vortex_chunked(&session, rows, ZONE_ROWS)?;
        open_vortex_uncoalesced(&session, &bytes, None)
    };
    // Both schedulers assign the first object ID to "sorted.vortex".
    let (_, run, _) = open(0)?;
    let (other, _, _) = open(10_000)?;
    let result = SortedProbe::<i64>::builder_vortex(
        run,
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        other,
    );
    assert!(result.is_err());
    Ok(())
}

#[test]
fn sorted_probe_vortex_integers_selectivities_and_dups() -> VortexResult<()> {
    let session = make_vortex_session();
    let n_rows: usize = 16 * ZONE_ROWS; // 16 zones of 1,024 rows = 16,384 rows!
    let keys_col: Vec<i64> = (0..n_rows as i64)
        .map(|i| 10_000 + i * 4 + (i % 3))
        .collect();
    let payloads_col: Vec<i64> = (0..n_rows as i64).map(|i| i * 100 + 7).collect();

    let st = StructArray::try_new(
        FieldNames::from(["k", "payload"]),
        vec![
            PrimitiveArray::from_iter(keys_col.clone()).into_array(),
            PrimitiveArray::from_iter(payloads_col.clone()).into_array(),
        ],
        n_rows,
        Validity::NonNullable,
    )?;
    let file_bytes = write_vortex_chunked(&session, st, ZONE_ROWS)?;
    let proj = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]);

    let (full_rows, full_io) = measure_full_scan_io(&session, &file_bytes, proj.clone())?;
    assert_eq!(full_rows, n_rows);

    eprintln!(
        "\n=== SortedProbe Integer (`FoR`/`BitPacked`, {} rows, 16 zones) vs Full Scan ({} GETs, {} B) ===",
        n_rows, full_io.gets, full_io.bytes
    );

    // Test 0.1% (~16 rows in 2 zones), 1.0% (~164 rows in 4 zones), and 10.0% (~1,638 rows in 8 zones)
    // plus below-range `i64::MIN` clamp checks, pure-miss zone late-materialization skip, and cross-batch dups!
    for (label, stride, target_zones) in [
        ("0.1%", 128usize, vec![2usize, 13]),
        ("1.0%", 25usize, vec![1usize, 5, 9, 14]),
        ("10.0%", 5usize, vec![0usize, 2, 4, 6, 8, 10, 12, 14]),
    ] {
        let mut raw_probe_keys: Vec<i64> = vec![i64::MIN, -500];
        for &z in &target_zones {
            let z_start = z * ZONE_ROWS;
            let z_end = z_start + ZONE_ROWS;
            for idx in (z_start..z_end).step_by(stride) {
                let k = keys_col[idx];
                raw_probe_keys.push(k);
                if (idx - z_start).is_multiple_of(stride * 2) {
                    raw_probe_keys.push(k);
                    raw_probe_keys.push(k);
                }
                if idx % 3 == 0 {
                    raw_probe_keys.push(10_000 + (idx as i64) * 4 - 1);
                }
            }
        }
        // Pure-miss probe inside zone 7 bounds (verifying 2-phase late materialization skips payload GET!).
        if !target_zones.contains(&7) {
            let z7_row = 7 * ZONE_ROWS + 3;
            raw_probe_keys.push(keys_col[z7_row] - 1);
        }
        raw_probe_keys.sort_unstable();

        let chunk_sz = (raw_probe_keys.len() / 5).max(1);
        let key_batches: Vec<Vec<i64>> = raw_probe_keys
            .chunks(chunk_sz)
            .map(|c| c.to_vec())
            .collect();

        let (scheduler, file, open_io) =
            open_vortex_uncoalesced(&session, &file_bytes, Some(ZONE_ROWS as u64))?;
        let mut sorted_probe: SortedProbe<i64> = SortedProbe::builder_vortex(
            file,
            FieldOrdinal(0),
            proj.clone(),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::KeyOrdered,
            Arc::clone(&scheduler),
        )?
        .start()?;

        let (batches, probe_io, seek_row_hints) =
            run_sorted_probe_batches(&mut sorted_probe, &key_batches, &file_bytes)?;
        let total_gets = open_io.gets + probe_io.gets;
        let total_bytes = open_io.bytes + probe_io.bytes;
        let st_metrics: SortedProbeStats = sorted_probe.stats();

        assert!(
            seek_row_hints.windows(2).all(|w| w[0] <= w[1]),
            "seek_row_hint must advance monotonically: {seek_row_hints:?}"
        );

        let mut exec_ctx = session.create_execution_ctx();
        let mut actual_pairs: Vec<(i64, i64)> = Vec::new();
        for b in batches {
            let canon = b.execute::<StructArray>(&mut exec_ctx)?;
            let k_arr = canon
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            let p_arr = canon
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            for (&kv, &pv) in k_arr.as_slice::<i64>().iter().zip(p_arr.as_slice::<i64>()) {
                actual_pairs.push((kv, pv));
            }
        }

        let mut unique_keys = raw_probe_keys.clone();
        unique_keys.dedup();
        let expected_pairs: Vec<(i64, i64)> = keys_col
            .iter()
            .zip(payloads_col.iter())
            .filter(|(kv, _)| unique_keys.binary_search(kv).is_ok())
            .map(|(&kv, &pv)| (kv, pv))
            .collect();

        eprintln!(
            "  [{label}] matched={} rows | zones probed={}/{} (skipped={}) | GETs={}/{} ({:.2}x fewer) | bytes={}/{} ({:.2}x fewer) | dups_collapsed={}",
            actual_pairs.len(),
            st_metrics.zones_probed,
            st_metrics.total_zones,
            st_metrics.zones_skipped,
            total_gets,
            full_io.gets,
            full_io.gets as f64 / total_gets as f64,
            total_bytes,
            full_io.bytes,
            full_io.bytes as f64 / total_bytes as f64,
            st_metrics.duplicate_keys_collapsed,
        );
        assert_eq!(
            actual_pairs, expected_pairs,
            "0 false positives / 0 false negatives failed at {label}"
        );
        assert!(st_metrics.duplicate_keys_collapsed > 0);
        assert!(
            st_metrics.zones_skipped > 0 && total_gets < full_io.gets,
            "expected zone & GET skipping at {label}: stats={st_metrics:?}, gets={total_gets} vs {}",
            full_io.gets
        );
    }
    Ok(())
}

/// Numeric bounds omit NaNs, even in a zone with ordinary finite keys.
#[test]
fn vortex_sorted_nan_tail_matches_probe_without_evidence() -> VortexResult<()> {
    let session = make_vortex_session();
    let n = 2 * ZONE_ROWS;
    let keys = (0..n).map(|i| if i + 3 >= n { f64::NAN } else { i as f64 });
    let array = StructArray::try_new(
        FieldNames::from(["key", "id"]),
        vec![
            PrimitiveArray::from_iter(keys).into_array(),
            PrimitiveArray::from_iter(0..n as i64).into_array(),
        ],
        n,
        Validity::NonNullable,
    )?;
    let bytes = write_vortex_chunked(&session, array, ZONE_ROWS)?;
    let order = SortOrder {
        nan_eq: true,
        ..SortOrder::ascending_sql()
    };
    let run = |use_stats| -> VortexResult<Vec<i64>> {
        let (scheduler, file, _) =
            open_vortex_uncoalesced(&session, &bytes, Some(ZONE_ROWS as u64))?;
        let mode = SortedProbeOrderMode::KeyOrdered;
        let key = FieldOrdinal(0);
        let proj = ColumnSelection::from_indices(vec![key, FieldOrdinal(1)]);
        let mut probe = if use_stats {
            let mut spec = file
                .zone_spec(key)?
                .ok_or_else(|| vortex_err!("expected zoned key"))?;
            let ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                alignment,
            } = spec.target.read
            else {
                return Err(vortex_err!("expected a zone segment"));
            };
            let start = offset as usize;
            let handle =
                BufferHandle::new_host(bytes.slice(start..start + len as usize).aligned(alignment));
            // A missing final zone must disable the optimization for the entire run.
            spec.row_count += spec.zone_len;
            assert!(VortexKeySpans::decode_spec::<f64>(&spec, handle, order)?.is_none());
            SortedProbe::builder_vortex(file, key, proj, order, mode, scheduler)?.start()?
        } else {
            SortedProbe::open(file.plan_on(&scheduler)?, key, proj, order, mode, scheduler)?
        };
        let (batches, _, _) = run_sorted_probe_batches(&mut probe, &[vec![f64::NAN]], &bytes)?;
        let mut ids = Vec::new();
        let mut ctx = session.create_execution_ctx();
        for batch in batches {
            let rows = batch.execute::<StructArray>(&mut ctx)?;
            let values = rows
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            ids.extend_from_slice(values.as_slice::<i64>());
        }
        Ok(ids)
    };
    let expected = run(false)?;
    assert_eq!(expected, (n as i64 - 3..n as i64).collect::<Vec<_>>());
    assert_eq!(run(true)?, expected);
    Ok(())
}

#[test]
fn sorted_probe_vortex_alp_floats_minus_zero_and_outlier_patches() -> VortexResult<()> {
    let session = make_vortex_session();
    let n_rows: usize = 8 * ZONE_ROWS; // 8 zones of 1,024 rows = 8,192 rows!
    let zero_zone_start = 2 * ZONE_ROWS; // Zone 2 holds -0.0 and +0.0!
    let mut floats: Vec<f64> = Vec::with_capacity(n_rows);
    for i in 0..n_rows {
        let rel = i as i64 - (zero_zone_start as i64 + 100);
        let v = if rel == -2 || rel == -1 {
            -0.0_f64 // Stored in ALP patches!
        } else if rel == 0 || rel == 1 {
            0.0_f64 // Stored as ALP integer 0!
        } else if i == 4 * ZONE_ROWS + 500 {
            (rel as f64) * 0.01 + 1e-13
        } else {
            (rel as f64) * 0.01
        };
        floats.push(v);
    }
    let row_ids: Vec<i64> = (0..n_rows as i64).collect();

    let st = StructArray::try_new(
        FieldNames::from(["price", "row_id"]),
        vec![
            PrimitiveArray::from_iter(floats.clone()).into_array(),
            PrimitiveArray::from_iter(row_ids.clone()).into_array(),
        ],
        n_rows,
        Validity::NonNullable,
    )?;
    let file_bytes = write_vortex_chunked(&session, st, ZONE_ROWS)?;
    let proj = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]);
    let (_, full_io) = measure_full_scan_io(&session, &file_bytes, proj.clone())?;

    let outlier_val = floats[4 * ZONE_ROWS + 500];
    let batch1 = vec![-21.00_f64, -0.0_f64];
    let batch2 = vec![0.0_f64, outlier_val, 55.25_f64];

    let (scheduler, file, open_io) =
        open_vortex_uncoalesced(&session, &file_bytes, Some(ZONE_ROWS as u64))?;
    let mut sorted_probe: SortedProbe<f64> = SortedProbe::builder_vortex(
        file,
        FieldOrdinal(0),
        proj,
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        Arc::clone(&scheduler),
    )?
    .start()?;

    let (batches, probe_io, _) = run_sorted_probe_batches(
        &mut sorted_probe,
        &[batch1.clone(), batch2.clone()],
        &file_bytes,
    )?;
    let st_metrics = sorted_probe.stats();
    let total_gets = open_io.gets + probe_io.gets;
    let total_bytes = open_io.bytes + probe_io.bytes;

    let mut exec_ctx = session.create_execution_ctx();
    let mut matched_row_ids: Vec<i64> = Vec::new();
    for b in batches {
        let canon = b.execute::<StructArray>(&mut exec_ctx)?;
        let ids = canon
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        matched_row_ids.extend_from_slice(ids.as_slice::<i64>());
    }

    let order = SortOrder::ascending_sql();
    let all_keys = [-21.00_f64, 0.0_f64, outlier_val, 55.25_f64];
    let expected_ids: Vec<i64> = floats
        .iter()
        .enumerate()
        .filter(|(_, v)| all_keys.iter().any(|&k| order.float_eq(**v, k)))
        .map(|(idx, _)| idx as i64)
        .collect();

    assert_eq!(
        matched_row_ids, expected_ids,
        "ALP -0.0 patch + outlier probe must match exact IEEE/SQL oracle!"
    );
    let zero_base = (zero_zone_start + 98) as i64;
    for r in zero_base..zero_base + 4 {
        assert!(matched_row_ids.contains(&r), "missing ±0.0 row {r}");
    }
    assert!(
        matched_row_ids.contains(&((4 * ZONE_ROWS + 500) as i64)),
        "missing irrational ALP patch row"
    );
    assert_eq!(
        st_metrics.duplicate_keys_collapsed, 1,
        "-0.0 and +0.0 across batch boundary must collapse into 1 KeyRun!"
    );
    assert!(st_metrics.zones_skipped >= 4 && total_gets < full_io.gets);

    eprintln!(
        "\n=== SortedProbe ALP Float (`-0.0` patches + outliers, {} rows, 8 zones) ===\n  matched={} rows (all 4 ±0.0 rows + outlier patch) | zones probed={}/{} (skipped={}) | GETs={}/{} ({:.2}x fewer) | bytes={}/{} ({:.2}x fewer)",
        n_rows,
        matched_row_ids.len(),
        st_metrics.zones_probed,
        st_metrics.total_zones,
        st_metrics.zones_skipped,
        total_gets,
        full_io.gets,
        full_io.gets as f64 / total_gets as f64,
        total_bytes,
        full_io.bytes,
        full_io.bytes as f64 / total_bytes as f64,
    );
    Ok(())
}

#[test]
fn sorted_probe_vortex_fsst_strings_sparse_and_dense() -> VortexResult<()> {
    let session = make_vortex_session();
    let n_rows: usize = 8 * ZONE_ROWS; // 8 zones of 1,024 rows = 8,192 rows!
    let strs: Vec<String> = (0..n_rows)
        .map(|i| {
            format!(
                "https://storage.vortex.dev/tenant_{:04}/object_key_{:07}_payload",
                i / 512,
                i * 3
            )
        })
        .collect();
    let vals: Vec<i64> = (0..n_rows as i64).map(|i| i * 10 + 3).collect();

    let st = StructArray::try_new(
        FieldNames::from(["url_key", "val"]),
        vec![
            VarBinViewArray::from_iter_str(strs.iter().map(String::as_str)).into_array(),
            PrimitiveArray::from_iter(vals.clone()).into_array(),
        ],
        n_rows,
        Validity::NonNullable,
    )?;
    let file_bytes = write_vortex_chunked(&session, st, ZONE_ROWS)?;
    let proj = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]);
    let (_, full_io) = measure_full_scan_io(&session, &file_bytes, proj.clone())?;

    eprintln!(
        "\n=== SortedProbe FSST Strings ({} rows, 8 zones) vs Full Scan ({} GETs, {} B) ===",
        n_rows, full_io.gets, full_io.bytes
    );

    for (label, target_zones, stride) in [
        ("0.1% sparse", vec![1usize, 6], 256usize),
        ("1.0% medium", vec![2usize, 5], 24usize),
        ("10.0% dense", vec![0usize, 3, 7], 4usize),
    ] {
        let mut probe_keys: Vec<String> = Vec::new();
        for &z in &target_zones {
            let z_lo = z * ZONE_ROWS;
            let z_hi = z_lo + ZONE_ROWS;
            for idx in (z_lo..z_hi).step_by(stride) {
                probe_keys.push(strs[idx].clone());
                if idx == z_lo {
                    probe_keys.push(strs[idx].clone());
                }
                probe_keys.push(format!(
                    "https://storage.vortex.dev/tenant_{:04}/object_key_{:07}_payload",
                    idx / 512,
                    idx * 3 + 1
                ));
            }
        }
        probe_keys.sort();

        let split = probe_keys.len() / 2;
        let batches_in = vec![probe_keys[..split].to_vec(), probe_keys[split..].to_vec()];

        let (scheduler, file, open_io) =
            open_vortex_uncoalesced(&session, &file_bytes, Some(ZONE_ROWS as u64))?;
        let mut sorted_probe: SortedProbe<String> = SortedProbe::builder_vortex(
            file,
            FieldOrdinal(0),
            proj.clone(),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::KeyOrdered,
            Arc::clone(&scheduler),
        )?
        .start()?;

        let (out_batches, probe_io, _) =
            run_sorted_probe_batches(&mut sorted_probe, &batches_in, &file_bytes)?;
        let st_metrics = sorted_probe.stats();
        let total_gets = open_io.gets + probe_io.gets;
        let total_bytes = open_io.bytes + probe_io.bytes;

        let mut exec_ctx = session.create_execution_ctx();
        let mut got_vals: Vec<i64> = Vec::new();
        for b in out_batches {
            let canon = b.execute::<StructArray>(&mut exec_ctx)?;
            let v_arr = canon
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            got_vals.extend_from_slice(v_arr.as_slice::<i64>());
        }

        let mut dedup_keys = probe_keys.clone();
        dedup_keys.dedup();
        let expected_vals: Vec<i64> = strs
            .iter()
            .zip(vals.iter())
            .filter(|(s, _)| dedup_keys.binary_search(s).is_ok())
            .map(|(_, &v)| v)
            .collect();

        eprintln!(
            "  [{label}] matched={} rows | zones probed={}/{} (skipped={}) | GETs={}/{} ({:.2}x fewer) | bytes={}/{} ({:.2}x fewer)",
            got_vals.len(),
            st_metrics.zones_probed,
            st_metrics.total_zones,
            st_metrics.zones_skipped,
            total_gets,
            full_io.gets,
            full_io.gets as f64 / total_gets as f64,
            total_bytes,
            full_io.bytes,
            full_io.bytes as f64 / total_bytes as f64,
        );
        assert_eq!(
            got_vals, expected_vals,
            "FSST string SortedProbe mismatch on {label}"
        );
        assert!(
            st_metrics.zones_skipped >= 4 && total_gets < full_io.gets,
            "FSST skip check failed at {label}: stats={st_metrics:?}, gets={total_gets} vs {}",
            full_io.gets
        );
    }
    Ok(())
}

#[test]
fn sorted_probe_key_ordered_overlapping_multi_file_runs() -> VortexResult<()> {
    let session = make_vortex_session();
    let rows_per_run = 4 * ZONE_ROWS;

    let keys_a: Vec<i64> = (0..rows_per_run as i64).map(|i| (i / 4) * 10).collect();
    let src_a: Vec<i64> = vec![1; rows_per_run];
    let st_a = StructArray::try_new(
        FieldNames::from(["k", "run_tag"]),
        vec![
            PrimitiveArray::from_iter(keys_a.clone()).into_array(),
            PrimitiveArray::from_iter(src_a).into_array(),
        ],
        rows_per_run,
        Validity::NonNullable,
    )?;
    let bytes_a = write_vortex_chunked(&session, st_a, ZONE_ROWS)?;

    let keys_b: Vec<i64> = (0..rows_per_run as i64).map(|i| i * 3 + 5).collect();
    let src_b: Vec<i64> = vec![2; rows_per_run];
    let st_b = StructArray::try_new(
        FieldNames::from(["k", "run_tag"]),
        vec![
            PrimitiveArray::from_iter(keys_b.clone()).into_array(),
            PrimitiveArray::from_iter(src_b).into_array(),
        ],
        rows_per_run,
        Validity::NonNullable,
    )?;
    let bytes_b = write_vortex_chunked(&session, st_b, ZONE_ROWS)?;

    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let id_a = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named("run_a.vortex"),
        64,
        None,
        Some(bytes_a.len() as u64),
    ));
    let id_b = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named("run_b.vortex"),
        64,
        None,
        Some(bytes_b.len() as u64),
    ));

    let plan_a = futures::executor::block_on(async {
        let scope = scheduler.scope();
        let mut sess = scope.session();
        let builder = VortexPlanBuilder::new(session.clone(), id_a)
            .with_target_morsel_rows(Some(ZONE_ROWS as u64))
            .with_initial_read_size(512);
        let mut fut = Box::pin(async {
            let mut node_io = IoContext::new(&scope, &mut sess);
            builder
                .open_sans_io(Some(bytes_a.len() as u64), &mut node_io)
                .await
        });
        loop {
            if let Some(r) = poll_fn(|cx| match fut.as_mut().poll(cx) {
                Poll::Ready(v) => Poll::Ready(Some(v)),
                Poll::Pending => Poll::Ready(None),
            })
            .await
            {
                break r.map(|(_, p)| p);
            }
            let _ = pump_scheduler_counted(&scheduler, &bytes_a);
        }
    })?;

    let plan_b = futures::executor::block_on(async {
        let scope = scheduler.scope();
        let mut sess = scope.session();
        let builder = VortexPlanBuilder::new(session.clone(), id_b)
            .with_target_morsel_rows(Some(ZONE_ROWS as u64))
            .with_initial_read_size(512);
        let mut fut = Box::pin(async {
            let mut node_io = IoContext::new(&scope, &mut sess);
            builder
                .open_sans_io(Some(bytes_b.len() as u64), &mut node_io)
                .await
        });
        loop {
            if let Some(r) = poll_fn(|cx| match fut.as_mut().poll(cx) {
                Poll::Ready(v) => Poll::Ready(Some(v)),
                Poll::Pending => Poll::Ready(None),
            })
            .await
            {
                break r.map(|(_, p)| p);
            }
            let _ = pump_scheduler_counted(&scheduler, &bytes_b);
        }
    })?;

    let mut sorted_probe: SortedProbe<i64> = SortedProbe::builder_runs(
        vec![(plan_a, None), (plan_b, None)],
        FieldOrdinal(0),
        ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        Arc::clone(&scheduler),
    )
    .with_max_wave_keys(3)
    .start()?;

    let probe_keys = vec![20_i64, 50, 80, 110, 8_000, 8_030];
    sorted_probe.push_input(&probe_keys[..3])?;
    sorted_probe.push_input(&probe_keys[2..])?; // cross-batch duplicate `80`!
    sorted_probe.finish_input();

    let mut emitted_keys = Vec::new();
    let mut exec_ctx = session.create_execution_ctx();
    loop {
        match sorted_probe.step()? {
            SortedProbeProgress::Compute(work) => {
                sorted_probe.complete(work.execute())?;
                continue;
            }
            SortedProbeProgress::Batch(arr) => {
                let canon = arr.execute::<Canonical>(&mut exec_ctx)?.into_array();
                let st = canon.execute::<StructArray>(&mut exec_ctx)?;
                let ks = st
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut exec_ctx)?;
                emitted_keys.extend_from_slice(ks.as_slice::<i64>());
            }
            SortedProbeProgress::Yield => {}
            SortedProbeProgress::NeedInput => {
                return Err(vortex_err!("requested more keys after finish_input"));
            }
            SortedProbeProgress::Blocked(_) => {
                let mut reads = Vec::new();
                scheduler.take_reads(usize::MAX, &mut reads);
                for pr in reads {
                    let src_buf = if pr.object == id_a {
                        &bytes_a
                    } else {
                        &bytes_b
                    };
                    if let ByteRead::Range {
                        byte_offset: offset,
                        len_bytes: len,
                        alignment,
                    } = pr.read
                    {
                        let s = offset as usize;
                        let e = s + (len as usize);
                        let sliced = src_buf.slice(s..e).aligned(alignment);
                        scheduler.complete(
                            pr.id,
                            Ok(PhysicalReadResult::new(
                                BufferHandle::new_host(sliced),
                                Some(src_buf.len() as u64),
                            )),
                        );
                    }
                }
            }
            SortedProbeProgress::Done => break,
        }
    }

    assert!(
        emitted_keys.windows(2).all(|w| w[0] <= w[1]),
        "KeyOrdered output across overlapping runs was not sorted: {emitted_keys:?}"
    );
    let mut expected: Vec<i64> = keys_a
        .iter()
        .chain(keys_b.iter())
        .copied()
        .filter(|k| probe_keys.binary_search(k).is_ok())
        .collect();
    expected.sort_unstable();
    assert_eq!(emitted_keys, expected);
    Ok(())
}

#[test]
fn sorted_probe_vortex_dict_runend_and_descending_sort_order() -> VortexResult<()> {
    let session = make_vortex_session();
    let n_rows = 4 * ZONE_ROWS;

    // 1. Low-cardinality sorted string keys (`Dict`Layout / embedded `DictArray`!)
    let dict_strs: Vec<String> = (0..n_rows)
        .map(|i| format!("tier_{:03}_bucket", i / 64))
        .collect();
    let tags: Vec<i64> = (0..n_rows as i64).collect();
    let st_dict = StructArray::try_new(
        FieldNames::from(["bucket", "tag"]),
        vec![
            VarBinViewArray::from_iter_str(dict_strs.iter().map(String::as_str)).into_array(),
            PrimitiveArray::from_iter(tags.clone()).into_array(),
        ],
        n_rows,
        Validity::NonNullable,
    )?;
    let dict_bytes = write_vortex_chunked(&session, st_dict, ZONE_ROWS)?;
    let proj = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]);

    let (sched_d, file, _) =
        open_vortex_uncoalesced(&session, &dict_bytes, Some(ZONE_ROWS as u64))?;
    let mut dict_probe: SortedProbe<String> = SortedProbe::builder_vortex(
        file,
        FieldOrdinal(0),
        proj.clone(),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        Arc::clone(&sched_d),
    )?
    .start()?;
    let target_buckets = vec![
        "tier_005_bucket".to_owned(),
        "tier_005_bucket".to_owned(),
        "tier_042_bucket".to_owned(),
    ];
    let (batches_d, _, _) =
        run_sorted_probe_batches(&mut dict_probe, &[target_buckets], &dict_bytes)?;
    let mut exec_ctx = session.create_execution_ctx();
    let mut got_tags = Vec::new();
    for b in batches_d {
        let s = b.execute::<StructArray>(&mut exec_ctx)?;
        let t = s
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        got_tags.extend_from_slice(t.as_slice::<i64>());
    }
    let expected_tags: Vec<i64> = (5 * 64..6 * 64)
        .chain(42 * 64..43 * 64)
        .map(|i| i as i64)
        .collect();
    assert_eq!(got_tags, expected_tags);

    // 2. Descending `SortOrder` over a real Vortex file preserving `vortex.runend` segments directly!
    let desc_vals: Vec<i64> = (0..n_rows as i64).rev().map(|v| (v / 8) * 10).collect();
    let re_arr = RunEnd::encode(
        PrimitiveArray::from_iter(desc_vals.clone()).into_array(),
        &mut exec_ctx,
    )?
    .into_array();
    let st_desc = StructArray::try_new(
        FieldNames::from(["desc_k", "ord"]),
        vec![re_arr, PrimitiveArray::from_iter(tags.clone()).into_array()],
        n_rows,
        Validity::NonNullable,
    )?;
    let desc_bytes = write_flat(&session, st_desc)?;
    let desc_order = SortOrder {
        direction: SortDirection::Descending,
        nulls: NullsOrder::Last,
        null_eq: false,
        nan_eq: false,
    };

    // Build explicit descending `ZoneKeySpan`s (`min` = zone start = largest in zone; `max` = zone end = smallest in zone!).
    let mut desc_spans = Vec::new();
    for z in 0..4usize {
        let lo = z * ZONE_ROWS;
        let hi = lo + ZONE_ROWS;
        desc_spans.push((
            (lo as u64)..(hi as u64),
            ZoneKeySpan::Bounded {
                min: desc_vals[lo],
                max: desc_vals[hi - 1],
                has_nulls: false,
            },
        ));
    }

    let (sched_r, file, _) =
        open_vortex_uncoalesced(&session, &desc_bytes, Some(ZONE_ROWS as u64))?;
    let mut run_end_probe: SortedProbe<i64> = SortedProbe::builder(
        file.plan_on(&sched_r)?,
        FieldOrdinal(0),
        proj.clone(),
        desc_order,
        SortedProbeOrderMode::KeyOrdered,
        Arc::clone(&sched_r),
    )
    .with_zone_spans(desc_spans)
    .start()?;

    // Descending probe stream (`4500 > 4200 > 300`)!
    let desc_probe = vec![4_500_i64, 4_500, 300];
    let (batches_r, _, _) =
        run_sorted_probe_batches(&mut run_end_probe, &[desc_probe.clone()], &desc_bytes)?;
    let mut got_desc_ords = Vec::new();
    for b in batches_r {
        let s = b.execute::<StructArray>(&mut exec_ctx)?;
        let t = s
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        got_desc_ords.extend_from_slice(t.as_slice::<i64>());
    }
    let expected_desc_ords: Vec<i64> = desc_vals
        .iter()
        .enumerate()
        .filter(|(_, v)| **v == 4_500 || **v == 300)
        .map(|(idx, _)| idx as i64)
        .collect();
    assert_eq!(got_desc_ords, expected_desc_ords);
    assert_eq!(run_end_probe.stats().zones_skipped, 2);

    // 3. Descending `ZonedLayout` Vortex file opened directly via `SortedProbe::builder_vortex`
    // (regression check: `VortexKeySpans::decode_spans` normalizes `Stat::Min`/`Stat::Max`
    // into `desc_order` so `span.min <= span.max` in descending order without `.with_zone_spans`).
    let st_desc_zoned = StructArray::try_new(
        FieldNames::from(["desc_k", "ord"]),
        vec![
            PrimitiveArray::from_iter(desc_vals.clone()).into_array(),
            PrimitiveArray::from_iter(tags).into_array(),
        ],
        n_rows,
        Validity::NonNullable,
    )?;
    let desc_zoned_bytes = write_vortex_chunked(&session, st_desc_zoned, ZONE_ROWS)?;
    let (sched_dz, file, _) =
        open_vortex_uncoalesced(&session, &desc_zoned_bytes, Some(ZONE_ROWS as u64))?;
    let mut descending_probe: SortedProbe<i64> = SortedProbe::builder_vortex(
        file,
        FieldOrdinal(0),
        proj,
        desc_order,
        SortedProbeOrderMode::KeyOrdered,
        Arc::clone(&sched_dz),
    )?
    .start()?;
    let (batches_dz, _, _) =
        run_sorted_probe_batches(&mut descending_probe, &[desc_probe], &desc_zoned_bytes)?;
    let mut got_dz_ords = Vec::new();
    for b in batches_dz {
        let s = b.execute::<StructArray>(&mut exec_ctx)?;
        let t = s
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        got_dz_ords.extend_from_slice(t.as_slice::<i64>());
    }
    assert_eq!(got_dz_ords, expected_desc_ords);
    assert_eq!(descending_probe.stats().zones_skipped, 2);
    Ok(())
}

#[test]
fn sorted_probe_composite_vortex_row_zone_gallop_and_anti_join() -> VortexResult<()> {
    use vortex_array::scalar::Scalar;

    let session = make_vortex_session();
    let mut exec_ctx = session.create_execution_ctx();
    let zone_rows = 128usize;

    // 4 zones (512 rows) sorted on `(tenant_id: Utf8 ASC, ts: i64 DESC)`:
    // - Zone 0: `tenant_0` (`ts = 1000..872`) -> skipped!
    // - Zone 1: `tenant_1` (`ts = 1000..872`) -> probed!
    // - Zone 2: `tenant_1` (`ts = 500..372`)  -> probed (leading key `tenant_1` ties across Zone 1 & Zone 2)!
    // - Zone 3: `tenant_9` (`ts = 1000..872`) -> skipped!
    let mut tenants = Vec::with_capacity(512);
    let mut timestamps = Vec::with_capacity(512);
    let mut payloads = Vec::with_capacity(512);

    for i in 0..128_i64 {
        tenants.push("tenant_0");
        timestamps.push(1_000 - i);
        payloads.push(i);
    }
    for i in 0..128_i64 {
        tenants.push("tenant_1");
        timestamps.push(1_000 - i);
        payloads.push(1_000 + i);
    }
    for i in 0..128_i64 {
        tenants.push("tenant_1");
        timestamps.push(500 - i);
        payloads.push(2_000 + i);
    }
    for i in 0..128_i64 {
        tenants.push("tenant_9");
        timestamps.push(1_000 - i);
        payloads.push(3_000 + i);
    }

    let st = StructArray::try_new(
        FieldNames::from(["tenant_id", "ts", "payload"]),
        vec![
            VarBinViewArray::from_iter_str(tenants).into_array(),
            PrimitiveArray::from_iter(timestamps).into_array(),
            PrimitiveArray::from_iter(payloads).into_array(),
        ],
        512,
        Validity::NonNullable,
    )?;
    let bytes = write_vortex_chunked(&session, st, zone_rows)?;
    let (sched, file, _) = open_vortex_uncoalesced(&session, &bytes, Some(zone_rows as u64))?;

    let key_spec = CompositeKeySpec::try_new([
        SortKeyColumn::ascending(FieldOrdinal(0)),
        SortKeyColumn::descending(FieldOrdinal(1)),
    ])?;

    // Probe sorted composite keys in `(tenant_id ASC, ts DESC)` order:
    // - `("tenant_1", 995)` -> hits row 5 of Zone 1 (`payload = 1005`)
    // - `("tenant_1", 700)` -> miss between Zone 1 and Zone 2
    // - `("tenant_1", 490)` -> hits row 10 of Zone 2 (`payload = 2010`)
    let probe_keys = key_spec.encode_scalar_rows(
        &[
            vec![Scalar::from("tenant_1"), Scalar::from(995_i64)],
            vec![Scalar::from("tenant_1"), Scalar::from(700_i64)],
            vec![Scalar::from("tenant_1"), Scalar::from(490_i64)],
        ],
        &mut exec_ctx,
    )?;

    let mut sorted_probe: SortedProbe<RowKey> = SortedProbe::builder_vortex_composite(
        file,
        key_spec.clone(),
        ColumnSelection::from_indices(vec![FieldOrdinal(2)]),
        SortedProbeOrderMode::KeyOrdered,
        Arc::clone(&sched),
    )?
    .start()?;
    let (batches, _, _) =
        run_sorted_probe_batches(&mut sorted_probe, &[probe_keys.clone()], &bytes)?;
    let mut got_payloads = Vec::new();
    for b in batches {
        let s = b.execute::<StructArray>(&mut exec_ctx)?;
        let p = s
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        got_payloads.extend_from_slice(p.as_slice::<i64>());
    }
    assert_eq!(got_payloads, vec![1_005, 2_010]);
    // Zones 0 (`tenant_0`) and 3 (`tenant_9`) MUST be skipped via leading-column `ZoneGallop`!
    assert_eq!(sorted_probe.stats().zones_skipped, 2);
    assert_eq!(sorted_probe.stats().zones_probed, 2);

    // Also verify `MatchMode::Exclude` anti-join on composite keys emits `512 - 2 = 510` rows!
    let (sched_ex, file, _) = open_vortex_uncoalesced(&session, &bytes, Some(zone_rows as u64))?;
    let mut exclude_probe: SortedProbe<RowKey> = SortedProbe::builder_vortex_composite(
        file,
        key_spec,
        ColumnSelection::from_indices(vec![FieldOrdinal(2)]),
        SortedProbeOrderMode::KeyOrdered,
        Arc::clone(&sched_ex),
    )?
    .with_match_mode(MatchMode::Exclude)
    .start()?;
    let (ex_batches, _, _) = run_sorted_probe_batches(&mut exclude_probe, &[probe_keys], &bytes)?;
    let total_ex_rows: usize = ex_batches.iter().map(ArrayRef::len).sum();
    assert_eq!(total_ex_rows, 510);
    assert_eq!(exclude_probe.stats().zones_skipped, 2);
    Ok(())
}

fn write_flat(session: &VortexSession, st_desc: StructArray) -> VortexResult<ByteBuffer> {
    let sess_re = session.clone();
    vx_block_on(|handle| async move {
        let sess_re = sess_re.with_handle(handle);
        let flat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
        let strategy = Arc::new(TableStrategy::new(Arc::clone(&flat), flat));
        let mut out = ByteBufferMut::empty();
        sess_re
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, st_desc.into_array().to_array_stream())
            .await?;
        Ok::<ByteBuffer, VortexError>(out.freeze())
    })
}

#[test]
fn sorted_u32_falls_back_for_encoded_leaves() -> VortexResult<()> {
    let session = make_vortex_session();
    let mut ctx = session.create_execution_ctx();
    let runs = RunEnd::encode(
        PrimitiveArray::from_iter([1u32, 4, 4, 7, u32::MAX]).into_array(),
        &mut ctx,
    )?
    .into_array();
    let dict = DictArray::try_new(
        PrimitiveArray::from_iter([1u8, 2, 2, 0, 3]).into_array(),
        PrimitiveArray::from_iter([7u32, 1, 4, u32::MAX]).into_array(),
    )?
    .into_array();
    for encoded in [runs, dict] {
        let table = StructArray::try_new(
            FieldNames::from(["key", "tag"]),
            vec![encoded, PrimitiveArray::from_iter(0i64..5).into_array()],
            5,
            Validity::NonNullable,
        )?;
        let bytes = write_flat(&session, table)?;
        let (scheduler, file, _) = open_vortex_uncoalesced(&session, &bytes, Some(5))?;
        let mut join = SortedProbe::open(
            file.plan_on(&scheduler)?,
            FieldOrdinal(0),
            ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::KeyOrdered,
            scheduler,
        )?;
        let (batches, _, _) =
            run_sorted_probe_batches(&mut join, &[vec![4u32, 5, u32::MAX]], &bytes)?;
        let mut tags = Vec::new();
        for batch in batches {
            let fields = batch.execute::<StructArray>(&mut ctx)?;
            let tag = fields
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            tags.extend_from_slice(tag.as_slice::<i64>());
        }
        assert_eq!(tags, [1, 2, 4]);
    }
    Ok(())
}
