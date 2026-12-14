// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Real Vortex file E2E verification of Section 1A: Adaptive 1-RTT vs. 2-RTT Late-Materialization
//! Cost Gate over `scandal-vortex` (`VortexPlanBuilder` + `IoScheduler` + simulated 30 ms and 50 ms object storage).

use std::sync::Arc;

use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::validity::Validity;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_buffer::{Buffer, ByteBuffer, ByteBufferMut};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_file::{
    OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings,
};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

use crate::VortexPlanBuilder;
use scandal::compile::ScanProgram;
use scandal::host::HostScanTelemetry;
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectSpec, PhysicalReadResult};
use scandal::kernel::{LateMaterializationMode, ObjectLatencyProfile};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::{ColMask, FieldId, Plan, and, col, gt_eq, lit, lt};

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

#[derive(Clone, Copy, Debug, Default)]
struct VortexSimStats {
    rtt_waves: u64,
    physical_gets: u64,
    bytes_read: u64,
    simulated_wall_ns: u64,
}

fn slice_vortex_read(
    file_bytes: &ByteBuffer,
    read: &ByteRead,
) -> Result<PhysicalReadResult, Arc<VortexError>> {
    let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);
    let (start, end, align) = match *read {
        ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            alignment,
        } => (offset, offset.saturating_add(u64::from(len)), alignment),
        ByteRead::Suffix { len_bytes: len } => {
            let actual = u64::from(len).min(total_len);
            (total_len - actual, total_len, read.alignment())
        }
    };
    let s = usize::try_from(start).map_err(|e| Arc::new(vortex_err!("{e}")))?;
    let e = usize::try_from(end).map_err(|e| Arc::new(vortex_err!("{e}")))?;
    if e > file_bytes.len() || s > e {
        return Err(Arc::new(vortex_err!(
            "out-of-bounds Vortex read {s}..{e} (len={})",
            file_bytes.len()
        )));
    }
    let sliced = file_bytes.slice(s..e).aligned(align);
    Ok(PhysicalReadResult::new(
        BufferHandle::new_host(sliced),
        Some(total_len),
    ))
}

fn run_vortex_s3_scan(
    session: &VortexSession,
    plan: Arc<Plan>,
    program: Arc<ScanProgram>,
    scheduler: Arc<IoScheduler>,
    file_bytes: &ByteBuffer,
    options: ScanOptions,
    profile: ObjectLatencyProfile,
) -> VortexResult<(Vec<i64>, VortexSimStats, HostScanTelemetry)> {
    let scan = Scan::builder_with_scheduler(
        plan,
        ScanRequest::from(program),
        Arc::clone(&scheduler),
        ScanOrder::RowOrdered,
    )?
    .with_options(options)
    .start();
    let mut worker = scan.worker();
    let mut exec_ctx = session.create_execution_ctx();
    let mut out_prices = Vec::new();
    let mut stats = VortexSimStats::default();

    for _ in 0..8_192_u32 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute()?)?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut exec_ctx)?;
                let col_price = st
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut exec_ctx)?;
                out_prices.extend_from_slice(col_price.as_slice::<i64>());
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                let mut reads = Vec::new();
                scheduler.take_reads(usize::MAX, &mut reads);
                if reads.is_empty() {
                    vortex_bail!("Vortex S3 worker blocked with 0 queued reads");
                }
                let count = u64::try_from(reads.len()).unwrap_or(u64::MAX);
                let mut wave_bytes: u64 = 0;
                for read in reads {
                    let len = u64::try_from(read.read.len()).unwrap_or(u64::MAX);
                    wave_bytes = wave_bytes.saturating_add(len);
                    let res = slice_vortex_read(file_bytes, &read.read);
                    scheduler.complete(read.id, res);
                }
                let xfer_ns = if profile.bandwidth_bytes_per_sec == 0 {
                    0
                } else {
                    let ns = u128::from(wave_bytes).saturating_mul(1_000_000_000)
                        / u128::from(profile.bandwidth_bytes_per_sec);
                    u64::try_from(ns).unwrap_or(u64::MAX)
                };
                stats.rtt_waves = stats.rtt_waves.saturating_add(1);
                stats.physical_gets = stats.physical_gets.saturating_add(count);
                stats.bytes_read = stats.bytes_read.saturating_add(wave_bytes);
                stats.simulated_wall_ns = stats
                    .simulated_wall_ns
                    .saturating_add(profile.rtt_ns.saturating_add(xfer_ns));
            }
            ScanWorkerProgress::Done => return Ok((out_prices, stats, scan.telemetry())),
        }
    }
    vortex_bail!("Vortex S3 scan exceeded step budget")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vortex_file_q6_adaptive_1rtt_vs_2rtt_and_nvme_parity() -> VortexResult<()> {
        for rtt_ns in [30_000_000, 50_000_000] {
            check_q6(ObjectLatencyProfile::new(
                rtt_ns,
                ObjectLatencyProfile::DEFAULT_OBJECT_STORE_BW_BPS,
            ))?;
        }
        Ok(())
    }

    fn check_q6(s3_profile: ObjectLatencyProfile) -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let num_rows: usize = 32_768;

            // Build a real multi-block Vortex file with TPC-H Q6 shape where ~25% of rows in every
            // zone match (so zone stats cannot prune any zone, exercising data-segment materialization!):
            // - `shipdate`, `discount`, `quantity` (3 filter columns)
            // - `pad0`, `pad1` (unreferenced wide columns separating filter & payload segments)
            // - `extendedprice` (projected payload column)
            let mut shipdate = Vec::with_capacity(num_rows);
            let mut discount = Vec::with_capacity(num_rows);
            let mut quantity = Vec::with_capacity(num_rows);
            let mut pad0 = Vec::with_capacity(num_rows);
            let mut pad1 = Vec::with_capacity(num_rows);
            let mut extendedprice = Vec::with_capacity(num_rows);
            let mut expected_prices = Vec::new();

            for i in 0..num_rows {
                let is_match = (i % 4) == 0; // 25% selectivity across every zone
                let i_i32 = i32::try_from(i).unwrap_or(0);
                let i_i64 = i64::try_from(i).unwrap_or(0);
                shipdate.push(if is_match {
                    9_000 + (i_i32 % 300)
                } else {
                    8_000 + (i_i32 % 500)
                });
                discount.push(if is_match { 6 } else { 2 });
                quantity.push(if is_match { 12 } else { 35 });
                // Pseudo-random incompressible padding so column segments sit far apart in the file.
                let noise = i_i64
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                pad0.push(noise);
                pad1.push(noise ^ 0x5555_AAAA_5555_AAAA);
                let price = i_i64 * 100 + 42;
                extendedprice.push(price);
                if is_match {
                    expected_prices.push(price);
                }
            }

            let struct_arr = StructArray::from_fields(&[
                (
                    "shipdate",
                    PrimitiveArray::new(Buffer::from(shipdate), Validity::NonNullable).into_array(),
                ),
                (
                    "discount",
                    PrimitiveArray::new(Buffer::from(discount), Validity::NonNullable).into_array(),
                ),
                (
                    "quantity",
                    PrimitiveArray::new(Buffer::from(quantity), Validity::NonNullable).into_array(),
                ),
                (
                    "pad0",
                    PrimitiveArray::new(Buffer::from(pad0), Validity::NonNullable).into_array(),
                ),
                (
                    "pad1",
                    PrimitiveArray::new(Buffer::from(pad1), Validity::NonNullable).into_array(),
                ),
                (
                    "extendedprice",
                    PrimitiveArray::new(Buffer::from(extendedprice), Validity::NonNullable)
                        .into_array(),
                ),
            ])?
            .into_array();

            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(8_192)
                .with_data_block_target_bytes(None)
                .build();
            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut buf, struct_arr.to_array_stream())
                .await?;
            let file_bytes = buf.freeze();
            let file_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);
            let vxf = session.open_options().open_buffer(file_bytes.clone())?;

            let pred = and(
                and(
                    gt_eq(col("shipdate"), lit(9_000_i32)),
                    gt_eq(col("discount"), lit(5_i32)),
                ),
                lt(col("quantity"), lit(24_i32)),
            )
            .bind(vxf.footer().layout().dtype())?;
            let proj = ColMask::from_indices(vec![FieldId(5)]);

            // 1. Simulated object storage under `AlwaysLate` (2+ RTT waves).
            let sched_late = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
            let obj_late = sched_late.register(
                ObjectSpec::object_storage(
                    "s3://vortex-bench/lineitem-late.vortex",
                    Some(file_len),
                )
                .with_latency_profile(s3_profile),
            );
            let plan_late = VortexPlanBuilder::new(session.clone(), obj_late).build(
                vxf.footer().layout(),
                vxf.segment_source(),
                Arc::clone(vxf.footer().segment_map()),
            )?;
            let program_late = Arc::new(ScanProgram::compile(
                plan_late.dtype(),
                Some(pred.clone()),
                proj.clone(),
            )?);
            let (prices_late, stats_late, telem_late) = run_vortex_s3_scan(
                &session,
                plan_late,
                program_late,
                sched_late,
                &file_bytes,
                ScanOptions::new()
                    .with_late_materialization_mode(LateMaterializationMode::AlwaysLate),
                s3_profile,
            )?;

            // 2. Simulated object storage under default `Adaptive` cost gate -> collapses to 1 RTT wave!
            let sched_adap = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
            let obj_adap = sched_adap.register(
                ObjectSpec::object_storage(
                    "s3://vortex-bench/lineitem-adap.vortex",
                    Some(file_len),
                )
                .with_latency_profile(s3_profile),
            );
            let plan_adap = VortexPlanBuilder::new(session.clone(), obj_adap).build(
                vxf.footer().layout(),
                vxf.segment_source(),
                Arc::clone(vxf.footer().segment_map()),
            )?;
            let program_adap = Arc::new(ScanProgram::compile(
                plan_adap.dtype(),
                Some(pred.clone()),
                proj.clone(),
            )?);
            let (prices_adap, stats_adap, telem_adap) = run_vortex_s3_scan(
                &session,
                plan_adap,
                program_adap,
                sched_adap,
                &file_bytes,
                ScanOptions::new(),
                s3_profile,
            )?;

            // 3. Local NVMe (`50 µs` RTT) under default `Adaptive` cost gate -> stays 100% late-mat!
            let nvme_profile = ObjectLatencyProfile::nvme();
            let sched_nvme = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
            let obj_nvme =
                sched_nvme.register(ObjectSpec::nvme("/nvme/lineitem.vortex", Some(file_len)));
            let plan_nvme = VortexPlanBuilder::new(session.clone(), obj_nvme).build(
                vxf.footer().layout(),
                vxf.segment_source(),
                Arc::clone(vxf.footer().segment_map()),
            )?;
            let program_nvme = Arc::new(ScanProgram::compile(plan_nvme.dtype(), Some(pred), proj)?);
            let (prices_nvme, _stats_nvme, telem_nvme) = run_vortex_s3_scan(
                &session,
                plan_nvme,
                program_nvme,
                sched_nvme,
                &file_bytes,
                ScanOptions::new(),
                nvme_profile,
            )?;

            assert_eq!(prices_late, expected_prices);
            assert_eq!(prices_adap, expected_prices);
            assert_eq!(prices_nvme, expected_prices);

            assert_eq!(telem_late.morsels_offered_fused_reads, 0);
            assert!(telem_late.morsels_with_deferred_reads > 0);

            assert!(
                telem_adap.morsels_offered_fused_reads > 0,
                "Vortex Q6 on object storage scan must fuse morsels into 1-RTT"
            );
            assert_eq!(telem_adap.morsels_with_deferred_reads, 0);
            assert_eq!(
                stats_adap.rtt_waves, 1,
                "entire S3 Vortex Q6 scan must finish in 1 RTT wave (AlwaysLate took {} waves)",
                stats_late.rtt_waves
            );
            assert!(
                stats_adap.rtt_waves < stats_late.rtt_waves,
                "adaptive S3 RTT waves ({}) must beat AlwaysLate ({})",
                stats_adap.rtt_waves,
                stats_late.rtt_waves
            );
            assert!(
                stats_adap.simulated_wall_ns < stats_late.simulated_wall_ns,
                "adaptive S3 simulated wall time ({} ms) must beat AlwaysLate ({} ms)",
                stats_adap.simulated_wall_ns / 1_000_000,
                stats_late.simulated_wall_ns / 1_000_000
            );

            // NVMe stays strictly late-materialized (zero behavior change on local SSD).
            assert_eq!(telem_nvme.morsels_offered_fused_reads, 0);
            assert!(telem_nvme.morsels_with_deferred_reads > 0);

            Ok(())
        })
    }
}
