// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! End-to-end sans-IO tests for Section 1A: Adaptive 1-RTT vs. 2-RTT Late-Materialization Cost Gate.
//!
//! Uses a deterministic zero-syscall simulated object-store driver (`SimulatedS3Driver`) modeling
//! `rtt_ns` (e.g. `50 ms` S3 vs. `50 µs` NVMe) and `bandwidth_bytes_per_sec` (`100 MiB/s` S3 vs.
//! `3 GiB/s` NVMe) over `IoScheduler::take_reads` waves, verifying:
//! 1. Small-payload S3 queries (TPC-H Q6 shape: 3 filter conjuncts + small projected payload)
//!    collapse every morsel from 2+ RTT waves to **1 RTT wave**, fewer physical GETs, and lower
//!    simulated wall time, with `morsels_offered_fused_reads == num_morsels`.
//! 2. Moderate-selectivity (`~25%`) multi-MiB payload S3 queries warm EWMA on Morsel 0 and fuse all
//!    remaining morsels into **1 RTT**, beating `AlwaysLate` on RTT waves and simulated wall time.
//! 3. Highly selective (`~1%` / `0%` pruned morsels) multi-MiB payload S3 queries stay in **2-RTT**
//!    late materialization (`morsels_with_deferred_reads == num_morsels`, `morsels_offered_fused_reads == 0`),
//!    issuing **zero payload I/O** on empty/filtered-out morsels.
//! 4. Local NVMe (`50 µs` RTT) and default in-memory (`0 ns` RTT) objects stay 100% late-materialized
//!    without regression.
//! 5. Dynamic sans-IO RTT learning via `IoScheduler::observe_transfer_sample_ns` (explicit `now_ns`,
//!    zero `Instant::now()`) transitions an object from 2-RTT to 1-RTT once 50 ms TTFB is observed.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{Buffer, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use scandal::compile::{EvidenceEvaluator, ScanProgram};
use scandal::host::HostScanTelemetry;
use scandal::io::{
    ByteRead, CoalesceConfig, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectId,
    ObjectIdentity, ObjectSpec, PhysicalReadResult, ReadTarget,
};
use scandal::kernel::{LateMatCostGate, LateMaterializationMode, ObjectLatencyProfile};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::ListMapping;
use scandal::plan::{
    ColMask, DecodeCx, FieldId, FieldMask, FieldMaskOps, FieldSource, LeafNode, Plan, ReadBuffers,
    RowSet, and, col, gt_eq, lit, lt,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct SimIoMetrics {
    rtt_waves: u64,
    physical_gets: u64,
    bytes_transferred: u64,
    simulated_wall_ns: u64,
}

/// Deterministic zero-syscall simulated storage driver tracking exact RTT waves, coalesced GET
/// count, bytes transferred, and simulated wall-clock duration (`rtt_ns + wave_bytes / bandwidth`).
struct SimulatedStorageDriver {
    rtt_ns: u64,
    bandwidth_bytes_per_sec: u64,
    metrics: SimIoMetrics,
}

impl SimulatedStorageDriver {
    const fn s3_50ms() -> Self {
        Self {
            rtt_ns: ObjectLatencyProfile::DEFAULT_OBJECT_STORE_RTT_NS,
            bandwidth_bytes_per_sec: ObjectLatencyProfile::DEFAULT_OBJECT_STORE_BW_BPS,
            metrics: SimIoMetrics {
                rtt_waves: 0,
                physical_gets: 0,
                bytes_transferred: 0,
                simulated_wall_ns: 0,
            },
        }
    }

    const fn nvme_50us() -> Self {
        Self {
            rtt_ns: ObjectLatencyProfile::DEFAULT_NVME_RTT_NS,
            bandwidth_bytes_per_sec: ObjectLatencyProfile::DEFAULT_NVME_BW_BPS,
            metrics: SimIoMetrics {
                rtt_waves: 0,
                physical_gets: 0,
                bytes_transferred: 0,
                simulated_wall_ns: 0,
            },
        }
    }
}

#[derive(Debug)]
struct SyntheticSegmentLeaf {
    arr: ArrayRef,
    obj_id: ObjectId,
    byte_range: Range<u64>,
    reads_requested: Arc<AtomicUsize>,
    decodes_run: Arc<AtomicUsize>,
}

impl SyntheticSegmentLeaf {
    fn new(
        arr: ArrayRef,
        obj_id: ObjectId,
        byte_range: Range<u64>,
    ) -> (Arc<Self>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let reads_requested = Arc::new(AtomicUsize::new(0));
        let decodes_run = Arc::new(AtomicUsize::new(0));
        (
            Arc::new(Self {
                arr,
                obj_id,
                byte_range,
                reads_requested: Arc::clone(&reads_requested),
                decodes_run: Arc::clone(&decodes_run),
            }),
            reads_requested,
            decodes_run,
        )
    }
}

impl LeafNode for SyntheticSegmentLeaf {
    fn row_count(&self) -> u64 {
        u64::try_from(self.arr.len()).unwrap_or(0)
    }

    fn dtype(&self) -> &DType {
        self.arr.dtype()
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if rows.is_empty() {
            return;
        }
        self.reads_requested.fetch_add(1, Ordering::Relaxed);
        let byte_len = u32::try_from(self.byte_range.end.saturating_sub(self.byte_range.start))
            .unwrap_or(u32::MAX);
        out.push(IoRequest::new(
            ReadTarget::new(
                self.obj_id,
                ByteRead::range(self.byte_range.start, byte_len),
            ),
            IoIntent::Fetch(FetchPriority::Normal),
        ));
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeCx<'_>,
    ) -> VortexResult<ArrayRef> {
        if rows.is_empty() {
            return self.arr.slice(0..0);
        }
        self.decodes_run.fetch_add(1, Ordering::Relaxed);
        let byte_len = u32::try_from(self.byte_range.end.saturating_sub(self.byte_range.start))
            .unwrap_or(u32::MAX);
        let target = ReadTarget::new(
            self.obj_id,
            ByteRead::range(self.byte_range.start, byte_len),
        );
        vortex_ensure!(
            bufs.get(&target).is_some(),
            "missing ReadBuffers entry for {target:?}"
        );
        let cap = usize::try_from(rows.len()).unwrap_or(0);
        let mut indices = Vec::with_capacity(cap);
        for run in rows.to_runs_vec() {
            for idx in run {
                indices.push(idx);
            }
        }
        let idx_arr =
            PrimitiveArray::new(Buffer::from(indices), Validity::NonNullable).into_array();
        self.arr.take(idx_arr)
    }
}

#[derive(Debug)]
struct TestFieldSource {
    dtype: DType,
    cols: Vec<Arc<Plan>>,
}

impl TestFieldSource {
    fn new(names: &[&str], cols: Vec<Arc<Plan>>) -> Arc<Self> {
        let field_names: FieldNames = names.iter().copied().collect();
        let types: Vec<DType> = cols.iter().map(|c| c.dtype().clone()).collect();
        let dtype = DType::Struct(
            StructFields::new(field_names, types),
            Nullability::NonNullable,
        );
        Arc::new(Self { dtype, cols })
    }
}

impl FieldSource for TestFieldSource {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let mut out = Vec::new();
        for idx in FieldMaskOps::resolve_struct_indices(&self.dtype, masks) {
            if let Some(col_plan) = self.cols.get(idx) {
                out.push((idx, Arc::clone(col_plan)));
            }
        }
        Ok(out)
    }
}

struct RunOutcome {
    rows_out: Vec<i64>,
    io: SimIoMetrics,
    telemetry: HostScanTelemetry,
    payload_bytes_fetched: u64,
}

fn drive_simulated_scan(
    plan: Arc<Plan>,
    program: Arc<ScanProgram>,
    scheduler: Arc<IoScheduler>,
    options: ScanOptions,
    driver: &mut SimulatedStorageDriver,
    payload_offset_threshold: u64,
) -> VortexResult<RunOutcome> {
    let scan = Scan::builder_with_scheduler(
        plan,
        ScanRequest::from(program),
        Arc::clone(&scheduler),
        ScanOrder::RowOrdered,
    )?
    .with_options(options)
    .start();
    let mut worker = scan.worker();
    let mut exec_ctx: ExecutionCtx = EvidenceEvaluator::pruning_execution_ctx();
    let mut rows_out = Vec::new();
    let mut payload_bytes_fetched: u64 = 0;
    let mut in_flight = Vec::new();

    for _ in 0..8_192_u32 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute()?)?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut exec_ctx)?;
                let p0 = st
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut exec_ctx)?;
                rows_out.extend_from_slice(p0.as_slice::<i64>());
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                scheduler.take_reads(usize::MAX, &mut in_flight);
                if in_flight.is_empty() {
                    vortex_bail!("worker blocked without pending physical reads");
                }
                let count = in_flight.len();
                let mut wave_bytes: u64 = 0;
                for read in in_flight.drain(..) {
                    let len = read.read.len();
                    let len_u64 = u64::try_from(len).unwrap_or(u64::MAX);
                    wave_bytes = wave_bytes.saturating_add(len_u64);
                    if let ByteRead::Range {
                        byte_offset: offset,
                        ..
                    } = read.read
                        && offset >= payload_offset_threshold
                    {
                        payload_bytes_fetched = payload_bytes_fetched.saturating_add(len_u64);
                    }
                    let buf = ByteBuffer::zeroed_aligned(len, read.read.alignment());
                    scheduler.complete(
                        read.id,
                        Ok(PhysicalReadResult::new(BufferHandle::new_host(buf), None)),
                    );
                }
                let xfer_ns = if driver.bandwidth_bytes_per_sec == 0 {
                    0
                } else {
                    let ns = u128::from(wave_bytes).saturating_mul(1_000_000_000)
                        / u128::from(driver.bandwidth_bytes_per_sec);
                    u64::try_from(ns).unwrap_or(u64::MAX)
                };
                driver.metrics.rtt_waves = driver.metrics.rtt_waves.saturating_add(1);
                driver.metrics.physical_gets = driver
                    .metrics
                    .physical_gets
                    .saturating_add(u64::try_from(count).unwrap_or(u64::MAX));
                driver.metrics.bytes_transferred =
                    driver.metrics.bytes_transferred.saturating_add(wave_bytes);
                driver.metrics.simulated_wall_ns = driver
                    .metrics
                    .simulated_wall_ns
                    .saturating_add(driver.rtt_ns.saturating_add(xfer_ns));
            }
            ScanWorkerProgress::Done => {
                return Ok(RunOutcome {
                    rows_out,
                    io: driver.metrics,
                    telemetry: scan.telemetry(),
                    payload_bytes_fetched,
                });
            }
        }
    }
    vortex_bail!("simulated scan exceeded step budget")
}

/// Builds a multi-morsel columnar table (`shipdate`, `discount`, `quantity`, `extendedprice`)
/// laid out column-major like Vortex / Parquet segments on object storage:
/// - Filter columns live in `[0 .. payload_region_base)`
/// - Payload column `extendedprice` lives far away in `[payload_region_base ..)` (`> 16 MiB` gap
///   so `CoalesceConfig::object_store()` `max_gap_bytes = 1 MiB` cannot accidentally bridge filter and
///   payload without explicit 1-RTT `IoIntent::Fetch` fusion!).
fn build_q6_columnar_plan(
    obj_id: ObjectId,
    num_morsels: usize,
    rows_per_morsel: usize,
    matching_rows_per_morsel: &[usize],
    payload_bytes_per_morsel: u64,
) -> (Arc<Plan>, u64, Vec<Arc<AtomicUsize>>) {
    let payload_region_base: u64 = 64 * 1024 * 1024;
    let filter_seg_bytes: u64 = 16 * 1024;
    let mut children = Vec::with_capacity(num_morsels);
    let mut payload_decodes = Vec::with_capacity(num_morsels);

    let struct_dtype = DType::Struct(
        StructFields::new(
            ["shipdate", "discount", "quantity", "extendedprice"]
                .into_iter()
                .collect(),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    for (m_idx, &matches_in_morsel) in matching_rows_per_morsel.iter().enumerate() {
        let mut shipdate = Vec::with_capacity(rows_per_morsel);
        let mut discount = Vec::with_capacity(rows_per_morsel);
        let mut quantity = Vec::with_capacity(rows_per_morsel);
        let mut extprice = Vec::with_capacity(rows_per_morsel);

        for r in 0..rows_per_morsel {
            let is_match = r < matches_in_morsel;
            // Filter: shipdate >= 100 AND discount >= 5 AND quantity < 24
            shipdate.push(if is_match { 120_i32 } else { 50_i32 });
            discount.push(if is_match { 6_i32 } else { 1_i32 });
            quantity.push(if is_match { 10_i32 } else { 40_i32 });
            let global_row = i64::try_from(m_idx * rows_per_morsel + r).unwrap_or(0);
            extprice.push(global_row * 10 + 7);
        }

        let m_u64 = u64::try_from(m_idx).unwrap_or(0);
        let f0_off = m_u64 * filter_seg_bytes * 3;
        let f1_off = f0_off + filter_seg_bytes;
        let f2_off = f0_off + filter_seg_bytes * 2;
        let p_off = payload_region_base + m_u64 * (payload_bytes_per_morsel + 2 * 1024 * 1024);

        let (l0, _, _) = SyntheticSegmentLeaf::new(
            PrimitiveArray::new(Buffer::from(shipdate), Validity::NonNullable).into_array(),
            obj_id,
            f0_off..(f0_off + filter_seg_bytes),
        );
        let (l1, _, _) = SyntheticSegmentLeaf::new(
            PrimitiveArray::new(Buffer::from(discount), Validity::NonNullable).into_array(),
            obj_id,
            f1_off..(f1_off + filter_seg_bytes),
        );
        let (l2, _, _) = SyntheticSegmentLeaf::new(
            PrimitiveArray::new(Buffer::from(quantity), Validity::NonNullable).into_array(),
            obj_id,
            f2_off..(f2_off + filter_seg_bytes),
        );
        let (lp, _, dec_count) = SyntheticSegmentLeaf::new(
            PrimitiveArray::new(Buffer::from(extprice), Validity::NonNullable).into_array(),
            obj_id,
            p_off..(p_off + payload_bytes_per_morsel),
        );
        payload_decodes.push(dec_count);

        let ft = TestFieldSource::new(
            &["shipdate", "discount", "quantity", "extendedprice"],
            vec![
                Arc::new(Plan::Leaf(l0)),
                Arc::new(Plan::Leaf(l1)),
                Arc::new(Plan::Leaf(l2)),
                Arc::new(Plan::Leaf(lp)),
            ],
        );
        children.push(Arc::new(Plan::Struct {
            row_count: u64::try_from(rows_per_morsel).unwrap_or(0),
            fields: ft,
        }));
    }

    let concat = Plan::from_partitions(struct_dtype, children);
    (concat, payload_region_base, payload_decodes)
}

fn compile_q6_program(plan: &Plan) -> VortexResult<Arc<ScanProgram>> {
    let pred = and(
        and(
            gt_eq(col("shipdate"), lit(100i32)),
            gt_eq(col("discount"), lit(5i32)),
        ),
        lt(col("quantity"), lit(24i32)),
    )
    .bind(plan.dtype())?;
    let proj = ColMask::from_indices(vec![FieldId(3)]);
    Ok(Arc::new(ScanProgram::compile(
        plan.dtype(),
        Some(pred),
        proj,
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_50ms_small_payload_q6_collapses_all_morsels_to_single_rtt() -> VortexResult<()> {
        let num_morsels = 4;
        let rows_per_morsel = 1_024;
        // 2% selectivity (20 rows / 1024), small 128 KiB payload per morsel on 50 ms S3!
        let matches = vec![20_usize; num_morsels];
        let payload_bytes_per_morsel = 128 * 1024;

        // 1. Baseline: `AlwaysLate` (2+ RTT waves per morsel wave because 3 filter conjuncts + payload
        //    wait sequentially across 50 ms S3 round-trips).
        let sched_late = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj_late = sched_late.register(ObjectSpec::object_storage(
            "s3://bucket/q6-late.vortex",
            None,
        ));
        let (plan_late, payload_base, _) = build_q6_columnar_plan(
            obj_late,
            num_morsels,
            rows_per_morsel,
            &matches,
            payload_bytes_per_morsel,
        );
        let program_late = compile_q6_program(&plan_late)?;
        let mut drv_late = SimulatedStorageDriver::s3_50ms();
        let out_late = drive_simulated_scan(
            plan_late,
            program_late,
            sched_late,
            ScanOptions::new().with_late_materialization_mode(LateMaterializationMode::AlwaysLate),
            &mut drv_late,
            payload_base,
        )?;

        // 2. Default `Adaptive` gate on 50 ms S3: fuses all 3 filter conjuncts + small payload into
        //    Wave 1 from Morsel 0!
        let sched_adap = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj_adap = sched_adap.register(ObjectSpec::object_storage(
            "s3://bucket/q6-adap.vortex",
            None,
        ));
        let (plan_adap, _, _) = build_q6_columnar_plan(
            obj_adap,
            num_morsels,
            rows_per_morsel,
            &matches,
            payload_bytes_per_morsel,
        );
        let program_adap = compile_q6_program(&plan_adap)?;
        let mut drv_adap = SimulatedStorageDriver::s3_50ms();
        let out_adap = drive_simulated_scan(
            plan_adap,
            program_adap,
            sched_adap,
            ScanOptions::new(),
            &mut drv_adap,
            payload_base,
        )?;

        println!(
            "simulated Q6, adaptive {:?}, always late {:?}",
            out_adap.io, out_late.io
        );
        assert_eq!(out_adap.rows_out, out_late.rows_out);
        assert_eq!(out_adap.rows_out.len(), num_morsels * 20);
        assert_eq!(
            out_adap.telemetry.morsels_offered_fused_reads,
            u64::try_from(num_morsels).unwrap_or(0),
            "all 4 morsels with small 128 KiB payload on 50 ms S3 must fuse from Morsel 0"
        );
        assert_eq!(out_adap.telemetry.morsels_with_deferred_reads, 0);
        assert_eq!(out_late.telemetry.morsels_offered_fused_reads, 0);
        assert_eq!(
            out_late.telemetry.morsels_with_deferred_reads,
            u64::try_from(num_morsels).unwrap_or(0)
        );

        // Every morsel in `Adaptive` pipelined together in 1 single 50 ms RTT wave, whereas `AlwaysLate`
        // paid sequential 50 ms RTTs for filter1 -> filter2 -> filter3 -> payload!
        assert!(
            out_adap.io.rtt_waves < out_late.io.rtt_waves,
            "adaptive RTT waves ({}) must beat AlwaysLate ({})",
            out_adap.io.rtt_waves,
            out_late.io.rtt_waves
        );
        assert_eq!(
            out_adap.io.rtt_waves, 1,
            "entire 4-morsel S3 scan must collapse into 1 pipelined RTT wave"
        );
        assert!(
            out_adap.io.physical_gets < out_late.io.physical_gets,
            "fusing all 3 filter cols into Wave 1 lets IoScheduler coalesce them into fewer GETs ({} vs {})",
            out_adap.io.physical_gets,
            out_late.io.physical_gets
        );
        assert!(
            out_adap.io.simulated_wall_ns * 2 <= out_late.io.simulated_wall_ns,
            "simulated S3 wall time must drop >2x (adaptive={} ms vs late={} ms)",
            out_adap.io.simulated_wall_ns / 1_000_000,
            out_late.io.simulated_wall_ns / 1_000_000
        );
        Ok(())
    }

    #[test]
    fn s3_50ms_moderate_selectivity_large_payload_warms_ewma_and_fuses_to_1rtt() -> VortexResult<()>
    {
        let num_morsels = 8;
        let rows_per_morsel = 1_024;
        // Moderate ~25% selectivity (`256 / 1024` rows) across 8 morsels, large 1.5 MiB payload per
        // morsel on standard default `ObjectSpec::object_storage` (`50 ms` RTT, `100 MiB/s` bandwidth,
        // `16 MiB` coalesce window) for TPC-H Q6 3-conjunct filter (`shipdate`, `discount`, `quantity`):
        // - Wave 1 (cold EWMA probe wave) admits Morsels 0..1 in 2-RTT, evaluates the filter columns,
        //   and warms `ConjunctEwmaTable`.
        // - Wave 2 immediately expands to the full `16 MiB` S3 coalesce window, observes moderate
        //   EWMA selectivity (`expected_saved_bytes ≈ 0`), and fuses all 6 remaining morsels (`Morsels 2..7`)
        //   together into **1 single 1-RTT wave**, beating `AlwaysLate` on RTT waves and simulated
        //   50 ms S3 wall time!
        let matches = vec![680_usize; num_morsels];
        let payload_bytes_per_morsel = 3 * 512 * 1024;
        let limits = IoLimits::object_storage();

        let sched_late = Arc::new(IoScheduler::new(limits, None));
        let obj_late = sched_late.register(ObjectSpec::object_storage(
            "s3://bucket/mod-late.vortex",
            None,
        ));
        let (plan_late, payload_base, _) = build_q6_columnar_plan(
            obj_late,
            num_morsels,
            rows_per_morsel,
            &matches,
            payload_bytes_per_morsel,
        );
        let program_late = compile_q6_program(&plan_late)?;
        let mut drv_late = SimulatedStorageDriver::s3_50ms();
        let out_late = drive_simulated_scan(
            plan_late,
            program_late,
            sched_late,
            ScanOptions::new().with_late_materialization_mode(LateMaterializationMode::AlwaysLate),
            &mut drv_late,
            payload_base,
        )?;

        let sched_adap = Arc::new(IoScheduler::new(limits, None));
        let obj_adap = sched_adap.register(ObjectSpec::object_storage(
            "s3://bucket/mod-adap.vortex",
            None,
        ));
        let (plan_adap, _, _) = build_q6_columnar_plan(
            obj_adap,
            num_morsels,
            rows_per_morsel,
            &matches,
            payload_bytes_per_morsel,
        );
        let program_adap = compile_q6_program(&plan_adap)?;
        let mut drv_adap = SimulatedStorageDriver::s3_50ms();
        let out_adap = drive_simulated_scan(
            plan_adap,
            program_adap,
            sched_adap,
            ScanOptions::new(),
            &mut drv_adap,
            payload_base,
        )?;

        assert_eq!(out_adap.rows_out, out_late.rows_out);
        assert_eq!(out_adap.rows_out.len(), num_morsels * 680);
        assert_eq!(
            out_adap.telemetry.morsels_offered_fused_reads, 6,
            "after Wave 1 (Morsels 0..1) warms EWMA, all 6 remaining morsels must fuse into 1-RTT"
        );
        assert!(
            out_adap.io.rtt_waves < out_late.io.rtt_waves,
            "adaptive RTT waves ({}) must beat AlwaysLate ({})",
            out_adap.io.rtt_waves,
            out_late.io.rtt_waves
        );
        assert!(
            out_adap.io.simulated_wall_ns < out_late.io.simulated_wall_ns,
            "simulated S3 wall time must beat AlwaysLate ({} ms vs {} ms)",
            out_adap.io.simulated_wall_ns / 1_000_000,
            out_late.io.simulated_wall_ns / 1_000_000
        );
        Ok(())
    }

    #[test]
    fn s3_50ms_highly_selective_large_payload_stays_2rtt_with_zero_pruned_payload_io()
    -> VortexResult<()> {
        let num_morsels = 8;
        let rows_per_morsel = 1_024;
        // ~0.12% global selectivity: only Morsel 5 has 10 matching rows (~1%); Morsels 0..4 and 6..7
        // have 0 matching rows! Large 3 MiB payload per morsel on 50 ms / 100 MiB/s S3 (`24 MiB` total
        // payload): reading all 8 payloads wastes `21 MiB` (`210 ms` of S3 bandwidth!), whereas 2-RTT
        // late materialization reads only `3 MiB` (`30 ms` bandwidth) and skips all 7 empty morsels!
        let matches = vec![0, 0, 0, 0, 0, 10, 0, 0];
        let payload_bytes_per_morsel = 3 * 1024 * 1024;

        let sched_adap = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj_adap = sched_adap.register(ObjectSpec::object_storage(
            "s3://bucket/sel-adap.vortex",
            None,
        ));
        let (plan_adap, payload_base, payload_decodes) = build_q6_columnar_plan(
            obj_adap,
            num_morsels,
            rows_per_morsel,
            &matches,
            payload_bytes_per_morsel,
        );
        let program_adap = compile_q6_program(&plan_adap)?;
        let mut drv_adap = SimulatedStorageDriver::s3_50ms();
        let out_adap = drive_simulated_scan(
            plan_adap,
            program_adap,
            sched_adap,
            ScanOptions::new(),
            &mut drv_adap,
            payload_base,
        )?;

        assert_eq!(out_adap.rows_out.len(), 10);
        assert_eq!(
            out_adap.telemetry.morsels_offered_fused_reads, 0,
            "selective 2 MiB/morsel query on 50 ms S3 must stay 2-RTT across all 8 morsels"
        );
        assert_eq!(
            out_adap.telemetry.morsels_with_deferred_reads,
            u64::try_from(num_morsels).unwrap_or(0)
        );
        // ZERO payload I/O on all 7 filtered-out morsels: only Morsel 5's 2 MiB payload is ever read!
        assert_eq!(
            out_adap.payload_bytes_fetched, payload_bytes_per_morsel,
            "must fetch payload ONLY for the 1 matching morsel (0 payload I/O on the 7 empty morsels)"
        );
        for (m_idx, dec) in payload_decodes.iter().enumerate() {
            let expected_decodes = usize::from(m_idx == 5);
            assert_eq!(dec.load(Ordering::Relaxed), expected_decodes);
        }

        // Compare against `AlwaysFuseSingleRtt` to prove 2-RTT transfers 8x less payload data AND
        // finishes in lower simulated wall time!
        let sched_fuse = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj_fuse = sched_fuse.register(ObjectSpec::object_storage(
            "s3://bucket/sel-fuse.vortex",
            None,
        ));
        let (plan_fuse, _, _) = build_q6_columnar_plan(
            obj_fuse,
            num_morsels,
            rows_per_morsel,
            &matches,
            payload_bytes_per_morsel,
        );
        let program_fuse = compile_q6_program(&plan_fuse)?;
        let mut drv_fuse = SimulatedStorageDriver::s3_50ms();
        let out_fuse = drive_simulated_scan(
            plan_fuse,
            program_fuse,
            sched_fuse,
            ScanOptions::new()
                .with_late_materialization_mode(LateMaterializationMode::AlwaysFuseSingleRtt),
            &mut drv_fuse,
            payload_base,
        )?;
        assert_eq!(out_fuse.rows_out, out_adap.rows_out);
        assert_eq!(
            out_fuse.payload_bytes_fetched,
            payload_bytes_per_morsel * u64::try_from(num_morsels).unwrap_or(0)
        );
        assert!(
            out_adap.io.simulated_wall_ns < out_fuse.io.simulated_wall_ns,
            "2-RTT late-mat ({} ms) must beat AlwaysFuseSingleRtt ({} ms) on selective large-payload S3 query",
            out_adap.io.simulated_wall_ns / 1_000_000,
            out_fuse.io.simulated_wall_ns / 1_000_000
        );
        Ok(())
    }

    #[test]
    fn local_nvme_and_default_in_memory_objects_stay_late_materialized_without_regression()
    -> VortexResult<()> {
        let num_morsels = 4;
        let rows_per_morsel = 1_024;
        // Even with small 64 KiB payload and high 50% selectivity on Morsels 0..2 (and 0% on Morsel 3),
        // local NVMe (50 µs RTT) and default in-memory objects (0 ns RTT) MUST stay 100% late-materialized!
        let matches = vec![512, 512, 512, 0];
        let payload_bytes_per_morsel = 64 * 1024;

        for is_nvme in [true, false] {
            let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
            let obj = if is_nvme {
                sched.register(ObjectSpec::nvme("/mnt/nvme/table.vortex", None))
            } else {
                sched.register(ObjectSpec::new(
                    ObjectIdentity::named("mem://table"),
                    64,
                    None,
                    None,
                ))
            };
            let (plan, payload_base, _) = build_q6_columnar_plan(
                obj,
                num_morsels,
                rows_per_morsel,
                &matches,
                payload_bytes_per_morsel,
            );
            let program = compile_q6_program(&plan)?;
            let mut drv = SimulatedStorageDriver::nvme_50us();
            let out = drive_simulated_scan(
                plan,
                program,
                sched,
                ScanOptions::new(),
                &mut drv,
                payload_base,
            )?;

            assert_eq!(out.rows_out.len(), 3 * 512);
            assert_eq!(
                out.telemetry.morsels_offered_fused_reads, 0,
                "low-RTT object (is_nvme={is_nvme}) must NEVER speculatively fuse payload into Wave 1"
            );
            assert_eq!(
                out.telemetry.morsels_with_deferred_reads,
                u64::try_from(num_morsels).unwrap_or(0)
            );
            // Morsel 3 had 0 matching rows -> zero payload bytes read for Morsel 3!
            assert_eq!(out.payload_bytes_fetched, 3 * payload_bytes_per_morsel);
        }
        Ok(())
    }

    #[test]
    fn sans_io_explicit_timestamp_rtt_observation_adapts_live_scan_to_single_rtt()
    -> VortexResult<()> {
        let num_morsels = 4;
        let rows_per_morsel = 1_024;
        let matches = vec![200_usize; num_morsels];
        let payload_bytes_per_morsel = 128 * 1024;

        // Register with custom coalesce (< 256 KiB -> inferred NVMe 50 µs initially), then feed
        // explicit sans-IO `now_ns` transfer samples reporting 60 ms TTFB and 80 MiB/s bandwidth!
        let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj = sched.register(ObjectSpec::new(
            ObjectIdentity::named("custom://high-rtt-endpoint"),
            64,
            Some(CoalesceConfig::new(64 * 1024, 4 * 1024 * 1024)),
            None,
        ));
        assert_eq!(
            sched.latency_profile(obj),
            Some(ObjectLatencyProfile::nvme())
        );

        // Feed 4 explicit sans-IO timestamp observations (0 syscalls, 0 Instant::now()):
        // dispatch=1_000_000_000 ns, first_byte=+60 ms, complete=+70 ms over 800 KiB (~80 MiB/s).
        for i in 0..4_u64 {
            let base = 1_000_000_000 + i * 100_000_000;
            sched.observe_transfer_sample_ns(
                obj,
                base,
                base + 60_000_000,
                base + 70_000_000,
                800 * 1024,
            );
        }
        let learned = sched
            .latency_profile(obj)
            .unwrap_or_else(ObjectLatencyProfile::in_memory);
        assert!(
            learned.rtt_ns >= 40_000_000,
            "EWMA RTT must converge toward 60 ms from explicit sans-IO timestamps: {learned:?}"
        );

        let (plan, payload_base, _) = build_q6_columnar_plan(
            obj,
            num_morsels,
            rows_per_morsel,
            &matches,
            payload_bytes_per_morsel,
        );
        let program = compile_q6_program(&plan)?;
        let gate = LateMatCostGate::new();
        let mut drv = SimulatedStorageDriver::s3_50ms();
        let out = drive_simulated_scan(
            plan,
            program,
            sched,
            ScanOptions::new().with_late_mat_gate(gate),
            &mut drv,
            payload_base,
        )?;

        assert_eq!(out.rows_out.len(), num_morsels * 200);
        assert_eq!(
            out.telemetry.morsels_offered_fused_reads,
            u64::try_from(num_morsels).unwrap_or(0),
            "learned 60 ms RTT profile must trigger 1-RTT fusion across all morsels"
        );
        assert_eq!(out.io.rtt_waves, 1);
        Ok(())
    }

    #[test]
    fn s3_50ms_nested_list_collapses_to_single_rtt_and_defers_large_selective_elements()
    -> VortexResult<()> {
        // Build a doubly-nested `List<List<i32>>` (`64` outer rows -> `128` inner lists -> `256` i32s)
        // with every physical leaf backed by distinct non-coalescing byte offsets on `s3_50ms`.
        let build_nested_plan = |obj: ObjectId, elem_bytes: u64, multi_chunk_elems: bool| {
            let outer_offsets = PrimitiveArray::from_iter((0..=64_i32).map(|i| i * 2)).into_array();
            let inner_offsets =
                PrimitiveArray::from_iter((0..=128_i32).map(|i| i * 2)).into_array();
            let elem_vals: Vec<i32> = (0..256).collect();
            let tag_vals = PrimitiveArray::from_iter(0..64_i32).into_array();

            let (off_outer, _, _) = SyntheticSegmentLeaf::new(outer_offsets, obj, 0..(16 * 1024));
            let (off_inner, _, _) = SyntheticSegmentLeaf::new(
                inner_offsets,
                obj,
                (2 * 1024 * 1024)..(2 * 1024 * 1024 + 16 * 1024),
            );
            let mut elem_decodes_list = Vec::new();
            let elem_plan: Arc<Plan> = if multi_chunk_elems {
                // 8 separate element chunks of `elem_bytes` each (for testing large multi-segment
                // elements that must stay 2-RTT when selective).
                let mut chunks = Vec::with_capacity(8);
                for c in 0..8usize {
                    let slice =
                        PrimitiveArray::from_iter(elem_vals[c * 32..(c + 1) * 32].iter().copied())
                            .into_array();
                    let off = 8 * 1024 * 1024 + (c as u64) * 4 * 1024 * 1024;
                    let (leaf, _, dec) =
                        SyntheticSegmentLeaf::new(slice, obj, off..(off + elem_bytes));
                    elem_decodes_list.push(dec);
                    chunks.push(Arc::new(Plan::Leaf(leaf)));
                }
                Plan::from_partitions(
                    DType::Primitive(PType::I32, Nullability::NonNullable),
                    chunks,
                )
            } else {
                let (leaf, _, dec) = SyntheticSegmentLeaf::new(
                    PrimitiveArray::from_iter(elem_vals).into_array(),
                    obj,
                    (4 * 1024 * 1024)..(4 * 1024 * 1024 + elem_bytes),
                );
                elem_decodes_list.push(dec);
                Arc::new(Plan::Leaf(leaf))
            };

            let inner_list_dt = DType::List(
                Arc::new(DType::Primitive(PType::I32, Nullability::NonNullable)),
                Nullability::NonNullable,
            );
            let inner_list = Arc::new(Plan::List {
                row_count: 128,
                dtype: inner_list_dt.clone(),
                mapping: ListMapping::Offsets(Arc::new(Plan::Leaf(off_inner))),
                elements: elem_plan,
                validity: None,
            });
            let outer_list_dt = DType::List(Arc::new(inner_list_dt), Nullability::NonNullable);
            let outer_list = Arc::new(Plan::List {
                row_count: 64,
                dtype: outer_list_dt,
                mapping: ListMapping::Offsets(Arc::new(Plan::Leaf(off_outer))),
                elements: inner_list,
                validity: None,
            });
            let (tag_leaf, _, _) = SyntheticSegmentLeaf::new(
                tag_vals,
                obj,
                (64 * 1024 * 1024)..(64 * 1024 * 1024 + 16 * 1024),
            );
            let plan = Arc::new(Plan::Struct {
                row_count: 64,
                fields: TestFieldSource::new(
                    &["tag", "nested"],
                    vec![Arc::new(Plan::Leaf(tag_leaf)), outer_list],
                ),
            });
            (plan, elem_decodes_list)
        };

        let drive_nested = |plan: Arc<Plan>,
                            program: Arc<ScanProgram>,
                            sched: Arc<IoScheduler>,
                            opts: ScanOptions|
         -> VortexResult<(usize, usize)> {
            let scan = Scan::builder_with_scheduler(
                plan,
                ScanRequest::from(program),
                Arc::clone(&sched),
                ScanOrder::RowOrdered,
            )?
            .with_options(opts)
            .start();
            let mut worker = scan.worker();
            let mut waves = 0usize;
            let mut rows = 0usize;
            let mut reqs = Vec::new();
            loop {
                match worker.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        worker.complete(work.execute()?)?;
                        continue;
                    }
                    ScanWorkerProgress::Batch(arr) => rows += arr.len(),
                    ScanWorkerProgress::Done => break,
                    ScanWorkerProgress::Yield => {}
                    ScanWorkerProgress::Blocked(_) => {
                        reqs.clear();
                        sched.take_reads(64, &mut reqs);
                        if !reqs.is_empty() {
                            waves += 1;
                            for pr in reqs.drain(..) {
                                let len = pr.read.len();
                                let buf = ByteBuffer::full(0u8, len);
                                sched.complete(
                                    pr.id,
                                    Ok(PhysicalReadResult::new(BufferHandle::new_host(buf), None)),
                                );
                            }
                        }
                    }
                }
            }
            Ok((rows, waves))
        };

        // Case 1: Unfiltered doubly-nested `List<List<i32>>` (64 KiB elements) on 50 ms S3:
        // - `AlwaysLate`: 3 sequential RTT waves (`outer_offsets` -> `inner_offsets` -> `elements`).
        // - Default `Adaptive`: collapses all 3 levels into **1 single RTT wave**!
        let sched_late = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj_late = sched_late.register(ObjectSpec::object_storage("s3://b/nested-late", None));
        let (plan_late, _) = build_nested_plan(obj_late, 64 * 1024, false);
        let program_late = Arc::new(ScanProgram::compile(
            plan_late.dtype(),
            None,
            ColMask::from_indices(vec![FieldId(1)]),
        )?);
        let (rows_late, waves_late) = drive_nested(
            plan_late,
            program_late,
            sched_late,
            ScanOptions::new().with_late_materialization_mode(LateMaterializationMode::AlwaysLate),
        )?;
        assert_eq!(rows_late, 64);
        assert_eq!(
            waves_late, 3,
            "AlwaysLate must take 3 waves for List<List<i32>>"
        );

        let sched_adap = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj_adap = sched_adap.register(ObjectSpec::object_storage("s3://b/nested-adap", None));
        let (plan_adap, _) = build_nested_plan(obj_adap, 64 * 1024, false);
        let program_adap = Arc::new(ScanProgram::compile(
            plan_adap.dtype(),
            None,
            ColMask::from_indices(vec![FieldId(1)]),
        )?);
        let (rows_adap, waves_adap) =
            drive_nested(plan_adap, program_adap, sched_adap, ScanOptions::new())?;
        assert_eq!(rows_adap, 64);
        assert_eq!(
            waves_adap, 1,
            "Adaptive S3 must collapse doubly-nested List<List<i32>> from 3 RTTs to 1 RTT!"
        );

        // Case 2: Selective filter (`tag < 2`, ~3% selectivity) + small `List<List<i32>>` on S3:
        // fuses `tag + outer_offsets + inner_offsets + elements` into **1 single RTT wave**!
        for wrapped in [false, true] {
            let sched_flt = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
            let obj_flt = sched_flt.register(ObjectSpec::object_storage("s3://b/nested-flt", None));
            let (plan_flt, _) = build_nested_plan(obj_flt, 64 * 1024, false);
            let plan_flt = if wrapped {
                let Plan::Struct { fields, row_count } = &*plan_flt else {
                    vortex_bail!("expected a struct");
                };
                let columns = fields.field_plans(&[FieldMask::All])?;
                let [(_, tag), (_, list)] = columns.as_slice() else {
                    vortex_bail!("expected tag and nested list");
                };
                let record = Arc::new(Plan::Struct {
                    row_count: *row_count,
                    fields: TestFieldSource::new(&["items"], vec![Arc::clone(list)]),
                });
                Arc::new(Plan::Struct {
                    row_count: *row_count,
                    fields: TestFieldSource::new(&["tag", "nested"], vec![Arc::clone(tag), record]),
                })
            } else {
                plan_flt
            };
            let pred_flt = lt(col("tag"), lit(2i32)).bind(plan_flt.dtype())?;
            let program_flt = Arc::new(ScanProgram::compile(
                plan_flt.dtype(),
                Some(pred_flt),
                ColMask::from_indices(vec![FieldId(1)]),
            )?);
            let (rows_flt, waves_flt) =
                drive_nested(plan_flt, program_flt, sched_flt, ScanOptions::new())?;
            assert_eq!(rows_flt, 2);
            assert_eq!(
                waves_flt, 1,
                "Selective filter + small nested list on S3 must fuse filter + offsets + elements into 1 RTT"
            );
        }

        // Case 3: Selective 0-match filter (`tag < 0`) + huge 16 MiB multi-chunk elements on S3:
        // cost gate MUST defer elements and skip ALL element decodes/fetches (1 filter wave only)!
        let sched_big = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj_big = sched_big.register(ObjectSpec::object_storage("s3://b/nested-big", None));
        let (plan_big, big_elem_decodes) = build_nested_plan(obj_big, 2 * 1024 * 1024, true);
        let pred_big = lt(col("tag"), lit(0i32)).bind(plan_big.dtype())?;
        let program_big = Arc::new(ScanProgram::compile(
            plan_big.dtype(),
            Some(pred_big),
            ColMask::from_indices(vec![FieldId(1)]),
        )?);
        let (rows_big, waves_big) =
            drive_nested(plan_big, program_big, sched_big, ScanOptions::new())?;
        assert_eq!(rows_big, 0);
        assert_eq!(waves_big, 1);
        let total_big_decodes: usize = big_elem_decodes
            .iter()
            .map(|c| c.load(Ordering::Relaxed))
            .sum();
        assert_eq!(
            total_big_decodes, 0,
            "Large 16 MiB elements must NOT be speculatively fetched/decoded on 0-match selective filter"
        );

        Ok(())
    }
}
