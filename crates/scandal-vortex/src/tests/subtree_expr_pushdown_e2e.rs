// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! End-to-end integration tests for Phase 7 subtree expression & output pushdown (`ScanQuery`).
//!
//! Proves that custom [`VortexLayoutLowerer`]s nested inside both `Struct` (`Struct -> Struct ->
//! Custom`) and `List` (`Struct -> List -> Struct -> Custom`) receive narrowed, child-rooted
//! [`ScanQuery`]s (`filters`, `output: Option<Emit>`, and `field_masks`) via
//! [`VortexLowerCx::scan_query`], prune dead zones in 0 segment I/O, fold `Emit::Aggregate` zone
//! sums without corrupting `Emit::Project`, and isolate `VortexSharedState` list-element caches
//! across distinct queries.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::many_single_char_names,
    clippy::panic,
    clippy::redundant_clone,
    clippy::tests_outside_test_module,
    clippy::type_complexity,
    clippy::unwrap_used,
    clippy::use_debug
)]

use std::fmt::{self, Display, Formatter};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use parking_lot::Mutex;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::arrays::listview::ListViewArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    ListArray, ListViewArray, PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::dtype::{DType, FieldMask, FieldNames, FieldPath, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_expr::{
    Lambda, and, col, eq, get_item, gt_eq, is_not_null, lit, lt, mask, pack, root, var,
};
use vortex_file::{
    OpenOptionsSessionExt, SegmentSpec, WriteOptionsSessionExt, WriteStrategyBuilder,
    register_default_encodings,
};
use vortex_functions::expr::{list_contains, list_sum, list_transform, select, select_exclude};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::list::ListLayout;
use vortex_layout::layouts::list::writer::ListLayoutStrategy;
use vortex_layout::layouts::repartition::{RepartitionStrategy, RepartitionWriterOptions};
use vortex_layout::layouts::struct_::{StructLayout, StructStrategy};
use vortex_layout::segments::SegmentSource;
use vortex_layout::session::LayoutSession;
use vortex_layout::{
    Layout, LayoutChildType, LayoutId, LayoutParts, LayoutReaderContext, LayoutReaderRef,
    LayoutRef, LayoutStrategy, VTable, layout_children,
};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

use crate::{
    SelectionDeletes, VortexLayoutLowerer, VortexLowerCx, VortexLowererRegistry, VortexPlanBuilder,
    VortexSharedState,
};
use scandal::ScanQuery;
use scandal::compile::{Blueprint, EvidenceEvaluator, ZoneStats};
use scandal::format::ScanRequest;
use scandal::io::{
    ByteRead, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, ReadResult,
};
use scandal::plan::{
    AggRequest, ConstantLeaf, Emit, EvidenceSource, IoCx, Plan, RowSequence, ZoneBounds,
};
use scandal::scan::{OrderMode, Progress, Scan};

const ZONE_LEN: usize = 64;

// ============================================================================
// Custom nested Vortex `Layout` (`custom.zone_summary`) + `VortexLayoutLowerer`
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ZoneSummary {
    min: i64,
    max: i64,
    sum: i64,
}

#[derive(Clone, Debug)]
struct CustomZoneSummaryData {
    zone_len: u64,
    zones: Arc<[ZoneSummary]>,
}

impl Display for CustomZoneSummaryData {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "zone_len={}, nzones={}", self.zone_len, self.zones.len())
    }
}

#[derive(Clone, Debug)]
struct CustomZoneSummary;

fn custom_zone_summary_id() -> LayoutId {
    static ID: CachedId = CachedId::new("custom.zone_summary");
    *ID
}

impl VTable for CustomZoneSummary {
    type LayoutData = CustomZoneSummaryData;

    fn id(&self) -> LayoutId {
        custom_zone_summary_id()
    }

    fn child_dtype(layout: &Layout<Self>, slot: usize) -> VortexResult<DType> {
        match slot {
            0 => Ok(layout.dtype().clone()),
            _ => vortex_bail!("invalid slot {slot} for CustomZoneSummary"),
        }
    }

    fn child_type(_layout: &Layout<Self>, _slot: usize) -> LayoutChildType {
        LayoutChildType::Transparent("data".into())
    }

    fn new_reader(
        layout: &Layout<Self>,
        name: Arc<str>,
        segment_source: Arc<dyn SegmentSource>,
        session: &VortexSession,
        ctx: &LayoutReaderContext,
    ) -> VortexResult<LayoutReaderRef> {
        let data = layout
            .slot(0)?
            .ok_or_else(|| vortex_err!("CustomZoneSummary missing data slot 0"))?;
        data.new_reader(name, segment_source, session, ctx)
    }
}

fn wrap_in_custom_zone_summary(data_layout: LayoutRef, zone_len: u64, values: &[i64]) -> LayoutRef {
    let zones: Vec<ZoneSummary> = values
        .chunks(usize::try_from(zone_len).unwrap_or(ZONE_LEN))
        .map(|chunk| ZoneSummary {
            min: chunk.iter().copied().min().unwrap_or(0),
            max: chunk.iter().copied().max().unwrap_or(0),
            sum: chunk.iter().copied().sum(),
        })
        .collect();
    LayoutParts::new(
        CustomZoneSummary,
        data_layout.dtype().clone(),
        data_layout.row_count(),
        Vec::new(),
        layout_children(vec![data_layout]),
        CustomZoneSummaryData {
            zone_len,
            zones: Arc::from(zones),
        },
    )
    .into_layout()
}

#[derive(Debug)]
struct SingleZoneEvidence {
    col_dtype: DType,
    zone_rows: u64,
    stats: Vec<Option<ZoneStats>>,
}

impl EvidenceSource for SingleZoneEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.zone_rows.max(1),
            row_count: self.zone_rows,
        }
    }

    fn bind_zone_stat(
        &self,
        _input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let bounds = self.zone_bounds();
        let res =
            ZoneStats::bind_stat_array(&self.stats, &bounds, &self.col_dtype, agg, stat_dtype);
        Box::pin(async move { res })
    }
}

fn eval_zone_proof(proof: &BoundExpression, col_dtype: &DType, zs: ZoneSummary, rows: u64) -> bool {
    let ev = SingleZoneEvidence {
        col_dtype: col_dtype.clone(),
        zone_rows: rows,
        stats: vec![Some(ZoneStats {
            min: Some(
                Scalar::from(zs.min)
                    .cast(col_dtype)
                    .unwrap_or_else(|_| Scalar::from(zs.min)),
            ),
            max: Some(
                Scalar::from(zs.max)
                    .cast(col_dtype)
                    .unwrap_or_else(|_| Scalar::from(zs.max)),
            ),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        })],
    };
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = sched.scope();
    let mut sess = scope.session();
    let mut io_cx = IoCx::new(&scope, &mut sess);
    let mut exec_ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let bounds = ev.zone_bounds();
    EvidenceEvaluator::eval_proof_now(proof, &ev, &bounds, &mut io_cx, &mut exec_ctx)
        .and_then(Result::ok)
        .is_some_and(|m| m.value(0))
}

#[derive(Clone, Debug)]
struct ObservedLowerCall {
    dtype: DType,
    scan_query: Option<ScanQuery>,
}

#[derive(Debug, Default)]
struct CustomLowererTelemetry {
    calls: Mutex<Vec<ObservedLowerCall>>,
    pruned_zones: AtomicUsize,
    folded_agg_zones: AtomicUsize,
}

#[derive(Debug)]
struct CustomZoneSummaryLowerer {
    telemetry: Arc<CustomLowererTelemetry>,
}

impl CustomZoneSummaryLowerer {
    fn new(telemetry: Arc<CustomLowererTelemetry>) -> Self {
        Self { telemetry }
    }
}

impl VortexLayoutLowerer for CustomZoneSummaryLowerer {
    fn id(&self) -> LayoutId {
        custom_zone_summary_id()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        self.telemetry.calls.lock().push(ObservedLowerCall {
            dtype: layout.dtype().clone(),
            scan_query: cx.scan_query().cloned(),
        });

        let typed = layout
            .as_opt::<CustomZoneSummary>()
            .ok_or_else(|| vortex_err!("expected CustomZoneSummary layout"))?;
        let data_layout = layout
            .slot(0)?
            .ok_or_else(|| vortex_err!("CustomZoneSummary missing data child"))?;

        let Some(query) = cx.scan_query() else {
            return cx.lower(&data_layout);
        };

        let full_rows = layout.row_count();
        let win = cx
            .row_window()
            .map(|w| w.start.min(full_rows)..w.end.min(full_rows))
            .unwrap_or(0..full_rows);
        if win.is_empty() {
            return cx.lower(&data_layout);
        }

        // Only a filter-only subtree can use an element witness in place
        // of the underlying values. A projected list needs every element.
        let predicates = if query.output().is_none() {
            query
                .row_predicates()
                .iter()
                .chain(query.element_hints())
                .collect::<Vec<_>>()
        } else {
            query.row_predicates().iter().collect()
        };
        let falsify_proofs: Vec<_> = predicates
            .iter()
            .map(|p| EvidenceEvaluator::compile_falsify_with_session(&p.expression, cx.session()))
            .collect();
        let satisfy_proofs: Vec<_> = predicates
            .iter()
            .map(|p| EvidenceEvaluator::compile_satisfy_with_session(&p.expression, cx.session()))
            .collect();

        let is_pure_root_sum_agg = !query.has_opaque_filters()
            && match query.output() {
                Some(Emit::Aggregate(reqs)) if reqs.len() == 1 => {
                    reqs[0].input.as_ref().is_some_and(BoundExpression::is_root)
                        && (reqs[0].func.is::<Sum>() || reqs[0].func.is::<SumV2>())
                }
                _ => false,
            };

        let zone_len = typed.data().zone_len.max(1);
        let col_dtype = layout.dtype();
        let mut children = Vec::new();

        for (z_idx, &zs) in typed.data().zones.iter().enumerate() {
            let z_start = (z_idx as u64).saturating_mul(zone_len);
            let z_end = z_start.saturating_add(zone_len).min(full_rows);
            let lo = win.start.max(z_start);
            let hi = win.end.min(z_end);
            if lo >= hi {
                continue;
            }
            let take = hi - lo;
            let full_zone_rows = z_end - z_start;

            let is_falsified = falsify_proofs.iter().any(|p| {
                p.as_ref()
                    .is_some_and(|proof| eval_zone_proof(proof, col_dtype, zs, full_zone_rows))
            });
            if is_falsified {
                self.telemetry.pruned_zones.fetch_add(1, Ordering::Relaxed);
                let dummy = Scalar::from(zs.min).cast(col_dtype)?;
                children.push(ConstantLeaf::new(dummy, take).into_plan());
                continue;
            }

            let all_filters_satisfied = satisfy_proofs.iter().all(|p| {
                p.as_ref()
                    .is_some_and(|proof| eval_zone_proof(proof, col_dtype, zs, full_zone_rows))
            });

            if all_filters_satisfied && query.output().is_none() {
                // Filter-only subtree (`output == None`): every row in this zone satisfies all
                // narrowed conjuncts and no ancestor projects or aggregates this column!
                self.telemetry.pruned_zones.fetch_add(1, Ordering::Relaxed);
                let witness = Scalar::from(zs.min).cast(col_dtype)?;
                children.push(ConstantLeaf::new(witness, take).into_plan());
                continue;
            }

            let full_zone_i64 = i64::try_from(full_zone_rows).unwrap_or(1);
            if all_filters_satisfied
                && is_pure_root_sum_agg
                && take == full_zone_rows
                && full_zone_i64 > 0
                && zs.sum % full_zone_i64 == 0
            {
                // Aggregate-only subtree (`Emit::Aggregate([SUM($)])`): fold full satisfied zone
                // directly from custom layout summary in 0 segment GETs!
                self.telemetry
                    .folded_agg_zones
                    .fetch_add(1, Ordering::Relaxed);
                let mean_sc = Scalar::from(zs.sum / full_zone_i64).cast(col_dtype)?;
                children.push(ConstantLeaf::new(mean_sc, take).into_plan());
                continue;
            }

            children.push(cx.with_row_window(Some(lo..hi)).lower(&data_layout)?);
        }

        if children.len() == 1
            && let Some(only) = children.pop()
        {
            return Ok(only);
        }
        Ok(Plan::from_partitions(col_dtype.clone(), children))
    }
}

// ============================================================================
// Test Helpers
// ============================================================================

#[derive(Clone, Debug)]
struct NoopCompressor;

impl vortex_layout::layouts::compressed::CompressorPlugin for NoopCompressor {
    fn compress_chunk(&self, chunk: &ArrayRef, _ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        Ok(chunk.clone())
    }
}

fn make_session() -> VortexSession {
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

fn pump_reads_recording_ranges(
    scheduler: &IoScheduler,
    file_bytes: &ByteBuffer,
    recorded_ranges: &mut Vec<Range<u64>>,
) -> usize {
    let mut reads = Vec::new();
    scheduler.take_reads(usize::MAX, &mut reads);
    let count = reads.len();
    let total_len = file_bytes.len() as u64;
    for rd in reads {
        let res: Result<ReadResult, Arc<VortexError>> = match rd.read {
            ByteRead::Range {
                offset,
                len,
                alignment,
            } => {
                recorded_ranges.push(offset..(offset + u64::from(len)));
                let s = usize::try_from(offset).unwrap_or(usize::MAX);
                let e = s.saturating_add(usize::try_from(len).unwrap_or(0));
                if e <= file_bytes.len() {
                    Ok(ReadResult::new(
                        BufferHandle::new_host(file_bytes.slice(s..e).aligned(alignment)),
                        Some(total_len),
                    ))
                } else {
                    Err(Arc::new(vortex_err!("range {s}..{e} out of bounds")))
                }
            }
            ByteRead::Suffix { len } => {
                let take = usize::try_from(len).unwrap_or(0).min(file_bytes.len());
                let s = file_bytes.len() - take;
                recorded_ranges.push((s as u64)..total_len);
                Ok(ReadResult::new(
                    BufferHandle::new_host(
                        file_bytes
                            .slice(s..file_bytes.len())
                            .aligned(rd.read.alignment()),
                    ),
                    Some(total_len),
                ))
            }
        };
        scheduler.complete(rd.id, res);
    }
    count
}

fn collect_layout_segment_ranges(
    layout: &LayoutRef,
    segment_map: &[SegmentSpec],
    out: &mut Vec<Range<u64>>,
) -> VortexResult<()> {
    for seg_id in layout.segment_ids() {
        if let Some(spec) = segment_map.get(*seg_id as usize) {
            out.push(spec.offset..(spec.offset + u64::from(spec.length)));
        }
    }
    for child in layout.children()? {
        collect_layout_segment_ranges(&child, segment_map, out)?;
    }
    Ok(())
}

fn ranges_overlap(a: &[Range<u64>], b: &[Range<u64>]) -> bool {
    a.iter()
        .any(|ra| b.iter().any(|rb| ra.start < rb.end && rb.start < ra.end))
}

fn run_scan_collect(
    plan: Arc<Plan>,
    blueprint: Arc<Blueprint>,
    scheduler: Arc<IoScheduler>,
    file_bytes: &ByteBuffer,
) -> VortexResult<(Vec<ArrayRef>, Option<Vec<Scalar>>, Vec<Range<u64>>)> {
    let is_agg = blueprint.is_aggregate();
    let scan = Scan::open_with_scheduler(
        plan,
        ScanRequest::new(blueprint),
        Arc::clone(&scheduler),
        OrderMode::RowOrdered,
    );
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    let mut read_ranges = Vec::new();
    for _ in 0..4096_u64 {
        match worker.step()? {
            Progress::Batch(arr) => batches.push(arr),
            Progress::Yield => {}
            Progress::Blocked(_) => {
                let n = pump_reads_recording_ranges(&scheduler, file_bytes, &mut read_ranges);
                assert!(n > 0, "worker blocked without queued I/O reads");
            }
            Progress::Done => {
                let aggs = if is_agg {
                    Some(worker.finish_aggregates()?)
                } else {
                    None
                };
                return Ok((batches, aggs, read_ranges));
            }
        }
    }
    vortex_bail!("Scan did not complete in 4096 steps")
}

// ============================================================================
// Test 1: Custom layout nested inside `Struct` (`Struct -> Struct -> Custom`)
// ============================================================================

#[test]
fn scan_query_narrows_into_nested_struct_prunes_and_folds_aggregates() -> VortexResult<()> {
    vx_block_on(|handle| async move {
        let session = make_session().with_handle(handle);
        let n_rows = 4 * ZONE_LEN; // 256 rows across 4 chunks of 64 rows

        // 4 zones with distinct pruning/folding regimes under `payload.val >= 200`:
        // - Zone 0 (0..64):   10..74   (max=73 < 200 -> FALSIFIED!)
        // - Zone 1 (64..128): 170..234 (min=170, max=233 -> STRADDLING!)
        // - Zone 2 (128..192): all 300 (min=300 >= 200, sum=19_200 -> SATISFIED!)
        // - Zone 3 (192..256): alternating 399, 401 (min=399 >= 200, sum=25_600 -> SATISFIED,
        //   non-constant so `Emit::Project` MUST read real rows while `Emit::Aggregate` folds!)
        let mut vals = Vec::with_capacity(n_rows);
        for i in 0..n_rows {
            let v = match i / ZONE_LEN {
                0 => 10 + (i % ZONE_LEN) as i64,
                1 => 170 + (i % ZONE_LEN) as i64,
                2 => 300,
                _ => {
                    if i % 2 == 0 {
                        399
                    } else {
                        401
                    }
                }
            };
            vals.push(v);
        }
        let regions: Vec<String> = (0..n_rows)
            .map(|i| if i % 4 == 0 { "eu" } else { "us" }.to_owned())
            .collect();
        let weights: Vec<i64> = (0..n_rows as i64).map(|i| i * 10).collect();
        let pads: Vec<String> = (0..n_rows).map(|i| format!("heavy_pad_{i:048}")).collect();
        let codes: Vec<i64> = (0..n_rows as i64).map(|i| i + 9_000).collect();

        let root_arr = StructArray::try_new(
            FieldNames::from(["region", "payload", "audit"]),
            vec![
                VarBinViewArray::from_iter_str(regions.iter().map(String::as_str)).into_array(),
                StructArray::try_new(
                    FieldNames::from(["val", "weight", "pad"]),
                    vec![
                        PrimitiveArray::from_iter(vals.clone()).into_array(),
                        PrimitiveArray::from_iter(weights).into_array(),
                        VarBinViewArray::from_iter_str(pads.iter().map(String::as_str))
                            .into_array(),
                    ],
                    n_rows,
                    Validity::NonNullable,
                )?
                .into_array(),
                StructArray::try_new(
                    FieldNames::from(["code"]),
                    vec![PrimitiveArray::from_iter(codes).into_array()],
                    n_rows,
                    Validity::NonNullable,
                )?
                .into_array(),
            ],
            n_rows,
            Validity::NonNullable,
        )?
        .into_array();

        let flat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
        let repartitioned_flat: Arc<dyn LayoutStrategy> = Arc::new(RepartitionStrategy::new(
            ChunkedLayoutStrategy::new(Arc::clone(&flat)),
            RepartitionWriterOptions {
                block_size_minimum: 0,
                block_len_multiple: ZONE_LEN,
                block_size_target: None,
                canonicalize: true,
            },
        ));
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_compressor(NoopCompressor)
            .with_field_writer(
                FieldPath::from_name("region"),
                Arc::clone(&repartitioned_flat),
            )
            .with_field_writer(
                FieldPath::from_name("payload").push("val"),
                Arc::clone(&repartitioned_flat),
            )
            .with_field_writer(
                FieldPath::from_name("payload").push("weight"),
                Arc::clone(&repartitioned_flat),
            )
            .with_field_writer(
                FieldPath::from_name("payload").push("pad"),
                Arc::clone(&repartitioned_flat),
            )
            .with_field_writer(
                FieldPath::from_name("audit").push("code"),
                Arc::clone(&repartitioned_flat),
            )
            .with_row_block_size(ZONE_LEN)
            .with_data_block_target_bytes(None)
            .build();

        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut buf, root_arr.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();
        let vxf = session.open_options().open_buffer(file_bytes.clone())?;
        let orig_root = vxf.footer().layout();
        let segment_map = Arc::clone(vxf.footer().segment_map());

        // Splice `CustomZoneSummary` around `payload.val` inside nested `StructLayout` `payload`!
        let region_layout = orig_root
            .slot(1)?
            .ok_or_else(|| vortex_err!("missing region"))?;
        let payload_layout = orig_root
            .slot(2)?
            .ok_or_else(|| vortex_err!("missing payload"))?;
        let audit_layout = orig_root
            .slot(3)?
            .ok_or_else(|| vortex_err!("missing audit"))?;

        let val_data_layout = payload_layout
            .slot(1)?
            .ok_or_else(|| vortex_err!("missing val"))?;
        let weight_layout = payload_layout
            .slot(2)?
            .ok_or_else(|| vortex_err!("missing weight"))?;
        let pad_layout = payload_layout
            .slot(3)?
            .ok_or_else(|| vortex_err!("missing pad"))?;

        let mut forbidden_ranges = Vec::new();
        collect_layout_segment_ranges(&weight_layout, &segment_map, &mut forbidden_ranges)?;
        collect_layout_segment_ranges(&pad_layout, &segment_map, &mut forbidden_ranges)?;
        collect_layout_segment_ranges(&audit_layout, &segment_map, &mut forbidden_ranges)?;
        assert!(!forbidden_ranges.is_empty());

        let custom_val_layout =
            wrap_in_custom_zone_summary(Arc::clone(&val_data_layout), ZONE_LEN as u64, &vals);
        let custom_payload_layout = StructLayout::new(
            n_rows as u64,
            payload_layout.dtype().clone(),
            vec![custom_val_layout, weight_layout, pad_layout],
        )
        .into_layout();
        let custom_root_layout = StructLayout::new(
            n_rows as u64,
            orig_root.dtype().clone(),
            vec![region_layout, custom_payload_layout, audit_layout],
        )
        .into_layout();

        let root_dtype = custom_root_layout.dtype().clone();
        let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id: ObjectId = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("nested-struct-scan-query"),
            32,
            None, // uncoalesced so physical GETs equal exact read segments!
            Some(file_bytes.len() as u64),
        ));

        // --------------------------------------------------------------------
        // Case 1A: Filtered Projection (`Emit::Project`)
        //   WHERE region = 'us' AND payload.val >= 200
        //   SELECT { r: region, v: payload.val }
        // --------------------------------------------------------------------
        let telemetry_proj = Arc::new(CustomLowererTelemetry::default());
        let mut reg_proj = VortexLowererRegistry::with_builtins();
        reg_proj.register(Arc::new(CustomZoneSummaryLowerer::new(Arc::clone(
            &telemetry_proj,
        ))));

        let filter_1a = and(
            eq(col("region"), lit("us")),
            gt_eq(get_item("val", col("payload")), lit(200_i64)),
        )
        .bind(&root_dtype)?;
        let proj_1a = pack(
            [("r", col("region")), ("v", get_item("val", col("payload")))],
            Nullability::NonNullable,
        )
        .bind(&root_dtype)?;

        let qplan_1a = ScanRequest::new(Arc::new(Blueprint::compile_project(
            Some(filter_1a),
            proj_1a,
        )));
        let plan_1a = VortexLowerCx::new(
            &reg_proj,
            vxf.segment_source(),
            Arc::clone(&segment_map),
            &session,
            obj_id,
            crate::query_plan::global_next_share_id(),
        )
        .lower_selected(
            &custom_root_layout,
            qplan_1a.query_for(custom_root_layout.dtype()),
            None,
            SelectionDeletes::KeepAll,
            Arc::new(VortexSharedState::new()),
        )?;

        let (batches_1a, _, reads_1a) = run_scan_collect(
            plan_1a,
            Arc::clone(qplan_1a.blueprint()),
            Arc::clone(&scheduler),
            &file_bytes,
        )?;
        assert!(
            !ranges_overlap(&reads_1a, &forbidden_ranges),
            "sibling fields (weight, pad, audit) must incur 0 physical reads!"
        );
        assert!(
            telemetry_proj.pruned_zones.load(Ordering::Relaxed) >= 1,
            "Zone 0 (max=73 < 200) must be pruned at nested CustomZoneSummaryLowerer!"
        );
        assert_eq!(
            telemetry_proj.folded_agg_zones.load(Ordering::Relaxed),
            0,
            "Emit::Project must NOT fold non-constant Zone 3 into mean scalars!"
        );

        // Verify the narrowed `ScanQuery` observed at `payload.val`:
        {
            let calls = telemetry_proj.calls.lock();
            assert!(!calls.is_empty());
            assert_eq!(calls[0].dtype, i64_dt);
            let sq = calls[0]
                .scan_query
                .as_ref()
                .ok_or_else(|| vortex_err!("expected ScanQuery at payload.val"))?;
            let expected_child_filter = gt_eq(root(), lit(200_i64)).bind(&i64_dt)?;
            assert_eq!(sq.row_predicates()[0].expression, expected_child_filter);
            assert_eq!(
                sq.output(),
                Some(&Emit::Project(BoundExpression::new_root(i64_dt.clone())))
            );
            assert_eq!(sq.field_masks(), vec![FieldMask::All]);
        }

        let mut exec_ctx = session.create_execution_ctx();
        let mut got_1a: Vec<i64> = Vec::new();
        for b in batches_1a {
            let st = b.execute::<StructArray>(&mut exec_ctx)?;
            let v_arr = st
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            got_1a.extend_from_slice(v_arr.as_slice::<i64>());
        }
        let expected_1a: Vec<i64> = vals
            .iter()
            .zip(regions.iter())
            .filter(|&(&v, r)| r == "us" && v >= 200)
            .map(|(&v, _)| v)
            .collect();
        assert_eq!(
            got_1a, expected_1a,
            "exact 399/401 values must survive Project"
        );

        // --------------------------------------------------------------------
        // Case 1B: Filtered Aggregate (`Emit::Aggregate([SUM(payload.val)])`)
        //   WHERE payload.val >= 200
        //   SELECT SUM(payload.val)
        //   -> Zone 0 pruned (0 GETs), Zone 1 read (1 GET), Zones 2 & 3 folded (0 GETs)!
        // --------------------------------------------------------------------
        let telemetry_agg = Arc::new(CustomLowererTelemetry::default());
        let mut reg_agg = VortexLowererRegistry::with_builtins();
        reg_agg.register(Arc::new(CustomZoneSummaryLowerer::new(Arc::clone(
            &telemetry_agg,
        ))));

        let filter_1b = gt_eq(get_item("val", col("payload")), lit(200_i64)).bind(&root_dtype)?;
        let val_expr = get_item("val", col("payload")).bind(&root_dtype)?;
        let sum_fn = SumV2.bind(NumericalAggregateOpts::default());
        let bp_1b = Arc::new(Blueprint::compile_aggregates(
            Some(filter_1b),
            vec![AggRequest::expr(val_expr, sum_fn.clone())],
        ));
        let builder_1b = VortexPlanBuilder::new(session.clone(), obj_id)
            .with_target_morsel_rows(None)
            .with_registry(reg_agg)
            .with_scan_query(ScanRequest::new(Arc::clone(&bp_1b)).query_for(&root_dtype));
        let plan_1b = builder_1b.build(
            &custom_root_layout,
            vxf.segment_source(),
            Arc::clone(&segment_map),
        )?;

        let (_, aggs_1b, reads_1b) =
            run_scan_collect(plan_1b, bp_1b, Arc::clone(&scheduler), &file_bytes)?;
        assert_eq!(
            reads_1b.len(),
            1,
            "Expected ONLY straddling Zone 1 (1 GET) to hit storage; got {} GETs ({reads_1b:?})",
            reads_1b.len()
        );
        assert_eq!(telemetry_agg.pruned_zones.load(Ordering::Relaxed), 1);
        assert_eq!(telemetry_agg.folded_agg_zones.load(Ordering::Relaxed), 2);
        {
            let calls = telemetry_agg.calls.lock();
            let sq = calls[0]
                .scan_query
                .as_ref()
                .ok_or_else(|| vortex_err!("expected ScanQuery on Aggregate"))?;
            assert_eq!(
                sq.output(),
                Some(&Emit::Aggregate(vec![AggRequest::expr(
                    BoundExpression::new_root(i64_dt.clone()),
                    sum_fn
                )]))
            );
        }
        let expected_sum_1b: i64 = vals.iter().copied().filter(|&v| v >= 200).sum();
        let scalars_1b = aggs_1b.ok_or_else(|| vortex_err!("missing aggregate scalars"))?;
        assert_eq!(scalars_1b[0], Scalar::from(Some(expected_sum_1b)));

        // --------------------------------------------------------------------
        // Case 1C: Filter-Only Subtree (`output == None` on `payload.val`)
        //   WHERE payload.val >= 200
        //   SELECT region
        //   -> `payload.val` receives `output == None`, folding Zones 2 & 3 + pruning Zone 0!
        // --------------------------------------------------------------------
        let telemetry_flt_only = Arc::new(CustomLowererTelemetry::default());
        let mut reg_flt_only = VortexLowererRegistry::with_builtins();
        reg_flt_only.register(Arc::new(CustomZoneSummaryLowerer::new(Arc::clone(
            &telemetry_flt_only,
        ))));

        let filter_1c = gt_eq(get_item("val", col("payload")), lit(200_i64)).bind(&root_dtype)?;
        let qplan_1c = ScanRequest::new(Arc::new(Blueprint::compile_project(
            Some(filter_1c),
            col("region").bind(&root_dtype)?,
        )));
        let plan_1c = VortexLowerCx::new(
            &reg_flt_only,
            vxf.segment_source(),
            Arc::clone(&segment_map),
            &session,
            obj_id,
            crate::query_plan::global_next_share_id(),
        )
        .lower_selected(
            &custom_root_layout,
            qplan_1c.query_for(custom_root_layout.dtype()),
            None,
            SelectionDeletes::KeepAll,
            Arc::new(VortexSharedState::new()),
        )?;

        let (batches_1c, _, _) = run_scan_collect(
            plan_1c,
            Arc::clone(qplan_1c.blueprint()),
            Arc::clone(&scheduler),
            &file_bytes,
        )?;
        let total_1c: usize = batches_1c.iter().map(ArrayRef::len).sum();
        let expected_cnt_1c = vals.iter().filter(|&&v| v >= 200).count();
        assert_eq!(total_1c, expected_cnt_1c);
        assert_eq!(
            telemetry_flt_only.pruned_zones.load(Ordering::Relaxed),
            3,
            "Zone 0 (falsified) + Zones 2 & 3 (satisfied with output=None) must skip 3 of 4 zones!"
        );
        {
            let calls = telemetry_flt_only.calls.lock();
            assert_eq!(
                calls[0].scan_query.as_ref().and_then(ScanQuery::output),
                None,
                "unprojected filter-only subtree MUST receive output == None!"
            );
        }

        // --------------------------------------------------------------------
        // Case 1D: Cross-Column Filtered Aggregate (`WHERE region = 'us'`, `SUM(payload.val)`)
        //   `region = 'us'` selects `[401, 399, 401]` inside Zone 3 (`mean != 400`!).
        //   `ScanQuery` MUST set `has_opaque_filters = true` and downgrade `payload.val`'s
        //   `output` to `Emit::Project(Root)` so Zone 3 is NEVER unsoundly folded to `400 * 48`!
        // --------------------------------------------------------------------
        let telemetry_opaque = Arc::new(CustomLowererTelemetry::default());
        let mut reg_opaque = VortexLowererRegistry::with_builtins();
        reg_opaque.register(Arc::new(CustomZoneSummaryLowerer::new(Arc::clone(
            &telemetry_opaque,
        ))));

        let filter_1d = eq(col("region"), lit("us")).bind(&root_dtype)?;
        let val_expr_1d = get_item("val", col("payload")).bind(&root_dtype)?;
        let sum_fn_1d = SumV2.bind(NumericalAggregateOpts::default());
        let bp_1d = Arc::new(Blueprint::compile_aggregates(
            Some(filter_1d),
            vec![AggRequest::expr(val_expr_1d, sum_fn_1d)],
        ));
        let builder_1d = VortexPlanBuilder::new(session.clone(), obj_id)
            .with_target_morsel_rows(None)
            .with_registry(reg_opaque)
            .with_scan_query(ScanRequest::new(Arc::clone(&bp_1d)).query_for(&root_dtype));
        let plan_1d = builder_1d.build(
            &custom_root_layout,
            vxf.segment_source(),
            Arc::clone(&segment_map),
        )?;
        let (_, aggs_1d, _) =
            run_scan_collect(plan_1d, bp_1d, Arc::clone(&scheduler), &file_bytes)?;
        assert_eq!(
            telemetry_opaque.folded_agg_zones.load(Ordering::Relaxed),
            0,
            "Opaque sibling filter `region = 'us'` MUST prevent aggregate zone folding!"
        );
        {
            let calls = telemetry_opaque.calls.lock();
            let sq = calls[0]
                .scan_query
                .as_ref()
                .ok_or_else(|| vortex_err!("expected ScanQuery in Case 1D"))?;
            assert!(sq.has_opaque_filters());
            assert_eq!(
                sq.output(),
                Some(&Emit::Project(BoundExpression::new_root(i64_dt.clone())))
            );
        }
        let expected_sum_1d: i64 = vals
            .iter()
            .zip(regions.iter())
            .filter(|&(_, r)| r == "us")
            .map(|(&v, _)| v)
            .sum();
        let scalars_1d = aggs_1d.ok_or_else(|| vortex_err!("missing Case 1D aggregate"))?;
        assert_eq!(scalars_1d[0], Scalar::from(Some(expected_sum_1d)));

        Ok(())
    })
}

// ============================================================================
// Test 2: Custom layout nested inside `List` (`Struct -> List -> Struct -> Custom`)
// ============================================================================

#[test]
fn scan_query_narrows_into_list_elements_and_isolates_shared_state() -> VortexResult<()> {
    vx_block_on(|handle| async move {
        let session = make_session().with_handle(handle);
        let mut exec_ctx = session.create_execution_ctx();

        // 64 outer rows x 4 elements per list = 256 elements across 4 element zones of 64!
        let outer_rows = 64usize;
        let fanout = 4usize;
        let total_elems = outer_rows * fanout;

        // Element zones under `x.weight >= 500` (all with exact integer zone mean `sum % 64 == 0`):
        // - Elem Zone 0 (0..64,   docs 0..16):  100 + 2*i (max=226 < 500 -> FALSIFIED!)
        // - Elem Zone 1 (64..128, docs 16..32): 200 + 2*i (max=326 < 500 -> FALSIFIED!)
        // - Elem Zone 2 (128..192,docs 32..48): 460 + 2*i (min=460, max=586 -> STRADDLING!)
        // - Elem Zone 3 (192..256,docs 48..64): alternating 599, 601 (min=599 >= 500, mean=600 -> SATISFIED!)
        let mut weights = Vec::with_capacity(total_elems);
        for e in 0..total_elems {
            let i = (e % ZONE_LEN) as i64;
            let w = match e / ZONE_LEN {
                0 => 100 + 2 * i,
                1 => 200 + 2 * i,
                2 => 460 + 2 * i,
                _ => {
                    if e % 2 == 0 {
                        599
                    } else {
                        601
                    }
                }
            };
            weights.push(w);
        }
        let tags: Vec<String> = (0..total_elems)
            .map(|e| format!("elem_tag_{e:032}"))
            .collect();
        let elem_struct = StructArray::try_new(
            FieldNames::from(["weight", "tag"]),
            vec![
                PrimitiveArray::from_iter(weights.clone()).into_array(),
                VarBinViewArray::from_iter_str(tags.iter().map(String::as_str)).into_array(),
            ],
            total_elems,
            Validity::NonNullable,
        )?
        .into_array();

        let offsets: Vec<u32> = (0..=outer_rows).map(|r| (r * fanout) as u32).collect();
        let items_list = ListArray::try_new(
            elem_struct,
            PrimitiveArray::from_iter(offsets).into_array(),
            Validity::NonNullable,
            &mut exec_ctx,
        )?
        .into_array();

        let doc_ids: Vec<i64> = (0..outer_rows as i64).map(|r| 1_000 + r).collect();
        let root_arr = StructArray::try_new(
            FieldNames::from(["doc_id", "items"]),
            vec![
                PrimitiveArray::from_iter(doc_ids.clone()).into_array(),
                items_list,
            ],
            outer_rows,
            Validity::NonNullable,
        )?
        .into_array();

        let flat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
        let repartitioned_flat: Arc<dyn LayoutStrategy> = Arc::new(RepartitionStrategy::new(
            ChunkedLayoutStrategy::new(Arc::clone(&flat)),
            RepartitionWriterOptions {
                block_size_minimum: 0,
                block_len_multiple: ZONE_LEN,
                block_size_target: None,
                canonicalize: true,
            },
        ));
        let elem_struct_strat: Arc<dyn LayoutStrategy> = Arc::new(StructStrategy::new(
            Arc::clone(&flat),
            Arc::clone(&repartitioned_flat),
        ));
        let list_strat: Arc<dyn LayoutStrategy> =
            Arc::new(ListLayoutStrategy::default().with_elements(elem_struct_strat));
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_compressor(NoopCompressor)
            .with_field_writer(
                FieldPath::from_name("doc_id"),
                Arc::clone(&repartitioned_flat),
            )
            .with_field_writer(FieldPath::from_name("items"), list_strat)
            .with_row_block_size(ZONE_LEN)
            .with_data_block_target_bytes(None)
            .build();

        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut buf, root_arr.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();
        let vxf = session.open_options().open_buffer(file_bytes.clone())?;
        let orig_root = vxf.footer().layout();
        let segment_map = Arc::clone(vxf.footer().segment_map());

        // Splice `CustomZoneSummary` around `items.elements.weight` inside `ListLayout`!
        let doc_id_layout = orig_root
            .slot(1)?
            .ok_or_else(|| vortex_err!("missing doc_id"))?;
        let orig_list_layout = orig_root
            .slot(2)?
            .ok_or_else(|| vortex_err!("missing items"))?;
        let orig_elems_layout = orig_list_layout
            .slot(0)?
            .ok_or_else(|| vortex_err!("missing list elements"))?;
        let orig_offsets_layout = orig_list_layout
            .slot(1)?
            .ok_or_else(|| vortex_err!("missing list offsets"))?;
        let orig_validity_layout = orig_list_layout.slot(2)?;

        let weight_data_layout = orig_elems_layout
            .slot(1)?
            .ok_or_else(|| vortex_err!("missing elem weight"))?;
        let tag_layout = orig_elems_layout
            .slot(2)?
            .ok_or_else(|| vortex_err!("missing elem tag"))?;

        let mut tag_ranges = Vec::new();
        collect_layout_segment_ranges(&tag_layout, &segment_map, &mut tag_ranges)?;
        let mut weight_ranges = Vec::new();
        collect_layout_segment_ranges(&weight_data_layout, &segment_map, &mut weight_ranges)?;
        assert!(!tag_ranges.is_empty());
        assert_eq!(
            weight_ranges.len(),
            4,
            "expected 4 element chunks for weight"
        );

        let custom_weight_layout =
            wrap_in_custom_zone_summary(Arc::clone(&weight_data_layout), ZONE_LEN as u64, &weights);
        let custom_elems_layout = StructLayout::new(
            total_elems as u64,
            orig_elems_layout.dtype().clone(),
            vec![custom_weight_layout, tag_layout],
        )
        .into_layout();
        let custom_list_layout = ListLayout::new(
            orig_list_layout.dtype().clone(),
            custom_elems_layout,
            orig_offsets_layout,
            orig_validity_layout,
        )
        .into_layout();
        let custom_root_layout = StructLayout::new(
            outer_rows as u64,
            orig_root.dtype().clone(),
            vec![doc_id_layout, custom_list_layout],
        )
        .into_layout();

        let root_dtype = custom_root_layout.dtype().clone();
        let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("nested-list-scan-query"),
            32,
            None,
            Some(file_bytes.len() as u64),
        ));

        // --------------------------------------------------------------------
        // Case 2A: `ListContains(ListTransform(items, x -> x.weight >= 500), true)`
        //   SELECT doc_id FROM docs WHERE any(x in items: x.weight >= 500)
        // --------------------------------------------------------------------
        let telemetry_2a = Arc::new(CustomLowererTelemetry::default());
        let mut reg_2a = VortexLowererRegistry::with_builtins();
        reg_2a.register(Arc::new(CustomZoneSummaryLowerer::new(Arc::clone(
            &telemetry_2a,
        ))));

        let pred_lambda = Lambda::new(["x"], gt_eq(get_item("weight", var("x")), lit(500_i64)))?;
        let filter_2a = list_contains(list_transform(col("items"), pred_lambda), lit(true))
            .bind(&root_dtype)?;
        let qplan_2a = ScanRequest::new(Arc::new(Blueprint::compile_project(
            Some(filter_2a),
            col("doc_id").bind(&root_dtype)?,
        )));
        let plan_2a = VortexLowerCx::new(
            &reg_2a,
            vxf.segment_source(),
            Arc::clone(&segment_map),
            &session,
            obj_id,
            crate::query_plan::global_next_share_id(),
        )
        .lower_selected(
            &custom_root_layout,
            qplan_2a.query_for(custom_root_layout.dtype()),
            None,
            SelectionDeletes::KeepAll,
            Arc::new(VortexSharedState::new()),
        )?;

        let (batches_2a, _, reads_2a) = run_scan_collect(
            plan_2a,
            Arc::clone(qplan_2a.blueprint()),
            Arc::clone(&scheduler),
            &file_bytes,
        )?;
        assert!(
            !ranges_overlap(&reads_2a, &tag_ranges),
            "unreferenced list element field `items[].tag` must incur 0 GETs!"
        );
        let weight_gets_2a = reads_2a
            .iter()
            .filter(|rd| ranges_overlap(std::slice::from_ref(rd), &weight_ranges))
            .count();
        assert_eq!(
            weight_gets_2a, 1,
            "Only straddling Element Zone 2 should read `items[].weight` (Zones 0,1 falsified, Zone 3 satisfied); got {weight_gets_2a}"
        );
        {
            let calls = telemetry_2a.calls.lock();
            let sq = calls[0]
                .scan_query
                .as_ref()
                .ok_or_else(|| vortex_err!("expected ScanQuery at items[].weight"))?;
            assert_eq!(
                sq.element_hints()[0].expression,
                gt_eq(root(), lit(500_i64)).bind(&i64_dt)?
            );
            assert!(sq.row_predicates().is_empty());
            assert_eq!(sq.output(), None);
            assert_eq!(sq.field_masks(), vec![FieldMask::All]);
        }

        let mut got_docs_2a = Vec::new();
        for b in batches_2a {
            let p = b.execute::<PrimitiveArray>(&mut exec_ctx)?;
            got_docs_2a.extend_from_slice(p.as_slice::<i64>());
        }
        let expected_docs_2a: Vec<i64> = (0..outer_rows)
            .filter(|&r| {
                weights[r * fanout..(r + 1) * fanout]
                    .iter()
                    .any(|&w| w >= 500)
            })
            .map(|r| doc_ids[r])
            .collect();
        assert_eq!(got_docs_2a, expected_docs_2a);

        // The existential hint can eliminate a document, never individual
        // elements. Document 37 must retain 500 even though only its siblings
        // pass. The delete is in document coordinates, before the filter.
        let any = Lambda::new(["x"], gt_eq(get_item("weight", var("x")), lit(501_i64)))?;
        let project = Lambda::new(["x"], get_item("weight", var("x")))?;
        let request = ScanRequest::new(Arc::new(Blueprint::compile_project(
            Some(list_contains(list_transform(col("items"), any), lit(true)).bind(&root_dtype)?),
            list_transform(col("items"), project).bind(&root_dtype)?,
        )));
        let plan = VortexLowerCx::new(
            &reg_2a,
            vxf.segment_source(),
            Arc::clone(&segment_map),
            &session,
            obj_id,
            crate::query_plan::global_next_share_id(),
        )
        .lower_selected(
            &custom_root_layout,
            request.query_for(&root_dtype),
            None,
            SelectionDeletes::Deleted(scandal::RowSet::from_range(38..39)),
            Arc::new(VortexSharedState::new()),
        )?;
        let (batches, _, _) = run_scan_collect(
            plan,
            Arc::clone(request.blueprint()),
            Arc::clone(&scheduler),
            &file_bytes,
        )?;
        let mut actual = Vec::new();
        for batch in batches {
            let lists = batch.execute::<ListViewArray>(&mut exec_ctx)?;
            for i in 0..lists.len() {
                let values = lists
                    .list_elements_at(i, &mut exec_ctx)?
                    .execute::<PrimitiveArray>(&mut exec_ctx)?;
                actual.push(values.as_slice::<i64>().to_vec());
            }
        }
        let expected = weights
            .chunks_exact(fanout)
            .enumerate()
            .filter(|(doc, list)| *doc != 38 && list.iter().any(|&x| x >= 501))
            .map(|(_, list)| list)
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);

        // --------------------------------------------------------------------
        // Case 2B: `SUM(list_sum(list_transform(items, x -> x.weight)))` +
        //          `VortexSharedState` isolation across distinct `ScanQuery`s!
        // --------------------------------------------------------------------
        let shared_state = Arc::new(VortexSharedState::new());
        let telemetry_2b = Arc::new(CustomLowererTelemetry::default());
        let mut reg_2b = VortexLowererRegistry::with_builtins();
        reg_2b.register(Arc::new(CustomZoneSummaryLowerer::new(Arc::clone(
            &telemetry_2b,
        ))));

        // Query 1 on `shared_state`: `Emit::Aggregate([SUM(list_sum(items[].weight))])` -> 0 weight GETs!
        let weight_lambda = Lambda::new(["x"], get_item("weight", var("x")))?;
        let per_row_sum_expr =
            list_sum(list_transform(col("items"), weight_lambda)).bind(&root_dtype)?;
        let sum_fn = SumV2.bind(NumericalAggregateOpts::default());
        let qplan_agg = ScanRequest::new(Arc::new(Blueprint::compile_emit(
            None,
            Emit::Aggregate(vec![AggRequest::expr(per_row_sum_expr, sum_fn.clone())]),
        )));
        let plan_agg = VortexLowerCx::new(
            &reg_2b,
            vxf.segment_source(),
            Arc::clone(&segment_map),
            &session,
            obj_id,
            crate::query_plan::global_next_share_id(),
        )
        .lower_selected(
            &custom_root_layout,
            qplan_agg.query_for(custom_root_layout.dtype()),
            None,
            SelectionDeletes::KeepAll,
            Arc::clone(&shared_state),
        )?;
        let (_, aggs_2b, reads_agg) = run_scan_collect(
            plan_agg,
            Arc::clone(qplan_agg.blueprint()),
            Arc::clone(&scheduler),
            &file_bytes,
        )?;
        let weight_gets_agg = reads_agg
            .iter()
            .filter(|rd| ranges_overlap(std::slice::from_ref(rd), &weight_ranges))
            .count();
        assert_eq!(
            weight_gets_agg, 0,
            "All 4 list element zones must fold from custom layout summaries in 0 weight GETs!"
        );
        assert_eq!(telemetry_2b.folded_agg_zones.load(Ordering::Relaxed), 4);
        let expected_total_weight: i64 = weights.iter().sum();
        let scalars_2b = aggs_2b.ok_or_else(|| vortex_err!("missing list aggregate scalars"))?;
        assert_eq!(scalars_2b[0], Scalar::from(Some(expected_total_weight)));

        // Query 2 on the EXACT SAME `shared_state`: `SELECT items` (`Emit::Project`)!
        // `VortexSharedState` MUST NOT serve the folded `[600, 600]` aggregate element plan!
        let qplan_proj_items = ScanRequest::new(Arc::new(Blueprint::compile_project(
            None,
            col("items").bind(&root_dtype)?,
        )));
        let plan_proj_items = VortexLowerCx::new(
            &reg_2b,
            vxf.segment_source(),
            Arc::clone(&segment_map),
            &session,
            obj_id,
            crate::query_plan::global_next_share_id(),
        )
        .lower_selected(
            &custom_root_layout,
            qplan_proj_items.query_for(custom_root_layout.dtype()),
            None,
            SelectionDeletes::KeepAll,
            Arc::clone(&shared_state),
        )?;
        let (batches_items, _, _) = run_scan_collect(
            plan_proj_items,
            Arc::clone(qplan_proj_items.blueprint()),
            Arc::clone(&scheduler),
            &file_bytes,
        )?;
        let last_batch = batches_items
            .last()
            .ok_or_else(|| vortex_err!("expected items batch"))?
            .clone()
            .execute::<ListViewArray>(&mut exec_ctx)?;
        let last_list_elems = last_batch
            .list_elements_at(last_batch.len() - 1, &mut exec_ctx)?
            .execute::<StructArray>(&mut exec_ctx)?;
        let last_weights = last_list_elems
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        assert_eq!(
            last_weights.as_slice::<i64>(),
            &[599, 601, 599, 601],
            "Reused VortexSharedState must isolate list element plans by ScanQuery (not return folded [600, 600, 600, 600])!"
        );

        // Query 3 on the EXACT SAME `shared_state` + `qplan_agg` with partial `row_range = Some(0..1)`:
        // Doc 0's 4 elements are `[100, 102, 104, 106]` (`sum = 412`), whereas Zone 0's 64-element
        // mean is `163` (`4 * 163 = 652`). Partial `row_range` MUST block element agg folding!
        let plan_agg_partial = VortexLowerCx::new(
            &reg_2b,
            vxf.segment_source(),
            Arc::clone(&segment_map),
            &session,
            obj_id,
            crate::query_plan::global_next_share_id(),
        )
        .lower_selected(
            &custom_root_layout,
            qplan_agg.query_for(custom_root_layout.dtype()),
            Some(0..1),
            SelectionDeletes::KeepAll,
            Arc::clone(&shared_state),
        )?;
        let (_, aggs_partial, _) = run_scan_collect(
            plan_agg_partial,
            Arc::clone(qplan_agg.blueprint()),
            Arc::clone(&scheduler),
            &file_bytes,
        )?;
        let expected_doc0_sum: i64 = weights[0..fanout].iter().sum();
        assert_eq!(expected_doc0_sum, 412);
        let scalars_partial =
            aggs_partial.ok_or_else(|| vortex_err!("missing partial-range list aggregate"))?;
        assert_eq!(
            scalars_partial[0],
            Scalar::from(Some(expected_doc0_sum)),
            "Partial row_range = Some(0..1) must compute exact doc 0 sum (412), not folded zone mean (652)!"
        );

        Ok(())
    })
}

// ============================================================================
// Test 3: Algebraic `ScanQuery` narrowing (`Select`, `Mask`, `GroupBy`, cross-col filters)
// ============================================================================

#[test]
fn scan_query_algebraic_narrowing_select_mask_and_group_by() -> VortexResult<()> {
    let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let utf8_dt = DType::Utf8(Nullability::NonNullable);
    let a_dt = DType::struct_(
        [("k", utf8_dt.clone()), ("x", i64_dt.clone())],
        Nullability::NonNullable,
    );
    let b_dt = DType::struct_([("y", i64_dt.clone())], Nullability::NonNullable);
    let root_dt = DType::struct_(
        [
            ("a", a_dt.clone()),
            ("b", b_dt.clone()),
            ("c", i64_dt.clone()),
        ],
        Nullability::Nullable,
    );

    // 1. Cross-field conjunct (`a.x < b.y`) is dropped while single-field conjuncts narrow cleanly.
    let f_single_a = gt_eq(get_item("x", col("a")), lit(10_i64)).bind(&root_dt)?;
    let f_single_b = lt(get_item("y", col("b")), lit(99_i64)).bind(&root_dt)?;
    let f_cross = lt(get_item("x", col("a")), get_item("y", col("b"))).bind(&root_dt)?;

    // 2. `Mask(Select::Exclude(["c"], Root), IsNotNull(Root))` includes `a` & `b` and excludes `c`.
    let masked_select = mask(select_exclude(["c"], root()), is_not_null(root())).bind(&root_dt)?;
    let sq_proj = ScanRequest::new(Arc::new(Blueprint::compile_emit(
        Some(vortex_expr::bound::and(
            f_single_a.clone(),
            vortex_expr::bound::and(f_single_b.clone(), f_cross),
        )),
        Emit::Project(masked_select),
    )))
    .query_for(&root_dt);

    let narrowed_a = sq_proj.narrow_struct_field("a", &a_dt);
    assert!(
        narrowed_a.has_opaque_filters(),
        "f_single_b and f_cross did not narrow into `a`, so has_opaque_filters must be true!"
    );
    assert_eq!(
        narrowed_a.row_predicates()[0].expression,
        gt_eq(get_item("x", root()), lit(10_i64)).bind(&a_dt)?
    );
    assert_eq!(
        narrowed_a.output(),
        Some(&Emit::Project(BoundExpression::new_root(a_dt.clone())))
    );

    let narrowed_c = sq_proj.narrow_struct_field("c", &i64_dt);
    assert!(narrowed_c.row_predicates().is_empty());
    assert!(narrowed_c.has_opaque_filters());
    assert_eq!(
        narrowed_c.output(),
        None,
        "Select::Exclude([\"c\"]) must narrow field `c` to output = None!"
    );

    // `Select::Include(["b"])` includes `b` and excludes `a`.
    let sq_inc = ScanRequest::new(Arc::new(Blueprint::compile_emit(
        None,
        Emit::Project(select(["b"], root()).bind(&root_dt)?),
    )))
    .query_for(&root_dt);
    assert!(!sq_inc.narrow_struct_field("b", &b_dt).has_opaque_filters());
    assert_eq!(sq_inc.narrow_struct_field("a", &a_dt).output(), None);
    assert_eq!(
        sq_inc.narrow_struct_field("b", &b_dt).output(),
        Some(&Emit::Project(BoundExpression::new_root(b_dt.clone())))
    );

    // 3. `Emit::GroupBy { keys: [a.k], aggs: [SUM(a.x), SUM(b.y)] }`:
    //    - `a` holds 100% of grouping keys (`[a.k]`), so `a` narrows to `Emit::GroupBy`!
    //    - `a.x` and `b` hold 0 grouping keys -> MUST downgrade to `Emit::Project`, NEVER
    //      ungrouped `Emit::Aggregate`!
    //    - `c` is unreferenced -> `None`!
    let sum_fn = SumV2.bind(NumericalAggregateOpts::default());
    let sq_gb = ScanRequest::new(Arc::new(Blueprint::compile_emit(
        None,
        Emit::GroupBy {
            keys: vec![get_item("k", col("a")).bind(&root_dt)?],
            aggs: vec![
                AggRequest::expr(get_item("x", col("a")).bind(&root_dt)?, sum_fn.clone()),
                AggRequest::expr(get_item("y", col("b")).bind(&root_dt)?, sum_fn.clone()),
            ],
        },
    )))
    .query_for(&root_dt);

    let gb_a = sq_gb.narrow_struct_field("a", &a_dt);
    assert_eq!(
        gb_a.output(),
        Some(&Emit::GroupBy {
            keys: vec![get_item("k", root()).bind(&a_dt)?],
            aggs: vec![AggRequest::expr(
                get_item("x", root()).bind(&a_dt)?,
                sum_fn.clone()
            )],
        })
    );
    let gb_ax = gb_a.narrow_struct_field("x", &i64_dt);
    assert_eq!(
        gb_ax.output(),
        Some(&Emit::Project(BoundExpression::new_root(i64_dt.clone()))),
        "Grouped agg column `a.x` without grouping key `a.k` MUST downgrade to Project, never Aggregate!"
    );
    assert_eq!(
        sq_gb.narrow_struct_field("b", &b_dt).output(),
        Some(&Emit::Project(get_item("y", root()).bind(&b_dt)?)),
        "Cross-struct grouped agg `b` MUST downgrade to Project, never Aggregate!"
    );
    assert_eq!(sq_gb.narrow_struct_field("c", &i64_dt).output(), None);

    // Multi-struct `GROUP BY a.k, b.y` -> partial keys on `a` MUST downgrade to `Emit::Project`!
    let sq_multi_gb = ScanRequest::new(Arc::new(Blueprint::compile_emit(
        None,
        Emit::GroupBy {
            keys: vec![
                get_item("k", col("a")).bind(&root_dt)?,
                get_item("y", col("b")).bind(&root_dt)?,
            ],
            aggs: Vec::new(),
        },
    )))
    .query_for(&root_dt);
    assert_eq!(
        sq_multi_gb.narrow_struct_field("a", &a_dt).output(),
        Some(&Emit::Project(get_item("k", root()).bind(&a_dt)?)),
        "Partial grouping key on `a` MUST downgrade to Project, never partial GroupBy!"
    );

    // 4. `ListView` / nullable / windowed / filtered `List` MUST downgrade `ListSum -> Sum`
    //    aggregate pushdown to `Emit::Project` (`has_opaque_filters == true`).
    let list_i64_dt = DType::List(Arc::new(i64_dt.clone()), Nullability::NonNullable);
    let sq_list_sum = ScanRequest::new(Arc::new(Blueprint::compile_emit(
        None,
        Emit::Aggregate(vec![AggRequest::expr(
            list_sum(root()).bind(&list_i64_dt)?,
            sum_fn.clone(),
        )]),
    )))
    .query_for(&list_i64_dt);
    let clean_list_elem = sq_list_sum.narrow_list_elements_for_layout(&i64_dt, true);
    assert!(!clean_list_elem.has_opaque_filters());
    assert_eq!(
        clean_list_elem.output(),
        Some(&Emit::Aggregate(vec![AggRequest::expr(
            BoundExpression::new_root(i64_dt.clone()),
            sum_fn.clone()
        )]))
    );

    let listview_or_nullable_elem = sq_list_sum.narrow_list_elements_for_layout(&i64_dt, false);
    assert!(listview_or_nullable_elem.has_opaque_filters());
    assert_eq!(
        listview_or_nullable_elem.output(),
        Some(&Emit::Project(BoundExpression::new_root(i64_dt.clone())))
    );

    let sq_filtered_list_sum = ScanRequest::new(Arc::new(Blueprint::compile_emit(
        Some(list_contains(root(), lit(10_i64)).bind(&list_i64_dt)?),
        sq_list_sum.output().unwrap().clone(),
    )))
    .query_for(&list_i64_dt);
    let filtered_list_elem = sq_filtered_list_sum.narrow_list_elements_for_layout(&i64_dt, true);
    assert!(filtered_list_elem.has_opaque_filters());
    assert_eq!(
        filtered_list_elem.output(),
        Some(&Emit::Project(BoundExpression::new_root(i64_dt))),
        "Filtered list (`WHERE list_contains(items, 10)`) MUST NOT push `SUM(list_sum(items))` as `SUM(elements)`!"
    );

    Ok(())
}

#[test]
fn lazy_window_and_lazy_table_file_expand_query_late_pushdown() -> VortexResult<()> {
    vx_block_on(|handle| async move {
        let session = make_session().with_handle(handle);
        let n_chunks = 80usize;
        let chunk_rows = 8usize;
        let total_rows = n_chunks * chunk_rows;
        let ids: Vec<i64> = (0..total_rows as i64).collect();
        let vals: Vec<i64> = ids.iter().map(|&x| x * 10).collect();

        let root_arr = StructArray::try_new(
            FieldNames::from(["id", "val"]),
            vec![
                PrimitiveArray::from_iter(ids.clone()).into_array(),
                PrimitiveArray::from_iter(vals.clone()).into_array(),
            ],
            total_rows,
            Validity::NonNullable,
        )?
        .into_array();

        let flat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
        let chunked: Arc<dyn LayoutStrategy> = Arc::new(RepartitionStrategy::new(
            ChunkedLayoutStrategy::new(Arc::clone(&flat)),
            RepartitionWriterOptions {
                block_size_minimum: 0,
                block_len_multiple: chunk_rows,
                block_size_target: None,
                canonicalize: true,
            },
        ));
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_compressor(NoopCompressor)
            .with_field_writer(FieldPath::from_name("id"), Arc::clone(&chunked))
            .with_field_writer(FieldPath::from_name("val"), Arc::clone(&chunked))
            .with_row_block_size(chunk_rows)
            .with_data_block_target_bytes(None)
            .build();

        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut buf, root_arr.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();
        let vxf = session.open_options().open_buffer(file_bytes.clone())?;
        let root_dtype = vxf.dtype().clone();

        // 1. Lowering an 80-chunk file emits a zero-threshold `Plan::RowSequence` (O(1) at open())!
        let proj = col("id").bind(&root_dtype)?;
        let qplan = ScanRequest::new(Arc::new(Blueprint::compile_emit_with_session(
            None,
            Emit::Project(proj),
            &session,
        )));
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("lazy-80-chunks"),
            8,
            Some(scandal::CoalesceConfig::nvme()),
            Some(file_bytes.len() as u64),
        ));
        let plan = VortexLowerCx::for_footer(vxf.footer(), &session, vxf.segment_source(), obj_id)
            .lower_selected(
                vxf.footer().layout(),
                qplan.query_for(vxf.footer().dtype()),
                None,
                SelectionDeletes::KeepAll,
                Arc::new(VortexSharedState::new()),
            )?;
        match plan.as_ref() {
            Plan::RowSequence(RowSequence::OnDemand(seq)) => {
                assert_eq!(
                    seq.region_count(),
                    n_chunks,
                    "80-chunk StructLayout lowers to 80-item Plan::RowSequence"
                );
                assert_eq!(
                    seq.positions()
                        .ok_or_else(|| vortex_err!("expected exact physical positions"))?
                        .row_count(),
                    total_rows as u64
                );
            }
            other => {
                panic!("expected Plan::RowSequence for multi-chunk StructLayout, got {other:?}")
            }
        }

        // 2. Scanning with `RowOrdered` + `with_row_limit(130)` (crossing 17 chunks with coalescing
        //    enabled) only materializes and reads the leading chunks and returns exact rows `0..130`.
        let scan = Scan::builder_with_scheduler(
            plan,
            qplan,
            Arc::clone(&scheduler),
            OrderMode::RowOrdered,
        )
        .with_row_limit(130)
        .start();
        let mut worker = scan.worker();
        let mut exec_ctx = ExecutionCtx::new(session.clone());
        let mut got = Vec::new();
        let mut reads = Vec::new();
        for _ in 0..4096_u64 {
            match worker.step()? {
                Progress::Batch(arr) => {
                    let p = arr.execute::<PrimitiveArray>(&mut exec_ctx)?;
                    got.extend_from_slice(p.as_slice::<i64>());
                }
                Progress::Yield => {}
                Progress::Blocked(_) => {
                    let n = pump_reads_recording_ranges(&scheduler, &file_bytes, &mut reads);
                    assert!(n > 0, "blocked with no pending reads");
                }
                Progress::Done => break,
            }
        }
        assert_eq!(got, (0..130_i64).collect::<Vec<_>>());
        assert!(
            reads.len() <= 24,
            "LIMIT 130 over 80-chunk Plan::RowSequence should only read leading chunks, got {} reads",
            reads.len()
        );

        // 3. `Plan::Deleted` wrapping a `Plan::RowSequence` with `Emit::Aggregate([SUM(val)])` MUST
        //    propagate `has_opaque_filters = true` on partial windows so custom zone summaries
        //    never unsoundly fold deleted rows!
        // Wrap `val` in `CustomZoneSummary` on an 80-chunk file where every chunk has exact mean
        // (`sum % 8 == 0` when rows alternate 99, 101 -> mean 100), then delete row 0 (value 99)!
        let alt_vals: Vec<i64> = (0..total_rows)
            .map(|i| if i % 2 == 0 { 99 } else { 101 })
            .collect();
        let alt_arr = StructArray::try_new(
            FieldNames::from(["val"]),
            vec![PrimitiveArray::from_iter(alt_vals.clone()).into_array()],
            total_rows,
            Validity::NonNullable,
        )?
        .into_array();
        let alt_strat = WriteStrategyBuilder::from_session(&session)
            .with_compressor(NoopCompressor)
            .with_field_writer(FieldPath::from_name("val"), Arc::clone(&chunked))
            .with_row_block_size(chunk_rows)
            .with_data_block_target_bytes(None)
            .build();
        let mut alt_buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(alt_strat)
            .write(&mut alt_buf, alt_arr.to_array_stream())
            .await?;
        let alt_bytes = alt_buf.freeze();
        let alt_vxf = session.open_options().open_buffer(alt_bytes.clone())?;
        let alt_root = alt_vxf.footer().layout();
        let alt_val_layout = alt_root
            .slot(1)?
            .ok_or_else(|| vortex_err!("missing alt val"))?;
        let custom_alt_root = StructLayout::new(
            total_rows as u64,
            alt_root.dtype().clone(),
            vec![wrap_in_custom_zone_summary(
                alt_val_layout,
                chunk_rows as u64,
                &alt_vals,
            )],
        )
        .into_layout();
        let del_tel = Arc::new(CustomLowererTelemetry::default());
        let mut del_reg = VortexLowererRegistry::with_builtins();
        del_reg.register(Arc::new(CustomZoneSummaryLowerer::new(Arc::clone(
            &del_tel,
        ))));
        let del_obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("deleted-seq-agg"),
            8,
            None,
            Some(alt_bytes.len() as u64),
        ));
        let qplan_alt = ScanRequest::new(Arc::new(Blueprint::compile_aggregates(
            None,
            vec![AggRequest::expr(
                col("val").bind(custom_alt_root.dtype())?,
                SumV2.bind(NumericalAggregateOpts::default()),
            )],
        )));
        // Delete row 0 (val = 99) -> chunk 0 has 7 surviving rows (sum = 701, NOT 700 = 7 * mean)!
        let plan_del = VortexLowerCx::new(
            &del_reg,
            alt_vxf.segment_source(),
            Arc::clone(alt_vxf.footer().segment_map()),
            &session,
            del_obj,
            crate::query_plan::global_next_share_id(),
        )
        .lower_selected(
            &custom_alt_root,
            qplan_alt.query_for(custom_alt_root.dtype()),
            None,
            SelectionDeletes::Deleted(scandal::RowSet::from_range(0..1)),
            Arc::new(VortexSharedState::new()),
        )?;
        let (_, aggs_del, _) = run_scan_collect(
            plan_del,
            Arc::clone(qplan_alt.blueprint()),
            Arc::clone(&scheduler),
            &alt_bytes,
        )?;
        let expected_del_sum: i64 = alt_vals[1..].iter().sum();
        assert_eq!(
            aggs_del.ok_or_else(|| vortex_err!("missing deleted seq agg"))?[0],
            Scalar::from(Some(expected_del_sum)),
            "Plan::Deleted wrapping Plan::RowSequence must compute exact sum (not folded zone mean)!"
        );
        assert_eq!(
            del_tel.folded_agg_zones.load(Ordering::Relaxed),
            0,
            "Plan::Deleted must set has_opaque_filters=true and block zone aggregate folding!"
        );

        // An actual bound query can revisit the same file with a different
        // projection and a contradictory predicate without any new footer I/O.
        let lazy_file = Arc::new(Plan::Lazy(Arc::new(
            crate::VortexLazyTableFile::new(obj_id, root_dtype.clone(), session.clone())
                .with_cached_footer(vxf.footer().clone()),
        )));
        for (key, expected) in [(-1_i64, vec![]), (7, vec![7])] {
            let bp = Arc::new(Blueprint::compile_project(
                Some(eq(col("id"), lit(key)).bind(&root_dtype)?),
                col("id").bind(&root_dtype)?,
            ));
            let (batches, _, _) = run_scan_collect(
                Arc::clone(&lazy_file),
                bp,
                Arc::clone(&scheduler),
                &file_bytes,
            )?;
            let mut actual = Vec::new();
            for batch in batches {
                let values = batch.execute::<PrimitiveArray>(&mut exec_ctx)?;
                actual.extend_from_slice(values.as_slice::<i64>());
            }
            assert_eq!(actual, expected);
        }

        Ok(())
    })
}
