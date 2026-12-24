//! End-to-end validation of Vortex v3 open `AggregateFnRef` + `AccumulatorRef` + `Emit::Aggregate`:
//! 1. 0-I/O zone folding & `LazyNode::exact_summary` across `COUNT(*)`, `COUNT(col)`, `SUM`/`SumV2`,
//!    `MIN`, `MAX`, and `NULL_COUNT` (asserting 0 leaf reads/decodes on satisfied zones, automatic
//!    per-zone fallback on uncertain boundary zones, and checked `SUM(Int64)` overflow returning `Err`).
//! 2. Scalar-expression aggregates (`SUM(a * (100 - b))` and nested `SUM(meta.weight * a)`) via
//!    `AggRequest::expr`, decoding strictly the referenced `FieldPath`s and issuing 0 physical reads
//!    on unreferenced nested sub-fields and payload columns.
//! 3. Custom external `AggregateFnVTable`s (`XorHash` & `SumOfSquares`) executed end-to-end through
//!    multi-worker `Scan` (`Emit::Aggregate` + `combine_partials` + `LazyNode::exact_summary` + `merge_from` + `finish`).

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::many_single_char_names,
    clippy::new_ret_no_self,
    clippy::nonminimal_bool,
    clippy::panic,
    clippy::redundant_clone,
    clippy::ref_patterns,
    clippy::tests_outside_test_module,
    clippy::type_complexity,
    clippy::unwrap_used,
    clippy::use_debug
)]

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use futures::future::BoxFuture;
use vortex_array::aggregate_fn::fns::{
    count::Count, max::Max, min::Min, null_count::NullCount, sum::Sum, sum_v2::SumV2,
};
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::{NumericOperator, PValue, Scalar};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Columnar, ExecutionCtx, IntoArray, field_path};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::{col, get_item, lit, numeric};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

use scandal::compile::ZoneStats;
use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectId, ObjectIdentity,
    ObjectSpec, PhysicalRead, PhysicalReadResult, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{AccumulatorSet, Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::Emit;
use scandal::plan::{
    AggRequest, AggregateArgs, AggregateEmptyOptions, AggregateFnId, AggregateFnVTable,
    AggregateFnVTableExt, BoundFieldExt, DecodeContext, FieldMask, FieldMaskExt, FieldOrdinal,
    FieldSource, IoContext, LazyNode, LeafNode, NumericalAggregateOpts, Plan, ReadBuffers, RowSet,
    ZoneBounds, ZoneSelection, ZoneSource, bound,
};

// ============================================================================
// Sans-IO Tracked Test Fixtures
// ============================================================================

#[derive(Debug)]
struct TrackedLeaf {
    object: ObjectId,
    offset: u64,
    array: ArrayRef,
    reads: Arc<AtomicUsize>,
    decodes: Arc<AtomicUsize>,
}

impl TrackedLeaf {
    fn new(
        object: ObjectId,
        offset: u64,
        array: ArrayRef,
    ) -> (Arc<Plan>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        let decodes = Arc::new(AtomicUsize::new(0));
        let node = Self {
            object,
            offset,
            array,
            reads: Arc::clone(&reads),
            decodes: Arc::clone(&decodes),
        };
        (Arc::new(Plan::Leaf(Arc::new(node))), reads, decodes)
    }
}

impl LeafNode for TrackedLeaf {
    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        u64::try_from(self.array.len()).unwrap_or(0)
    }

    fn dtype(&self) -> &DType {
        self.array.dtype()
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &scandal::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        if rows.is_empty() {
            return Ok(scandal::plan::ReadDiscovery::Complete);
        }
        self.reads.fetch_add(1, Ordering::Relaxed);
        out.push(IoRequest::new(
            ReadTarget::new(self.object, ByteRead::range(self.offset, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
        ));
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let target = ReadTarget::new(self.object, ByteRead::range(self.offset, 64));
        vortex_ensure!(
            bufs.get(&target).is_some(),
            "TrackedLeaf missing ReadBuffer for {target:?}"
        );
        self.decodes.fetch_add(1, Ordering::Relaxed);
        let full = u64::try_from(self.array.len()).unwrap_or(0);
        if rows.len() == full {
            return Ok(self.array.clone());
        }
        let Some(mask) = rows.slice_to_mask(0..full) else {
            return self.array.slice(0..0);
        };
        self.array.filter(mask)
    }
}

#[derive(Debug)]
struct StaticStructTable {
    dtype: DType,
    cols: Vec<Arc<Plan>>,
}

impl StaticStructTable {
    fn new(names: &[&str], cols: Vec<Arc<Plan>>) -> Arc<Self> {
        let types: Vec<DType> = cols.iter().map(|c| c.dtype().clone()).collect();
        let dtype = DType::Struct(
            StructFields::new(names.iter().copied().collect::<FieldNames>(), types),
            Nullability::NonNullable,
        );
        Arc::new(Self { dtype, cols })
    }
}

impl FieldSource for StaticStructTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let mut out = Vec::new();
        for idx in masks.resolve_struct_indices(&self.dtype) {
            if let Some(col_plan) = self.cols.get(idx) {
                if let Plan::Struct { row_count, fields } = col_plan.as_ref()
                    && let DType::Struct(sf, _) = &self.dtype
                    && let Some(fname) = sf.field_name(idx)
                {
                    let sub_masks = masks.step(&scandal::plan::Field::Name(fname.clone()));
                    if !sub_masks.iter().any(FieldMask::matches_all) {
                        let sub_fields = fields.field_plans(&sub_masks)?;
                        let mut sub_names = Vec::with_capacity(sub_fields.len());
                        let mut sub_plans = Vec::with_capacity(sub_fields.len());
                        if let DType::Struct(child_sf, _) = fields.dtype() {
                            for (c_idx, c_plan) in sub_fields {
                                if let Some(cn) = child_sf.field_name(c_idx) {
                                    sub_names.push(cn.clone());
                                    sub_plans.push(c_plan);
                                }
                            }
                        }
                        let sub_types: Vec<DType> =
                            sub_plans.iter().map(|p| p.dtype().clone()).collect();
                        let sub_dt = DType::Struct(
                            StructFields::new(sub_names.into_iter().collect(), sub_types),
                            fields.dtype().nullability(),
                        );
                        out.push((
                            idx,
                            Arc::new(Plan::Struct {
                                row_count: *row_count,
                                fields: Arc::new(Self {
                                    dtype: sub_dt,
                                    cols: sub_plans,
                                }),
                            }),
                        ));
                        continue;
                    }
                }
                out.push((idx, Arc::clone(col_plan)));
            }
        }
        Ok(out)
    }
}

#[derive(Clone, Debug)]
struct ZoneColEntry {
    stats: ZoneStats,
    sum: Option<i64>,
    xor_hash: Option<u64>,
    sum_sq: Option<i64>,
}

#[derive(Debug)]
struct MockZoneSource {
    bounds: ZoneBounds,
    per_zone: Vec<Vec<(FieldOrdinal, ZoneColEntry)>>,
}

impl ZoneSource for MockZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [scandal::plan::ZoneStatRequest<'a>],
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        let nzones = self.bounds.len();
        let results: VortexResult<Vec<Option<ArrayRef>>> = requests
            .iter()
            .map(|req| {
                if !req
                    .input
                    .pure_field_path()
                    .is_some_and(|fp| fp.parts().len() <= 1)
                {
                    return Ok(None);
                }
                let Some(col) = req.input.top_field_ordinal() else {
                    return Ok(None);
                };
                let zones: Vec<Option<ZoneStats>> = (0..nzones)
                    .map(|z| {
                        self.per_zone
                            .get(z)?
                            .iter()
                            .find_map(|(cid, e)| (*cid == col).then(|| e.stats.clone()))
                    })
                    .collect();
                ZoneStats::bind_stat_array(
                    &zones,
                    &self.bounds,
                    req.input.dtype(),
                    req.agg,
                    req.stat_dtype,
                )
            })
            .collect();
        Box::pin(async move { results })
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        live_zones: &'a ZoneSelection,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        let bounds = &self.bounds;
        let per_zone = &self.per_zone;
        Box::pin(async move {
            let mut results = Vec::with_capacity(requests.len());
            for req in requests {
                let mut out = Vec::with_capacity(live_zones.selected_count());
                for z in live_zones.ordinals() {
                    let z_rows = bounds
                        .zone_row_range(z)
                        .map_or(0, |r| r.end.saturating_sub(r.start));
                    if req.is_row_count() {
                        out.push(req.try_satisfy_from_zone_stats(None, z_rows, None));
                        continue;
                    }
                    let Some(fid) = req.top_field_ordinal() else {
                        out.push(None);
                        continue;
                    };
                    let entry = per_zone
                        .get(z)
                        .and_then(|cols| cols.iter().find_map(|(c, e)| (*c == fid).then_some(e)));
                    let Some(e) = entry else {
                        out.push(None);
                        continue;
                    };
                    if req.func().is::<XorHash>() {
                        out.push(
                            e.xor_hash
                                .map(|h| Scalar::primitive(h, Nullability::NonNullable)),
                        );
                        continue;
                    }
                    if req.func().is::<SumOfSquares>() {
                        out.push(
                            e.sum_sq
                                .map(|s| Scalar::primitive(s, Nullability::NonNullable)),
                        );
                        continue;
                    }
                    if let Some(s) = e.sum {
                        if req.func().is::<Sum>() {
                            out.push(Some(Scalar::primitive(s, Nullability::Nullable)));
                            continue;
                        }
                        if req.func().is::<SumV2>() {
                            let is_empty = e.stats.null_count == Some(z_rows);
                            out.push(
                                SumV2::partial_from_sum(
                                    Scalar::primitive(s, Nullability::Nullable),
                                    is_empty,
                                )
                                .ok(),
                            );
                            continue;
                        }
                    }
                    out.push(req.try_satisfy_from_zone_stats(Some(&e.stats), z_rows, None));
                }
                results.push(out);
            }
            Ok(results)
        })
    }
}

#[derive(Debug)]
struct SummarizableLazyNode {
    dtype: DType,
    row_count: u64,
    expand_calls: Arc<AtomicUsize>,
    fallback_plan: Arc<Plan>,
    sum_val: i64,
    min_val: i64,
    max_val: i64,
    nulls: u64,
    xor_hash: u64,
    sum_sq: i64,
}

impl LazyNode for SummarizableLazyNode {
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Estimated(self.row_count)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn metadata_query(
        &self,
        req: &scandal::plan::MetadataRequest,
        _max_summaries: Option<usize>,
    ) -> Option<Scalar> {
        let scandal::plan::MetadataRequest::Exact(req) = req else {
            return None;
        };
        if req.is_row_count() {
            return Some(Scalar::primitive(self.row_count, Nullability::NonNullable));
        }
        let fid = req.top_field_ordinal()?;
        if fid == FieldOrdinal(1) {
            if req.func().is::<Count>() {
                return Some(Scalar::primitive(
                    self.row_count.saturating_sub(self.nulls),
                    Nullability::NonNullable,
                ));
            }
            if req.func().is::<NullCount>() {
                return Some(Scalar::primitive(self.nulls, Nullability::NonNullable));
            }
            if req.func().is::<Min>() {
                return Some(Scalar::primitive(self.min_val, Nullability::Nullable));
            }
            if req.func().is::<Max>() {
                return Some(Scalar::primitive(self.max_val, Nullability::Nullable));
            }
            if req.func().is::<Sum>() {
                return Some(Scalar::primitive(self.sum_val, Nullability::Nullable));
            }
            if req.func().is::<SumV2>() {
                return SumV2::partial_from_sum(
                    Scalar::primitive(self.sum_val, Nullability::Nullable),
                    false,
                )
                .ok();
            }
            if req.func().is::<SumOfSquares>() {
                return Some(Scalar::primitive(self.sum_sq, Nullability::NonNullable));
            }
        }
        if fid == FieldOrdinal(0) && req.func().is::<XorHash>() {
            return Some(Scalar::primitive(self.xor_hash, Nullability::NonNullable));
        }
        None
    }

    fn expand<'a>(
        &'a self,
        _request: &'a scandal::format::ExpansionRequest,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.expand_calls.fetch_add(1, Ordering::Relaxed);
        let plan = Arc::clone(&self.fallback_plan);
        Box::pin(async move { Ok(plan) })
    }
}

fn register_obj(scheduler: &IoScheduler, name: &'static str) -> ObjectId {
    scheduler.register(ObjectSpec::new(
        ObjectIdentity::named(name),
        64,
        None,
        Some(4096),
    ))
}

fn drive_aggregate_scan(
    scan: &Scan,
    num_workers: usize,
) -> VortexResult<(Vec<Scalar>, Vec<PhysicalRead>)> {
    drive_reduction(scan, num_workers, None)
}

fn drive_reduction(
    scan: &Scan,
    num_workers: usize,
    mut consumer: Option<AccumulatorSet>,
) -> VortexResult<(Vec<Scalar>, Vec<PhysicalRead>)> {
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut workers: Vec<_> = (0..num_workers.max(1)).map(|_| scan.worker()).collect();
    let mut done = vec![false; workers.len()];
    let mut phys_reads = Vec::new();
    let mut scratch = Vec::new();

    for _ in 0..256 {
        if done.iter().all(|&d| d) {
            break;
        }
        for (idx, w) in workers.iter_mut().enumerate() {
            if done[idx] {
                continue;
            }
            match w.step()? {
                ScanWorkerProgress::Compute(work) => {
                    w.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Done => done[idx] = true,
                ScanWorkerProgress::Batch(batch) => {
                    let Some(state) = &mut consumer else {
                        vortex_bail!("one-shot aggregate emitted a partial");
                    };
                    assert_eq!(batch.len(), 1);
                    let row = batch.execute_scalar(0, &mut ctx)?;
                    for slot in 0..scan.emit().aggregates().len() {
                        let partial = row.as_struct().field_by_idx(slot).expect("partial");
                        state.merge_partial(slot, &partial)?;
                    }
                }
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
        }
        scratch.clear();
        scan.scheduler().take_reads(64, &mut scratch);
        for pr in &scratch {
            phys_reads.push(pr.clone());
            let byte_len = match pr.read {
                ByteRead::Range { len_bytes: len, .. } | ByteRead::Suffix { len_bytes: len } => {
                    usize::try_from(len).unwrap_or(0)
                }
            };
            scan.scheduler().complete(
                pr.id,
                Ok(PhysicalReadResult {
                    bytes: BufferHandle::new_host(ByteBuffer::from(Bytes::from(vec![
                        0_u8;
                        byte_len
                    ]))),
                    object_len_bytes: None,
                }),
            );
        }
    }
    vortex_ensure!(
        done.iter().all(|&d| d),
        "Aggregate scan workers did not finish within step bound"
    );

    if let Some(mut state) = consumer {
        return Ok((state.finish()?, phys_reads));
    }
    let mut iter = workers.into_iter();
    let mut first = iter
        .next()
        .ok_or_else(|| vortex_err!("missing worker"))?
        .take_accumulators()?;
    for mut other in iter {
        let mut st = other.take_accumulators()?;
        first.merge_from(&mut st)?;
    }
    Ok((first.finish()?, phys_reads))
}

// ============================================================================
// Custom External `AggregateFnVTable` Implementations (Zero Closed-Enum Lock-In!)
// ============================================================================

/// Commutative bitwise XOR-Avalanche digest over non-null `u64` keys.
#[derive(Clone, Debug)]
struct XorHash;

impl XorHash {
    #[inline]
    const fn mix(mut x: u64) -> u64 {
        x ^= x >> 30;
        x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x ^= x >> 27;
        x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }
}

impl AggregateFnVTable for XorHash {
    type Options = AggregateEmptyOptions;
    type Partial = u64;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("test.xor_hash");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(Vec::new()))
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        Ok(AggregateEmptyOptions)
    }

    fn return_dtype(&self, _options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        matches!(input_dtype, DType::Primitive(PType::U64, _))
            .then_some(DType::Primitive(PType::U64, Nullability::NonNullable))
    }

    fn partial_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        self.return_dtype(options, input_dtype)
    }

    fn empty_partial(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
    ) -> VortexResult<Self::Partial> {
        Ok(0)
    }

    fn partial_from_scalar(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        scalar: &Scalar,
    ) -> VortexResult<Self::Partial> {
        scalar
            .as_primitive_opt()
            .and_then(|p| p.as_::<u64>())
            .ok_or_else(|| vortex_err!("expected non-null u64 partial, got {scalar:?}"))
    }

    fn merge_partials(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        first: Self::Partial,
        second: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        Ok(first ^ second)
    }

    fn to_scalar(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        Ok(Scalar::primitive(*partial, Nullability::NonNullable))
    }

    fn is_saturated(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        _partial: &Self::Partial,
    ) -> bool {
        false
    }

    fn accumulate(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let arr = match batch {
            Columnar::Canonical(c) => c.clone().into_array(),
            Columnar::Constant(c) => c.clone().into_array(),
        };
        let valid = arr.validity()?.execute_mask(arr.len(), ctx)?;
        let prim = arr.execute::<PrimitiveArray>(ctx)?;
        for (i, &v) in prim.as_slice::<u64>().iter().enumerate() {
            if valid.value(i) {
                *partial ^= Self::mix(v);
            }
        }
        Ok(())
    }

    fn finalize(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        states: ArrayRef,
    ) -> VortexResult<ArrayRef> {
        Ok(states)
    }

    fn finalize_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        self.to_scalar(args, partial)
    }
}

/// Custom `SumOfSquares` (`SUM(x * x)`) over nullable `i64` inputs.
#[derive(Clone, Debug)]
struct SumOfSquares;

impl AggregateFnVTable for SumOfSquares {
    type Options = AggregateEmptyOptions;
    type Partial = i64;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("test.sum_of_squares");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(Vec::new()))
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        Ok(AggregateEmptyOptions)
    }

    fn return_dtype(&self, _options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        matches!(input_dtype, DType::Primitive(PType::I64, _))
            .then_some(DType::Primitive(PType::I64, Nullability::NonNullable))
    }

    fn partial_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        self.return_dtype(options, input_dtype)
    }

    fn empty_partial(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
    ) -> VortexResult<Self::Partial> {
        Ok(0)
    }

    fn partial_from_scalar(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        scalar: &Scalar,
    ) -> VortexResult<Self::Partial> {
        let prim = scalar
            .as_primitive_opt()
            .ok_or_else(|| vortex_err!("expected i64 partial, got {scalar:?}"))?;
        match prim.pvalue() {
            Some(PValue::I64(v)) => Ok(v),
            other => vortex_bail!("expected i64 pvalue, got {other:?}"),
        }
    }

    fn merge_partials(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        first: Self::Partial,
        second: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        first
            .checked_add(second)
            .ok_or_else(|| vortex_err!("SumOfSquares i64 overflow"))
    }

    fn to_scalar(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        Ok(Scalar::primitive(*partial, Nullability::NonNullable))
    }

    fn is_saturated(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        _partial: &Self::Partial,
    ) -> bool {
        false
    }

    fn accumulate(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let arr = match batch {
            Columnar::Canonical(c) => c.clone().into_array(),
            Columnar::Constant(c) => c.clone().into_array(),
        };
        let valid = arr.validity()?.execute_mask(arr.len(), ctx)?;
        let prim = arr.execute::<PrimitiveArray>(ctx)?;
        for (i, &v) in prim.as_slice::<i64>().iter().enumerate() {
            if valid.value(i) {
                let sq = v
                    .checked_mul(v)
                    .ok_or_else(|| vortex_err!("SumOfSquares i64 overflow"))?;
                *partial = partial
                    .checked_add(sq)
                    .ok_or_else(|| vortex_err!("SumOfSquares i64 overflow"))?;
            }
        }
        Ok(())
    }

    fn finalize(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        states: ArrayRef,
    ) -> VortexResult<ArrayRef> {
        Ok(states)
    }

    fn finalize_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        self.to_scalar(args, partial)
    }
}

// ============================================================================
// Test 1: Built-in Aggregates (`COUNT(*)`, `COUNT(col)`, `SUM`/`SumV2`, `MIN`, `MAX`, `NULL_COUNT`)
//         0-I/O Zone & `LazyNode::exact_summary` Folding + Boundary Fallback + Checked Overflow `Err`
// ============================================================================

#[test]
fn streaming_count_star_keeps_the_zero_read_fast_path() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let (leaf, reads, decodes) = TrackedLeaf::new(
        register_obj(&scheduler, "count-only"),
        0,
        PrimitiveArray::from_iter(0..4097_u64).into_array(),
    );
    let request = ScanRequest::new(None, Emit::scalar_aggregate(vec![AggRequest::row_count()]));
    let scan = Scan::builder_with_scheduler(leaf, request, scheduler, ScanOrder::Unordered)?
        .start_partials(NonZeroUsize::MIN)?;
    let consumer = AccumulatorSet::try_new(scan.emit().aggregates())?;
    let (out, _) = drive_reduction(&scan, 1, Some(consumer))?;
    assert_eq!(out, [Scalar::from(4097_u64)]);
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert_eq!(decodes.load(Ordering::Relaxed), 0);
    Ok(())
}

#[test]
fn lazy_counts_do_not_repeat_when_other_measures_descend() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let mut children = Vec::new();
    let mut covered = Vec::new();
    for (name, start) in [("left", 1_i64), ("right", 3)] {
        let object = register_obj(&scheduler, name);
        let (k, _, _) = TrackedLeaf::new(
            object,
            0,
            PrimitiveArray::from_iter([start, start + 1]).into_array(),
        );
        let (v, reads, decodes) = TrackedLeaf::new(
            object,
            64,
            PrimitiveArray::from_option_iter([Some(start), None]).into_array(),
        );
        covered.push((reads, decodes));
        children.push(Arc::new(Plan::Struct {
            row_count: 2,
            fields: StaticStructTable::new(&["k", "val"], vec![k, v]),
        }));
    }
    let dtype = children[0].dtype().clone();
    let plan = Arc::new(Plan::Lazy(Arc::new(SummarizableLazyNode {
        dtype: dtype.clone(),
        row_count: 4,
        expand_calls: Arc::default(),
        fallback_plan: Plan::from_partitions(dtype.clone(), children),
        sum_val: 4,
        min_val: 1,
        max_val: 3,
        nulls: 2,
        xor_hash: 4,
        sum_sq: 10,
    })));
    let count = AggRequest::top_field(
        &dtype,
        FieldOrdinal(1),
        Count.bind(NumericalAggregateOpts::default()),
    )?;
    let max = AggRequest::top_field(
        &dtype,
        FieldOrdinal(0),
        Max.bind(NumericalAggregateOpts::default()),
    )?;
    let request = ScanRequest::new(
        None,
        Emit::scalar_aggregate(vec![
            count.clone(),
            max.clone(),
            count,
            AggRequest::row_count(),
        ]),
    );
    let builder = || {
        Scan::builder_with_scheduler(
            Arc::clone(&plan),
            request.clone(),
            Arc::clone(&scheduler),
            ScanOrder::Unordered,
        )
        .expect("valid scan")
    };
    let (out, reads) = drive_aggregate_scan(&builder().start(), 2)?;
    assert_eq!(
        out,
        [
            Scalar::from(2_u64),
            Scalar::primitive(4_i64, Nullability::Nullable),
            Scalar::from(2_u64),
            Scalar::from(4_u64)
        ]
    );
    assert_eq!(reads.len(), 2);

    // The lazy counts cover both children. The missing MAX still has to read
    // each child's key and split its decoded rows across emissions.
    let streaming = builder().start_partials(NonZeroUsize::MIN)?;
    let consumer = AccumulatorSet::try_new(streaming.emit().aggregates())?;
    let (merged, _) = drive_reduction(&streaming, 2, Some(consumer))?;
    assert_eq!(merged, out);

    // A proven monotone checked sum can use the same footer even though
    // its unrelated companion still has to visit both physical children.
    let sum = AggRequest::top_field(
        &dtype,
        FieldOrdinal(1),
        SumV2.bind(NumericalAggregateOpts::default()),
    )?;
    let request = ScanRequest::new(None, Emit::scalar_aggregate(vec![sum, max]));
    let mixed = Scan::open_with_scheduler(plan, request, scheduler, ScanOrder::Unordered)?;
    let (result, reads) = drive_aggregate_scan(&mixed, 2)?;
    // Resolving a single slot does not answer the whole lazy node.
    assert_eq!(mixed.telemetry().nodes_answered_from_metadata, 0);
    assert_eq!(
        result,
        vec![Scalar::primitive(4_i64, Nullability::Nullable); 2]
    );
    assert_eq!(reads.len(), 2);
    for (reads, decodes) in covered {
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        assert_eq!(decodes.load(Ordering::Relaxed), 0);
    }
    Ok(())
}

#[test]
fn zero_io_zone_and_lazy_folding_across_builtin_aggregates_and_overflow_err() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_z0 = register_obj(&scheduler, "z0");
    let obj_z1 = register_obj(&scheduler, "z1");
    let obj_z2 = register_obj(&scheduler, "z2");
    let obj_lazy = register_obj(&scheduler, "lazy");

    // 3 zones of 4 rows (`k`, `val` nullable) + 1 `LazyNode` of 4 rows (`k in [30..33]`):
    // - Zone 0: `k = [0, 1, 2, 3]`   (falsified by `k >= 4`)
    // - Zone 1: `k = [4, 5, 6, 7]`,  `val = [Some(10), None, Some(20), Some(30)]` (100% satisfied by `k >= 4`!)
    // - Zone 2: `k = [8, 9, 10, 11]`, `val = [None, None, Some(40), Some(50)]`     (100% satisfied by `k >= 4`!)
    // - Lazy  : `k = [30..34]`,       `val = [Some(100), Some(200), None, Some(300)]` (answered via `LazyNode::exact_summary`!)
    let (z0_k, z0_k_r, _) = TrackedLeaf::new(
        obj_z0,
        0,
        PrimitiveArray::from_iter([0_i64, 1, 2, 3]).into_array(),
    );
    let (z0_v, z0_v_r, _) = TrackedLeaf::new(
        obj_z0,
        64,
        PrimitiveArray::from_option_iter([Some(999_i64), Some(999), Some(999), Some(999)])
            .into_array(),
    );
    let (z1_k, z1_k_r, z1_k_d) = TrackedLeaf::new(
        obj_z1,
        0,
        PrimitiveArray::from_iter([4_i64, 5, 6, 7]).into_array(),
    );
    let (z1_v, z1_v_r, z1_v_d) = TrackedLeaf::new(
        obj_z1,
        64,
        PrimitiveArray::from_option_iter([Some(10_i64), None, Some(20), Some(30)]).into_array(),
    );
    let (z2_k, z2_k_r, _) = TrackedLeaf::new(
        obj_z2,
        0,
        PrimitiveArray::from_iter([8_i64, 9, 10, 11]).into_array(),
    );
    let (z2_v, z2_v_r, _) = TrackedLeaf::new(
        obj_z2,
        64,
        PrimitiveArray::from_option_iter([None, None, Some(40_i64), Some(50)]).into_array(),
    );

    let tbl0 = StaticStructTable::new(&["k", "val"], vec![z0_k, z0_v]);
    let schema_dt = tbl0.dtype().clone();
    let tbl1 = StaticStructTable::new(&["k", "val"], vec![z1_k, z1_v]);
    let tbl2 = StaticStructTable::new(&["k", "val"], vec![z2_k, z2_v]);

    let zoned_data = Plan::from_partitions(
        schema_dt.clone(),
        vec![
            Arc::new(Plan::Struct {
                row_count: 4,
                fields: tbl0,
            }),
            Arc::new(Plan::Struct {
                row_count: 4,
                fields: tbl1,
            }),
            Arc::new(Plan::Struct {
                row_count: 4,
                fields: tbl2,
            }),
        ],
    );

    let mk_k_entry = |lo: i64, hi: i64| ZoneColEntry {
        stats: ZoneStats {
            min: Some(Scalar::from(lo)),
            max: Some(Scalar::from(hi)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        },
        sum: None,
        xor_hash: None,
        sum_sq: None,
    };
    let mk_val_entry = |lo: i64, hi: i64, nulls: u64, sum: i64| ZoneColEntry {
        stats: ZoneStats {
            min: Some(Scalar::primitive(lo, Nullability::Nullable)),
            max: Some(Scalar::primitive(hi, Nullability::Nullable)),
            null_count: Some(nulls),
            nan_count: Some(0),
            is_exact: true,
        },
        sum: Some(sum),
        xor_hash: None,
        sum_sq: None,
    };

    let zones = Arc::new(MockZoneSource {
        bounds: ZoneBounds::Ragged(Arc::from([0..4_u64, 4..8, 8..12])),
        per_zone: vec![
            vec![
                (FieldOrdinal(0), mk_k_entry(0, 3)),
                (FieldOrdinal(1), mk_val_entry(999, 999, 0, 3996)),
            ],
            vec![
                (FieldOrdinal(0), mk_k_entry(4, 7)),
                (FieldOrdinal(1), mk_val_entry(10, 30, 1, 60)),
            ],
            vec![
                (FieldOrdinal(0), mk_k_entry(8, 11)),
                (FieldOrdinal(1), mk_val_entry(40, 50, 2, 90)),
            ],
        ],
    });
    let zoned_plan = Arc::new(Plan::zoned(zoned_data, zones));

    // `LazyNode` whose `exact_summary` folds directly when unfiltered!
    let (lazy_k, lazy_k_r, _) = TrackedLeaf::new(
        obj_lazy,
        0,
        PrimitiveArray::from_iter([30_i64, 31, 32, 33]).into_array(),
    );
    let (lazy_v, lazy_v_r, _) = TrackedLeaf::new(
        obj_lazy,
        64,
        PrimitiveArray::from_option_iter([Some(100_i64), Some(200), None, Some(300)]).into_array(),
    );
    let expand_calls = Arc::new(AtomicUsize::new(0));
    let lazy_plan = Arc::new(Plan::Lazy(Arc::new(SummarizableLazyNode {
        dtype: schema_dt.clone(),
        row_count: 4,
        expand_calls: Arc::clone(&expand_calls),
        fallback_plan: Arc::new(Plan::Struct {
            row_count: 4,
            fields: StaticStructTable::new(&["k", "val"], vec![lazy_k, lazy_v]),
        }),
        sum_val: 600,
        min_val: 100,
        max_val: 300,
        nulls: 1,
        xor_hash: 0,
        sum_sq: 140_000,
    })));

    let aggs = vec![
        AggRequest::row_count(),
        AggRequest::top_field(
            &schema_dt,
            FieldOrdinal(1),
            Count.bind(NumericalAggregateOpts { skip_nans: false }),
        )?,
        AggRequest::top_field(
            &schema_dt,
            FieldOrdinal(1),
            SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
        )?,
        AggRequest::top_field(
            &schema_dt,
            FieldOrdinal(1),
            Min.bind(NumericalAggregateOpts::default()),
        )?,
        AggRequest::top_field(
            &schema_dt,
            FieldOrdinal(1),
            Max.bind(NumericalAggregateOpts::default()),
        )?,
        AggRequest::top_field(
            &schema_dt,
            FieldOrdinal(1),
            NullCount.bind(AggregateEmptyOptions),
        )?,
    ];

    // Part A: `WHERE k >= 4` over `zoned_plan` -> Zone 0 pruned, Zones 1 & 2 100% satisfied -> ZERO I/O!
    let pred_aligned = bound::gt_eq(bound::col("k", schema_dt.clone()), bound::lit(4_i64));
    let request_aligned =
        ScanRequest::new(Some(pred_aligned), Emit::scalar_aggregate(aggs.clone()));
    let scan_aligned = Scan::open_with_scheduler(
        Arc::clone(&zoned_plan),
        request_aligned,
        Arc::clone(&scheduler),
        ScanOrder::Unordered,
    )?;

    let (aligned_out, aligned_reads) = drive_aggregate_scan(&scan_aligned, 2)?;
    let stats = scan_aligned.telemetry();
    assert_eq!(stats.aggregate_zones_pruned, 1);
    assert_eq!(stats.nodes_answered_from_metadata, 0);
    assert_eq!(stats.zones_answered_from_metadata, 2);
    assert_eq!(stats.zones_with_residual_rows, 0);
    assert!(
        aligned_reads.is_empty(),
        "Satisfied zones must fold in 0 physical GETs, got {aligned_reads:?}"
    );
    assert_eq!(
        z0_k_r.load(Ordering::Relaxed)
            + z0_v_r.load(Ordering::Relaxed)
            + z1_k_r.load(Ordering::Relaxed)
            + z1_v_r.load(Ordering::Relaxed)
            + z2_k_r.load(Ordering::Relaxed)
            + z2_v_r.load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        aligned_out,
        vec![
            Scalar::from(8_u64),                               // COUNT(*) = 4 + 4
            Scalar::from(5_u64),                               // COUNT(val) = 3 + 2
            Scalar::primitive(150_i64, Nullability::Nullable), // SUM(val) = 60 + 90
            Scalar::primitive(10_i64, Nullability::Nullable),  // MIN(val) = 10
            Scalar::primitive(50_i64, Nullability::Nullable),  // MAX(val) = 50
            Scalar::from(3_u64),                               // NULL_COUNT(val) = 1 + 2
        ]
    );

    // Part B: Unfiltered `PartitionList([zoned_plan, lazy_plan])` -> `LazyNode::exact_summary` folds in 0 expands & 0 I/O!
    let full_unfiltered =
        Plan::from_partitions(schema_dt.clone(), vec![Arc::clone(&zoned_plan), lazy_plan]);
    let request_unfiltered = ScanRequest::new(None, Emit::scalar_aggregate(aggs.clone()));
    let scan_unfiltered = Scan::open_with_scheduler(
        full_unfiltered,
        request_unfiltered,
        Arc::clone(&scheduler),
        ScanOrder::Unordered,
    )?;
    let (unfiltered_out, unfiltered_reads) = drive_aggregate_scan(&scan_unfiltered, 2)?;
    let stats = scan_unfiltered.telemetry();
    assert_eq!(stats.aggregate_zones_pruned, 0);
    assert_eq!(stats.nodes_answered_from_metadata, 1);
    assert_eq!(stats.zones_answered_from_metadata, 3);
    assert_eq!(stats.zones_with_residual_rows, 0);
    assert!(unfiltered_reads.is_empty());
    assert_eq!(
        expand_calls.load(Ordering::Relaxed),
        0,
        "LazyNode::exact_summary must fold all 6 aggregates without calling expand()!"
    );
    assert_eq!(
        lazy_k_r.load(Ordering::Relaxed) + lazy_v_r.load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        unfiltered_out,
        vec![
            Scalar::from(16_u64),                               // 12 + 4
            Scalar::from(12_u64),                               // 4 + 3 + 2 + 3
            Scalar::primitive(4746_i64, Nullability::Nullable), // 3996 + 60 + 90 + 600
            Scalar::primitive(10_i64, Nullability::Nullable),
            Scalar::primitive(999_i64, Nullability::Nullable),
            Scalar::from(4_u64), // 0 + 1 + 2 + 1
        ]
    );

    // Part C: Boundary-straddling `WHERE k >= 6`:
    // - Zone 0 (`0..3`) pruned in 0 I/O
    // - Zone 1 (`4..7`) uncertain -> reads ONLY Zone 1 (`k = 6, 7` -> `val = 20, 30`)
    // - Zone 2 (`8..11`) satisfied -> folds in 0 I/O (`val = None, None, 40, 50`)
    let pred_boundary = bound::gt_eq(bound::col("k", schema_dt.clone()), bound::lit(6_i64));
    let request_boundary = ScanRequest::new(Some(pred_boundary), Emit::scalar_aggregate(aggs));
    let scan_boundary = Scan::open_with_scheduler(
        Arc::clone(&zoned_plan),
        request_boundary,
        Arc::clone(&scheduler),
        ScanOrder::Unordered,
    )?;
    let (boundary_out, boundary_reads) = drive_aggregate_scan(&scan_boundary, 2)?;
    let stats = scan_boundary.telemetry();
    assert_eq!(stats.aggregate_zones_pruned, 1);
    assert_eq!(stats.nodes_answered_from_metadata, 0);
    assert_eq!(stats.zones_answered_from_metadata, 1);
    assert_eq!(stats.zones_with_residual_rows, 1);
    assert_eq!(
        z0_k_r.load(Ordering::Relaxed) + z0_v_r.load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        z2_k_r.load(Ordering::Relaxed) + z2_v_r.load(Ordering::Relaxed),
        0
    );
    assert_eq!(boundary_reads.len(), 2);
    assert!(boundary_reads.iter().all(|pr| pr.object == obj_z1));
    assert_eq!(z1_k_d.load(Ordering::Relaxed), 1);
    assert_eq!(z1_v_d.load(Ordering::Relaxed), 1);
    assert_eq!(
        boundary_out,
        vec![
            Scalar::from(6_u64),                               // 2 (from Z1) + 4 (from Z2)
            Scalar::from(4_u64),                               // 2 + 2
            Scalar::primitive(140_i64, Nullability::Nullable), // (20 + 30) + 90
            Scalar::primitive(20_i64, Nullability::Nullable),
            Scalar::primitive(50_i64, Nullability::Nullable),
            Scalar::from(2_u64), // 0 (in k=6,7) + 2 (in Z2)
        ]
    );

    // Only one live zone and no complete answer. The resident decision
    // still owes that zone even when no field offers further evidence.
    let partial = bound::gt_eq(bound::col("k", schema_dt.clone()), bound::lit(10_i64));
    let scan = Scan::open_with_scheduler(
        zoned_plan,
        ScanRequest::new(
            Some(partial),
            Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        ),
        scheduler,
        ScanOrder::Unordered,
    )?;
    let (counts, reads) = drive_aggregate_scan(&scan, 2)?;
    assert_eq!(counts, vec![Scalar::from(2_u64)]);
    assert!(!reads.is_empty());
    assert_eq!(scan.telemetry().zones_with_residual_rows, 1);
    assert_eq!(scan.telemetry().zones_answered_from_metadata, 0);

    // Part D: Checked `SUM(Int64)` overflow (`SumV2` and legacy `Sum`) MUST return `Err`, never silent `NULL`!
    let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    for func in [
        SumV2.bind(NumericalAggregateOpts::default()),
        Sum.bind(NumericalAggregateOpts::default()),
    ] {
        let req_ovf = AggRequest::root(i64_dt.clone(), func);
        let mut st = AccumulatorSet::try_new(std::slice::from_ref(&req_ovf))?;
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let batch_ovf: ArrayRef = PrimitiveArray::from_iter([i64::MAX, 1_i64]).into_array();
        st.accumulate_batch(&batch_ovf, &mut ctx)?;
        let err = st
            .finish()
            .expect_err("i64::MAX + 1 in SUM must return Err, never silent NULL!");
        assert!(
            err.to_string().contains("overflow"),
            "expected overflow error, got: {err}"
        );
    }

    Ok(())
}

// ============================================================================
// Test 2: Scalar-Expression Aggregates (`SUM(a * (100 - b))`, `SUM(meta.weight * a)`)
//         Decoding Strictly Referenced `FieldPath`s with 0 Payload I/O
// ============================================================================

#[test]
fn expression_aggregate_decodes_only_referenced_paths_with_zero_payload_io() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_m0 = register_obj(&scheduler, "expr_m0");
    let obj_m1 = register_obj(&scheduler, "expr_m1");

    let build_morsel = |obj: ObjectId, a_vals: [i64; 4], b_vals: [i64; 4], w_vals: [i64; 4]| {
        let (a_leaf, a_r, _) =
            TrackedLeaf::new(obj, 0, PrimitiveArray::from_iter(a_vals).into_array());
        let (b_leaf, b_r, _) =
            TrackedLeaf::new(obj, 64, PrimitiveArray::from_iter(b_vals).into_array());
        let (w_leaf, w_r, _) =
            TrackedLeaf::new(obj, 128, PrimitiveArray::from_iter(w_vals).into_array());
        let (unused_nested, unused_nested_r, _) = TrackedLeaf::new(
            obj,
            192,
            PrimitiveArray::from_iter([9_999_i64; 4]).into_array(),
        );
        let (pay0, pay0_r, _) = TrackedLeaf::new(
            obj,
            256,
            PrimitiveArray::from_iter([77_777_i64; 4]).into_array(),
        );
        let (pay1, pay1_r, _) = TrackedLeaf::new(
            obj,
            320,
            PrimitiveArray::from_iter([88_888_i64; 4]).into_array(),
        );

        let meta_struct = Arc::new(Plan::Struct {
            row_count: 4,
            fields: StaticStructTable::new(
                &["weight", "unused_nested"],
                vec![w_leaf, unused_nested],
            ),
        });
        let root_struct = Arc::new(Plan::Struct {
            row_count: 4,
            fields: StaticStructTable::new(
                &["a", "b", "meta", "payload_0", "payload_1"],
                vec![a_leaf, b_leaf, meta_struct, pay0, pay1],
            ),
        });
        (
            root_struct,
            (a_r, b_r, w_r),
            (unused_nested_r, pay0_r, pay1_r),
        )
    };

    let (m0, (m0_a, m0_b, m0_w), (m0_un, m0_p0, m0_p1)) =
        build_morsel(obj_m0, [2, 3, 4, 5], [10, 20, 30, 40], [1, 2, 3, 4]);
    let (m1, (m1_a, m1_b, m1_w), (m1_un, m1_p0, m1_p1)) =
        build_morsel(obj_m1, [6, 7, 8, 9], [5, 15, 25, 35], [5, 6, 7, 8]);

    let root_dtype = m0.dtype().clone();
    let concat_plan = Plan::from_partitions(root_dtype.clone(), vec![m0, m1]);

    // Expression 1: `a * (100 - b)`
    let expr_net = numeric(
        NumericOperator::Mul,
        col("a"),
        numeric(NumericOperator::Sub, lit(100_i64), col("b")),
    )
    .bind(&root_dtype)?;
    // Expression 2: `meta.weight * a` (nested field path inside scalar expression!)
    let expr_weighted = numeric(
        NumericOperator::Mul,
        get_item("weight", col("meta")),
        col("a"),
    )
    .bind(&root_dtype)?;

    let req_net = AggRequest::expr(
        expr_net,
        SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
    );
    let req_weighted = AggRequest::expr(
        expr_weighted,
        SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
    );
    assert!(req_net.pure_field_path().is_none());
    assert_eq!(
        req_weighted.referenced_field_masks(),
        vec![
            FieldMask::Exact(field_path!(meta.weight)),
            FieldMask::Exact(field_path!(a)),
        ]
    );

    let request = ScanRequest::new(
        None,
        Emit::scalar_aggregate(vec![AggRequest::row_count(), req_net, req_weighted]),
    );
    let scan = Scan::open_with_scheduler(concat_plan, request, scheduler, ScanOrder::Unordered)?;
    let (results, _) = drive_aggregate_scan(&scan, 2)?;

    // Referenced leaves (`a`, `b`, `meta.weight`) are read via descriptor (possibly once for
    // lookahead prefetch + once on demand, deduplicated by IoScheduler into 1 physical read):
    assert!(m0_a.load(Ordering::Relaxed) >= 1);
    assert!(m0_b.load(Ordering::Relaxed) >= 1);
    assert!(m0_w.load(Ordering::Relaxed) >= 1);
    assert!(m1_a.load(Ordering::Relaxed) >= 1);
    assert!(m1_b.load(Ordering::Relaxed) >= 1);
    assert!(m1_w.load(Ordering::Relaxed) >= 1);

    // Unreferenced nested leaf (`meta.unused_nested`) and payload columns (`payload_0`, `payload_1`)
    // MUST issue ZERO reads!
    assert_eq!(
        m0_un.load(Ordering::Relaxed)
            + m0_p0.load(Ordering::Relaxed)
            + m0_p1.load(Ordering::Relaxed)
            + m1_un.load(Ordering::Relaxed)
            + m1_p0.load(Ordering::Relaxed)
            + m1_p1.load(Ordering::Relaxed),
        0,
        "Unreferenced nested fields and payload columns must issue 0 reads during expression aggregation!"
    );

    let all_a = [2_i64, 3, 4, 5, 6, 7, 8, 9];
    let all_b = [10_i64, 20, 30, 40, 5, 15, 25, 35];
    let all_w = [1_i64, 2, 3, 4, 5, 6, 7, 8];
    let expected_net: i64 = all_a.iter().zip(&all_b).map(|(&a, &b)| a * (100 - b)).sum();
    let expected_weighted: i64 = all_w.iter().zip(&all_a).map(|(&w, &a)| w * a).sum();

    assert_eq!(
        results,
        vec![
            Scalar::from(8_u64),
            Scalar::primitive(expected_net, Nullability::Nullable),
            Scalar::primitive(expected_weighted, Nullability::Nullable),
        ]
    );
    Ok(())
}

// ============================================================================
// Test 3: Custom External `AggregateFnVTable`s (`XorHash` & `SumOfSquares`)
//         Through Multi-Worker `Scan` (`combine_partials` + `accumulate` + `merge_from`)
// ============================================================================

#[test]
fn custom_external_aggregate_fn_vtable_xor_hash_and_sum_of_squares_e2e() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_z0 = register_obj(&scheduler, "cust_z0");
    let obj_z1 = register_obj(&scheduler, "cust_z1");
    let obj_lazy = register_obj(&scheduler, "cust_lazy");

    let k_z0 = [11_u64, 22, 33, 44];
    let v_z0 = [Some(3_i64), None, Some(-4), Some(5)];
    let k_z1 = [55_u64, 66, 77, 88];
    let v_z1 = [Some(6_i64), Some(-7), None, Some(8)];
    let k_lazy = [99_u64, 111];
    let v_lazy = [Some(10_i64), Some(-20)];

    let z0_xor = k_z0.iter().fold(0_u64, |acc, &x| acc ^ XorHash::mix(x));
    let z0_sq: i64 = v_z0.iter().flatten().map(|&v| v * v).sum();
    let lazy_xor = k_lazy.iter().fold(0_u64, |acc, &x| acc ^ XorHash::mix(x));
    let lazy_sq: i64 = v_lazy.iter().flatten().map(|&v| v * v).sum();

    let (z0_k_leaf, z0_k_r, _) =
        TrackedLeaf::new(obj_z0, 0, PrimitiveArray::from_iter(k_z0).into_array());
    let (z0_v_leaf, z0_v_r, _) = TrackedLeaf::new(
        obj_z0,
        64,
        PrimitiveArray::from_option_iter(v_z0).into_array(),
    );
    let (z1_k_leaf, z1_k_r, _) =
        TrackedLeaf::new(obj_z1, 0, PrimitiveArray::from_iter(k_z1).into_array());
    let (z1_v_leaf, z1_v_r, _) = TrackedLeaf::new(
        obj_z1,
        64,
        PrimitiveArray::from_option_iter(v_z1).into_array(),
    );

    let tbl0 = StaticStructTable::new(&["id", "val"], vec![z0_k_leaf, z0_v_leaf]);
    let schema_dt = tbl0.dtype().clone();
    let tbl1 = StaticStructTable::new(&["id", "val"], vec![z1_k_leaf, z1_v_leaf]);

    // Zone 0 has pre-computed custom `XorHash` & `SumOfSquares` partials (`0` leaf I/O!);
    // Zone 1 omits them (`None`), triggering automatic per-zone leaf-decode `accumulate`!
    let empty_stats = ZoneStats {
        min: None,
        max: None,
        null_count: None,
        nan_count: None,
        is_exact: false,
    };
    let zones = Arc::new(MockZoneSource {
        bounds: ZoneBounds::Ragged(Arc::from([0..4_u64, 4..8])),
        per_zone: vec![
            vec![
                (
                    FieldOrdinal(0),
                    ZoneColEntry {
                        stats: empty_stats.clone(),
                        sum: None,
                        xor_hash: Some(z0_xor),
                        sum_sq: None,
                    },
                ),
                (
                    FieldOrdinal(1),
                    ZoneColEntry {
                        stats: empty_stats.clone(),
                        sum: None,
                        xor_hash: None,
                        sum_sq: Some(z0_sq),
                    },
                ),
            ],
            vec![
                (
                    FieldOrdinal(0),
                    ZoneColEntry {
                        stats: empty_stats.clone(),
                        sum: None,
                        xor_hash: None,
                        sum_sq: None,
                    },
                ),
                (
                    FieldOrdinal(1),
                    ZoneColEntry {
                        stats: empty_stats,
                        sum: None,
                        xor_hash: None,
                        sum_sq: None,
                    },
                ),
            ],
        ],
    });

    let zoned_part = Arc::new(Plan::zoned(
        Plan::from_partitions(
            schema_dt.clone(),
            vec![
                Arc::new(Plan::Struct {
                    row_count: 4,
                    fields: tbl0,
                }),
                Arc::new(Plan::Struct {
                    row_count: 4,
                    fields: tbl1,
                }),
            ],
        ),
        zones,
    ));

    let (lk, lk_r, _) =
        TrackedLeaf::new(obj_lazy, 0, PrimitiveArray::from_iter(k_lazy).into_array());
    let (lv, lv_r, _) = TrackedLeaf::new(
        obj_lazy,
        64,
        PrimitiveArray::from_option_iter(v_lazy).into_array(),
    );
    let lazy_expands = Arc::new(AtomicUsize::new(0));
    let lazy_part = Arc::new(Plan::Lazy(Arc::new(SummarizableLazyNode {
        dtype: schema_dt.clone(),
        row_count: 2,
        expand_calls: Arc::clone(&lazy_expands),
        fallback_plan: Arc::new(Plan::Struct {
            row_count: 2,
            fields: StaticStructTable::new(&["id", "val"], vec![lk, lv]),
        }),
        sum_val: -10,
        min_val: -20,
        max_val: 10,
        nulls: 0,
        xor_hash: lazy_xor,
        sum_sq: lazy_sq,
    })));

    let root = Plan::from_partitions(schema_dt.clone(), vec![zoned_part, lazy_part]);

    let reqs = vec![
        AggRequest::top_field(
            &schema_dt,
            FieldOrdinal(0),
            XorHash.bind(AggregateEmptyOptions),
        )?,
        AggRequest::top_field(
            &schema_dt,
            FieldOrdinal(1),
            SumOfSquares.bind(AggregateEmptyOptions),
        )?,
        AggRequest::row_count(),
    ];
    let request =
        ScanRequest::new(None, Emit::scalar_aggregate(reqs)).with_reorderable_aggregates(|req| {
            req.func().is::<XorHash>() || req.func().is::<SumOfSquares>()
        });
    let scan = Scan::open_with_scheduler(root, request, scheduler, ScanOrder::Unordered)?;
    let (out, _) = drive_aggregate_scan(&scan, 3)?;

    // Zone 0 & Lazy folded in 0 I/O (`combine_partials`); ONLY Zone 1 read leaf data (`accumulate`)!
    assert_eq!(
        z0_k_r.load(Ordering::Relaxed) + z0_v_r.load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        lk_r.load(Ordering::Relaxed) + lv_r.load(Ordering::Relaxed),
        0
    );
    assert_eq!(lazy_expands.load(Ordering::Relaxed), 0);
    assert_eq!(z1_k_r.load(Ordering::Relaxed), 1);
    assert_eq!(z1_v_r.load(Ordering::Relaxed), 1);

    let expected_xor = k_z0
        .iter()
        .chain(&k_z1)
        .chain(&k_lazy)
        .fold(0_u64, |acc, &x| acc ^ XorHash::mix(x));
    let expected_sq: i64 = v_z0
        .iter()
        .chain(&v_z1)
        .chain(&v_lazy)
        .flatten()
        .map(|&v| v * v)
        .sum();

    assert_eq!(
        out,
        vec![
            Scalar::primitive(expected_xor, Nullability::NonNullable),
            Scalar::primitive(expected_sq, Nullability::NonNullable),
            Scalar::from(10_u64),
        ]
    );

    // Also verify `StructArray` batch sanity check isn't hiding unused imports:
    let _empty = StructArray::try_new(FieldNames::default(), Vec::new(), 0, Validity::NonNullable)?;
    Ok(())
}

/// These two zones each contain two rows, but their union omits the maximum.
/// Their individual maxima are correct, so folding both would return three.
#[derive(Debug)]
struct OverlappingZones;

impl ZoneSource for OverlappingZones {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Ragged(Arc::from([0..2, 1..3]))
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        selected: &'a ZoneSelection,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move {
            Ok(requests
                .iter()
                .map(|_| {
                    selected
                        .ordinals()
                        .map(|z| Some(Scalar::from([2_i64, 3][z])))
                        .collect()
                })
                .collect())
        })
    }
}

#[test]
fn overlapping_field_zones_require_decoding_the_missing_maximum() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let (leaf, _, decodes) = TrackedLeaf::new(
        register_obj(&scheduler, "overlap"),
        0,
        PrimitiveArray::from_iter([1_i64, 2, 3, 99]).into_array(),
    );
    let column = Arc::new(Plan::zoned(leaf, Arc::new(OverlappingZones)));
    let fields = StaticStructTable::new(&["v"], vec![column]);
    let max = AggRequest::top_field(
        fields.dtype(),
        FieldOrdinal(0),
        Max.bind(NumericalAggregateOpts::default()),
    )?;
    let scan = Scan::open_with_scheduler(
        Arc::new(Plan::Struct {
            row_count: 4,
            fields,
        }),
        ScanRequest::new(None, Emit::scalar_aggregate(vec![max])),
        scheduler,
        ScanOrder::Unordered,
    )?;
    let (values, _) = drive_aggregate_scan(&scan, 1)?;
    assert_eq!(values[0].as_primitive().as_::<i64>(), Some(99));
    assert_eq!(decodes.load(Ordering::Relaxed), 1);
    Ok(())
}

#[test]
fn decoded_measure_failures_surface_on_compute_before_completion() -> VortexResult<()> {
    for independent in [false, true] {
        // Each value is representable, but the measure fails while visiting
        // the decoded array. Completion must never execute this kernel.
        let root = scandal::plan::RowIdLeaf::new_i64(1 << 32, 2).into_plan();
        let measure = AggRequest::root(
            root.dtype().clone(),
            SumOfSquares.bind(AggregateEmptyOptions),
        );
        let request = ScanRequest::new(None, Emit::scalar_aggregate(vec![measure]))
            .with_reorderable_aggregates(|_| independent);
        let scan = Scan::open(root, request, ScanOrder::Unordered)?;
        let mut worker = scan.worker();
        let ScanWorkerProgress::Compute(work) = worker.step()? else {
            panic!("expected a resident decode");
        };
        let Err(error) = worker.complete(work.execute()) else {
            panic!("measure evaluation escaped the compute turn");
        };
        assert!(
            error.to_string().contains("SumOfSquares i64 overflow"),
            "{error}"
        );
        assert!(worker.step().is_err());
        assert!(scan.worker().step().is_err());
    }
    Ok(())
}

#[test]
fn accumulator_owns_the_expression_for_each_slot() -> VortexResult<()> {
    let batch = StructArray::try_new(
        FieldNames::from(["a", "b"]),
        vec![
            PrimitiveArray::from_iter([1_i64, 3]).into_array(),
            PrimitiveArray::from_iter([10_i64, 30]).into_array(),
        ],
        2,
        Validity::NonNullable,
    )?
    .into_array();
    let mut state = AccumulatorSet::try_new(&[
        AggRequest::top_field(
            batch.dtype(),
            FieldOrdinal(1),
            Max.bind(NumericalAggregateOpts::default()),
        )?,
        AggRequest::row_count(),
        AggRequest::top_field(
            batch.dtype(),
            FieldOrdinal(0),
            Min.bind(NumericalAggregateOpts::default()),
        )?,
    ])?;
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    for _ in 0..2 {
        state.accumulate_batch(&batch, &mut ctx)?;
    }
    let mut incompatible = AccumulatorSet::try_new(&[
        AggRequest::top_field(
            batch.dtype(),
            FieldOrdinal(1),
            Max.bind(NumericalAggregateOpts::default()),
        )?,
        AggRequest::row_count(),
        AggRequest::top_field(
            batch.dtype(),
            FieldOrdinal(1),
            Min.bind(NumericalAggregateOpts::default()),
        )?,
    ])?;
    incompatible.accumulate_batch(&batch, &mut ctx)?;
    assert!(state.merge_from(&mut incompatible).is_err());
    // Even the matching first slots must not be drained by the failed merge.
    let retained = incompatible.finish()?;
    assert_eq!(retained[0].as_primitive().as_::<i64>(), Some(30));
    assert_eq!(retained[1].as_primitive().as_::<u64>(), Some(2));
    let values = state.finish()?;
    assert_eq!(values[0].as_primitive().as_::<i64>(), Some(30));
    assert_eq!(values[1].as_primitive().as_::<u64>(), Some(4));
    assert_eq!(values[2].as_primitive().as_::<i64>(), Some(1));
    Ok(())
}
