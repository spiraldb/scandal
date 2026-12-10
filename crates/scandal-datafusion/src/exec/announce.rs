//! DataFusion 56 [`ExecutionPlan`] (`ScandalExec`) sharing a single `Arc<Scan>` and
//! `Arc<SharedIoPump>` across all `P` DataFusion output partitions.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::task::Poll;

use crate::expr::DynamicValue;
use arrow_schema::SortOptions;
use datafusion::common::{DataFusionError, Result as DFResult};
use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::compile::{Blueprint, CompiledConjunct, ZoneStats};
use scandal::host::SharedIoPump;
use scandal::io::{
    ByteRead, IoIntent, IoRequest, IoScheduler, IoScope, ObjectId, ObjectIdentity, Priority,
    ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, BooleanOperator,
    ColMask, CompareOperator, EvidenceSource, Field, FieldId, FieldMask, FieldMaskOps, IoCx,
    LazyNode, LeafNode, NumericalAggregateOpts, Plan, ReadBuffers, RowSet, ScanQuery,
    SeekGranularity, ZoneBounds, ZoneMask,
};
use scandal_parquet::{ParquetLazyFileNode, ParquetMetadataLoader, ParquetPlanBuilder};
use scandal_vortex::{
    DEFAULT_VORTEX_MORSEL_ROWS, VortexLazyTableFile, VortexLowerCx, VortexLowererRegistry,
    VortexPlanBuilder, VortexSharedState, VortexZonePruner,
};
use vortex_array::ArrayRef;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::{
    all_nan::AllNan, all_non_nan::AllNonNan, all_non_null::AllNonNull, all_null::AllNull,
    max::Max, min::Min, null_count::NullCount, sum::Sum, sum_v2::SumV2,
};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::not::Not;
use vortex_expr::stats::stat_fn::StatFn;
use vortex_array::serde::SerializedArray;
use vortex_array::stats::Stat;
use vortex_error::{VortexResult, vortex_err};
use vortex_file::Footer;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED, Zoned};
use vortex_layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex_session::VortexSession;

use crate::provider::{
    CachedVortexZoneBounds, ScandalFormat, VortexZoneStatEntry, drive_with_pump, vortex_to_df_err,
};

// Combined `scandal` worker telemetry and `SharedIoPump` I/O wake-lag diagnostics for a [`ScandalExec`].

use super::*;

pub(crate) fn infer_plan_dtype(plan: &Plan) -> VortexResult<DType> {
    match plan {
        Plan::Leaf(l) => Ok(l.dtype().clone()),
        Plan::Struct { fields, .. } => Ok(fields.dtype().clone()),
        Plan::Concat { dtype, .. } => Ok(dtype.clone()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => infer_plan_dtype(data),
        Plan::Dict { values, .. } => infer_plan_dtype(values),
        Plan::Nested(node) => Ok(node.dtype().clone()),
        Plan::Sequence(seq) => Ok(seq.dtype().clone()),
        Plan::List { dtype, .. } => Ok(dtype.clone()),
        Plan::Lazy(lazy) if !matches!(lazy.dtype(), DType::Null) => Ok(lazy.dtype().clone()),
        Plan::Lazy(_) => Err(vortex_err!("Plan::Lazy has no synchronous DType")),
    }
}

pub(super) fn flatten_multi_file_morsels(
    file_plans: Vec<Arc<Plan>>,
    interleave_across_files: bool,
) -> Vec<Arc<Plan>> {
    let mut per_file: Vec<Vec<Arc<Plan>>> = Vec::with_capacity(file_plans.len());
    let mut total_morsels = 0usize;
    let mut max_morsels = 0usize;
    for fp in file_plans {
        let morsels = match fp.as_ref() {
            Plan::Concat { children, .. } if !children.is_empty() => children.clone(),
            _ => vec![fp],
        };
        total_morsels += morsels.len();
        max_morsels = max_morsels.max(morsels.len());
        per_file.push(morsels);
    }
    let mut out = Vec::with_capacity(total_morsels);
    if interleave_across_files {
        for m in 0..max_morsels {
            for morsels in &per_file {
                if let Some(child) = morsels.get(m) {
                    out.push(Arc::clone(child));
                }
            }
        }
    } else {
        for morsels in per_file {
            out.extend(morsels);
        }
    }
    out
}

pub(super) fn announce_generic_plan_reads(
    plan: &Plan,
    cols: &ColMask,
    scheduler: &IoScheduler,
    session: &mut scandal::io::IoSession,
    scope: &IoScope,
) -> VortexResult<usize> {
    stage_generic_plan_reads(plan, cols, IoIntent::Announce, scheduler, session, scope)
}

pub(super) fn stage_generic_plan_reads(
    plan: &Plan,
    cols: &ColMask,
    intent: IoIntent,
    scheduler: &IoScheduler,
    session: &mut scandal::io::IoSession,
    scope: &IoScope,
) -> VortexResult<usize> {
    let mut reqs = Vec::new();
    collect_generic_plan_targets(plan, cols, &mut reqs)?;
    if reqs.is_empty() {
        return Ok(0);
    }
    let mut seen = FxHashSet::default();
    let mut staged = 0usize;
    for req in reqs {
        if seen.insert(req.target) {
            let _ = session.submit(req.target, intent);
            staged += 1;
        }
    }
    scheduler.flush(session, Some(scope));
    Ok(staged)
}

pub(super) fn collect_generic_plan_targets(
    plan: &Plan,
    cols: &ColMask,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    let masks = infer_plan_dtype(plan)
        .ok()
        .map_or_else(|| vec![FieldMask::All], |dt| cols.to_field_masks(&dt));
    collect_generic_plan_targets_masks(plan, &masks, out)
}

pub(super) fn collect_generic_plan_targets_masks(
    plan: &Plan,
    masks: &[FieldMask],
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let n = leaf.row_count();
            if n > 0 {
                leaf.reads(&RowSet::from_range(0..n), out);
            }
            Ok(())
        }
        Plan::Sequence(_) => Ok(()),
        Plan::List {
            offsets,
            elements,
            validity,
            ..
        } => {
            collect_generic_plan_targets_masks(offsets, &[FieldMask::All], out)?;
            if let Some(val) = validity {
                collect_generic_plan_targets_masks(val, &[FieldMask::All], out)?;
            }
            let elem_masks = if masks.is_empty() || masks.iter().any(FieldMask::matches_all) {
                vec![FieldMask::All]
            } else {
                let stepped = FieldMaskOps::step(masks, &Field::ElementType);
                if stepped.is_empty() {
                    vec![FieldMask::All]
                } else {
                    stepped
                }
            };
            collect_generic_plan_targets_masks(elements, &elem_masks, out)
        }
        Plan::Dict { codes, values, .. } => {
            collect_generic_plan_targets_masks(values, &[FieldMask::All], out)?;
            collect_generic_plan_targets_masks(codes, &[FieldMask::All], out)
        }
        Plan::Struct { fields, .. } => {
            if fields.dtype().is_nullable()
                && let Some(val_plan) = fields.validity()?
            {
                collect_generic_plan_targets_masks(&val_plan, &[FieldMask::All], out)?;
            }
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in fields.fields(masks)? {
                let sub_masks = sf_opt.and_then(|sf| sf.field_name(idx)).map_or_else(
                    || vec![FieldMask::All],
                    |fname| FieldMaskOps::step(masks, &Field::Name(fname.clone())),
                );
                collect_generic_plan_targets_masks(&child, &sub_masks, out)?;
            }
            Ok(())
        }
        Plan::Concat { children, .. } => {
            for child in children {
                collect_generic_plan_targets_masks(child, masks, out)?;
            }
            Ok(())
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_generic_plan_targets_masks(data, masks, out)
        }
        Plan::Nested(_) | Plan::Lazy(_) => Ok(()),
    }
}

#[derive(Debug)]
pub(crate) struct UnreachableVortexSegSource;

impl SegmentSource for UnreachableVortexSegSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        Box::pin(async move { vortex_error::vortex_bail!("Unreachable SegmentSource for {id:?}") })
    }
}

#[derive(Debug)]
pub(super) struct EmptyVortexLeaf {
    pub(super) dtype: DType,
}

impl LeafNode for EmptyVortexLeaf {
    fn row_count(&self) -> u64 {
        0
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut scandal::plan::EvalCx<'_>,
    ) -> VortexResult<vortex_array::ArrayRef> {
        vortex_array::Canonical::try_empty(&self.dtype).map(vortex_array::IntoArray::into_array)
    }
}

#[derive(Clone, Debug)]
pub(super) struct VortexWindowZoneStats {
    bounds: ZoneBounds,
    zone_offset: usize,
    struct_dtype: DType,
    cols: Arc<FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TriBool {
    True,
    False,
    Unknown,
}

impl TriBool {
    #[inline]
    fn from_bool(v: bool) -> Self {
        if v { Self::True } else { Self::False }
    }
    #[inline]
    fn not(self) -> Self {
        match self {
            Self::True => Self::False,
            Self::False => Self::True,
            Self::Unknown => Self::Unknown,
        }
    }
    #[inline]
    fn and(self, rhs: Self) -> Self {
        match (self, rhs) {
            (Self::False, _) | (_, Self::False) => Self::False,
            (Self::True, x) | (x, Self::True) => x,
            (Self::Unknown, Self::Unknown) => Self::Unknown,
        }
    }
    #[inline]
    fn or(self, rhs: Self) -> Self {
        match (self, rhs) {
            (Self::True, _) | (_, Self::True) => Self::True,
            (Self::False, x) | (x, Self::False) => x,
            (Self::Unknown, Self::Unknown) => Self::Unknown,
        }
    }
}

impl VortexWindowZoneStats {
    #[inline]
    fn resolve_fast_col_idx(&self, col_expr: &BoundExpression) -> Option<usize> {
        use vortex_array::scalar_fn::builtin::get_item::GetItem;
        if col_expr.is_root() {
            return (!self.struct_dtype.is_struct()).then_some(0);
        }
        if let Some(name) = col_expr.as_opt::<GetItem>()
            && col_expr.children().len() == 1
            && col_expr.child(0).is_root()
        {
            return self
                .struct_dtype
                .as_struct_fields_opt()
                .and_then(|sf| sf.find(name));
        }
        let fp = FieldMaskOps::pure_field_path(col_expr)?;
        match fp.parts() {
            [Field::Name(name)] => self
                .struct_dtype
                .as_struct_fields_opt()
                .and_then(|sf| sf.find(name)),
            [] if !self.struct_dtype.is_struct() => Some(0),
            _ => None,
        }
    }

    /// Fast sound 3-valued scalar evaluation for `min`/`max`/`null_count` zone proofs (e.g. TopK
    /// dynamic comparisons across 1,280+ single-zone windows) without invoking `Optimizer::optimize`.
    fn eval_proof_fast_single(&self, expr: &BoundExpression) -> Option<TriBool> {
        if expr.is::<Cast>() && expr.children().len() == 1 {
            return self.eval_proof_fast_single(expr.child(0));
        }
        if let Some(lit) = expr.as_opt::<Literal>() {
            return Some(match lit.as_bool_opt().and_then(|b| b.value()) {
                Some(b) => TriBool::from_bool(b),
                None => TriBool::Unknown,
            });
        }
        if expr.is::<Not>() && expr.children().len() == 1 {
            return Some(self.eval_proof_fast_single(expr.child(0))?.not());
        }
        if let Some(st_fn) = expr.as_opt::<StatFn>()
            && expr.children().len() == 1
        {
            let col_idx = self.resolve_fast_col_idx(expr.child(0));
            let Some(entries) = col_idx.and_then(|idx| self.cols.get(&FieldId(idx))) else {
                return Some(TriBool::Unknown);
            };
            let agg = st_fn.aggregate_fn();
            if agg.is::<AllNonNull>() {
                return Some(match entries.get(self.zone_offset).and_then(|e| e.null_count) {
                    Some(0) => TriBool::True,
                    Some(_) => TriBool::False,
                    None => TriBool::Unknown,
                });
            }
            if agg.is::<AllNull>() {
                let zr = self.bounds.range(0)?;
                let zlen = zr.end.saturating_sub(zr.start);
                return Some(match entries.get(self.zone_offset).and_then(|e| e.null_count) {
                    Some(nc) if nc == zlen => TriBool::True,
                    Some(_) => TriBool::False,
                    None => TriBool::Unknown,
                });
            }
            if agg.is::<AllNonNan>() {
                return Some(match entries.get(self.zone_offset) {
                    Some(e) if !e.has_nan => TriBool::True,
                    _ => TriBool::Unknown,
                });
            }
            if agg.is::<AllNan>() {
                return Some(match entries.get(self.zone_offset) {
                    Some(e) if !e.has_nan => TriBool::False,
                    _ => TriBool::Unknown,
                });
            }
            return None;
        }
        if let Some(op) = expr.as_opt::<Boolean>()
            && expr.children().len() == 2
        {
            return match op {
                BooleanOperator::Or => {
                    let lhs = self.eval_proof_fast_single(expr.child(0))?;
                    if lhs == TriBool::True {
                        return Some(TriBool::True);
                    }
                    let rhs = self.eval_proof_fast_single(expr.child(1))?;
                    Some(lhs.or(rhs))
                }
                BooleanOperator::And => {
                    let lhs = self.eval_proof_fast_single(expr.child(0))?;
                    if lhs == TriBool::False {
                        return Some(TriBool::False);
                    }
                    let rhs = self.eval_proof_fast_single(expr.child(1))?;
                    Some(lhs.and(rhs))
                }
            };
        }
        if let Some(cmp) = expr.as_opt::<Compare>()
            && expr.children().len() == 2
        {
            if let (Some(l_lit), Some(r_lit)) = (
                expr.child(0).as_opt::<Literal>(),
                expr.child(1).as_opt::<Literal>(),
            ) {
                if l_lit.is_null() || r_lit.is_null() {
                    return Some(TriBool::Unknown);
                }
                let r_cast = if l_lit.dtype() == r_lit.dtype() {
                    r_lit.clone()
                } else {
                    r_lit.cast(l_lit.dtype()).ok()?
                };
                let ord = l_lit.partial_cmp(&r_cast)?;
                let res = match cmp.operator() {
                    CompareOperator::Eq => ord == std::cmp::Ordering::Equal,
                    CompareOperator::NotEq => ord != std::cmp::Ordering::Equal,
                    CompareOperator::Lt => ord == std::cmp::Ordering::Less,
                    CompareOperator::Lte => ord != std::cmp::Ordering::Greater,
                    CompareOperator::Gt => ord == std::cmp::Ordering::Greater,
                    CompareOperator::Gte => ord != std::cmp::Ordering::Less,
                };
                return Some(TriBool::from_bool(res));
            }
            let (stat_node, lit_scalar, op) = if let (Some(_st), Some(lit)) = (
                expr.child(0).as_opt::<StatFn>(),
                expr.child(1).as_opt::<Literal>(),
            ) {
                (expr.child(0), lit, cmp.operator())
            } else if let (Some(lit), Some(_st)) = (
                expr.child(0).as_opt::<Literal>(),
                expr.child(1).as_opt::<StatFn>(),
            ) {
                let flipped = match cmp.operator() {
                    CompareOperator::Lt => CompareOperator::Gt,
                    CompareOperator::Lte => CompareOperator::Gte,
                    CompareOperator::Gt => CompareOperator::Lt,
                    CompareOperator::Gte => CompareOperator::Lte,
                    CompareOperator::Eq => CompareOperator::Eq,
                    CompareOperator::NotEq => CompareOperator::NotEq,
                };
                (expr.child(1), lit, flipped)
            } else {
                return None;
            };
            if lit_scalar.is_null() {
                return Some(TriBool::Unknown);
            }
            let st_fn = stat_node.as_opt::<StatFn>()?;
            if stat_node.children().len() != 1 {
                return None;
            }
            let col_idx = self.resolve_fast_col_idx(stat_node.child(0));
            let Some(entries) = col_idx.and_then(|idx| self.cols.get(&FieldId(idx))) else {
                return Some(TriBool::Unknown);
            };
            let agg = st_fn.aggregate_fn();
            let is_min = agg.is::<Min>();
            let is_max = agg.is::<Max>();
            let is_nc = agg.is::<NullCount>();
            if !is_min && !is_max && !is_nc {
                return None;
            }
            let Some(entry) = entries.get(self.zone_offset) else {
                return Some(TriBool::Unknown);
            };
            if is_nc {
                let Some(nc) = entry.null_count else {
                    return Some(TriBool::Unknown);
                };
                let rhs_u64 = scalar_to_u64_opt(lit_scalar)?;
                let res = match op {
                    CompareOperator::Eq => nc == rhs_u64,
                    CompareOperator::NotEq => nc != rhs_u64,
                    CompareOperator::Lt => nc < rhs_u64,
                    CompareOperator::Lte => nc <= rhs_u64,
                    CompareOperator::Gt => nc > rhs_u64,
                    CompareOperator::Gte => nc >= rhs_u64,
                };
                return Some(TriBool::from_bool(res));
            }
            if entry.has_nan {
                return Some(TriBool::Unknown);
            }
            let stat_sc = if is_min {
                entry.zone_stats.min.as_ref()
            } else {
                entry.zone_stats.max.as_ref()
            };
            let Some(lhs_sc) = stat_sc else {
                return Some(TriBool::Unknown);
            };
            let rhs_cast = if lhs_sc.dtype() == lit_scalar.dtype() {
                lit_scalar.clone()
            } else {
                lit_scalar.cast(lhs_sc.dtype()).ok()?
            };
            let Some(ord) = lhs_sc.partial_cmp(&rhs_cast) else {
                return Some(TriBool::Unknown);
            };
            let res = match op {
                CompareOperator::Eq => ord == std::cmp::Ordering::Equal,
                CompareOperator::NotEq => ord != std::cmp::Ordering::Equal,
                CompareOperator::Lt => ord == std::cmp::Ordering::Less,
                CompareOperator::Lte => ord != std::cmp::Ordering::Greater,
                CompareOperator::Gt => ord == std::cmp::Ordering::Greater,
                CompareOperator::Gte => ord != std::cmp::Ordering::Less,
            };
            return Some(TriBool::from_bool(res));
        }
        None
    }

    fn eval_proof_fast(&self, expr: &BoundExpression, nzones: usize) -> Option<Vec<TriBool>> {
        if nzones == 1 {
            return Some(vec![self.eval_proof_fast_single(expr)?]);
        }
        if expr.is::<Cast>() && expr.children().len() == 1 {
            return self.eval_proof_fast(expr.child(0), nzones);
        }
        if let Some(lit) = expr.as_opt::<Literal>() {
            let v = match lit.as_bool_opt().and_then(|b| b.value()) {
                Some(b) => TriBool::from_bool(b),
                None => TriBool::Unknown,
            };
            return Some(vec![v; nzones]);
        }
        if expr.is::<Not>() && expr.children().len() == 1 {
            let inner = self.eval_proof_fast(expr.child(0), nzones)?;
            return Some(inner.into_iter().map(TriBool::not).collect());
        }
        if let Some(st_fn) = expr.as_opt::<StatFn>()
            && expr.children().len() == 1
        {
            let Some(fp) = FieldMaskOps::pure_field_path(expr.child(0)) else {
                // Non-top-level / VariantGet / computed expressions have no stats in `self.cols`.
                return Some(vec![TriBool::Unknown; nzones]);
            };
            let col_idx = match fp.parts() {
                [Field::Name(name)] => self
                    .struct_dtype
                    .as_struct_fields_opt()
                    .and_then(|sf| sf.find(name)),
                [] if !self.struct_dtype.is_struct() => Some(0),
                _ => None,
            };
            let Some(entries) = col_idx.and_then(|idx| self.cols.get(&FieldId(idx))) else {
                return Some(vec![TriBool::Unknown; nzones]);
            };
            let agg = st_fn.aggregate_fn();
            if agg.is::<AllNonNull>() {
                let mut out = Vec::with_capacity(nzones);
                for z in 0..nzones {
                    let v = match entries.get(self.zone_offset + z).and_then(|e| e.null_count) {
                        Some(0) => TriBool::True,
                        Some(_) => TriBool::False,
                        None => TriBool::Unknown,
                    };
                    out.push(v);
                }
                return Some(out);
            }
            if agg.is::<AllNull>() {
                let mut out = Vec::with_capacity(nzones);
                for z in 0..nzones {
                    let zr = self.bounds.range(z)?;
                    let zlen = zr.end.saturating_sub(zr.start);
                    let v = match entries.get(self.zone_offset + z).and_then(|e| e.null_count) {
                        Some(nc) if nc == zlen => TriBool::True,
                        Some(_) => TriBool::False,
                        None => TriBool::Unknown,
                    };
                    out.push(v);
                }
                return Some(out);
            }
            if agg.is::<AllNonNan>() {
                let mut out = Vec::with_capacity(nzones);
                for z in 0..nzones {
                    let v = match entries.get(self.zone_offset + z) {
                        Some(e) if !e.has_nan => TriBool::True,
                        Some(_) => TriBool::Unknown,
                        None => TriBool::Unknown,
                    };
                    out.push(v);
                }
                return Some(out);
            }
            if agg.is::<AllNan>() {
                let mut out = Vec::with_capacity(nzones);
                for z in 0..nzones {
                    let v = match entries.get(self.zone_offset + z) {
                        Some(e) if !e.has_nan => TriBool::False,
                        _ => TriBool::Unknown,
                    };
                    out.push(v);
                }
                return Some(out);
            }
            return None;
        }
        if let Some(op) = expr.as_opt::<Boolean>()
            && expr.children().len() == 2
        {
            return match op {
                BooleanOperator::Or => {
                    let lhs = self.eval_proof_fast(expr.child(0), nzones)?;
                    if lhs.iter().all(|&b| b == TriBool::True) {
                        return Some(lhs);
                    }
                    let rhs = self.eval_proof_fast(expr.child(1), nzones)?;
                    Some(lhs.into_iter().zip(rhs).map(|(a, b)| a.or(b)).collect())
                }
                BooleanOperator::And => {
                    let lhs = self.eval_proof_fast(expr.child(0), nzones)?;
                    if lhs.iter().all(|&b| b == TriBool::False) {
                        return Some(lhs);
                    }
                    let rhs = self.eval_proof_fast(expr.child(1), nzones)?;
                    Some(lhs.into_iter().zip(rhs).map(|(a, b)| a.and(b)).collect())
                }
            };
        }
        if let Some(cmp) = expr.as_opt::<Compare>()
            && expr.children().len() == 2
        {
            if let (Some(l_lit), Some(r_lit)) = (
                expr.child(0).as_opt::<Literal>(),
                expr.child(1).as_opt::<Literal>(),
            ) {
                if l_lit.is_null() || r_lit.is_null() {
                    return Some(vec![TriBool::Unknown; nzones]);
                }
                let r_cast = if l_lit.dtype() == r_lit.dtype() {
                    r_lit.clone()
                } else {
                    r_lit.cast(l_lit.dtype()).ok()?
                };
                let ord = l_lit.partial_cmp(&r_cast)?;
                let res = match cmp.operator() {
                    CompareOperator::Eq => ord == std::cmp::Ordering::Equal,
                    CompareOperator::NotEq => ord != std::cmp::Ordering::Equal,
                    CompareOperator::Lt => ord == std::cmp::Ordering::Less,
                    CompareOperator::Lte => ord != std::cmp::Ordering::Greater,
                    CompareOperator::Gt => ord == std::cmp::Ordering::Greater,
                    CompareOperator::Gte => ord != std::cmp::Ordering::Less,
                };
                return Some(vec![TriBool::from_bool(res); nzones]);
            }
            let (stat_node, lit_scalar, op) = if let (Some(_st), Some(lit)) = (
                expr.child(0).as_opt::<StatFn>(),
                expr.child(1).as_opt::<Literal>(),
            ) {
                (expr.child(0), lit, cmp.operator())
            } else if let (Some(lit), Some(_st)) = (
                expr.child(0).as_opt::<Literal>(),
                expr.child(1).as_opt::<StatFn>(),
            ) {
                let flipped = match cmp.operator() {
                    CompareOperator::Lt => CompareOperator::Gt,
                    CompareOperator::Lte => CompareOperator::Gte,
                    CompareOperator::Gt => CompareOperator::Lt,
                    CompareOperator::Gte => CompareOperator::Lte,
                    CompareOperator::Eq => CompareOperator::Eq,
                    CompareOperator::NotEq => CompareOperator::NotEq,
                };
                (expr.child(1), lit, flipped)
            } else {
                return None;
            };
            if lit_scalar.is_null() {
                return Some(vec![TriBool::Unknown; nzones]);
            }
            let st_fn = stat_node.as_opt::<StatFn>()?;
            if stat_node.children().len() != 1 {
                return None;
            }
            let Some(fp) = FieldMaskOps::pure_field_path(stat_node.child(0)) else {
                return Some(vec![TriBool::Unknown; nzones]);
            };
            let col_idx = match fp.parts() {
                [Field::Name(name)] => self
                    .struct_dtype
                    .as_struct_fields_opt()
                    .and_then(|sf| sf.find(name)),
                [] if !self.struct_dtype.is_struct() => Some(0),
                _ => None,
            };
            let Some(entries) = col_idx.and_then(|idx| self.cols.get(&FieldId(idx))) else {
                return Some(vec![TriBool::Unknown; nzones]);
            };
            let agg = st_fn.aggregate_fn();
            let is_min = agg.is::<Min>();
            let is_max = agg.is::<Max>();
            let is_nc = agg.is::<NullCount>();
            if !is_min && !is_max && !is_nc {
                return None;
            }
            let mut out = Vec::with_capacity(nzones);
            for z in 0..nzones {
                let Some(entry) = entries.get(self.zone_offset + z) else {
                    out.push(TriBool::Unknown);
                    continue;
                };
                if is_nc {
                    let Some(nc) = entry.null_count else {
                        out.push(TriBool::Unknown);
                        continue;
                    };
                    let Some(rhs_u64) = scalar_to_u64_opt(lit_scalar) else {
                        return None;
                    };
                    let res = match op {
                        CompareOperator::Eq => nc == rhs_u64,
                        CompareOperator::NotEq => nc != rhs_u64,
                        CompareOperator::Lt => nc < rhs_u64,
                        CompareOperator::Lte => nc <= rhs_u64,
                        CompareOperator::Gt => nc > rhs_u64,
                        CompareOperator::Gte => nc >= rhs_u64,
                    };
                    out.push(TriBool::from_bool(res));
                    continue;
                }
                if entry.has_nan {
                    out.push(TriBool::Unknown);
                    continue;
                }
                let stat_sc = if is_min {
                    entry.zone_stats.min.as_ref()
                } else {
                    entry.zone_stats.max.as_ref()
                };
                let Some(lhs_sc) = stat_sc else {
                    out.push(TriBool::Unknown);
                    continue;
                };
                let rhs_cast = if lhs_sc.dtype() == lit_scalar.dtype() {
                    lit_scalar.clone()
                } else {
                    lit_scalar.cast(lhs_sc.dtype()).ok()?
                };
                let Some(ord) = lhs_sc.partial_cmp(&rhs_cast) else {
                    out.push(TriBool::Unknown);
                    continue;
                };
                let res = match op {
                    CompareOperator::Eq => ord == std::cmp::Ordering::Equal,
                    CompareOperator::NotEq => ord != std::cmp::Ordering::Equal,
                    CompareOperator::Lt => ord == std::cmp::Ordering::Less,
                    CompareOperator::Lte => ord != std::cmp::Ordering::Greater,
                    CompareOperator::Gt => ord == std::cmp::Ordering::Greater,
                    CompareOperator::Gte => ord != std::cmp::Ordering::Less,
                };
                out.push(TriBool::from_bool(res));
            }
            return Some(out);
        }
        None
    }
}

impl EvidenceSource for VortexWindowZoneStats {
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn try_cached_proof(
        &self,
        proof: &BoundExpression,
        bounds: &ZoneBounds,
    ) -> Option<vortex::mask::Mask> {
        let nzones = bounds.len();
        if nzones != self.bounds.len() {
            return None;
        }
        let bits = self.eval_proof_fast(proof, nzones)?;
        Some(vortex::mask::Mask::from_iter(
            bits.into_iter().map(|t| t == TriBool::True),
        ))
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let Some(fp) = FieldMaskOps::pure_field_path(input) else {
            return Box::pin(async { Ok(None) });
        };
        let col_idx = match fp.parts() {
            [Field::Name(name)] => self
                .struct_dtype
                .as_struct_fields_opt()
                .and_then(|sf| sf.find(name)),
            [] if !self.struct_dtype.is_struct() => Some(0),
            _ => None,
        };
        let Some(idx) = col_idx else {
            return Box::pin(async { Ok(None) });
        };
        let Some(entries) = self.cols.get(&FieldId(idx)) else {
            return Box::pin(async { Ok(None) });
        };
        let nzones = self.bounds.len();
        let zones: Vec<Option<ZoneStats>> = (0..nzones)
            .map(|z| {
                entries
                    .get(self.zone_offset + z)
                    .map(|e| e.zone_stats.clone())
            })
            .collect();
        let res = ZoneStats::bind_stat_array(&zones, &self.bounds, input.dtype(), agg, stat_dtype);
        Box::pin(async move { res })
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let req = req.clone();
        let live_flags = live_zones.live.clone();
        let bounds = self.bounds.clone();
        let z_off = self.zone_offset;
        let col_bounds = req.top_field_id().and_then(|c| self.cols.get(&c).cloned());
        Box::pin(async move {
            let n = bounds.len();
            let col_dt = req.input.as_ref().map(BoundExpression::dtype);
            let mut out = Vec::with_capacity(n);
            for z in 0..n {
                if !live_flags.get(z).copied().unwrap_or(false) {
                    out.push(None);
                    continue;
                }
                let zone_rows = bounds.range(z).map_or(0, |r| r.end.saturating_sub(r.start));
                if req.is_row_count() {
                    out.push(req.try_satisfy_from_zone_stats(None, zone_rows, None));
                    continue;
                }
                let Some(ref entries) = col_bounds else {
                    out.push(None);
                    continue;
                };
                let Some(e) = entries.get(z_off + z) else {
                    out.push(None);
                    continue;
                };
                let partial = if !e.has_nan
                    && e.null_count != Some(zone_rows)
                    && let Some(ref s) = e.sum
                {
                    if req.func.is::<Sum>() {
                        Some(s.clone())
                    } else if req.func.is::<SumV2>()
                        && (e.null_count.is_some_and(|nc| nc < zone_rows) || e.min.is_some())
                    {
                        SumV2::partial_from_sum(s.clone(), false).ok()
                    } else {
                        req.try_satisfy_from_zone_stats(Some(&e.zone_stats), zone_rows, col_dt)
                    }
                } else {
                    req.try_satisfy_from_zone_stats(Some(&e.zone_stats), zone_rows, col_dt)
                };
                out.push(partial);
            }
            Ok(out)
        })
    }
}

#[expect(clippy::too_many_arguments)]
pub(super) async fn wrap_vortex_dynamic_zones(
    footer: &Footer,
    preloaded_zones: &FxHashMap<u32, BufferHandle>,
    decoded_cache: Option<&Arc<RwLock<CachedVortexZoneBounds>>>,
    decoded_zone_stats: Option<&Arc<scandal_vortex::DecodedZoneStatsCache>>,
    object_id: ObjectId,
    object_identity: ObjectIdentity,
    session: &VortexSession,
    static_conjuncts: &[CompiledConjunct],
    open_conjuncts: &[CompiledConjunct],
    has_open_dyn: bool,
    dyn_cols: &[FieldId],
    scan_query: Option<Arc<ScanQuery>>,
    target_morsel_rows: Option<u64>,
    prefer_natural_chunks: bool,
    one_zone_per_morsel: bool,
    allowed_ranges: Option<&[Range<u64>]>,
    deleted_rows: Option<&scandal::kernel::RowSet>,
    row_address_file_id: Option<u32>,
    io: &mut IoCx<'_>,
) -> VortexResult<(Arc<Plan>, u64)> {
    let root = footer.layout();
    let full_rows = root.row_count();
    let zone_stats_cache = decoded_zone_stats
        .cloned()
        .unwrap_or_else(|| Arc::new(scandal_vortex::DecodedZoneStatsCache::new()));

    let static_surv_rows: u64 = if !has_open_dyn || static_conjuncts.is_empty() {
        full_rows
    } else {
        let (st_wins, _) = VortexZonePruner::prune_windows_cached(
            footer,
            static_conjuncts,
            preloaded_zones,
            Some(&zone_stats_cache),
            object_id,
            session,
            io,
        )
        .await?;
        st_wins.iter().map(|w| w.end.saturating_sub(w.start)).sum()
    };

    #[expect(clippy::single_range_in_vec_init)]
    let (mut surviving_windows, mut satisfiable_cols) = if open_conjuncts.is_empty() {
        (vec![0..full_rows], FxHashSet::default())
    } else {
        VortexZonePruner::prune_windows_with_satisfiable_cols(
            footer,
            open_conjuncts,
            preloaded_zones,
            Some(&zone_stats_cache),
            object_id,
            session,
            io,
        )
        .await?
    };

    if let Some(allowed) = allowed_ranges {
        surviving_windows = super::stream::intersect_sorted_windows(&surviving_windows, allowed);
    }

    if has_open_dyn {
        let mut static_filter_cols = FxHashSet::default();
        for c in static_conjuncts {
            if let Some(ids) = c.filter_cols.indices() {
                static_filter_cols.extend(ids.iter().copied());
            }
        }
        satisfiable_cols.retain(|f| static_filter_cols.contains(f));
    }

    let raw_surv_rows: u64 = surviving_windows
        .iter()
        .map(|w| w.end.saturating_sub(w.start))
        .sum();
    let dyn_pruned = if has_open_dyn && static_surv_rows > raw_surv_rows {
        let diff = static_surv_rows - raw_surv_rows;
        let z = diff / 8_192;
        if z == 0 { 1 } else { z }
    } else {
        0
    };

    if surviving_windows.is_empty() {
        let empty = Arc::new(Plan::Leaf(Arc::new(EmptyVortexLeaf {
            dtype: root.dtype().clone(),
        })));
        let empty = if let Some(fid) = row_address_file_id {
            crate::rules::topk_probe::wrap_plan_at_offset(empty, fid, 0)?
        } else {
            empty
        };
        return Ok((empty, dyn_pruned));
    }

    let mut finest_zone_len: Option<u64> = None;
    let mut decoded_cols: Vec<(FieldId, u64, Arc<[VortexZoneStatEntry]>)> = Vec::new();

    for &col in dyn_cols {
        if let Some(cache) = decoded_cache
            && let Some(cached_entry) = cache.read().get(&col).cloned()
        {
            if let Some((zl, arc_bounds)) = cached_entry {
                finest_zone_len = Some(finest_zone_len.map_or(zl, |cur| cur.min(zl)));
                decoded_cols.push((col, zl, arc_bounds));
            }
            continue;
        }

        let mut struct_root = Arc::clone(root);
        while let Some(fs) = struct_root.as_opt::<vortex_layout::layouts::file_stats::FileStats>() {
            struct_root = fs.child()?;
        }
        let Some(mut field_layout) = (if struct_root.dtype().is_struct() {
            struct_root.slot(col.0 + 1)?
        } else if col.0 == 0 {
            Some(Arc::clone(&struct_root))
        } else {
            None
        }) else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        while let Some(fs) = field_layout.as_opt::<vortex_layout::layouts::file_stats::FileStats>()
        {
            field_layout = fs.child()?;
        }
        let Some((slot_idx, zl)) = field_layout.as_opt::<Zoned>().and_then(|z| {
            z.zone_maps()
                .iter()
                .enumerate()
                .filter(|(_, zm)| !zm.aggregate_fns().is_empty())
                .filter_map(|(idx, zm)| {
                    let zl = u64::try_from(zm.zone_len()).ok()?;
                    (zl > 0).then_some((idx + 1, zl))
                })
                .min_by_key(|&(_, zl)| zl)
        }) else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        let Some(stats_layout) = field_layout.slot(slot_idx)? else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        let Some(flat) = stats_layout.as_opt::<Flat>() else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        let seg_ids = stats_layout.segment_ids();
        let Some(&seg_id) = seg_ids.first() else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        let raw_seg_id = *seg_id;
        let seg_idx = usize::try_from(raw_seg_id).unwrap_or(usize::MAX);
        let Some(spec) = footer.segment_map().get(seg_idx) else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        let nzones = usize::try_from(stats_layout.row_count()).unwrap_or(0);
        if nzones == 0 {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        }
        let handle = match preloaded_zones.get(&raw_seg_id) {
            Some(cached) => cached.clone(),
            None => {
                fetch_single_io_target(
                    io,
                    ReadTarget {
                        object: object_id,
                        read: ByteRead::Range {
                            offset: spec.offset,
                            len: spec.length,
                            alignment: spec.alignment,
                        },
                    },
                )
                .await?
            }
        };
        let parts = match flat.array_tree() {
            Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
            None => SerializedArray::try_from(handle)?,
        };
        let arr = parts.decode(stats_layout.dtype(), nzones, flat.array_ctx(), session)?;
        let mut ctx = session.create_execution_ctx();
        let st = arr.execute::<StructArray>(&mut ctx)?;

        let min_c = canon_stat_field(&st, Stat::Min, &mut ctx)?;
        let max_c = canon_stat_field(&st, Stat::Max, &mut ctx)?;
        let sum_c = canon_stat_field(&st, Stat::Sum, &mut ctx)?;
        let nc_c = canon_stat_field(&st, Stat::NullCount, &mut ctx)?;
        let nan_c = canon_stat_field(&st, Stat::NaNCount, &mut ctx)?;
        let is_sorted_c = canon_stat_field(&st, Stat::IsSorted, &mut ctx)?;
        let is_strict_c = canon_stat_field(&st, Stat::IsStrictSorted, &mut ctx)?;
        let min_trunc_c = canon_named_field(&st, MIN_IS_TRUNCATED, &mut ctx)?;
        let max_trunc_c = canon_named_field(&st, MAX_IS_TRUNCATED, &mut ctx)?;
        let is_float_col = field_layout.dtype().is_float();
        let is_nullable_col = field_layout.dtype().is_nullable();

        let mut bounds_vec = Vec::with_capacity(nzones);
        for z in 0..nzones {
            let min_trunc = min_trunc_c
                .as_ref()
                .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                .and_then(|s| s.as_bool_opt()?.value())
                .unwrap_or(false);
            let max_trunc = max_trunc_c
                .as_ref()
                .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                .and_then(|s| s.as_bool_opt()?.value())
                .unwrap_or(false);
            let lo = if min_trunc {
                None
            } else {
                min_c
                    .as_ref()
                    .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                    .filter(|s| !s.is_null() && !s.dtype().is_struct())
            };
            let hi = if max_trunc {
                None
            } else {
                max_c
                    .as_ref()
                    .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                    .filter(|s| !s.is_null() && !s.dtype().is_struct())
            };
            let sum = sum_c
                .as_ref()
                .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                .filter(|s| !s.is_null() && !s.dtype().is_struct());
            let null_count = if !is_nullable_col {
                Some(0)
            } else {
                nc_c.as_ref()
                    .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                    .and_then(|s| scalar_to_u64_opt(&s))
            };
            let has_nan = if is_float_col {
                !matches!(
                    nan_c
                        .as_ref()
                        .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                        .and_then(|s| scalar_to_u64_opt(&s)),
                    Some(0)
                )
            } else {
                false
            };
            let min_widened = lo.as_ref().map(ZoneStats::widen_min_zero);
            let max_widened = hi.as_ref().map(ZoneStats::widen_max_zero);
            let float_zero_widened = is_float_col && (min_widened != lo || max_widened != hi);
            let zone_stats = ZoneStats {
                min: min_widened,
                max: max_widened,
                null_count,
                nan_count: (!has_nan).then_some(0),
                is_exact: !min_trunc
                    && !max_trunc
                    && !float_zero_widened
                    && lo.is_some()
                    && hi.is_some(),
            };
            let is_sorted_asc = is_sorted_c
                .as_ref()
                .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                .and_then(|s| s.as_bool_opt()?.value())
                .unwrap_or(false)
                || is_strict_c
                    .as_ref()
                    .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                    .and_then(|s| s.as_bool_opt()?.value())
                    .unwrap_or(false);
            bounds_vec.push(VortexZoneStatEntry {
                min: lo,
                max: hi,
                sum,
                null_count,
                has_nan,
                zone_stats,
                is_sorted_asc,
            });
        }
        let arc_bounds: Arc<[VortexZoneStatEntry]> = Arc::from(bounds_vec);
        if let Some(cache) = decoded_cache {
            cache
                .write()
                .insert(col, Some((zl, Arc::clone(&arc_bounds))));
        }
        finest_zone_len = Some(finest_zone_len.map_or(zl, |cur| cur.min(zl)));
        decoded_cols.push((col, zl, arc_bounds));
    }

    let skip_zone_evidence =
        !one_zone_per_morsel && satisfiable_cols.is_empty() && decoded_cols.len() == dyn_cols.len();
    let _zone_evidence_cols = (!one_zone_per_morsel
        && !satisfiable_cols.is_empty()
        && decoded_cols.len() == dyn_cols.len())
    .then_some(satisfiable_cols);
    let registry = VortexLowererRegistry::with_builtins();
    let shared_state = Arc::new(
        VortexSharedState::with_preloaded_segments(preloaded_zones.clone())
            .with_zone_stats_cache(zone_stats_cache)
            .with_skip_zone_evidence(skip_zone_evidence)
            .with_defer_canonical(true),
    );
    let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableVortexSegSource);
    let next_share_id = Arc::new(AtomicU64::new(1));
    let active_cols = scan_query.as_ref().map(|q| {
        let ids = FieldMaskOps::resolve_struct_indices(root.dtype(), &q.field_masks);
        ColMask::from_indices(ids.into_iter().map(FieldId).collect())
    });
    let base_cx = VortexLowerCx::new(
        &registry,
        segments,
        Arc::clone(footer.segment_map()),
        session,
        object_id,
        Arc::clone(&next_share_id),
    )
    .with_object_identity(Some(object_identity.clone()))
    .with_target_morsel_rows(target_morsel_rows)
    .with_scan_query(scan_query.clone())
    .with_window_and_state(None, Arc::clone(&shared_state));

    let base_zl = finest_zone_len.unwrap_or(8_192).max(1);
    let morsel_step = if one_zone_per_morsel {
        base_zl
    } else {
        let raw_morsel = target_morsel_rows
            .unwrap_or(DEFAULT_VORTEX_MORSEL_ROWS)
            .max(1);
        if raw_morsel >= base_zl {
            (raw_morsel / base_zl).max(1).saturating_mul(base_zl)
        } else {
            raw_morsel
        }
    };
    let all_uniform_zl = decoded_cols.iter().all(|&(_, col_zl, _)| col_zl == base_zl);
    let shared_uniform_cols: Option<Arc<FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>>>> =
        all_uniform_zl.then(|| {
            let mut m: FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>> =
                FxHashMap::with_capacity_and_hasher(decoded_cols.len(), Default::default());
            for &(col, _, ref arc_b) in &decoded_cols {
                m.insert(col, Arc::clone(arc_b));
            }
            Arc::new(m)
        });

    let nat_chunks = if prefer_natural_chunks && !one_zone_per_morsel {
        VortexPlanBuilder::natural_chunk_windows_for_cols(root, active_cols.as_ref())?
    } else {
        None
    };
    let planned_morsels: Vec<Range<u64>> = if let Some(ref chunks) = nat_chunks {
        split_along_natural_chunks(&surviving_windows, chunks)
    } else if !one_zone_per_morsel && target_morsel_rows.is_none() {
        surviving_windows
    } else {
        let mut mw = Vec::new();
        for surv in surviving_windows {
            let mut pos = surv.start;
            while pos < surv.end {
                let morsel_end = ((pos / morsel_step) + 1)
                    .saturating_mul(morsel_step)
                    .min(surv.end);
                mw.push(pos..morsel_end);
                pos = morsel_end;
            }
        }
        mw
    };

    let use_lazy_windows =
        one_zone_per_morsel && !decoded_cols.is_empty() && planned_morsels.len() > 2;
    let lazy_shared = use_lazy_windows.then(|| {
        Arc::new(LazyVortexWindowShared {
            root: Arc::clone(root),
            segment_map: Arc::clone(footer.segment_map()),
            session: session.clone(),
            object_id,
            object_identity: object_identity.clone(),
            next_share_id: Arc::clone(&next_share_id),
            target_morsel_rows,
            scan_query: scan_query.clone(),
            shared_state: Arc::clone(&shared_state),
        })
    });

    let mut children = Vec::with_capacity(planned_morsels.len());
    let mut total_surv_rows = 0_u64;

    for win in planned_morsels {
        let pos = win.start;
        let morsel_end = win.end;
        let win_rows = morsel_end.saturating_sub(pos);
        if win_rows == 0 {
            continue;
        }
        total_surv_rows = total_surv_rows.saturating_add(win_rows);

        let child_data = if let Some(ref shared) = lazy_shared {
            Arc::new(Plan::Lazy(Arc::new(LazyVortexWindowNode {
                shared: Arc::clone(shared),
                window: win.clone(),
                row_count: win_rows,
            })))
        } else {
            base_cx.with_row_window(Some(win.clone())).lower(root)?
        };
        let child_data = super::stream::attach_window_deletes(child_data, win, deleted_rows);
        let child_node = if decoded_cols.is_empty() {
            child_data
        } else if let Some(ref shared_map) = shared_uniform_cols
            && pos.is_multiple_of(base_zl)
            && win_rows >= base_zl
        {
            let z_off = usize::try_from(pos / base_zl).unwrap_or(0);
            Arc::new(Plan::Indexed {
                data: child_data,
                evidence: Arc::new(VortexWindowZoneStats {
                    bounds: ZoneBounds::Fixed {
                        zone_len: base_zl,
                        row_count: win_rows,
                    },
                    zone_offset: z_off,
                    struct_dtype: root.dtype().clone(),
                    cols: Arc::clone(shared_map),
                }),
            })
        } else {
            let mut sub_ranges: Vec<Range<u64>> = Vec::new();
            let mut per_col: FxHashMap<FieldId, Vec<VortexZoneStatEntry>> = FxHashMap::default();
            let mut sub_pos = pos;
            while sub_pos < morsel_end {
                let sub_end = ((sub_pos / base_zl) + 1)
                    .saturating_mul(base_zl)
                    .min(morsel_end);
                sub_ranges.push((sub_pos - pos)..(sub_end - pos));
                for &(col, col_zl, ref bounds_vec) in &decoded_cols {
                    let start_z = usize::try_from(sub_pos / col_zl).unwrap_or(usize::MAX);
                    let end_z = usize::try_from((sub_end - 1) / col_zl).unwrap_or(usize::MAX);
                    let entry = union_vortex_zone_bounds(bounds_vec, start_z, end_z)
                        .unwrap_or_else(|| VortexZoneStatEntry {
                            min: None,
                            max: None,
                            sum: None,
                            null_count: None,
                            has_nan: true,
                            zone_stats: ZoneStats {
                                min: None,
                                max: None,
                                null_count: None,
                                nan_count: None,
                                is_exact: false,
                            },
                            is_sorted_asc: false,
                        });
                    per_col.entry(col).or_default().push(entry);
                }
                sub_pos = sub_end;
            }
            let bounds = if pos.is_multiple_of(base_zl) && win_rows >= base_zl {
                ZoneBounds::Fixed {
                    zone_len: base_zl,
                    row_count: win_rows,
                }
            } else {
                ZoneBounds::Ragged(Arc::from(sub_ranges))
            };
            let mut col_map: FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>> =
                FxHashMap::with_capacity_and_hasher(per_col.len(), Default::default());
            for (col, vec_entries) in per_col {
                col_map.insert(col, Arc::from(vec_entries));
            }
            Arc::new(Plan::Indexed {
                data: child_data,
                evidence: Arc::new(VortexWindowZoneStats {
                    bounds,
                    zone_offset: 0,
                    struct_dtype: root.dtype().clone(),
                    cols: Arc::new(col_map),
                }),
            })
        };
        let child_node = if let Some(fid) = row_address_file_id {
            crate::rules::topk_probe::wrap_plan_at_offset(child_node, fid, pos)?
        } else {
            child_node
        };
        children.push(child_node);
    }

    if children.len() == 1
        && let Some(only) = children.pop()
    {
        return Ok((only, dyn_pruned));
    }
    let out_dtype = if row_address_file_id.is_some() {
        crate::rules::topk_probe::extend_dtype_with_row_address(root.dtype())
    } else {
        root.dtype().clone()
    };
    Ok((
        Arc::new(Plan::Concat {
            row_count: total_surv_rows,
            dtype: out_dtype,
            children,
        }),
        dyn_pruned,
    ))
}

pub(super) async fn fetch_single_io_target(
    io: &mut IoCx<'_>,
    target: ReadTarget,
) -> VortexResult<BufferHandle> {
    let mut b = ReadBatchBuilder::with_capacity(1);
    b.add_fetch(target);
    let batch = io.session_mut().submit_batch(b, Priority::Pioneer);
    let scheduler = Arc::clone(io.scheduler());
    scheduler.flush(io.session_mut(), None);
    std::future::poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(Ok(mut bufs)) => match bufs.pop() {
            Some(h) => Poll::Ready(Ok(h)),
            None => Poll::Ready(Err(vortex_err!("empty ReadBatch result"))),
        },
        ReadBatchStep::Ready(Err(err)) => Poll::Ready(Err(vortex_err!("{err}"))),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    })
    .await
}

pub(super) fn scalar_to_u64_opt(s: &Scalar) -> Option<u64> {
    let prim = s.as_primitive_opt()?;
    match prim.pvalue()? {
        PValue::U8(v) => Some(u64::from(v)),
        PValue::U16(v) => Some(u64::from(v)),
        PValue::U32(v) => Some(u64::from(v)),
        PValue::U64(v) => Some(v),
        PValue::I8(v) => u64::try_from(v).ok(),
        PValue::I16(v) => u64::try_from(v).ok(),
        PValue::I32(v) => u64::try_from(v).ok(),
        PValue::I64(v) => u64::try_from(v).ok(),
        _ => None,
    }
}

#[expect(clippy::too_many_arguments)]
pub(super) async fn expand_single_lazy_file(
    format: ScandalFormat,
    object_id: ObjectId,
    object_identity: ObjectIdentity,
    file_len: Option<u64>,
    scheduler: &Arc<IoScheduler>,
    pump: &Arc<SharedIoPump>,
    session: &VortexSession,
    blueprint: &Arc<Blueprint>,
    open_cols: &ColMask,
    zone_cols: &[FieldId],
    extra_dict_cols: &[FieldId],
    scan_query: Option<Arc<ScanQuery>>,
    cfg_morsel: Option<u64>,
    one_zone: bool,
    is_cloud_coalesced: bool,
    fallback_dtype: &DType,
) -> DFResult<Arc<Plan>> {
    let io_scope = scheduler.scope();
    let mut io_session = scheduler.session(&io_scope);
    let mut io_cx = IoCx::new(scheduler, &mut io_session, Some(&io_scope));
    match format {
        ScandalFormat::Parquet => {
            let len = file_len.unwrap_or(0);
            if zone_cols.is_empty()
                && extra_dict_cols.is_empty()
                && !one_zone
                && cfg_morsel.is_none()
                && !is_cloud_coalesced
            {
                let loader = ParquetMetadataLoader::new(object_id, len);
                let lazy_node = Plan::Lazy(Arc::new(
                    ParquetLazyFileNode::new(
                        loader,
                        1,
                        fallback_dtype.clone(),
                        Arc::from(blueprint.conjuncts.as_slice()),
                        session.clone(),
                    )
                    .with_object_identity(object_identity),
                ));
                let Plan::Lazy(ref node) = lazy_node else {
                    return Err(DataFusionError::Internal("expected Plan::Lazy".to_string()));
                };
                let open_masks = open_cols.to_field_masks(fallback_dtype);
                drive_with_pump(node.expand(&open_masks, &mut io_cx), pump)
                    .await
                    .map_err(vortex_to_df_err)
            } else {
                let mut builder = ParquetPlanBuilder::new(session.clone(), object_id)
                    .with_object_identity(object_identity)
                    .with_projected_cols(open_cols.clone())
                    .with_dict_pushdown_cols(eligible_dict_pushdown_cols_with_extra(
                        &blueprint.conjuncts,
                        extra_dict_cols,
                    ));
                if one_zone {
                    builder = builder.with_target_morsel_rows(Some(1));
                } else if let Some(rows) = cfg_morsel {
                    builder = builder.with_target_morsel_rows(Some(rows));
                } else if is_cloud_coalesced {
                    builder = builder.with_target_morsel_rows(None);
                }
                drive_with_pump(
                    builder.open_pruned(len, open_cols, &blueprint.conjuncts, &mut io_cx),
                    pump,
                )
                .await
                .map_err(vortex_to_df_err)
            }
        }
        ScandalFormat::Vortex => {
            let target_rows = match cfg_morsel {
                Some(rows) => Some(rows),
                None if is_cloud_coalesced => None,
                None => Some(DEFAULT_VORTEX_MORSEL_ROWS),
            };
            if zone_cols.is_empty()
                && scan_query.is_none()
                && blueprint.conjuncts.is_empty()
                && !one_zone
            {
                let qp = Arc::new(
                    scandal_vortex::VortexQueryPlan::compile_project_with_session(
                        None,
                        vortex_expr::root()
                            .bind(fallback_dtype)
                            .map_err(vortex_to_df_err)?,
                        fallback_dtype,
                        session,
                    ),
                );
                let lazy_node = Plan::Lazy(Arc::new(
                    VortexLazyTableFile::new(
                        object_id,
                        fallback_dtype.clone(),
                        session.clone(),
                        qp,
                    )
                    .with_object_identity(object_identity),
                ));
                let Plan::Lazy(ref node) = lazy_node else {
                    return Err(DataFusionError::Internal("expected Plan::Lazy".to_string()));
                };
                let open_masks = open_cols.to_field_masks(fallback_dtype);
                drive_with_pump(node.expand(&open_masks, &mut io_cx), pump)
                    .await
                    .map_err(vortex_to_df_err)
            } else {
                let builder = VortexPlanBuilder::new(session.clone(), object_id)
                    .with_object_identity(object_identity.clone())
                    .with_target_morsel_rows(target_rows)
                    .with_scan_query(scan_query.clone());
                let (footer, static_plan) = drive_with_pump(
                    builder.open_pruned_sans_io(file_len, &blueprint.conjuncts, &mut io_cx),
                    pump,
                )
                .await
                .map_err(vortex_to_df_err)?;
                if (zone_cols.is_empty() && !one_zone) || static_plan.row_count() == 0 {
                    return Ok(static_plan);
                }
                let (plan, _) = drive_with_pump(
                    wrap_vortex_dynamic_zones(
                        &footer,
                        &FxHashMap::default(),
                        None,
                        None,
                        object_id,
                        object_identity,
                        session,
                        &blueprint.conjuncts,
                        &blueprint.conjuncts,
                        false,
                        zone_cols,
                        scan_query,
                        target_rows,
                        cfg_morsel.is_none(),
                        one_zone,
                        None,
                        None,
                        None,
                        &mut io_cx,
                    ),
                    pump,
                )
                .await
                .map_err(vortex_to_df_err)?;
                Ok(plan)
            }
        }
        other => Err(DataFusionError::Plan(format!(
            "Unsupported lazy file format: {other:?}"
        ))),
    }
}

#[derive(Clone, Debug)]
enum TopKZoneBound {
    Known(DynamicValue),
    Float(f64),
    AllNull,
}

fn cmp_topk_zone_bound(
    a: &TopKZoneBound,
    b: &TopKZoneBound,
    opts: SortOptions,
) -> std::cmp::Ordering {
    match (a, b) {
        (TopKZoneBound::AllNull, TopKZoneBound::AllNull) => std::cmp::Ordering::Equal,
        // Under NULLS LAST (`!opts.nulls_first`), proven all-NULL zones belong strictly after
        // every zone containing non-null candidates!
        (TopKZoneBound::AllNull, _) => {
            if opts.nulls_first {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        }
        (_, TopKZoneBound::AllNull) => {
            if opts.nulls_first {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }
        (TopKZoneBound::Float(fa), TopKZoneBound::Float(fb)) => {
            let cmp = fa.total_cmp(fb);
            if opts.descending { cmp.reverse() } else { cmp }
        }
        (TopKZoneBound::Known(va), TopKZoneBound::Known(vb)) => {
            let cmp = va
                .partial_cmp_value(vb)
                .unwrap_or(std::cmp::Ordering::Equal);
            if opts.descending { cmp.reverse() } else { cmp }
        }
        _ => std::cmp::Ordering::Equal,
    }
}

fn topk_bound_from_scalar(sc: &Scalar) -> Option<TopKZoneBound> {
    if sc.is_null() {
        return Some(TopKZoneBound::AllNull);
    }
    let storage = sc
        .as_extension_opt()
        .map(|e| e.to_storage_scalar())
        .unwrap_or_else(|| sc.clone());
    if storage.dtype().is_float()
        && let Some(p) = storage.as_primitive_opt()
        && let Some(v) = p.as_::<f64>()
    {
        return Some(TopKZoneBound::Float(v));
    }
    DynamicValue::from_scalar(&storage).map(TopKZoneBound::Known)
}

pub(super) async fn reorder_plan_zones_for_topk(
    plan: Arc<Plan>,
    sort_col: FieldId,
    opts: SortOptions,
    scheduler: &Arc<IoScheduler>,
    pump: &Arc<SharedIoPump>,
) -> Arc<Plan> {
    fn collect_leaf_plans(p: &Arc<Plan>, out: &mut Vec<Arc<Plan>>) {
        match p.as_ref() {
            Plan::Concat { children, .. } => {
                for c in children {
                    collect_leaf_plans(c, out);
                }
            }
            Plan::Sequence(seq) => {
                for idx in 0..seq.len() {
                    if let Ok(child) = seq.materialize(idx, None) {
                        collect_leaf_plans(&child, out);
                    }
                }
            }
            _ => out.push(Arc::clone(p)),
        }
    }

    let mut units = Vec::new();
    collect_leaf_plans(&plan, &mut units);
    if units.len() <= 1 {
        return plan;
    }

    let scope = scheduler.scope();
    let mut sess = scheduler.session(&scope);
    let mut io_cx = IoCx::new(scheduler, &mut sess, Some(&scope));

    let root_dtype = infer_plan_dtype(&plan).unwrap_or(DType::Null);
    let bound_fn = if opts.descending {
        Max.bind(NumericalAggregateOpts::default())
    } else {
        Min.bind(NumericalAggregateOpts::default())
    };
    let cached_bound_req = AggRequest::top_field(&root_dtype, sort_col, bound_fn.clone()).ok();
    let sort_col_nullable = root_dtype
        .as_struct_fields_opt()
        .and_then(|sf| sf.field_by_index(sort_col.0))
        .is_none_or(|dt| dt.is_nullable());
    let cached_nc_req = (opts.nulls_first && sort_col_nullable)
        .then(|| {
            AggRequest::top_field(&root_dtype, sort_col, NullCount.bind(AggregateEmptyOptions)).ok()
        })
        .flatten();

    let mut keyed: Vec<(Option<TopKZoneBound>, bool, usize, Arc<Plan>)> =
        Vec::with_capacity(units.len());
    for (orig_idx, unit) in units.into_iter().enumerate() {
        let mut extreme: Option<TopKZoneBound> = None;
        let mut may_have_null = false;
        if let Plan::Indexed { data, evidence } = unit.as_ref() {
            if let Some(vz) = evidence
                .as_any()
                .and_then(|a| a.downcast_ref::<VortexWindowZoneStats>())
            {
                let nzones = vz.bounds.len();
                if let Some(col_entries) = vz.cols.get(&sort_col) {
                    let mut all_zones_known = nzones > 0;
                    for z in 0..nzones {
                        let Some(entry) = col_entries.get(vz.zone_offset + z) else {
                            all_zones_known = false;
                            may_have_null = true;
                            break;
                        };
                        if opts.nulls_first && sort_col_nullable && entry.null_count != Some(0) {
                            may_have_null = true;
                        }
                        let bound_sc = if opts.descending {
                            entry.max.as_ref()
                        } else {
                            entry.min.as_ref()
                        };
                        let Some(cand) = bound_sc.and_then(topk_bound_from_scalar) else {
                            all_zones_known = false;
                            continue;
                        };
                        extreme = Some(match extreme {
                            None => cand,
                            Some(cur) => {
                                if cmp_topk_zone_bound(&cand, &cur, opts)
                                    == std::cmp::Ordering::Less
                                {
                                    cand
                                } else {
                                    cur
                                }
                            }
                        });
                    }
                    if !all_zones_known {
                        extreme = None;
                    }
                } else if opts.nulls_first && sort_col_nullable {
                    may_have_null = true;
                }
            } else {
                let nzones = evidence.zone_bounds().len();
                if nzones > 0 {
                    let mask = ZoneMask {
                        live: vec![true; nzones],
                    };
                    let unit_dtype_opt = (cached_bound_req.is_none()
                        || (opts.nulls_first && sort_col_nullable && cached_nc_req.is_none()))
                    .then(|| infer_plan_dtype(data).unwrap_or(DType::Null));
                    let bound_req_owned = if cached_bound_req.is_some() {
                        None
                    } else {
                        unit_dtype_opt
                            .as_ref()
                            .and_then(|dt| AggRequest::top_field(dt, sort_col, bound_fn.clone()).ok())
                    };
                    if let Some(req) = cached_bound_req.as_ref().or(bound_req_owned.as_ref()) {
                        let mut fut = evidence.eval_aggregate(req, &mask, &mut io_cx);
                        let first_poll = {
                            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                            fut.as_mut().poll(&mut cx)
                        };
                        let partials_res = match first_poll {
                            std::task::Poll::Ready(res) => res,
                            std::task::Poll::Pending => drive_with_pump(fut, pump).await,
                        };
                        if let Ok(partials) = partials_res {
                            let mut all_zones_known = partials.len() == nzones;
                            for part_opt in partials {
                                let Some(sc) = part_opt else {
                                    all_zones_known = false;
                                    break;
                                };
                                let Some(cand) = topk_bound_from_scalar(&sc) else {
                                    all_zones_known = false;
                                    break;
                                };
                                extreme = Some(match extreme {
                                    None => cand,
                                    Some(cur) => {
                                        if cmp_topk_zone_bound(&cand, &cur, opts)
                                            == std::cmp::Ordering::Less
                                        {
                                            cand
                                        } else {
                                            cur
                                        }
                                    }
                                });
                            }
                            if !all_zones_known {
                                extreme = None;
                            }
                        }
                    }
                    if opts.nulls_first && sort_col_nullable {
                        let nc_req_owned = if cached_nc_req.is_some() {
                            None
                        } else {
                            unit_dtype_opt.as_ref().and_then(|dt| {
                                AggRequest::top_field(
                                    dt,
                                    sort_col,
                                    NullCount.bind(AggregateEmptyOptions),
                                )
                                .ok()
                            })
                        };
                        if let Some(nc_req) = cached_nc_req.as_ref().or(nc_req_owned.as_ref()) {
                            let mut fut = evidence.eval_aggregate(nc_req, &mask, &mut io_cx);
                            let first_poll = {
                                let mut cx =
                                    std::task::Context::from_waker(std::task::Waker::noop());
                                fut.as_mut().poll(&mut cx)
                            };
                            let cnts_res = match first_poll {
                                std::task::Poll::Ready(res) => res,
                                std::task::Poll::Pending => drive_with_pump(fut, pump).await,
                            };
                            if let Ok(cnts) = cnts_res {
                                for cs in &cnts {
                                    match cs {
                                        Some(sc) => {
                                            if scalar_to_u64_opt(sc) != Some(0) {
                                                may_have_null = true;
                                            }
                                        }
                                        None => may_have_null = true,
                                    }
                                }
                            } else {
                                may_have_null = true;
                            }
                        } else {
                            may_have_null = true;
                        }
                    }
                }
            }
        }
        keyed.push((extreme, may_have_null, orig_idx, unit));
    }

    keyed.sort_by(|a, b| {
        if opts.nulls_first && a.1 != b.1 {
            return if a.1 {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            };
        }
        match (&a.0, &b.0) {
            // Zones with unknown bounds must come first so we never skip potential TopK winners!
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (None, None) => a.2.cmp(&b.2),
            (Some(va), Some(vb)) => cmp_topk_zone_bound(va, vb, opts).then_with(|| a.2.cmp(&b.2)),
        }
    });

    let sorted_children: Vec<Arc<Plan>> = keyed.into_iter().map(|(_, _, _, u)| u).collect();
    let dtype = infer_plan_dtype(&plan).unwrap_or(DType::Null);

    // Group large sorted zone lists into a 2-level hierarchical super-zone tree (32 zones per
    // super-zone) whose outer `VortexWindowZoneStats` holds the exact union `[min, max, null_count]`
    // on `sort_col`. Once TopK tightens its dynamic threshold, dead tail super-zones prune 32 zones
    // at once in O(1) instead of expanding every individual zone.
    const SUPER_ZONE_FANOUT: usize = 32;
    let final_children: Vec<Arc<Plan>> = if sorted_children.len() >= SUPER_ZONE_FANOUT * 2 {
        let mut grouped = Vec::with_capacity(sorted_children.len().div_ceil(SUPER_ZONE_FANOUT));
        let mut iter = sorted_children.into_iter();
        loop {
            let mut batch: Vec<Arc<Plan>> = Vec::with_capacity(SUPER_ZONE_FANOUT);
            for _ in 0..SUPER_ZONE_FANOUT {
                if let Some(u) = iter.next() {
                    batch.push(u);
                } else {
                    break;
                }
            }
            if batch.is_empty() {
                break;
            }
            if batch.len() < 4 {
                grouped.extend(batch);
                continue;
            }
            let mut group_entries: Vec<VortexZoneStatEntry> = Vec::with_capacity(batch.len());
            let mut struct_dtype_opt: Option<DType> = None;
            let mut can_wrap = true;
            for child in &batch {
                let Plan::Indexed { evidence, .. } = child.as_ref() else {
                    can_wrap = false;
                    break;
                };
                let Some(vz) = evidence
                    .as_any()
                    .and_then(|a| a.downcast_ref::<VortexWindowZoneStats>())
                else {
                    can_wrap = false;
                    break;
                };
                let nzones = vz.bounds.len();
                let Some(col_entries) = vz.cols.get(&sort_col) else {
                    can_wrap = false;
                    break;
                };
                if nzones == 0 || vz.zone_offset + nzones > col_entries.len() {
                    can_wrap = false;
                    break;
                }
                let Some(merged_child) = union_vortex_zone_bounds(
                    col_entries,
                    vz.zone_offset,
                    vz.zone_offset + nzones - 1,
                ) else {
                    can_wrap = false;
                    break;
                };
                if struct_dtype_opt.is_none() {
                    struct_dtype_opt = Some(vz.struct_dtype.clone());
                }
                group_entries.push(merged_child);
            }
            if can_wrap
                && let Some(sdtype) = struct_dtype_opt
                && let Some(super_entry) =
                    union_vortex_zone_bounds(&group_entries, 0, group_entries.len() - 1)
            {
                let grp_rows: u64 = batch.iter().map(|c| c.row_count()).sum();
                let mut cols_map: FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>> =
                    FxHashMap::with_capacity_and_hasher(1, Default::default());
                cols_map.insert(sort_col, Arc::from([super_entry]));
                let super_ev = VortexWindowZoneStats {
                    bounds: ZoneBounds::Fixed {
                        zone_len: grp_rows.max(1),
                        row_count: grp_rows,
                    },
                    zone_offset: 0,
                    struct_dtype: sdtype,
                    cols: Arc::new(cols_map),
                };
                let inner_concat = Arc::new(Plan::Concat {
                    row_count: grp_rows,
                    dtype: dtype.clone(),
                    children: batch,
                });
                grouped.push(Arc::new(Plan::Indexed {
                    data: inner_concat,
                    evidence: Arc::new(super_ev),
                }));
            } else {
                grouped.extend(batch);
            }
        }
        grouped
    } else {
        sorted_children
    };

    let total_rows: u64 = final_children.iter().map(|c| c.row_count()).sum();
    Arc::new(Plan::Concat {
        row_count: total_rows,
        dtype,
        children: final_children,
    })
}

pub(super) fn union_vortex_zone_bounds(
    bounds_vec: &[VortexZoneStatEntry],
    start_z: usize,
    end_z: usize,
) -> Option<VortexZoneStatEntry> {
    if start_z > end_z || end_z >= bounds_vec.len() {
        return None;
    }
    if start_z == end_z {
        return bounds_vec.get(start_z).cloned();
    }
    let mut acc_lo: Option<(Scalar, DynamicValue)> = None;
    let mut acc_hi: Option<(Scalar, DynamicValue)> = None;
    let mut all_have_lo = true;
    let mut all_have_hi = true;
    let mut any_nan = false;
    let mut total_nc: Option<u64> = Some(0);

    let mut all_exact = true;

    for entry in &bounds_vec[start_z..=end_z] {
        if !entry.zone_stats.is_exact {
            all_exact = false;
        }
        if entry.has_nan {
            any_nan = true;
        }
        total_nc = match (total_nc, entry.null_count) {
            (Some(acc), Some(nc)) => Some(acc.saturating_add(nc)),
            _ => None,
        };
        match entry
            .min
            .as_ref()
            .and_then(|s| DynamicValue::from_scalar(s).map(|dv| (s, dv)))
        {
            Some((sc, dv)) => {
                acc_lo = Some(match acc_lo {
                    None => (sc.clone(), dv),
                    Some((cur_sc, cur_dv)) => {
                        if dv.partial_cmp_value(&cur_dv) == Some(std::cmp::Ordering::Less) {
                            (sc.clone(), dv)
                        } else {
                            (cur_sc, cur_dv)
                        }
                    }
                });
            }
            None => all_have_lo = false,
        }
        match entry
            .max
            .as_ref()
            .and_then(|s| DynamicValue::from_scalar(s).map(|dv| (s, dv)))
        {
            Some((sc, dv)) => {
                acc_hi = Some(match acc_hi {
                    None => (sc.clone(), dv),
                    Some((cur_sc, cur_dv)) => {
                        if dv.partial_cmp_value(&cur_dv) == Some(std::cmp::Ordering::Greater) {
                            (sc.clone(), dv)
                        } else {
                            (cur_sc, cur_dv)
                        }
                    }
                });
            }
            None => all_have_hi = false,
        }
    }

    let min_out = if all_have_lo {
        acc_lo.map(|(s, _)| s)
    } else {
        None
    };
    let max_out = if all_have_hi {
        acc_hi.map(|(s, _)| s)
    } else {
        None
    };
    let min_widened = min_out.as_ref().map(ZoneStats::widen_min_zero);
    let max_widened = max_out.as_ref().map(ZoneStats::widen_max_zero);
    let float_zero_widened = min_widened != min_out || max_widened != max_out;
    let zone_stats = ZoneStats {
        min: min_widened,
        max: max_widened,
        null_count: total_nc,
        nan_count: (!any_nan).then_some(0),
        is_exact: all_exact && !float_zero_widened && min_out.is_some() && max_out.is_some(),
    };
    Some(VortexZoneStatEntry {
        min: min_out,
        max: max_out,
        sum: None,
        null_count: total_nc,
        has_nan: any_nan,
        zone_stats,
        is_sorted_asc: false,
    })
}

pub(super) fn canon_stat_field(
    st: &StructArray,
    stat: Stat,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Option<vortex_array::ArrayRef>> {
    let field = stat
        .aggregate_fn()
        .and_then(|f| st.unmasked_field_by_name_opt(f.to_string()))
        .or_else(|| st.unmasked_field_by_name_opt(stat.name()));
    match field {
        Some(c) => c
            .clone()
            .execute::<vortex_array::Canonical>(ctx)
            .map(|can| Some(vortex_array::IntoArray::into_array(can))),
        None => Ok(None),
    }
}

pub(super) fn canon_named_field(
    st: &StructArray,
    name: &str,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Option<vortex_array::ArrayRef>> {
    match st.unmasked_field_by_name_opt(name) {
        Some(c) => c
            .clone()
            .execute::<vortex_array::Canonical>(ctx)
            .map(|can| Some(vortex_array::IntoArray::into_array(can))),
        None => Ok(None),
    }
}

/// Shared lowering state for [`LazyVortexWindowNode`] so pruned TopK single-zone windows never
/// pay `VortexLowerCx::lower` (layout splitting, nested `VariantLowerer`, zone evidence setup).
#[derive(Debug)]
struct LazyVortexWindowShared {
    root: vortex_layout::LayoutRef,
    segment_map: Arc<[vortex_file::SegmentSpec]>,
    session: VortexSession,
    object_id: ObjectId,
    object_identity: ObjectIdentity,
    next_share_id: Arc<AtomicU64>,
    target_morsel_rows: Option<u64>,
    scan_query: Option<Arc<ScanQuery>>,
    shared_state: Arc<VortexSharedState>,
}

#[derive(Debug)]
struct LazyVortexWindowNode {
    shared: Arc<LazyVortexWindowShared>,
    window: Range<u64>,
    row_count: u64,
}

impl LazyNode for LazyVortexWindowNode {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        self.shared.root.dtype()
    }

    fn expand(
        &self,
        _masks: &[FieldMask],
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
        let shared = Arc::clone(&self.shared);
        let window = self.window.clone();
        Box::pin(async move {
            let registry = VortexLowererRegistry::with_builtins();
            let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableVortexSegSource);
            let cx = VortexLowerCx::new(
                &registry,
                segments,
                Arc::clone(&shared.segment_map),
                &shared.session,
                shared.object_id,
                Arc::clone(&shared.next_share_id),
            )
            .with_object_identity(Some(shared.object_identity.clone()))
            .with_target_morsel_rows(shared.target_morsel_rows)
            .with_scan_query(shared.scan_query.clone())
            .with_window_and_state(Some(window), Arc::clone(&shared.shared_state));
            cx.lower(&shared.root)
        })
    }
}

/// Lazily lowers a single cached Vortex file into its per-zone `Plan` tree on demand when
/// `TopKZoneOrderRule` (`zone_sort_order`) orders multi-file scans best-first. Combined with a
/// file-level `Plan::Indexed(VortexWindowZoneStats)` wrapper on `sort_col`, dead tail files are
/// pruned in O(1) without ever constructing their per-zone Vortex plan trees.
#[derive(Debug)]
struct VortexTopKLazyFileNode {
    row_count: u64,
    dtype: DType,
    footer: Footer,
    zone_segments: Arc<FxHashMap<u32, BufferHandle>>,
    decoded_zone_bounds: Arc<parking_lot::RwLock<CachedVortexZoneBounds>>,
    decoded_zone_stats: Arc<scandal_vortex::DecodedZoneStatsCache>,
    object_id: ObjectId,
    object_identity: ObjectIdentity,
    session: VortexSession,
    dyn_cols: Arc<[FieldId]>,
    scan_query: Option<Arc<ScanQuery>>,
    target_rows: Option<u64>,
    allowed_ranges: Option<Vec<Range<u64>>>,
    deleted_rows: Option<scandal::plan::RowSet>,
    with_row_addr: bool,
    file_idx: u32,
    sort_col: FieldId,
    sort_opts: SortOptions,
}

impl scandal::plan::LazyNode for VortexTopKLazyFileNode {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand(
        &self,
        _masks: &[scandal::plan::FieldMask],
        io: &mut IoCx<'_>,
    ) -> futures::future::BoxFuture<'_, VortexResult<Arc<Plan>>> {
        let scheduler = Arc::clone(io.scheduler());
        Box::pin(async move {
            let scope = scheduler.scope();
            let mut owned_sess = scheduler.session(&scope);
            let mut sub_io = IoCx::new(&scheduler, &mut owned_sess, Some(&scope));
            let (addressed, _) = build_vortex_from_cached(
                &self.footer,
                &self.zone_segments,
                Some(&self.decoded_zone_bounds),
                Some(&self.decoded_zone_stats),
                self.object_id,
                self.object_identity.clone(),
                &self.session,
                &[],
                &[],
                false,
                &self.dyn_cols,
                self.scan_query.clone(),
                self.target_rows,
                false,
                true,
                1,
                self.allowed_ranges.as_deref(),
                self.deleted_rows.as_ref(),
                self.with_row_addr.then_some(self.file_idx),
                &mut sub_io,
            )
            .await?;
            Ok(reorder_vortex_zones_sync(addressed, self.sort_col, self.sort_opts))
        })
    }
}

fn reorder_vortex_zones_sync(
    plan: Arc<Plan>,
    sort_col: FieldId,
    opts: SortOptions,
) -> Arc<Plan> {
    fn collect_leaves(p: &Arc<Plan>, out: &mut Vec<Arc<Plan>>) {
        match p.as_ref() {
            Plan::Concat { children, .. } => {
                for c in children {
                    collect_leaves(c, out);
                }
            }
            _ => out.push(Arc::clone(p)),
        }
    }
    let mut units = Vec::new();
    collect_leaves(&plan, &mut units);
    if units.len() <= 1 {
        return plan;
    }
    let mut keyed: Vec<(Option<TopKZoneBound>, bool, usize, Arc<Plan>)> =
        Vec::with_capacity(units.len());
    for (orig_idx, unit) in units.into_iter().enumerate() {
        let mut extreme: Option<TopKZoneBound> = None;
        let mut may_have_null = false;
        if let Plan::Indexed { evidence, .. } = unit.as_ref()
            && let Some(vz) = evidence
                .as_any()
                .and_then(|a| a.downcast_ref::<VortexWindowZoneStats>())
        {
            let nzones = vz.bounds.len();
            if let Some(col_entries) = vz.cols.get(&sort_col) {
                let mut all_known = nzones > 0;
                for z in 0..nzones {
                    let Some(entry) = col_entries.get(vz.zone_offset + z) else {
                        all_known = false;
                        may_have_null = true;
                        break;
                    };
                    if opts.nulls_first && entry.null_count != Some(0) {
                        may_have_null = true;
                    }
                    let sc = if opts.descending {
                        entry.max.as_ref()
                    } else {
                        entry.min.as_ref()
                    };
                    let Some(cand) = sc.and_then(topk_bound_from_scalar) else {
                        all_known = false;
                        continue;
                    };
                    extreme = Some(match extreme {
                        None => cand,
                        Some(cur) => {
                            if cmp_topk_zone_bound(&cand, &cur, opts) == std::cmp::Ordering::Less {
                                cand
                            } else {
                                cur
                            }
                        }
                    });
                }
                if !all_known {
                    extreme = None;
                }
            } else if opts.nulls_first {
                may_have_null = true;
            }
        }
        keyed.push((extreme, may_have_null, orig_idx, unit));
    }
    keyed.sort_by(|a, b| {
        if opts.nulls_first && a.1 != b.1 {
            return if a.1 {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            };
        }
        match (&a.0, &b.0) {
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (None, None) => a.2.cmp(&b.2),
            (Some(va), Some(vb)) => cmp_topk_zone_bound(va, vb, opts).then_with(|| a.2.cmp(&b.2)),
        }
    });
    let sorted_children: Vec<Arc<Plan>> = keyed.into_iter().map(|(_, _, _, u)| u).collect();
    let total_rows: u64 = sorted_children.iter().map(|c| c.row_count()).sum();
    let dtype = infer_plan_dtype(&plan).unwrap_or(DType::Null);
    Arc::new(Plan::Concat {
        row_count: total_rows,
        dtype,
        children: sorted_children,
    })
}

#[expect(clippy::too_many_arguments)]
pub(super) fn try_build_lazy_topk_vortex_file(
    footer: &Footer,
    zone_segments: &Arc<FxHashMap<u32, BufferHandle>>,
    decoded_zone_bounds: &Arc<parking_lot::RwLock<CachedVortexZoneBounds>>,
    decoded_zone_stats: &Arc<scandal_vortex::DecodedZoneStatsCache>,
    object_id: ObjectId,
    object_identity: ObjectIdentity,
    session: &VortexSession,
    dyn_cols: &[FieldId],
    scan_query: Option<Arc<ScanQuery>>,
    target_rows: Option<u64>,
    allowed_ranges: Option<Vec<Range<u64>>>,
    deleted_rows: Option<scandal::plan::RowSet>,
    with_row_addr: bool,
    file_idx: u32,
    sort_col: FieldId,
    sort_opts: SortOptions,
) -> Option<Arc<Plan>> {
    let row_count = footer.layout().row_count();
    if row_count == 0 {
        return None;
    }
    let cached_opt = decoded_zone_bounds.read().get(&sort_col).cloned()?;
    let (_zl, entries) = cached_opt?;
    if entries.is_empty() {
        return None;
    }
    let file_entry = union_vortex_zone_bounds(&entries, 0, entries.len() - 1)?;
    let base_dtype = footer.layout().dtype().clone();
    let eff_dtype = if with_row_addr {
        crate::rules::topk_probe::extend_dtype_with_row_address(&base_dtype)
    } else {
        base_dtype
    };
    let mut cols_map: FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>> =
        FxHashMap::with_capacity_and_hasher(1, Default::default());
    cols_map.insert(sort_col, Arc::from([file_entry]));
    let file_ev = VortexWindowZoneStats {
        bounds: ZoneBounds::Fixed {
            zone_len: row_count.max(1),
            row_count,
        },
        zone_offset: 0,
        struct_dtype: eff_dtype.clone(),
        cols: Arc::new(cols_map),
    };
    let lazy_node = VortexTopKLazyFileNode {
        row_count,
        dtype: eff_dtype,
        footer: footer.clone(),
        zone_segments: Arc::clone(zone_segments),
        decoded_zone_bounds: Arc::clone(decoded_zone_bounds),
        decoded_zone_stats: Arc::clone(decoded_zone_stats),
        object_id,
        object_identity,
        session: session.clone(),
        dyn_cols: Arc::from(dyn_cols),
        scan_query,
        target_rows,
        allowed_ranges,
        deleted_rows,
        with_row_addr,
        file_idx,
        sort_col,
        sort_opts,
    };
    Some(Arc::new(Plan::Indexed {
        data: Arc::new(Plan::Lazy(Arc::new(lazy_node))),
        evidence: Arc::new(file_ev),
    }))
}
