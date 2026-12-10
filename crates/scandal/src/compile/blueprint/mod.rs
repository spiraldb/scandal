//! Immutable `Blueprint` produced by Stage 1 compilation over open `BoundExpression`s.

mod dict_projection;
mod dynamic;
mod intervals;
#[cfg(test)]
mod tests;

use std::fmt;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::ScalarFnExprExt;
use vortex_expr::traversal::{NodeExt, Transformed};
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::not::Not;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_functions::like::Like;
use vortex_functions::regexp_like::{RegexpBoolTree, RegexpLike, RegexpLikeOptions, RegexpLikeSet, RegexpLikeSetOptions};
use vortex_functions::select::{FieldSelection, Select};
use vortex_session::VortexSession;

use crate::plan::{
    AggRequest, ColMask, DynamicExprUpdates, Emit, Field, FieldId, FieldMask, FieldMaskOps,
    FieldPath, SlotId, UnnestSpec,
};

use super::dict_pushdown::{
    DictPathPushdownEligibility, DictPushdownCompiler, DictPushdownEligibility,
};
use super::evidence::EvidenceEvaluator;
use super::mask::{QueryMasks, UnnestMaskSplit, apply_bound_rebound};
use super::stats_expr::{CompiledConjunct, CompiledSubStructExpr};

/// Overflow handling for `SumAccumulator` (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SumOverflow {
    Checked,
    Wrapping,
    Saturating,
}

/// Empty-input behavior for `SumAccumulator` (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SumEmpty {
    Null,
    Zero,
}

/// NaN policy for `SumAccumulator` (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SumNanPolicy {
    Propagate,
    Skip,
}

/// Float ordering for `MinMaxAccumulator` (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AggFloatOrder {
    SkipNaN,
    TotalOrderNaNHigh,
}

#[derive(Clone)]
struct SharedDynamicUpdates(Arc<[Option<DynamicExprUpdates>]>);

impl fmt::Debug for SharedDynamicUpdates {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SharedDynamicUpdates")
            .field(&self.0.len())
            .finish()
    }
}

impl PartialEq for SharedDynamicUpdates {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(other.0.iter())
                .all(|(a, b)| a.is_some() == b.is_some())
    }
}

impl Eq for SharedDynamicUpdates {}

/// Precompiled element conjuncts and partitioned parent/element masks for [`Emit::Unnest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledUnnest {
    pub masks: UnnestMaskSplit,
    pub elem_conjuncts: Vec<CompiledConjunct>,
}

/// Immutable compiled query blueprint produced by Stage 1 compilation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Blueprint {
    raw_filter: Option<BoundExpression>,
    pub conjuncts: Vec<CompiledConjunct>,
    /// Static prior cost (nanoseconds/row proxy) aligned 1-to-1 with `self.conjuncts`.
    pub conjunct_priors: Vec<u64>,
    pub masks: QueryMasks,
    pub emit: Emit,
    /// Precompiled element conjuncts and mask split when `self.emit` is [`Emit::Unnest`].
    pub unnest: Option<CompiledUnnest>,
    /// Deterministic ordered table of interned [`FieldPath`]s (`SlotId(0..slots.len())`).
    pub slots: Arc<[FieldPath]>,
    slot_by_path: FxHashMap<FieldPath, SlotId>,
    slot_by_field_id: FxHashMap<FieldId, SlotId>,
    /// `Some(col)` iff `emit` is `Emit::Aggregate` where ALL aggregates are `Min`/`Max` on the
    /// exact same top-level `col` (enabling single-column extremal self-pruning).
    pub extremal_self_prune_col: Option<FieldId>,
    /// Top-level `FieldId`s whose `Plan::Dict` `values` are ONLY consumed by negative-cost,
    /// safe-on-values projection subexpressions (e.g. `cast(byte_length($.URL) as i64?)`),
    /// allowing `Dict::values` to skip eager `CanonicalSlots` decompression.
    pub(super) dict_pushdown_only_cols: FxHashSet<FieldId>,
    /// Arbitrary-depth [`FieldPath`]s whose `Plan::Dict` `values` are ONLY consumed by
    /// negative-cost, safe-on-values projection subexpressions (e.g. `cast(byte_length($.a.b.url) as i64?)`).
    pub(super) dict_pushdown_only_paths: FxHashSet<FieldPath>,
    /// Scan-shared monotonic `DynamicExprUpdates` trackers aligned 1-to-1 with `self.conjuncts`
    /// so lazily-spawned workers observe the exact same `dyn_gen` as existing workers.
    dyn_updates: SharedDynamicUpdates,
    /// Whether purely-dynamic pushdown conjuncts (`DynamicExpression` / `DynamicComparison`) may
    /// adaptively back off when unselective (off by default; host engines whose upstream operators
    /// re-apply dynamic filters opt in via [`Self::with_skip_unselective_dynamic`]).
    pub(super) skip_unselective_dynamic: bool,
}

impl Blueprint {
    /// Compiles an optional bound filter predicate and a `ColMask` projection against `root_dtype`
    /// into an immutable `Blueprint` (`Emit::Project(BoundExpression)`).
    pub fn compile(
        root_dtype: &DType,
        filter: Option<BoundExpression>,
        project_cols: ColMask,
    ) -> VortexResult<Self> {
        let emit = Emit::project_col_mask(root_dtype, &project_cols)?;
        Ok(Self::compile_emit_inner(
            filter,
            emit,
            project_cols.field_masks(),
            None,
        ))
    }

    /// Compiles an optional bound filter predicate with full-row projection (`root()`) against `root_dtype`.
    #[must_use]
    pub fn project_all(root_dtype: &DType, filter: Option<BoundExpression>) -> Self {
        Self::compile_emit(filter, Emit::project_all(root_dtype))
    }

    /// Compiles an optional bound filter predicate and an already-bound projection `BoundExpression`
    /// (`Emit::Project`).
    #[must_use]
    pub fn compile_project(filter: Option<BoundExpression>, project: BoundExpression) -> Self {
        Self::compile_emit(filter, Emit::Project(project))
    }

    /// Compiles an optional bound filter predicate and explicit nested [`FieldMask`]s against `root_dtype`.
    pub fn compile_masks(
        root_dtype: &DType,
        filter: Option<BoundExpression>,
        project_masks: &[FieldMask],
    ) -> VortexResult<Self> {
        let emit = Emit::project_masks(root_dtype, project_masks)?;
        Ok(Self::compile_emit_inner(
            filter,
            emit,
            Some(project_masks),
            None,
        ))
    }

    /// Compiles an optional bound filter predicate and open [`AggRequest`]s into a `Blueprint` (`Emit::Aggregate`).
    #[must_use]
    pub fn compile_aggregates(
        filter: Option<BoundExpression>,
        aggregates: Vec<AggRequest>,
    ) -> Self {
        Self::compile_emit(filter, Emit::Aggregate(aggregates))
    }

    /// Compiles an optional bound filter predicate and mutually exclusive [`Emit`] (`Project` or `Aggregate`).
    #[must_use]
    pub fn compile_emit(filter: Option<BoundExpression>, emit: Emit) -> Self {
        Self::compile_emit_inner(filter, emit, None, None)
    }

    /// Compiles an optional bound filter predicate and [`Emit`] using `session` for
    /// `StatsRewriteRule` lookup (`falsify` / `satisfy`), enabling extension rules such as
    /// `vortex-spatial` AABB pruning registered on `session`.
    #[must_use]
    pub fn compile_emit_with_session(
        filter: Option<BoundExpression>,
        emit: Emit,
        session: &VortexSession,
    ) -> Self {
        Self::compile_emit_inner(filter, emit, None, Some(session))
    }

    fn compile_emit_inner(
        filter: Option<BoundExpression>,
        emit: Emit,
        explicit_project_masks: Option<&[FieldMask]>,
        session: Option<&VortexSession>,
    ) -> Self {
        let emit = Self::normalize_emit(emit);
        let optimized_filter = filter.as_ref().map(|f| optimize_text_predicates_root(f, true));
        let raw_conjuncts: Vec<BoundExpression> = match &optimized_filter {
            Some(f) => Self::split_conjuncts(f),
            None => Vec::new(),
        };
        let mut masks = QueryMasks::compute_for_emit_with_explicit_masks(
            &raw_conjuncts,
            &emit,
            explicit_project_masks,
        );
        let extremal_self_prune_col = match &emit {
            Emit::Project(_) | Emit::GroupBy { .. } | Emit::Unnest(_) => None,
            Emit::Aggregate(reqs) => Self::compute_extremal_self_prune_col(reqs),
        };

        let mut slots_vec: Vec<FieldPath> = Vec::new();
        let mut slot_by_path: FxHashMap<FieldPath, SlotId> = FxHashMap::default();
        for col_mask in [&masks.project_cols, &masks.agg_cols]
            .into_iter()
            .chain(masks.filter_cols.iter())
        {
            if let Some(fms) = col_mask.field_masks() {
                for fm in fms {
                    if let FieldMask::Exact(fp) | FieldMask::Prefix(fp) = fm
                        && !slot_by_path.contains_key(fp)
                    {
                        let sid = SlotId(slots_vec.len());
                        slots_vec.push(fp.clone());
                        slot_by_path.insert(fp.clone(), sid);
                    }
                }
            }
        }
        let mut slot_by_field_id: FxHashMap<FieldId, SlotId> = FxHashMap::default();
        if let Some(ids) = masks.total_cols.indices() {
            for &fid in ids {
                let next_idx = slots_vec.len() + slot_by_field_id.len();
                slot_by_field_id.entry(fid).or_insert(SlotId(next_idx));
            }
        }

        let mut exec_ctx = ExecutionCtx::new(
            session
                .cloned()
                .unwrap_or_else(|| EvidenceEvaluator::default_session().clone()),
        );

        let mut conjuncts: Vec<CompiledConjunct> = raw_conjuncts
            .into_iter()
            .zip(masks.filter_cols.iter().cloned())
            .map(|(eval, filter_cols)| {
                Self::compile_single_conjunct(eval, filter_cols, session, &mut exec_ctx)
            })
            .collect();
        conjuncts.sort_by_key(|c| {
            (
                expr_text_scan_tier(&c.eval),
                u8::from(c.single_path_expr.is_none()),
                u8::from(QueryMasks::referenced_field_masks(&c.eval).len() > 1),
            )
        });
        let conjunct_priors: Vec<u64> = conjuncts
            .iter()
            .map(|c| {
                let is_dict = matches!(c.dict_pushdown, DictPushdownEligibility::Eligible(_))
                    || matches!(
                        c.dict_pushdown_path,
                        DictPathPushdownEligibility::Eligible(_)
                    );
                let is_single = c.single_col_expr.is_some() || c.single_path_expr.is_some();
                let is_tight = Self::is_tight_predicate(&c.eval);
                if is_single {
                    match (is_dict, is_tight) {
                        (true, true) => 400,
                        (false, true) => 500,
                        (true, false) => 900,
                        (false, false) => 1_000,
                    }
                } else {
                    2_500
                }
            })
            .collect();
        masks.filter_cols = conjuncts.iter().map(|c| c.filter_cols.clone()).collect();
        let (dict_pushdown_only_paths, dict_pushdown_only_cols) =
            Self::compute_dict_pushdown_only_paths(&emit, &conjuncts);
        let dyn_updates = SharedDynamicUpdates(
            conjuncts
                .iter()
                .map(|c| DynamicExprUpdates::new(&c.eval))
                .collect(),
        );

        let unnest = match &emit {
            Emit::Unnest(spec) => {
                let split = QueryMasks::split_unnest_masks(spec);
                let mut elem_conjuncts = Vec::new();
                if let Some(ef) = &spec.element_filter {
                    let raw_elem = Self::split_conjuncts(ef);
                    let elem_masks_q = QueryMasks::compute_for_emit(
                        &raw_elem,
                        &Emit::Project(BoundExpression::new_root(
                            Self::find_expr_root_dtype(ef)
                                .cloned()
                                .unwrap_or(DType::Null),
                        )),
                    );
                    elem_conjuncts = raw_elem
                        .into_iter()
                        .zip(elem_masks_q.filter_cols)
                        .map(|(eval, filter_cols)| {
                            Self::compile_single_conjunct(eval, filter_cols, session, &mut exec_ctx)
                        })
                        .collect();
                    elem_conjuncts.sort_by_key(|c| {
                        (
                            u8::from(c.single_path_expr.is_none()),
                            u8::from(QueryMasks::referenced_field_masks(&c.eval).len() > 1),
                        )
                    });
                }
                Some(CompiledUnnest {
                    masks: split,
                    elem_conjuncts,
                })
            }
            Emit::Project(_) | Emit::Aggregate(_) | Emit::GroupBy { .. } => None,
        };

        Self {
            raw_filter: filter,
            conjuncts,
            conjunct_priors,
            masks,
            emit,
            unnest,
            slots: Arc::from(slots_vec),
            slot_by_path,
            slot_by_field_id,
            extremal_self_prune_col,
            dict_pushdown_only_cols,
            dict_pushdown_only_paths,
            dyn_updates,
            skip_unselective_dynamic: false,
        }
    }

    fn compile_single_conjunct(
        eval: BoundExpression,
        filter_cols: ColMask,
        session: Option<&VortexSession>,
        exec_ctx: &mut ExecutionCtx,
    ) -> CompiledConjunct {
        let compile_falsify = |expr: &BoundExpression| match session {
            Some(s) => EvidenceEvaluator::compile_falsify_with_session(expr, s),
            None => EvidenceEvaluator::compile_falsify(expr),
        };
        let compile_satisfy = |expr: &BoundExpression| match session {
            Some(s) => EvidenceEvaluator::compile_satisfy_with_session(expr, s),
            None => EvidenceEvaluator::compile_satisfy(expr),
        };

        let is_dynamic = DynamicExprUpdates::new(&eval).is_some();
        let snap = if is_dynamic {
            Self::snapshot_dynamic_expr(&eval)
        } else {
            eval.clone()
        };
        let falsify_proof = compile_falsify(&snap);
        let satisfy_proof = (!is_dynamic).then(|| compile_satisfy(&eval)).flatten();
        let dict_pushdown = DictPushdownCompiler::check(&eval);
        let dict_pushdown_path = DictPushdownCompiler::check_path(&eval);

        let single_col_expr = DictPushdownCompiler::rewrite_single_column(&eval);
        let (single_col_falsify, single_col_satisfy) = match &single_col_expr {
            Some((_, col_expr)) => {
                let col_snap = if is_dynamic {
                    Self::snapshot_dynamic_expr(col_expr)
                } else {
                    col_expr.clone()
                };
                (
                    compile_falsify(&col_snap),
                    (!is_dynamic).then(|| compile_satisfy(col_expr)).flatten(),
                )
            }
            None => (None, None),
        };

        let root_dt = Self::find_expr_root_dtype(&eval);
        let single_path_expr = DictPushdownCompiler::rewrite_single_field_path(&eval);
        let (single_path_falsify, single_path_satisfy, single_path_null_can_satisfy) =
            match &single_path_expr {
                Some((fp, path_expr)) => {
                    let path_snap = if is_dynamic {
                        Self::snapshot_dynamic_expr(path_expr)
                    } else {
                        path_expr.clone()
                    };
                    let null_sat =
                        if root_dt.is_none_or(|dt| Self::path_has_nullable_ancestor(dt, fp)) {
                            Self::leaf_expr_null_can_satisfy(&path_snap, exec_ctx)
                        } else {
                            true
                        };
                    (
                        compile_falsify(&path_snap),
                        (!is_dynamic).then(|| compile_satisfy(path_expr)).flatten(),
                        null_sat,
                    )
                }
                None => (None, None, true),
            };

        let is_infallible = DictPushdownCompiler::is_infallible_expr(&eval);
        let sub_struct_expr = if single_col_expr.is_none() {
            Self::compile_sub_struct_expr(&eval, &filter_cols, root_dt)
        } else {
            None
        };

        CompiledConjunct {
            eval,
            falsify_proof,
            satisfy_proof,
            filter_cols,
            dict_pushdown,
            dict_pushdown_path,
            single_col_expr,
            single_col_falsify,
            single_col_satisfy,
            single_path_expr,
            single_path_falsify,
            single_path_satisfy,
            single_path_null_can_satisfy,
            advisory_dynamic: false,
            is_infallible,
            sub_struct_expr,
        }
    }

    /// Returns `true` when `expr` is a tight/selective predicate (`Eq`, `Between`, `InList`,
    /// `ListContains`, or a disjunctive/conjunctive chain of tight predicates).
    fn is_tight_predicate(expr: &BoundExpression) -> bool {
        let Some(sf) = expr.as_scalar() else {
            return false;
        };
        let id = sf.id();
        let fn_id = id.as_ref();
        if fn_id == "vortex.between"
            || fn_id == "vortex.in_list"
            || fn_id == "vortex.list_contains"
            || sf
                .as_opt::<Compare>()
                .is_some_and(|opts| opts.operator() == CompareOperator::Eq)
        {
            return true;
        }
        if fn_id == "vortex.or" || fn_id == "vortex.and" {
            return !expr.children().is_empty()
                && expr.children().iter().all(Self::is_tight_predicate);
        }
        false
    }

    fn compile_sub_struct_expr(
        eval: &BoundExpression,
        filter_cols: &ColMask,
        root_dt: Option<&DType>,
    ) -> Option<CompiledSubStructExpr> {
        let dt = root_dt?;
        let DType::Struct(sf, nullability) = dt else {
            return None;
        };
        let col_ids = filter_cols.indices()?;
        if col_ids.len() < 2 {
            return None;
        }
        let mut names = Vec::with_capacity(col_ids.len());
        let mut fields = Vec::with_capacity(col_ids.len());
        for &col_id in col_ids {
            let idx = col_id.0;
            let name = sf.names().get(idx)?.clone();
            let field_dt = sf.field_by_index(idx)?;
            names.push(name);
            fields.push(field_dt);
        }
        let field_names = vortex_array::dtype::FieldNames::from(names);
        let sub_dt = DType::Struct(
            vortex_array::dtype::StructFields::new(field_names.clone(), fields),
            *nullability,
        );
        let bound = crate::compile::mask::rebind_bound_expr_to_dtype(eval, &sub_dt).ok()?;
        Some(CompiledSubStructExpr {
            col_ids: Arc::from(col_ids),
            field_names,
            sub_dtype: sub_dt,
            eval: bound,
        })
    }

    /// Returns `true` when any enclosing struct along `path` in `root_dtype` (excluding the leaf
    /// itself) is nullable. When `false`, `any_ancestor_nullable` can never trigger at runtime so
    /// compile-time 1-row `NULL` probing (`leaf_expr_null_can_satisfy`) is skipped cleanly.
    #[must_use]
    pub(crate) fn path_has_nullable_ancestor(root_dtype: &DType, path: &FieldPath) -> bool {
        let mut cur = root_dtype.clone();
        for part in path.parts() {
            if cur.is_nullable() {
                return true;
            }
            let Field::Name(name) = part else {
                return true;
            };
            let Some(sf) = cur.as_struct_fields_opt() else {
                return true;
            };
            let Some(next) = sf.field(name) else {
                return true;
            };
            cur = next;
        }
        false
    }

    /// Evaluates `leaf_expr` (rooted at the target column's `DType`) on a 1-row `NULL` scalar to
    /// test whether a `NULL` leaf (caused by a `NULL` enclosing struct) can ever evaluate to `true`.
    pub(crate) fn leaf_expr_null_can_satisfy(
        leaf_expr: &BoundExpression,
        exec_ctx: &mut ExecutionCtx,
    ) -> bool {
        let Some(root_dt) = Self::find_expr_root_dtype(leaf_expr) else {
            return true;
        };
        let null_arr = ConstantArray::new(Scalar::null(root_dt.as_nullable()), 1).into_array();
        let Ok(applied) = apply_bound_rebound(null_arr, leaf_expr) else {
            return true;
        };
        let Ok(bools) = applied.execute::<BoolArray>(exec_ctx) else {
            return true;
        };
        let Ok(mask) = bools.to_mask_fill_null_false(exec_ctx) else {
            return true;
        };
        mask.true_count() > 0
    }

    /// Returns the root [`DType`] discovered across filter conjuncts or `emit`, if determinable.
    #[must_use]
    pub fn root_dtype(&self) -> Option<&DType> {
        for c in &self.conjuncts {
            if let Some(dt) = Self::find_expr_root_dtype(&c.eval) {
                return Some(dt);
            }
        }
        match &self.emit {
            Emit::Project(proj) => Self::find_expr_root_dtype(proj),
            Emit::Aggregate(reqs) => reqs
                .iter()
                .find_map(|r| r.input.as_ref().and_then(Self::find_expr_root_dtype)),
            Emit::GroupBy { keys, aggs } => keys
                .iter()
                .find_map(Self::find_expr_root_dtype)
                .or_else(|| {
                    aggs.iter()
                        .find_map(|r| r.input.as_ref().and_then(Self::find_expr_root_dtype))
                }),
            Emit::Unnest(spec) => None.or_else(|| {
                spec.post_filter
                    .as_ref()
                    .and_then(Self::find_expr_root_dtype)
            }),
        }
    }

    /// Computes the output [`DType`] emitted by batches of this `Blueprint` for non-aggregate
    /// modes (`Project`, `GroupBy`, `Unnest`), or `None` for [`Emit::Aggregate`].
    #[must_use]
    pub fn expected_output_dtype(&self) -> Option<DType> {
        match &self.emit {
            Emit::Project(proj) => Some(proj.dtype().clone()),
            Emit::Unnest(spec) => Some(spec.projection.dtype().clone()),
            Emit::GroupBy { keys, aggs } => {
                let names = crate::scan::group_by::group_by_field_names(keys.len(), aggs.len());
                let mut fields = Vec::with_capacity(keys.len() + aggs.len());
                for k in keys {
                    fields.push(k.dtype().clone());
                }
                for req in aggs {
                    fields.push(req.return_dtype()?);
                }
                Some(DType::Struct(
                    vortex_array::dtype::StructFields::new(names, fields),
                    vortex_array::dtype::Nullability::NonNullable,
                ))
            }
            Emit::Aggregate(_) => None,
        }
    }

    pub(super) fn find_expr_root_dtype(expr: &BoundExpression) -> Option<&DType> {
        if expr.is_root() {
            return Some(expr.dtype());
        }
        for child in expr.children() {
            if let Some(dt) = Self::find_expr_root_dtype(child) {
                return Some(dt);
            }
        }
        None
    }

    /// Returns the shared monotonic `DynamicExprUpdates` trackers aligned 1-to-1 with `conjuncts`.
    #[inline]
    #[must_use]
    pub fn dyn_updates(&self) -> &Arc<[Option<DynamicExprUpdates>]> {
        &self.dyn_updates.0
    }

    /// Returns the original bound filter predicate, if any.
    #[inline]
    #[must_use]
    pub const fn filter(&self) -> Option<&BoundExpression> {
        self.raw_filter.as_ref()
    }

    /// Returns a copy of this `Blueprint` re-compiled with `filter` while preserving `self.emit`.
    #[must_use]
    pub fn with_filter(&self, filter: Option<BoundExpression>) -> Self {
        Self::compile_emit(filter, self.emit.clone())
            .with_skip_unselective_dynamic(self.skip_unselective_dynamic)
    }

    /// Returns a copy of this `Blueprint` re-compiled for `emit` while preserving `self.raw_filter`.
    #[must_use]
    pub fn with_emit(&self, emit: Emit) -> Self {
        Self::compile_emit(self.raw_filter.clone(), emit)
            .with_skip_unselective_dynamic(self.skip_unselective_dynamic)
    }

    /// Returns `true` iff `self.emit` is [`Emit::Aggregate`].
    #[inline]
    #[must_use]
    pub const fn is_aggregate(&self) -> bool {
        matches!(self.emit, Emit::Aggregate(_))
    }

    /// Returns `true` iff `self.emit` is a reduction mode ([`Emit::Aggregate`] or [`Emit::GroupBy`]).
    #[inline]
    #[must_use]
    pub const fn is_reduction(&self) -> bool {
        self.emit.is_reduction()
    }

    /// Returns `true` iff `self.emit` is [`Emit::GroupBy`].
    #[inline]
    #[must_use]
    pub const fn is_group_by(&self) -> bool {
        matches!(self.emit, Emit::GroupBy { .. })
    }

    /// Returns `true` iff `self.emit` is [`Emit::Unnest`].
    #[inline]
    #[must_use]
    pub const fn is_unnest(&self) -> bool {
        matches!(self.emit, Emit::Unnest(_))
    }

    /// Returns the [`UnnestSpec`] when `self.emit` is [`Emit::Unnest`].
    #[inline]
    #[must_use]
    pub fn unnest_spec(&self) -> Option<&UnnestSpec> {
        match &self.emit {
            Emit::Unnest(spec) => Some(spec.as_ref()),
            Emit::Project(_) | Emit::Aggregate(_) | Emit::GroupBy { .. } => None,
        }
    }

    /// Returns the precompiled [`CompiledUnnest`] when `self.emit` is [`Emit::Unnest`].
    #[inline]
    #[must_use]
    pub const fn compiled_unnest(&self) -> Option<&CompiledUnnest> {
        self.unnest.as_ref()
    }

    /// Returns `true` iff `self.emit` is [`Emit::Aggregate`] or [`Emit::GroupBy`] (both benefit
    /// from per-zone statistics for 0-I/O satisfied-zone folding).
    #[inline]
    #[must_use]
    pub const fn uses_zone_aggregates(&self) -> bool {
        self.emit.is_reduction()
    }

    /// Returns the projection [`BoundExpression`] when `self.emit` is [`Emit::Project`].
    #[inline]
    #[must_use]
    pub const fn projection(&self) -> Option<&BoundExpression> {
        match &self.emit {
            Emit::Project(expr) => Some(expr),
            Emit::Aggregate(_) | Emit::GroupBy { .. } | Emit::Unnest(_) => None,
        }
    }

    /// Returns the slice of [`AggRequest`]s when `self.emit` is [`Emit::Aggregate`] or
    /// [`Emit::GroupBy`], or `&[]` for `Emit::Project` / `Emit::Unnest`.
    #[inline]
    #[must_use]
    pub fn aggregates(&self) -> &[AggRequest] {
        match &self.emit {
            Emit::Project(_) | Emit::Unnest(_) => &[],
            Emit::Aggregate(reqs) | Emit::GroupBy { aggs: reqs, .. } => reqs,
        }
    }

    /// Returns the `(keys, aggs)` pair when `self.emit` is [`Emit::GroupBy`].
    #[inline]
    #[must_use]
    pub fn group_by(&self) -> Option<(&[BoundExpression], &[AggRequest])> {
        match &self.emit {
            Emit::GroupBy { keys, aggs } => Some((keys.as_slice(), aggs.as_slice())),
            Emit::Project(_) | Emit::Aggregate(_) | Emit::Unnest(_) => None,
        }
    }

    /// Looks up the dense [`SlotId`] assigned to an explicit [`FieldPath`], if interned.
    #[must_use]
    pub fn slot_for_path(&self, path: &FieldPath) -> Option<SlotId> {
        self.slot_by_path.get(path).copied()
    }

    /// Returns the set of top-level struct [`FieldId`]s that can actually benefit from per-zone
    /// statistics (`falsify`, `satisfy`, dynamic filter updates, or aggregate pushdown).
    #[must_use]
    pub fn zone_evidence_field_ids(&self, root_dtype: &DType) -> FxHashSet<FieldId> {
        let mut cols = FxHashSet::default();
        for c in &self.conjuncts {
            if c.falsify_proof.is_some()
                || c.satisfy_proof.is_some()
                || c.single_path_falsify.is_some()
                || c.single_path_satisfy.is_some()
                || DynamicExprUpdates::new(&c.eval).is_some()
            {
                let masks = c.filter_cols.to_field_masks(root_dtype);
                for idx in FieldMaskOps::resolve_struct_indices(root_dtype, &masks) {
                    cols.insert(FieldId(idx));
                }
            }
        }
        if self.is_aggregate() {
            let masks = self.masks.agg_cols.to_field_masks(root_dtype);
            for idx in FieldMaskOps::resolve_struct_indices(root_dtype, &masks) {
                cols.insert(FieldId(idx));
            }
        }
        if self.is_group_by() {
            let masks = self.masks.project_cols.to_field_masks(root_dtype);
            for idx in FieldMaskOps::resolve_struct_indices(root_dtype, &masks) {
                cols.insert(FieldId(idx));
            }
        }
        if let (Emit::Unnest(spec), Some(cu)) = (&self.emit, &self.unnest)
            && cu.elem_conjuncts.iter().any(|c| {
                c.falsify_proof.is_some()
                    || c.satisfy_proof.is_some()
                    || c.single_path_falsify.is_some()
                    || c.single_path_satisfy.is_some()
                    || DynamicExprUpdates::new(&c.eval).is_some()
            })
            && let Some(Field::Name(top)) = spec.list_path.parts().first()
            && let Some(sf) = root_dtype.as_struct_fields_opt()
            && let Some(idx) = sf.find(top)
        {
            cols.insert(FieldId(idx));
        }
        cols
    }

    /// Returns the sorted top-level struct [`FieldId`]s referenced by this query's filter,
    /// projection, or aggregates.
    #[must_use]
    pub fn referenced_field_ids(&self, root_dtype: &DType) -> Vec<FieldId> {
        let masks = self.masks.total_cols.to_field_masks(root_dtype);
        let mut ids: Vec<FieldId> = FieldMaskOps::resolve_struct_indices(root_dtype, &masks)
            .into_iter()
            .map(FieldId)
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Returns a collision-free [`SlotId`] for top-level `field_id` (used by `ColumnCache`).
    #[must_use]
    pub fn slot_for_field_id(&self, field_id: FieldId) -> SlotId {
        self.slot_by_field_id
            .get(&field_id)
            .copied()
            .unwrap_or_else(|| {
                SlotId(
                    self.slots
                        .len()
                        .saturating_add(self.slot_by_field_id.len())
                        .saturating_add(field_id.0),
                )
            })
    }

    /// Normalizes `Select(Exclude)` into `Select(Include)` so `Worker::decode_lease` can decode
    /// strictly the included fields without `Select::execute` failing on pruned excluded fields.
    fn normalize_emit(emit: Emit) -> Emit {
        match emit {
            Emit::Project(proj) => Emit::Project(Self::normalize_select_exclude(proj)),
            Emit::Unnest(mut spec) => {
                spec.element_filter = spec.element_filter.map(Self::normalize_select_exclude);
                spec.post_filter = spec.post_filter.map(Self::normalize_select_exclude);
                spec.projection = Self::normalize_select_exclude(spec.projection);
                Emit::Unnest(spec)
            }
            other @ (Emit::Aggregate(_) | Emit::GroupBy { .. }) => other,
        }
    }

    fn normalize_select_exclude(expr: BoundExpression) -> BoundExpression {
        expr.clone()
            .transform_down(|node| {
                if let Some(selection @ FieldSelection::Exclude(_)) = node.as_opt::<Select>()
                    && !node.children().is_empty()
                    && let Some(sf) = node.child(0).dtype().as_struct_fields_opt()
                    && let Ok(included) = selection.normalize_to_included_fields(sf.names())
                    && let Ok(rebuilt) = Select.try_new_bound_expr(
                        FieldSelection::Include(included),
                        [node.child(0).clone()],
                    )
                {
                    return Ok(Transformed::yes(rebuilt));
                }
                Ok(Transformed::no(node))
            })
            .map_or(expr, Transformed::into_inner)
    }

    fn compute_extremal_self_prune_col(aggregates: &[AggRequest]) -> Option<FieldId> {
        if aggregates.is_empty() {
            return None;
        }
        let mut target: Option<FieldId> = None;
        for req in aggregates {
            if !(req.func.is::<Min>() || req.func.is::<Max>()) {
                return None;
            }
            let col = req.top_field_id()?;
            match target {
                Some(existing) if existing != col => return None,
                None => target = Some(col),
                Some(_) => {}
            }
        }
        target
    }
}


fn expr_text_scan_tier(expr: &BoundExpression) -> u8 {
    if expr.is::<RegexpLike>() || expr.is::<RegexpLikeSet>() {
        return 2;
    }
    if expr.is::<Like>() {
        return 1;
    }
    expr.children()
        .iter()
        .map(expr_text_scan_tier)
        .max()
        .unwrap_or(0)
}

fn plain_ilike_contains_literal(expr: &BoundExpression) -> Option<(&BoundExpression, String)> {
    let opts = expr.as_opt::<Like>()?;
    if !opts.case_insensitive || opts.negated {
        return None;
    }
    let pat = expr.child(1).as_opt::<Literal>()?.as_utf8_opt()?.value()?;
    let inner = pat.as_str().strip_prefix('%')?.strip_suffix('%')?;
    if inner.is_empty()
        || !inner.is_ascii()
        || inner.contains('%')
        || inner.contains('_')
        || inner.contains('\\')
    {
        return None;
    }
    Some((expr.child(0), inner.to_owned()))
}

fn collect_and_flat(expr: &BoundExpression, out: &mut Vec<BoundExpression>) {
    if let Some(BooleanOperator::And) = expr.as_opt::<Boolean>() {
        collect_and_flat(expr.child(0), out);
        collect_and_flat(expr.child(1), out);
    } else {
        out.push(expr.clone());
    }
}

fn collect_or_flat(expr: &BoundExpression, out: &mut Vec<BoundExpression>) {
    if let Some(BooleanOperator::Or) = expr.as_opt::<Boolean>() {
        collect_or_flat(expr.child(0), out);
        collect_or_flat(expr.child(1), out);
    } else {
        out.push(expr.clone());
    }
}

fn make_bound_and(terms: Vec<BoundExpression>) -> Option<BoundExpression> {
    let mut iter = terms.into_iter();
    let first = iter.next()?;
    let mut acc = first;
    for next in iter {
        acc = BoundExpression::try_new(Boolean.bind(BooleanOperator::And), [acc, next]).ok()?;
    }
    Some(acc)
}

fn make_bound_or(terms: Vec<BoundExpression>) -> Option<BoundExpression> {
    let mut iter = terms.into_iter();
    let first = iter.next()?;
    let mut acc = first;
    for next in iter {
        acc = BoundExpression::try_new(Boolean.bind(BooleanOperator::Or), [acc, next]).ok()?;
    }
    Some(acc)
}

fn extract_regexp_tree(
    expr: &BoundExpression,
    target_col: &mut Option<BoundExpression>,
    leaves: &mut Vec<RegexpLikeOptions>,
) -> Option<RegexpBoolTree> {
    if let Some(opts) = expr.as_opt::<RegexpLike>() {
        let col = expr.child(0);
        match target_col {
            None => *target_col = Some(col.clone()),
            Some(existing) if existing == col => {}
            Some(_) => return None,
        }
        let idx = if let Some(pos) = leaves.iter().position(|l| l == opts) {
            pos
        } else {
            if leaves.len() >= 32 {
                return None;
            }
            let pos = leaves.len();
            leaves.push(opts.clone());
            pos
        };
        return Some(RegexpBoolTree::Leaf(idx as u8));
    }
    if expr.is::<Not>() {
        let inner = extract_regexp_tree(expr.child(0), target_col, leaves)?;
        return Some(RegexpBoolTree::Not(Box::new(inner)));
    }
    if let Some(op) = expr.as_opt::<Boolean>() {
        match op {
            BooleanOperator::And => {
                let mut flat = Vec::new();
                collect_and_flat(expr, &mut flat);
                let mut children = Vec::with_capacity(flat.len());
                for c in &flat {
                    children.push(extract_regexp_tree(c, target_col, leaves)?);
                }
                return Some(RegexpBoolTree::And(children));
            }
            BooleanOperator::Or => {
                let mut flat = Vec::new();
                collect_or_flat(expr, &mut flat);
                let mut children = Vec::with_capacity(flat.len());
                for c in &flat {
                    children.push(extract_regexp_tree(c, target_col, leaves)?);
                }
                return Some(RegexpBoolTree::Or(children));
            }
        }
    }
    None
}

fn count_tree_leaves(tree: &RegexpBoolTree) -> usize {
    match tree {
        RegexpBoolTree::Leaf(_) => 1,
        RegexpBoolTree::Not(inner) => count_tree_leaves(inner),
        RegexpBoolTree::And(cs) | RegexpBoolTree::Or(cs) => {
            cs.iter().map(count_tree_leaves).sum()
        }
    }
}

fn optimize_text_predicates_root(expr: &BoundExpression, is_top_and: bool) -> BoundExpression {
    if is_top_and && let Some(BooleanOperator::And) = expr.as_opt::<Boolean>() {
        let mut raw_terms = Vec::new();
        collect_and_flat(expr, &mut raw_terms);
        // Keep top-level ILIKE conjuncts intact so compressed-domain OnPair/FSST LikeKernel
        // filters rows before decompressing for RegexpLike; optimize each child (e.g. OR subtrees).
        let rewritten: Vec<BoundExpression> = raw_terms
            .iter()
            .map(|t| {
                if let Some(BooleanOperator::Or) = t.as_opt::<Boolean>() {
                    optimize_text_predicates(t)
                } else {
                    t.clone()
                }
            })
            .collect();
        return make_bound_and(rewritten).unwrap_or_else(|| expr.clone());
    }
    optimize_text_predicates(expr)
}

fn optimize_text_predicates(expr: &BoundExpression) -> BoundExpression {
    if let Some(op) = expr.as_opt::<Boolean>() {
        match op {
            BooleanOperator::And => {
                let mut raw_terms = Vec::new();
                collect_and_flat(expr, &mut raw_terms);
                let terms: Vec<BoundExpression> =
                    raw_terms.iter().map(optimize_text_predicates).collect();

                let mut regex_terms: Vec<(&BoundExpression, &RegexpLikeOptions)> = Vec::new();
                for t in &terms {
                    if let Some(opts) = t.as_opt::<RegexpLike>() {
                        regex_terms.push((t.child(0), opts));
                    }
                }
                let mut kept: Vec<BoundExpression> = Vec::with_capacity(terms.len());
                for t in &terms {
                    if let Some((col, lit)) = plain_ilike_contains_literal(t)
                        && regex_terms.iter().any(|(rcol, ropts)| {
                            *rcol == col && ropts.implies_ascii_ilike_contains(&lit)
                        })
                    {
                        continue;
                    }
                    kept.push(t.clone());
                }
                if kept.is_empty() {
                    return terms[0].clone();
                }

                let mut col_groups: Vec<(BoundExpression, Vec<BoundExpression>)> = Vec::new();
                let mut others: Vec<BoundExpression> = Vec::new();
                for k in kept {
                    let mut tc = None;
                    let mut lvs = Vec::new();
                    if extract_regexp_tree(&k, &mut tc, &mut lvs).is_some()
                        && let Some(col) = tc
                    {
                        if let Some((_, list)) = col_groups.iter_mut().find(|(c, _)| *c == col) {
                            list.push(k);
                        } else {
                            col_groups.push((col, vec![k]));
                        }
                    } else {
                        others.push(k);
                    }
                }

                let mut final_terms = others;
                for (col, group) in col_groups {
                    if group.len() == 1 {
                        if let Some(only) = group.into_iter().next() {
                            final_terms.push(only);
                        }
                    } else if let Some(combined) = make_bound_and(group) {
                        let mut tc = None;
                        let mut lvs = Vec::new();
                        if let Some(tree) = extract_regexp_tree(&combined, &mut tc, &mut lvs)
                            && count_tree_leaves(&tree) >= 2
                            && let Ok(fused) = BoundExpression::try_new(
                                RegexpLikeSet.bind(RegexpLikeSetOptions::new(lvs, tree)),
                                [col],
                            )
                        {
                            final_terms.push(fused);
                        } else {
                            final_terms.push(combined);
                        }
                    }
                }
                return make_bound_and(final_terms).unwrap_or_else(|| expr.clone());
            }
            BooleanOperator::Or => {
                let mut raw_terms = Vec::new();
                collect_or_flat(expr, &mut raw_terms);
                let terms: Vec<BoundExpression> =
                    raw_terms.iter().map(optimize_text_predicates).collect();
                let Some(rebuilt) = make_bound_or(terms) else {
                    return expr.clone();
                };
                let mut tc = None;
                let mut lvs = Vec::new();
                if let Some(tree) = extract_regexp_tree(&rebuilt, &mut tc, &mut lvs)
                    && let Some(col) = tc
                    && count_tree_leaves(&tree) >= 2
                    && let Ok(fused) = BoundExpression::try_new(
                        RegexpLikeSet.bind(RegexpLikeSetOptions::new(lvs, tree)),
                        [col],
                    )
                {
                    return fused;
                }
                return rebuilt;
            }
        }
    }
    if expr.is::<Not>() {
        let inner = optimize_text_predicates(expr.child(0));
        if let Ok(rebuilt) = BoundExpression::try_new(
            vortex_array::scalar_fn::builtin::not::Not
                .bind(vortex_array::scalar_fn::EmptyOptions),
            [inner],
        ) {
            return rebuilt;
        }
    }
    expr.clone()
}
