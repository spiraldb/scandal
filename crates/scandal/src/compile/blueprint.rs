//! Immutable `Blueprint` produced by Stage 1 compilation over open `BoundExpression`s.

use std::cmp::Ordering;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::cast::{Cast, cast_is_infallible_for_values};
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::{
    BooleanOperator, CompareMode as ScalarCompareMode, CompareOperator, FloatOrder,
};
use vortex_error::VortexResult;
use vortex_expr::ScalarFnExprExt;
use vortex_expr::bound::{compare_with_mode as bound_cmp_mode, lit as bound_lit};
use vortex_expr::traversal::{NodeExt, Transformed, TraversalOrder, pre_order_visit_down};
use vortex_functions::between::{Between, BetweenOptions, StrictComparison};
use vortex_functions::byte_length::ByteLength;
use vortex_functions::dynamic::DynamicComparison;
use vortex_functions::dynamic_expression::{DynamicExpression, input_field_name};
use vortex_functions::is_negative_cost;
use vortex_functions::select::{FieldSelection, Select};

use crate::plan::{
    AggRequest, ColMask, Emit, Field, FieldId, FieldMask, FieldMaskOps, FieldPath, SlotId,
    UnnestSpec,
};

use super::dict_pushdown::DictPushdownCompiler;
use super::evidence::EvidenceEvaluator;
use super::mask::{QueryMasks, UnnestMaskSplit, apply_bound_rebound};
use super::stats_expr::{CompiledConjunct, ZoneStats};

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
struct SharedDynamicUpdates(Arc<[Option<crate::plan::DynamicExprUpdates>]>);

impl std::fmt::Debug for SharedDynamicUpdates {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
    dict_pushdown_only_cols: FxHashSet<FieldId>,
    /// Arbitrary-depth [`FieldPath`]s whose `Plan::Dict` `values` are ONLY consumed by
    /// negative-cost, safe-on-values projection subexpressions (e.g. `cast(byte_length($.a.b.url) as i64?)`).
    dict_pushdown_only_paths: FxHashSet<FieldPath>,
    /// Scan-shared monotonic `DynamicExprUpdates` trackers aligned 1-to-1 with `self.conjuncts`
    /// so lazily-spawned workers observe the exact same `dyn_gen` as existing workers.
    dyn_updates: SharedDynamicUpdates,
    /// Whether purely-dynamic pushdown conjuncts (`DynamicExpression` / `DynamicComparison`) may
    /// adaptively back off when unselective (off by default; host engines whose upstream operators
    /// re-apply dynamic filters opt in via [`Self::with_skip_unselective_dynamic`]).
    skip_unselective_dynamic: bool,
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
        session: &vortex_session::VortexSession,
    ) -> Self {
        Self::compile_emit_inner(filter, emit, None, Some(session))
    }

    fn compile_emit_inner(
        filter: Option<BoundExpression>,
        emit: Emit,
        explicit_project_masks: Option<&[FieldMask]>,
        session: Option<&vortex_session::VortexSession>,
    ) -> Self {
        let emit = Self::normalize_emit(emit);
        let raw_conjuncts: Vec<BoundExpression> = match &filter {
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
        // Order single-path (and single-leaf) conjuncts ahead of multi-path conjuncts by default
        // so cheap 1-column predicates narrow rows before decoding 2+ column predicates on the first morsel.
        conjuncts.sort_by_key(|c| {
            (
                u8::from(c.single_path_expr.is_none()),
                u8::from(QueryMasks::referenced_field_masks(&c.eval).len() > 1),
            )
        });
        masks.filter_cols = conjuncts.iter().map(|c| c.filter_cols.clone()).collect();
        let (dict_pushdown_only_paths, dict_pushdown_only_cols) =
            Self::compute_dict_pushdown_only_paths(&emit, &conjuncts);
        let dyn_updates = SharedDynamicUpdates(
            conjuncts
                .iter()
                .map(|c| crate::plan::DynamicExprUpdates::new(&c.eval))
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
        session: Option<&vortex_session::VortexSession>,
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

        let is_dynamic = crate::plan::DynamicExprUpdates::new(&eval).is_some();
        let snap = if is_dynamic {
            Self::snapshot_dynamic_expr(&eval)
        } else {
            eval.clone()
        };
        let falsify_proof = compile_falsify(&snap);
        // Dynamic conjuncts can tighten mid-scan (e.g. `lit(true) -> col <= X`), so never
        // record cross-lease `satisfy` proofs that would mark queued future leases `All`.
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
                    let null_sat = if root_dt.is_none_or(|dt| Self::path_has_nullable_ancestor(dt, fp))
                    {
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
        }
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

    /// Enables or disables adaptive unselective backoff for advisory dynamic conjuncts
    /// (`DynamicExpression` / `DynamicComparison`).
    ///
    /// Off by default so exact dynamic filters are never skipped; enable ONLY when the producer
    /// (e.g. DataFusion `SortExec(TopK)` or `HashJoinExec`) re-applies the dynamic predicate upstream.
    #[must_use]
    pub fn with_skip_unselective_dynamic(mut self, enabled: bool) -> Self {
        self.skip_unselective_dynamic = enabled;
        let can_skip = enabled && matches!(self.emit, Emit::Project(_) | Emit::Unnest(_));
        for conj in &mut self.conjuncts {
            conj.advisory_dynamic = can_skip && Self::is_pure_dynamic_conjunct(&conj.eval);
        }
        self
    }

    /// Returns whether adaptive unselective dynamic-filter backoff is enabled on this `Blueprint`.
    #[inline]
    #[must_use]
    pub const fn skip_unselective_dynamic(&self) -> bool {
        self.skip_unselective_dynamic
    }

    /// Returns the shared monotonic `DynamicExprUpdates` trackers aligned 1-to-1 with `conjuncts`.
    #[inline]
    #[must_use]
    pub fn dyn_updates(&self) -> &Arc<[Option<crate::plan::DynamicExprUpdates>]> {
        &self.dyn_updates.0
    }

    /// Returns `true` if `Plan::Dict` `values` for top-level `field` should be eagerly
    /// canonicalized via `CanonicalSlots` (i.e. `false` when `field` is only consumed via
    /// negative-cost safe pushdown projection subexpressions such as `byte_length`).
    #[inline]
    #[must_use]
    pub fn should_canonicalize_dict_field(&self, field: FieldId) -> bool {
        !self.dict_pushdown_only_cols.contains(&field)
    }

    /// Returns `true` if `Plan::Dict` `values` at `path` should be eagerly canonicalized via
    /// `CanonicalSlots` (`false` when `path` is only consumed via negative-cost safe pushdown
    /// projection subexpressions at any struct nesting depth).
    #[inline]
    #[must_use]
    pub fn should_canonicalize_dict_path(&self, path: &FieldPath) -> bool {
        !self.dict_pushdown_only_paths.contains(path)
    }

    /// Returns `true` if any column or nested path in this blueprint skips eager `Dict::values`
    /// canonicalization in favor of pushdown projection evaluation.
    #[inline]
    #[must_use]
    pub fn has_dict_projection_pushdown(&self) -> bool {
        !self.dict_pushdown_only_paths.is_empty()
    }

    /// Snapshots any live `DynamicComparison` or `DynamicExpression` nodes inside `expr` into
    /// their current concrete `BoundExpression`s at the time of the call.
    ///
    /// Used both to refresh zone-pruning proofs (`falsify_proof`) when `dyn_gen` advances and to
    /// populate live concrete predicates in [`crate::plan::ScanQuery::filters`] for `LazyNode` /
    /// `PlanSequence` expansion.
    #[must_use]
    pub fn snapshot_dynamic_expr(expr: &BoundExpression) -> BoundExpression {
        if crate::plan::DynamicExprUpdates::new(expr).is_none() {
            return expr.clone();
        }
        Self::snapshot_dynamic_node(expr)
    }

    fn snapshot_dynamic_node(node: &BoundExpression) -> BoundExpression {
        if let Some(dyn_cmp) = node.as_opt::<DynamicComparison>()
            && node.children().len() == 1
        {
            let lhs = Self::snapshot_dynamic_node(node.child(0));
            return match dyn_cmp.scalar() {
                Some(scalar) => bound_cmp_mode(
                    dyn_cmp.operator(),
                    dyn_cmp.compare_mode(),
                    lhs,
                    bound_lit(scalar),
                ),
                None => bound_lit(Scalar::bool(dyn_cmp.default(), node.dtype().nullability())),
            };
        }
        if let Some(dyn_expr) = node.as_opt::<DynamicExpression>() {
            let snapped_children: Vec<BoundExpression> = node
                .children()
                .iter()
                .map(Self::snapshot_dynamic_node)
                .collect();
            let child_dtypes: Vec<DType> = snapped_children
                .iter()
                .map(|c| c.dtype().clone())
                .collect();
            let names: FieldNames = (0..child_dtypes.len()).map(input_field_name).collect();
            let input_scope = DType::Struct(
                StructFields::new(names, child_dtypes),
                Nullability::NonNullable,
            );
            if let Ok(cur_pred) = dyn_expr
                .current(&input_scope)
                .and_then(|e| e.optimize_recursive())
                && let Ok(rebound) = cur_pred.transform_down(|sub| {
                    if let Some(fname) = sub.as_opt::<GetItem>()
                        && sub.children().len() == 1
                        && sub.child(0).is_root()
                        && let Ok(idx) = fname.as_ref().parse::<usize>()
                        && let Some(arg) = snapped_children.get(idx)
                    {
                        return Ok(Transformed::yes(arg.clone()));
                    }
                    Ok(Transformed::no(sub))
                })
            {
                return rebound.into_inner();
            }
        }
        if node.children().is_empty() {
            return node.clone();
        }
        let mut changed = false;
        let mut new_children = Vec::with_capacity(node.children().len());
        for child in node.children() {
            let next = Self::snapshot_dynamic_node(child);
            if next != *child {
                changed = true;
            }
            new_children.push(next);
        }
        if !changed {
            return node.clone();
        }
        node.clone()
            .with_children(new_children)
            .unwrap_or_else(|_| node.clone())
    }

    /// Returns `true` iff `expr` consists solely of `DynamicExpression` / `DynamicComparison`
    /// predicates (or `Boolean::And` combinations thereof), ensuring exact static predicates or
    /// mixed `static OR dynamic` disjunctions are NEVER treated as skippable advisory filters.
    #[must_use]
    pub fn is_pure_dynamic_conjunct(expr: &BoundExpression) -> bool {
        if expr.is::<DynamicComparison>() || expr.is::<DynamicExpression>() {
            return true;
        }
        if matches!(expr.as_opt::<Boolean>(), Some(BooleanOperator::And))
            && !expr.children().is_empty()
        {
            return expr.children().iter().all(Self::is_pure_dynamic_conjunct);
        }
        false
    }

    /// Mirrors `v1` `DictReader::is_safe_on_values`: returns `true` when evaluating `node` on all
    /// dictionary `values` (`0..D`) is infallible and (when `nullable_codes` is `true`) null-strict.
    #[must_use]
    pub fn is_safe_dict_values_node(node: &BoundExpression, nullable_codes: bool) -> bool {
        let Some(scalar_fn) = node.as_scalar() else {
            return true;
        };
        let signature = scalar_fn.signature();
        if nullable_codes && !signature.is_strict() {
            return false;
        }
        if signature.is_infallible() {
            return true;
        }
        if scalar_fn.is::<Cast>() && !node.children().is_empty() {
            let child = node.child(0);
            let from = child.dtype();
            let to = node.dtype();
            let null_safe = to.is_nullable() || !from.is_nullable();
            // Any in-memory Vortex string/binary value has `byte_length <= isize::MAX <= i64::MAX`,
            // so `cast(byte_length(x), i64/u64)` cannot fail on any dictionary entry even when
            // `!all_values_referenced` (e.g. DuckDB ClickBench Q27 `cast(byte_length($.URL) as i64?)`).
            let byte_len_int64_safe = child.as_opt::<ByteLength>().is_some()
                && matches!(to, DType::Primitive(PType::I64 | PType::U64, _));
            return null_safe && (cast_is_infallible_for_values(from, to) || byte_len_int64_safe);
        }
        false
    }

    /// Returns `true` when a single-column expression `col_expr` (where `root()` is the column)
    /// contains at least one negative-cost scalar function (`byte_length`, `ext_storage`, nested
    /// `get_item`), references `root()`, contains no `row_idx`, and every node in `col_expr`
    /// passes [`Self::is_safe_dict_values_node`].
    #[must_use]
    pub fn is_dict_pushable_col_expr(col_expr: &BoundExpression, nullable_codes: bool) -> bool {
        if col_expr.is_root() || col_expr.is::<Literal>() {
            return false;
        }
        let mut refs_root = false;
        let mut has_neg_cost = false;
        let mut all_safe = true;
        let _ = pre_order_visit_down(col_expr, |node: &BoundExpression| {
            if node.is_root() {
                refs_root = true;
                return Ok(TraversalOrder::Continue);
            }
            if let Some(sf) = node.as_scalar() {
                if sf.id().as_ref() == "vortex.row_idx" {
                    all_safe = false;
                    return Ok(TraversalOrder::Stop);
                }
                if !sf.is::<Literal>() && is_negative_cost(sf.id()) {
                    has_neg_cost = true;
                }
            }
            if !Self::is_safe_dict_values_node(node, nullable_codes) {
                all_safe = false;
                return Ok(TraversalOrder::Stop);
            }
            Ok(TraversalOrder::Continue)
        });
        refs_root && has_neg_cost && all_safe
    }

    fn compute_dict_pushdown_only_paths(
        emit: &Emit,
        conjuncts: &[CompiledConjunct],
    ) -> (FxHashSet<FieldPath>, FxHashSet<FieldId>) {
        let Emit::Project(proj_expr) = emit else {
            return (FxHashSet::default(), FxHashSet::default());
        };
        let Some(root_dt) = Self::find_expr_root_dtype(proj_expr) else {
            return (FxHashSet::default(), FxHashSet::default());
        };
        let mut pushable = FxHashSet::default();
        let mut non_pushable = FxHashSet::default();
        Self::collect_dict_path_usage(proj_expr, &mut pushable, &mut non_pushable);
        if pushable.is_empty() {
            return (FxHashSet::default(), FxHashSet::default());
        }
        // Exclude paths also read by multi-path residual filters.
        for conj in conjuncts {
            if conj.single_path_expr.is_none() {
                for mask in QueryMasks::referenced_field_masks(&conj.eval) {
                    match mask {
                        FieldMask::All => {
                            Self::mark_non_pushable_subtree(
                                &FieldPath::root(),
                                root_dt,
                                &mut non_pushable,
                            );
                        }
                        FieldMask::Exact(fp) | FieldMask::Prefix(fp) => {
                            let parts = fp.parts();
                            for k in 1..parts.len() {
                                non_pushable.insert(FieldPath::from(parts[..k].to_vec()));
                            }
                            if let Some(sub_dt) = Self::resolve_path_dtype(root_dt, &fp) {
                                Self::mark_non_pushable_subtree(&fp, &sub_dt, &mut non_pushable);
                            } else {
                                non_pushable.insert(fp);
                            }
                        }
                    }
                }
            }
        }
        pushable.retain(|p| !non_pushable.contains(p));
        let mut cols = FxHashSet::default();
        match root_dt {
            DType::Struct(sf, _) => {
                for fp in &pushable {
                    if let [Field::Name(name)] = fp.parts()
                        && let Some(idx) = sf.find(name)
                    {
                        cols.insert(FieldId(idx));
                    }
                }
            }
            _ => {
                if pushable.contains(&FieldPath::root()) {
                    cols.insert(FieldId(0));
                }
            }
        }
        (pushable, cols)
    }

    fn resolve_path_dtype(root_dt: &DType, path: &FieldPath) -> Option<DType> {
        let mut cur = root_dt.clone();
        for part in path.parts() {
            let Field::Name(name) = part else {
                return None;
            };
            let sf = cur.as_struct_fields_opt()?;
            let idx = sf.find(name)?;
            cur = sf.field_by_index(idx)?;
        }
        Some(cur)
    }

    fn mark_non_pushable_subtree(
        base: &FieldPath,
        dtype: &DType,
        non_pushable: &mut FxHashSet<FieldPath>,
    ) {
        non_pushable.insert(base.clone());
        if let DType::Struct(sf, _) = dtype {
            for (idx, fname) in sf.names().iter().enumerate() {
                let child_fp = base.clone().push(Field::Name(fname.clone()));
                if let Some(ft) = sf.field_by_index(idx) {
                    Self::mark_non_pushable_subtree(&child_fp, &ft, non_pushable);
                } else {
                    non_pushable.insert(child_fp);
                }
            }
        }
    }

    fn find_expr_root_dtype(expr: &BoundExpression) -> Option<&DType> {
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

    fn collect_dict_path_usage(
        node: &BoundExpression,
        pushable: &mut FxHashSet<FieldPath>,
        non_pushable: &mut FxHashSet<FieldPath>,
    ) {
        if let Some(FieldSelection::Include(fields)) = node.as_opt::<Select>()
            && node.children().len() == 1
            && let Some(base_fp) = FieldMaskOps::pure_field_path(node.child(0))
        {
            let base_parts = base_fp.parts();
            for k in 1..=base_parts.len() {
                pushable.insert(FieldPath::from(base_parts[..k].to_vec()));
            }
            let child_sf = node.child(0).dtype().as_struct_fields_opt();
            for fname in fields.iter() {
                let sub_fp = base_fp.clone().push(Field::Name(fname.clone()));
                if let Some(sf) = child_sf
                    && let Some(idx) = sf.find(fname)
                    && let Some(ft) = sf.field_by_index(idx)
                {
                    Self::mark_non_pushable_subtree(&sub_fp, &ft, non_pushable);
                } else {
                    non_pushable.insert(sub_fp);
                }
            }
            return;
        }
        if let Some((fp, col_expr)) = DictPushdownCompiler::rewrite_single_field_path(node) {
            if Self::is_dict_pushable_col_expr(&col_expr, true) {
                let parts = fp.parts();
                for k in 1..parts.len() {
                    pushable.insert(FieldPath::from(parts[..k].to_vec()));
                }
                pushable.insert(fp);
                return;
            }
            if col_expr.is_root() {
                let parts = fp.parts();
                for k in 1..parts.len() {
                    pushable.insert(FieldPath::from(parts[..k].to_vec()));
                }
                Self::mark_non_pushable_subtree(&fp, node.dtype(), non_pushable);
                return;
            }
        }
        for child in node.children() {
            Self::collect_dict_path_usage(child, pushable, non_pushable);
        }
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
        matches!(self.emit, Emit::Aggregate(_) | Emit::GroupBy { .. })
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
    ///
    /// Callers can pass `.with_skip_zone_evidence(cols.is_empty())` and
    /// `.with_zone_evidence_cols((!cols.is_empty()).then(|| Arc::new(cols)))` to skip constructing
    /// `VortexZoneSource` wrappers on unfiltered scans, unprunable predicates (e.g. `%substr%`
    /// `LIKE`), and projection-only columns.
    #[must_use]
    pub fn zone_evidence_field_ids(&self, root_dtype: &DType) -> rustc_hash::FxHashSet<FieldId> {
        let mut cols = rustc_hash::FxHashSet::default();
        for c in &self.conjuncts {
            if c.falsify_proof.is_some()
                || c.satisfy_proof.is_some()
                || c.single_path_falsify.is_some()
                || c.single_path_satisfy.is_some()
                || crate::plan::DynamicExprUpdates::new(&c.eval).is_some()
            {
                let masks = c.filter_cols.to_field_masks(root_dtype);
                for idx in crate::plan::FieldMaskOps::resolve_struct_indices(root_dtype, &masks) {
                    cols.insert(FieldId(idx));
                }
            }
        }
        if self.is_aggregate() {
            let masks = self.masks.agg_cols.to_field_masks(root_dtype);
            for idx in crate::plan::FieldMaskOps::resolve_struct_indices(root_dtype, &masks) {
                cols.insert(FieldId(idx));
            }
        }
        if self.is_group_by() {
            let masks = self.masks.project_cols.to_field_masks(root_dtype);
            for idx in crate::plan::FieldMaskOps::resolve_struct_indices(root_dtype, &masks) {
                cols.insert(FieldId(idx));
            }
        }
        if let (Emit::Unnest(spec), Some(cu)) = (&self.emit, &self.unnest)
            && cu.elem_conjuncts.iter().any(|c| {
                c.falsify_proof.is_some()
                    || c.satisfy_proof.is_some()
                    || c.single_path_falsify.is_some()
                    || c.single_path_satisfy.is_some()
                    || crate::plan::DynamicExprUpdates::new(&c.eval).is_some()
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
    /// projection, or aggregates (used by layout lowerers to compute chunk split boundaries from
    /// the actual touched columns rather than an arbitrary column prefix).
    #[must_use]
    pub fn referenced_field_ids(&self, root_dtype: &DType) -> Vec<FieldId> {
        let masks = self.masks.total_cols.to_field_masks(root_dtype);
        let mut ids: Vec<FieldId> =
            crate::plan::FieldMaskOps::resolve_struct_indices(root_dtype, &masks)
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

    fn split_conjuncts(expr: &BoundExpression) -> Vec<BoundExpression> {
        let mut raw = Vec::new();
        Self::collect_conjuncts(expr, &mut raw);
        let mut out = Vec::with_capacity(raw.len());
        for c in raw {
            Self::extract_or_common_conjuncts(&c, &mut out);
        }
        let mut deduped = Vec::with_capacity(out.len());
        for c in out {
            if !deduped.contains(&c) {
                deduped.push(c);
            }
        }
        Self::fuse_conjunctive_intervals(deduped)
    }

    /// Fuses top-level conjunctive range bounds on the same deterministic column target
    /// (e.g. `l_shipdate >= lo AND l_shipdate < hi`, `l_discount >= 0.05 AND l_discount <= 0.07`)
    /// sharing `(target, ScalarCompareMode, lit_nullability)` into a single per-column conjunct.
    ///
    /// Preserves Kleene 3VL `NULL`, float `NaN`/`±0.0` (`Ieee754` vs `TotalOrder`), `falsify` &
    /// `satisfy` zone proofs, and `single_col_expr` / `Plan::Dict` pushdown while eliminating
    /// redundant multi-step `narrow_active_rows` and intermediate `.filter(mask)` array copies.
    fn fuse_conjunctive_intervals(conjuncts: Vec<BoundExpression>) -> Vec<BoundExpression> {
        if conjuncts.len() < 2 {
            return conjuncts;
        }

        struct ConjGroup {
            key: IntervalGroupKey,
            first_pos: usize,
            count: usize,
            only_orig: Option<BoundExpression>,
            lo: Option<IntervalEndpoint>,
            hi: Option<IntervalEndpoint>,
        }

        let mut unparsed: Vec<(usize, BoundExpression)> = Vec::new();
        let mut groups: Vec<ConjGroup> = Vec::new();

        for (pos, conj) in conjuncts.into_iter().enumerate() {
            let Some((key, cand_lo, cand_hi)) = Self::parse_conjunctive_bound(&conj) else {
                unparsed.push((pos, conj));
                continue;
            };
            if let Some(g) = groups.iter_mut().find(|g| g.key == key) {
                let mode = g.key.mode;
                if let Some(lo_ep) = cand_lo {
                    g.lo = Some(match g.lo.take() {
                        Some(cur)
                            if Self::cmp_lower(&lo_ep, &cur, mode) != Some(Ordering::Greater) =>
                        {
                            cur
                        }
                        _ => lo_ep,
                    });
                }
                if let Some(hi_ep) = cand_hi {
                    g.hi = Some(match g.hi.take() {
                        Some(cur)
                            if Self::cmp_upper(&hi_ep, &cur, mode) != Some(Ordering::Less) =>
                        {
                            cur
                        }
                        _ => hi_ep,
                    });
                }
                g.count += 1;
                g.only_orig = None;
            } else {
                groups.push(ConjGroup {
                    key,
                    first_pos: pos,
                    count: 1,
                    only_orig: Some(conj),
                    lo: cand_lo,
                    hi: cand_hi,
                });
            }
        }

        let mut positioned: Vec<(usize, BoundExpression)> = unparsed;
        for g in groups {
            if g.count == 1
                && let Some(orig) = g.only_orig
            {
                positioned.push((g.first_pos, orig));
                continue;
            }
            let rebuilt = match (g.lo, g.hi) {
                (Some(lo), Some(hi)) => {
                    if Self::cmp_scalar_in_mode(&lo.scalar, &hi.scalar, g.key.mode)
                        == Some(Ordering::Equal)
                        && lo.inclusive
                        && hi.inclusive
                    {
                        bound_cmp_mode(CompareOperator::Eq, g.key.mode, g.key.target, lo.lit_expr)
                    } else {
                        let non_float_total = !g.key.target.dtype().is_float()
                            && !matches!(
                                g.key.target.dtype(),
                                DType::Extension(ext) if ext.storage_dtype().is_float()
                            )
                            && g.key.mode
                                == ScalarCompareMode::TOTAL_ORDER.for_dtype(g.key.target.dtype())
                            && g.key.lit_nullability == Nullability::NonNullable
                            && Self::is_non_empty_interval(&lo, &hi, g.key.mode);
                        let bw_opt = if non_float_total {
                            Between
                                .try_new_bound_expr(
                                    BetweenOptions {
                                        lower_strict: if lo.inclusive {
                                            StrictComparison::NonStrict
                                        } else {
                                            StrictComparison::Strict
                                        },
                                        upper_strict: if hi.inclusive {
                                            StrictComparison::NonStrict
                                        } else {
                                            StrictComparison::Strict
                                        },
                                    },
                                    [
                                        g.key.target.clone(),
                                        lo.lit_expr.clone(),
                                        hi.lit_expr.clone(),
                                    ],
                                )
                                .ok()
                        } else {
                            None
                        };
                        if let Some(bw) = bw_opt
                            && EvidenceEvaluator::compile_falsify(&bw).is_some()
                            && EvidenceEvaluator::compile_satisfy(&bw).is_some()
                        {
                            bw
                        } else {
                            let lo_op = if lo.inclusive {
                                CompareOperator::Gte
                            } else {
                                CompareOperator::Gt
                            };
                            let hi_op = if hi.inclusive {
                                CompareOperator::Lte
                            } else {
                                CompareOperator::Lt
                            };
                            let lo_cmp = bound_cmp_mode(
                                lo_op,
                                g.key.mode,
                                g.key.target.clone(),
                                lo.lit_expr,
                            );
                            let hi_cmp =
                                bound_cmp_mode(hi_op, g.key.mode, g.key.target, hi.lit_expr);
                            crate::plan::bound::and(lo_cmp, hi_cmp)
                        }
                    }
                }
                (Some(lo), None) => {
                    let lo_op = if lo.inclusive {
                        CompareOperator::Gte
                    } else {
                        CompareOperator::Gt
                    };
                    bound_cmp_mode(lo_op, g.key.mode, g.key.target, lo.lit_expr)
                }
                (None, Some(hi)) => {
                    let hi_op = if hi.inclusive {
                        CompareOperator::Lte
                    } else {
                        CompareOperator::Lt
                    };
                    bound_cmp_mode(hi_op, g.key.mode, g.key.target, hi.lit_expr)
                }
                (None, None) => continue,
            };
            positioned.push((g.first_pos, rebuilt));
        }

        positioned.sort_by_key(|(pos, _)| *pos);
        positioned.into_iter().map(|(_, e)| e).collect()
    }

    fn parse_conjunctive_bound(
        conj: &BoundExpression,
    ) -> Option<(
        IntervalGroupKey,
        Option<IntervalEndpoint>,
        Option<IntervalEndpoint>,
    )> {
        if let Some(bw_opts) = conj.as_opt::<Between>()
            && conj.children().len() == 3
        {
            let target = conj.child(0);
            if !Self::is_pure_interval_target(target) {
                return None;
            }
            let lo_lit = conj.child(1);
            let hi_lit = conj.child(2);
            let lo_sc = lo_lit.as_opt::<Literal>()?;
            let hi_sc = hi_lit.as_opt::<Literal>()?;
            if lo_sc.is_null()
                || hi_sc.is_null()
                || ZoneStats::is_nan_scalar(lo_sc)
                || ZoneStats::is_nan_scalar(hi_sc)
                || !lo_sc.dtype().eq_ignore_nullability(target.dtype())
                || !hi_sc.dtype().eq_ignore_nullability(target.dtype())
                || lo_lit.dtype().nullability() != hi_lit.dtype().nullability()
            {
                return None;
            }
            let mode = ScalarCompareMode::TOTAL_ORDER.for_dtype(target.dtype());
            let lo = IntervalEndpoint {
                scalar: lo_sc.clone(),
                lit_expr: lo_lit.clone(),
                inclusive: !bw_opts.lower_strict.is_strict(),
            };
            let hi = IntervalEndpoint {
                scalar: hi_sc.clone(),
                lit_expr: hi_lit.clone(),
                inclusive: !bw_opts.upper_strict.is_strict(),
            };
            let key = IntervalGroupKey {
                target: target.clone(),
                mode,
                lit_nullability: lo_lit.dtype().nullability(),
            };
            return Some((key, Some(lo), Some(hi)));
        }

        let opts = conj.as_opt::<Compare>()?;
        if conj.children().len() != 2 {
            return None;
        }
        let (target, op, lit_expr, lit_sc) = if !conj.child(0).is::<Literal>()
            && let Some(sc) = conj.child(1).as_opt::<Literal>()
        {
            (conj.child(0), opts.operator(), conj.child(1), sc)
        } else if !conj.child(1).is::<Literal>()
            && let Some(sc) = conj.child(0).as_opt::<Literal>()
        {
            let flipped = match opts.operator() {
                CompareOperator::Lt => CompareOperator::Gt,
                CompareOperator::Lte => CompareOperator::Gte,
                CompareOperator::Gt => CompareOperator::Lt,
                CompareOperator::Gte => CompareOperator::Lte,
                CompareOperator::Eq => CompareOperator::Eq,
                CompareOperator::NotEq => return None,
            };
            (conj.child(1), flipped, conj.child(0), sc)
        } else {
            return None;
        };

        if op == CompareOperator::NotEq
            || !Self::is_pure_interval_target(target)
            || lit_sc.is_null()
            || ZoneStats::is_nan_scalar(lit_sc)
            || !lit_sc.dtype().eq_ignore_nullability(target.dtype())
        {
            return None;
        }

        let key = IntervalGroupKey {
            target: target.clone(),
            mode: opts.compare_mode().for_dtype(target.dtype()),
            lit_nullability: lit_expr.dtype().nullability(),
        };
        let make_ep = |inclusive: bool| IntervalEndpoint {
            scalar: lit_sc.clone(),
            lit_expr: lit_expr.clone(),
            inclusive,
        };
        match op {
            CompareOperator::Gt => Some((key, Some(make_ep(false)), None)),
            CompareOperator::Gte => Some((key, Some(make_ep(true)), None)),
            CompareOperator::Lt => Some((key, None, Some(make_ep(false)))),
            CompareOperator::Lte => Some((key, None, Some(make_ep(true)))),
            CompareOperator::Eq => Some((key, Some(make_ep(true)), Some(make_ep(true)))),
            CompareOperator::NotEq => None,
        }
    }

    fn collect_conjuncts(expr: &BoundExpression, out: &mut Vec<BoundExpression>) {
        if expr.as_opt::<Boolean>() == Some(&BooleanOperator::And) && expr.children().len() == 2 {
            Self::collect_conjuncts(expr.child(0), out);
            Self::collect_conjuncts(expr.child(1), out);
        } else {
            out.push(expr.clone());
        }
    }

    fn collect_disjuncts(expr: &BoundExpression, out: &mut Vec<BoundExpression>) {
        if expr.as_opt::<Boolean>() == Some(&BooleanOperator::Or) && expr.children().len() == 2 {
            Self::collect_disjuncts(expr.child(0), out);
            Self::collect_disjuncts(expr.child(1), out);
        } else {
            out.push(expr.clone());
        }
    }

    /// Distributive Kleene 3VL common-factor extraction over `OR`-of-`AND` trees:
    /// `(c AND x) OR (c AND y) === c AND (x OR y)` holds unconditionally for all `{true, false, NULL}`
    /// whenever `c` is infallible (`DictPushdownCompiler::is_infallible_expr(c)`), unlocking
    /// single-column `Plan::Dict` pushdown and zone pruning on queries like TPC-H `Q19`!
    fn extract_or_common_conjuncts(expr: &BoundExpression, out: &mut Vec<BoundExpression>) {
        let mut branches = Vec::new();
        Self::collect_disjuncts(expr, &mut branches);
        if branches.len() < 2 {
            out.push(expr.clone());
            return;
        }

        let mut branch_sets: Vec<Vec<BoundExpression>> = Vec::with_capacity(branches.len());
        for b in &branches {
            let mut conj = Vec::new();
            Self::collect_conjuncts(b, &mut conj);
            let mut uniq = Vec::with_capacity(conj.len());
            for item in conj {
                if !uniq.contains(&item) {
                    uniq.push(item);
                }
            }
            branch_sets.push(uniq);
        }

        let common: Vec<BoundExpression> = branch_sets[0]
            .iter()
            .filter(|c| {
                DictPushdownCompiler::is_infallible_expr(c)
                    && branch_sets[1..].iter().all(|s| s.contains(c))
            })
            .cloned()
            .collect();

        if common.is_empty() {
            let (simplified, merged_any) = Self::simplify_or_intervals(branches);
            if merged_any
                && let Some(rebuilt) = simplified.into_iter().reduce(crate::plan::bound::or)
            {
                out.push(rebuilt);
            } else {
                out.push(expr.clone());
            }
            return;
        }

        for c in &common {
            out.push(c.clone());
        }

        let mut unique_rem_branches: Vec<BoundExpression> = Vec::with_capacity(branch_sets.len());
        for s_i in branch_sets {
            let rem: Vec<BoundExpression> =
                s_i.into_iter().filter(|x| !common.contains(x)).collect();
            if rem.is_empty() {
                // Kleene 3VL absorption (`c OR (c AND y) === c`): residual disjunction is absorbed!
                return;
            }
            if let Some(rebuilt) = rem.into_iter().reduce(crate::plan::bound::and)
                && !unique_rem_branches.contains(&rebuilt)
            {
                unique_rem_branches.push(rebuilt);
            }
        }

        let (unique_rem_branches, merged_any) = Self::simplify_or_intervals(unique_rem_branches);
        match unique_rem_branches.len() {
            0 => {}
            1 if merged_any => {
                if let Some(only) = unique_rem_branches.into_iter().next() {
                    out.push(only);
                }
            }
            1 => {
                let mut single_conj = Vec::new();
                Self::collect_conjuncts(&unique_rem_branches[0], &mut single_conj);
                for sc in single_conj {
                    Self::extract_or_common_conjuncts(&sc, out);
                }
            }
            _ => {
                if let Some(residual_or) = unique_rem_branches
                    .into_iter()
                    .reduce(crate::plan::bound::or)
                {
                    out.push(residual_or);
                }
            }
        }
    }

    /// Merges touching or overlapping bounded single-target intervals `[a, b] ∨ [c, d]` (`c <= b`)
    /// sharing the exact same deterministic column expression, `ScalarCompareMode`, and literal
    /// `Nullability` while strictly preserving Kleene 3VL `NULL`, float `NaN`, and `±0.0` semantics.
    fn simplify_or_intervals(branches: Vec<BoundExpression>) -> (Vec<BoundExpression>, bool) {
        if branches.len() < 2 {
            return (branches, false);
        }

        let mut unparsed: Vec<(usize, BoundExpression)> = Vec::new();
        let mut groups: Vec<(IntervalGroupKey, Vec<ParsedInterval>)> = Vec::new();

        for (pos, branch) in branches.into_iter().enumerate() {
            if let Some((key, iv)) = Self::parse_bounded_interval(&branch, pos) {
                if let Some((_, list)) = groups.iter_mut().find(|(k, _)| *k == key) {
                    list.push(iv);
                } else {
                    groups.push((key, vec![iv]));
                }
            } else {
                unparsed.push((pos, branch));
            }
        }

        let mut merged_any = false;
        let mut positioned_out: Vec<(usize, BoundExpression)> = unparsed;

        for (key, mut ivs) in groups {
            if ivs.len() < 2 {
                for iv in ivs {
                    positioned_out.push((iv.first_pos, iv.orig_expr));
                }
                continue;
            }

            ivs.sort_by(|a, b| {
                Self::cmp_lower(&a.lo, &b.lo, key.mode)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| {
                        Self::cmp_upper(&a.hi, &b.hi, key.mode).unwrap_or(Ordering::Equal)
                    })
                    .then_with(|| a.first_pos.cmp(&b.first_pos))
            });

            let mut swept: Vec<ParsedInterval> = Vec::with_capacity(ivs.len());
            for next in ivs {
                if let Some(cur) = swept.last_mut() {
                    let touches_or_overlaps =
                        match Self::cmp_scalar_in_mode(&next.lo.scalar, &cur.hi.scalar, key.mode) {
                            Some(Ordering::Less) => true,
                            Some(Ordering::Equal) => cur.hi.inclusive || next.lo.inclusive,
                            _ => false,
                        };
                    if touches_or_overlaps {
                        if Self::cmp_upper(&next.hi, &cur.hi, key.mode) == Some(Ordering::Greater) {
                            cur.hi = next.hi;
                        }
                        cur.first_pos = cur.first_pos.min(next.first_pos);
                        cur.merged_count += next.merged_count;
                        merged_any = true;
                        continue;
                    }
                }
                swept.push(next);
            }

            for iv in swept {
                if iv.merged_count == 1 {
                    positioned_out.push((iv.first_pos, iv.orig_expr));
                } else {
                    let rebuilt =
                        if Self::cmp_scalar_in_mode(&iv.lo.scalar, &iv.hi.scalar, key.mode)
                            == Some(Ordering::Equal)
                            && iv.lo.inclusive
                            && iv.hi.inclusive
                        {
                            bound_cmp_mode(
                                CompareOperator::Eq,
                                key.mode,
                                key.target.clone(),
                                iv.lo.lit_expr,
                            )
                        } else {
                            let lo_op = if iv.lo.inclusive {
                                CompareOperator::Gte
                            } else {
                                CompareOperator::Gt
                            };
                            let hi_op = if iv.hi.inclusive {
                                CompareOperator::Lte
                            } else {
                                CompareOperator::Lt
                            };
                            let lo_cmp =
                                bound_cmp_mode(lo_op, key.mode, key.target.clone(), iv.lo.lit_expr);
                            let hi_cmp =
                                bound_cmp_mode(hi_op, key.mode, key.target.clone(), iv.hi.lit_expr);
                            crate::plan::bound::and(lo_cmp, hi_cmp)
                        };
                    positioned_out.push((iv.first_pos, rebuilt));
                }
            }
        }

        positioned_out.sort_by_key(|(pos, _)| *pos);
        let out = positioned_out.into_iter().map(|(_, e)| e).collect();
        (out, merged_any)
    }

    fn parse_bounded_interval(
        branch: &BoundExpression,
        pos: usize,
    ) -> Option<(IntervalGroupKey, ParsedInterval)> {
        if let Some(bw_opts) = branch.as_opt::<Between>()
            && branch.children().len() == 3
        {
            let target = branch.child(0);
            if !Self::is_pure_interval_target(target) {
                return None;
            }
            let lo_lit = branch.child(1);
            let hi_lit = branch.child(2);
            let lo_sc = lo_lit.as_opt::<Literal>()?;
            let hi_sc = hi_lit.as_opt::<Literal>()?;
            if lo_sc.is_null()
                || hi_sc.is_null()
                || ZoneStats::is_nan_scalar(lo_sc)
                || ZoneStats::is_nan_scalar(hi_sc)
                || !lo_sc.dtype().eq_ignore_nullability(target.dtype())
                || !hi_sc.dtype().eq_ignore_nullability(target.dtype())
                || lo_lit.dtype().nullability() != hi_lit.dtype().nullability()
            {
                return None;
            }
            let mode = ScalarCompareMode::TOTAL_ORDER.for_dtype(target.dtype());
            let lo = IntervalEndpoint {
                scalar: lo_sc.clone(),
                lit_expr: lo_lit.clone(),
                inclusive: !bw_opts.lower_strict.is_strict(),
            };
            let hi = IntervalEndpoint {
                scalar: hi_sc.clone(),
                lit_expr: hi_lit.clone(),
                inclusive: !bw_opts.upper_strict.is_strict(),
            };
            if !Self::is_non_empty_interval(&lo, &hi, mode) {
                return None;
            }
            let key = IntervalGroupKey {
                target: target.clone(),
                mode,
                lit_nullability: lo_lit.dtype().nullability(),
            };
            return Some((
                key,
                ParsedInterval {
                    lo,
                    hi,
                    orig_expr: branch.clone(),
                    first_pos: pos,
                    merged_count: 1,
                },
            ));
        }

        let mut atoms = Vec::new();
        Self::collect_conjuncts(branch, &mut atoms);
        let mut group_key: Option<IntervalGroupKey> = None;
        let mut lo: Option<IntervalEndpoint> = None;
        let mut hi: Option<IntervalEndpoint> = None;

        for atom in &atoms {
            let opts = atom.as_opt::<Compare>()?;
            if atom.children().len() != 2 {
                return None;
            }
            let (target, op, lit_expr, lit_sc) = if !atom.child(0).is::<Literal>()
                && let Some(sc) = atom.child(1).as_opt::<Literal>()
            {
                (atom.child(0), opts.operator(), atom.child(1), sc)
            } else if !atom.child(1).is::<Literal>()
                && let Some(sc) = atom.child(0).as_opt::<Literal>()
            {
                let flipped = match opts.operator() {
                    CompareOperator::Lt => CompareOperator::Gt,
                    CompareOperator::Lte => CompareOperator::Gte,
                    CompareOperator::Gt => CompareOperator::Lt,
                    CompareOperator::Gte => CompareOperator::Lte,
                    CompareOperator::Eq => CompareOperator::Eq,
                    CompareOperator::NotEq => return None,
                };
                (atom.child(1), flipped, atom.child(0), sc)
            } else {
                return None;
            };

            if op == CompareOperator::NotEq
                || !Self::is_pure_interval_target(target)
                || lit_sc.is_null()
                || ZoneStats::is_nan_scalar(lit_sc)
                || !lit_sc.dtype().eq_ignore_nullability(target.dtype())
            {
                return None;
            }

            let key = IntervalGroupKey {
                target: target.clone(),
                mode: opts.compare_mode().for_dtype(target.dtype()),
                lit_nullability: lit_expr.dtype().nullability(),
            };
            match &group_key {
                Some(existing) if *existing != key => return None,
                None => group_key = Some(key),
                Some(_) => {}
            }
            let mode = opts.compare_mode().for_dtype(target.dtype());

            let make_ep = |inclusive: bool| IntervalEndpoint {
                scalar: lit_sc.clone(),
                lit_expr: lit_expr.clone(),
                inclusive,
            };
            match op {
                CompareOperator::Gt | CompareOperator::Gte => {
                    let cand = make_ep(op == CompareOperator::Gte);
                    lo = Some(match lo {
                        Some(cur)
                            if Self::cmp_lower(&cand, &cur, mode) != Some(Ordering::Greater) =>
                        {
                            cur
                        }
                        _ => cand,
                    });
                }
                CompareOperator::Lt | CompareOperator::Lte => {
                    let cand = make_ep(op == CompareOperator::Lte);
                    hi = Some(match hi {
                        Some(cur) if Self::cmp_upper(&cand, &cur, mode) != Some(Ordering::Less) => {
                            cur
                        }
                        _ => cand,
                    });
                }
                CompareOperator::Eq => {
                    let cand_lo = make_ep(true);
                    let cand_hi = make_ep(true);
                    lo = Some(match lo {
                        Some(cur)
                            if Self::cmp_lower(&cand_lo, &cur, mode) != Some(Ordering::Greater) =>
                        {
                            cur
                        }
                        _ => cand_lo,
                    });
                    hi = Some(match hi {
                        Some(cur)
                            if Self::cmp_upper(&cand_hi, &cur, mode) != Some(Ordering::Less) =>
                        {
                            cur
                        }
                        _ => cand_hi,
                    });
                }
                CompareOperator::NotEq => return None,
            }
        }

        let (key, lo, hi) = (group_key?, lo?, hi?);
        if !Self::is_non_empty_interval(&lo, &hi, key.mode) {
            return None;
        }
        Some((
            key,
            ParsedInterval {
                lo,
                hi,
                orig_expr: branch.clone(),
                first_pos: pos,
                merged_count: 1,
            },
        ))
    }

    fn is_pure_interval_target(expr: &BoundExpression) -> bool {
        let leaf_ok = match expr.dtype() {
            DType::Bool(_)
            | DType::Primitive(..)
            | DType::Decimal(..)
            | DType::Utf8(_)
            | DType::Binary(_)
            | DType::FixedSizeBinary(..) => true,
            DType::Extension(ext) => match ext.storage_dtype() {
                DType::Primitive(pt, _) => !pt.is_float(),
                DType::Bool(_)
                | DType::Decimal(..)
                | DType::Utf8(_)
                | DType::Binary(_)
                | DType::FixedSizeBinary(..) => true,
                _ => false,
            },
            _ => false,
        };
        leaf_ok && Self::is_pure_column_or_cast(expr)
    }

    fn is_pure_column_or_cast(node: &BoundExpression) -> bool {
        if node.is_root() {
            return true;
        }
        if node.is::<GetItem>() && node.children().len() == 1 {
            return Self::is_pure_column_or_cast(node.child(0));
        }
        if node.is::<Cast>() && node.children().len() == 1 {
            let from = node.child(0).dtype();
            let to = node.dtype();
            let null_safe = to.is_nullable() || !from.is_nullable();
            return null_safe
                && cast_is_infallible_for_values(from, to)
                && Self::is_pure_column_or_cast(node.child(0));
        }
        false
    }

    fn is_zero_float_scalar(s: &Scalar) -> bool {
        let Some(prim) = s.as_primitive_opt() else {
            return false;
        };
        match prim.pvalue() {
            Some(PValue::F16(v)) => v.to_f32() == 0.0,
            Some(PValue::F32(v)) => v == 0.0,
            Some(PValue::F64(v)) => v == 0.0,
            _ => false,
        }
    }

    fn cmp_scalar_in_mode(a: &Scalar, b: &Scalar, mode: ScalarCompareMode) -> Option<Ordering> {
        if a.dtype().is_float()
            && mode.float_order() != FloatOrder::TotalOrder
            && Self::is_zero_float_scalar(a)
            && Self::is_zero_float_scalar(b)
        {
            return Some(Ordering::Equal);
        }
        a.partial_cmp(b)
    }

    fn cmp_lower(
        a: &IntervalEndpoint,
        b: &IntervalEndpoint,
        mode: ScalarCompareMode,
    ) -> Option<Ordering> {
        Some(
            match Self::cmp_scalar_in_mode(&a.scalar, &b.scalar, mode)? {
                Ordering::Equal => match (a.inclusive, b.inclusive) {
                    (true, false) => Ordering::Less,
                    (false, true) => Ordering::Greater,
                    _ => Ordering::Equal,
                },
                ord => ord,
            },
        )
    }

    fn cmp_upper(
        a: &IntervalEndpoint,
        b: &IntervalEndpoint,
        mode: ScalarCompareMode,
    ) -> Option<Ordering> {
        Some(
            match Self::cmp_scalar_in_mode(&a.scalar, &b.scalar, mode)? {
                Ordering::Equal => match (a.inclusive, b.inclusive) {
                    (false, true) => Ordering::Less,
                    (true, false) => Ordering::Greater,
                    _ => Ordering::Equal,
                },
                ord => ord,
            },
        )
    }

    fn is_non_empty_interval(
        lo: &IntervalEndpoint,
        hi: &IntervalEndpoint,
        mode: ScalarCompareMode,
    ) -> bool {
        match Self::cmp_scalar_in_mode(&lo.scalar, &hi.scalar, mode) {
            Some(Ordering::Less) => true,
            Some(Ordering::Equal) => lo.inclusive && hi.inclusive,
            _ => false,
        }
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

#[derive(Clone, Debug, PartialEq, Eq)]
struct IntervalGroupKey {
    target: BoundExpression,
    mode: ScalarCompareMode,
    lit_nullability: Nullability,
}

#[derive(Clone, Debug)]
struct IntervalEndpoint {
    scalar: Scalar,
    lit_expr: BoundExpression,
    inclusive: bool,
}

#[derive(Clone, Debug)]
struct ParsedInterval {
    lo: IntervalEndpoint,
    hi: IntervalEndpoint,
    orig_expr: BoundExpression,
    first_pos: usize,
    merged_count: usize,
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::bool::BoolArrayExt;
    use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray};
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_array::validity::Validity;
    use vortex_array::{ArrayRef, IntoArray};
    use vortex_error::VortexResult;
    use vortex_expr::ArrayExprExt;

    use crate::compile::EvidenceEvaluator;
    use crate::plan::{
        ColMask, CompareOperator, FieldId, FloatOrder, ScalarCompareMode, and, col,
        compare_with_mode, gt_eq, lit, lt_eq, or,
    };

    use super::Blueprint;

    fn eval_tri_bool(
        arr: &ArrayRef,
        expr: &vortex_array::expr::BoundExpression,
    ) -> VortexResult<Vec<Option<bool>>> {
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let b = arr
            .clone()
            .apply_bound(expr)?
            .execute::<BoolArray>(&mut ctx)?;
        let mut out = Vec::with_capacity(b.len());
        for i in 0..b.len() {
            if b.is_valid(i, &mut ctx)? {
                out.push(Some(b.to_bit_buffer().value(i)));
            } else {
                out.push(None);
            }
        }
        Ok(out)
    }

    #[test]
    fn touching_and_overlapping_intervals_collapse_with_exact_3vl_nan_and_zero_parity()
    -> VortexResult<()> {
        let st_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["qty", "other"]),
                vec![
                    DType::Primitive(PType::F64, Nullability::Nullable),
                    DType::Primitive(PType::F64, Nullability::Nullable),
                ],
            ),
            Nullability::NonNullable,
        );

        // 1. Q19 residual `[1, 11] ∨ [10, 20] ∨ [20, 30]` under IEEE-754 float order -> single `[1, 30]`!
        let ieee = ScalarCompareMode::new(FloatOrder::Ieee754);
        let mk_iv = |lo: f64, lo_op: CompareOperator, hi: f64, hi_op: CompareOperator, mode| {
            and(
                compare_with_mode(lo_op, mode, col("qty"), lit(lo)),
                compare_with_mode(hi_op, mode, col("qty"), lit(hi)),
            )
        };
        let q19_or = or(
            or(
                mk_iv(1.0, CompareOperator::Gte, 11.0, CompareOperator::Lte, ieee),
                mk_iv(10.0, CompareOperator::Gte, 20.0, CompareOperator::Lte, ieee),
            ),
            mk_iv(20.0, CompareOperator::Gte, 30.0, CompareOperator::Lte, ieee),
        )
        .bind(&st_dt)?;

        let bp = Blueprint::compile(
            &st_dt,
            Some(q19_or.clone()),
            ColMask::from_indices(vec![FieldId(0)]),
        )?;
        assert_eq!(bp.conjuncts.len(), 1);
        assert!(
            bp.conjuncts[0].falsify_proof.is_some(),
            "Collapsed [1, 30] interval must compile a static ZoneStats falsify proof!"
        );
        assert!(bp.conjuncts[0].satisfy_proof.is_some());

        let probe_vals = vec![
            None,
            Some(f64::NAN),
            Some(-f64::NAN),
            Some(f64::NEG_INFINITY),
            Some(-0.0),
            Some(0.0),
            Some(0.999),
            Some(1.0),
            Some(10.0),
            Some(11.0),
            Some(20.0),
            Some(30.0),
            Some(30.001),
            Some(f64::INFINITY),
        ];
        let n = probe_vals.len();
        let batch = StructArray::try_new(
            FieldNames::from(["qty", "other"]),
            vec![
                PrimitiveArray::from_option_iter(probe_vals.clone()).into_array(),
                PrimitiveArray::from_option_iter(probe_vals).into_array(),
            ],
            n,
            Validity::NonNullable,
        )?
        .into_array();

        assert_eq!(
            eval_tri_bool(&batch, &bp.conjuncts[0].eval)?,
            eval_tri_bool(&batch, &q19_or)?,
        );

        // 2. Open hole `[1, 10) ∨ (10, 20]` MUST NOT merge across `10.0`!
        let open_hole = or(
            mk_iv(1.0, CompareOperator::Gte, 10.0, CompareOperator::Lt, ieee),
            mk_iv(10.0, CompareOperator::Gt, 20.0, CompareOperator::Lte, ieee),
        )
        .bind(&st_dt)?;
        let bp_hole = Blueprint::compile(&st_dt, Some(open_hole.clone()), ColMask::all())?;
        assert_eq!(
            eval_tri_bool(&batch, &bp_hole.conjuncts[0].eval)?,
            eval_tri_bool(&batch, &open_hole)?,
        );

        // 3. Signed zero: under `TotalOrder`, `[-1.0, -0.0)` and `[+0.0, 1.0]` exclude `-0.0` and MUST NOT merge;
        //    under `ZerosEqual`, `[-1.0, -0.0]` and `[+0.0, 1.0]` touch at `±0.0` and merge with exact parity!
        let total = ScalarCompareMode::TOTAL_ORDER;
        let zeros_eq = ScalarCompareMode::new(FloatOrder::ZerosEqual);
        let signed_total = or(
            mk_iv(-1.0, CompareOperator::Gte, -0.0, CompareOperator::Lt, total),
            mk_iv(0.0, CompareOperator::Gte, 1.0, CompareOperator::Lte, total),
        )
        .bind(&st_dt)?;
        let bp_total = Blueprint::compile(&st_dt, Some(signed_total.clone()), ColMask::all())?;
        assert_eq!(
            eval_tri_bool(&batch, &bp_total.conjuncts[0].eval)?,
            eval_tri_bool(&batch, &signed_total)?,
        );

        let signed_zeq = or(
            mk_iv(
                -1.0,
                CompareOperator::Gte,
                -0.0,
                CompareOperator::Lte,
                zeros_eq,
            ),
            mk_iv(
                0.0,
                CompareOperator::Gte,
                1.0,
                CompareOperator::Lte,
                zeros_eq,
            ),
        )
        .bind(&st_dt)?;
        let bp_zeq = Blueprint::compile(&st_dt, Some(signed_zeq.clone()), ColMask::all())?;
        assert_eq!(
            eval_tri_bool(&batch, &bp_zeq.conjuncts[0].eval)?,
            eval_tri_bool(&batch, &signed_zeq)?,
        );

        // 4. Different columns or different `CompareMode`s MUST NOT merge!
        let diff_col = or(
            and(gt_eq(col("qty"), lit(1.0)), lt_eq(col("qty"), lit(11.0))),
            and(
                gt_eq(col("other"), lit(10.0)),
                lt_eq(col("other"), lit(20.0)),
            ),
        )
        .bind(&st_dt)?;
        let bp_diff_col = Blueprint::compile(&st_dt, Some(diff_col.clone()), ColMask::all())?;
        assert_eq!(bp_diff_col.conjuncts[0].eval, diff_col);

        let diff_mode = or(
            mk_iv(1.0, CompareOperator::Gte, 11.0, CompareOperator::Lte, ieee),
            mk_iv(
                10.0,
                CompareOperator::Gte,
                20.0,
                CompareOperator::Lte,
                total,
            ),
        )
        .bind(&st_dt)?;
        let bp_diff_mode = Blueprint::compile(&st_dt, Some(diff_mode.clone()), ColMask::all())?;
        assert_eq!(bp_diff_mode.conjuncts[0].eval, diff_mode);

        Ok(())
    }

    #[test]
    fn fuses_same_column_conjunctive_ranges_q6_and_3vl_float_date_parity() -> VortexResult<()> {
        use vortex_array::scalar::Scalar;
        use vortex_buffer::buffer;
        use vortex_expr::and_collect;

        let st_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["l_shipdate", "l_discount", "l_quantity"]),
                vec![
                    DType::Primitive(PType::I32, Nullability::Nullable),
                    DType::Primitive(PType::F64, Nullability::Nullable),
                    DType::Primitive(PType::F64, Nullability::Nullable),
                ],
            ),
            Nullability::NonNullable,
        );

        let ieee = ScalarCompareMode::new(FloatOrder::Ieee754);
        let total = ScalarCompareMode::TOTAL_ORDER;
        let lo_date = Scalar::primitive(8766_i32, Nullability::Nullable);
        let hi_date = Scalar::primitive(9131_i32, Nullability::Nullable);

        let q6_filter = and_collect([
            compare_with_mode(CompareOperator::Gte, total, col("l_shipdate"), lit(lo_date)),
            compare_with_mode(CompareOperator::Lt, total, col("l_shipdate"), lit(hi_date)),
            compare_with_mode(
                CompareOperator::Gte,
                ieee,
                col("l_discount"),
                lit(Scalar::primitive(0.05_f64, Nullability::NonNullable)),
            ),
            compare_with_mode(
                CompareOperator::Lte,
                ieee,
                col("l_discount"),
                lit(Scalar::primitive(0.07_f64, Nullability::NonNullable)),
            ),
            compare_with_mode(
                CompareOperator::Lt,
                ieee,
                col("l_quantity"),
                lit(Scalar::primitive(24.0_f64, Nullability::NonNullable)),
            ),
        ])
        .expect("non-empty conjuncts")
        .bind(&st_dt)?;

        let bp = Blueprint::compile(&st_dt, Some(q6_filter.clone()), ColMask::all())?;
        // 5 input bounds fuse into 3 per-column conjuncts (`l_shipdate`, `l_discount`, `l_quantity`)!
        assert_eq!(bp.conjuncts.len(), 3);
        for c in &bp.conjuncts {
            assert!(c.single_col_expr.is_some());
            assert!(c.falsify_proof.is_some());
            assert!(c.satisfy_proof.is_some());
        }

        // Verify Kleene 3VL (`NULL`), `NaN`, `±0.0`, and boundary parity against unfused conjunction!
        let ship_arr = PrimitiveArray::new(
            buffer![8765_i32, 8766, 9000, 9131, 8800, 8800, 8800],
            Validity::from_iter([true, true, true, true, false, true, true]),
        )
        .into_array();
        let disc_arr = PrimitiveArray::new(
            buffer![0.06_f64, 0.05, 0.07, 0.06, 0.06, f64::NAN, -0.0],
            Validity::from_iter([true, true, true, true, true, true, false]),
        )
        .into_array();
        let qty_arr = PrimitiveArray::new(
            buffer![10.0_f64, 23.9, 24.0, 10.0, 10.0, 10.0, 10.0],
            Validity::AllValid,
        )
        .into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["l_shipdate", "l_discount", "l_quantity"]),
            vec![ship_arr, disc_arr, qty_arr],
            7,
            Validity::NonNullable,
        )?
        .into_array();

        let fused_all = bp
            .conjuncts
            .iter()
            .map(|c| c.eval.clone())
            .reduce(crate::plan::bound::and)
            .expect("3 conjuncts");
        assert_eq!(
            eval_tri_bool(&batch, &fused_all)?,
            eval_tri_bool(&batch, &q6_filter)?
        );

        // Non-nullable integer/date bounds emit Vortex `Between` directly while IEEE-754 floats stay `Binary(And)`.
        let nonnull_ship = and_collect([
            compare_with_mode(
                CompareOperator::Gte,
                total,
                col("l_shipdate"),
                lit(Scalar::primitive(8766_i32, Nullability::NonNullable)),
            ),
            compare_with_mode(
                CompareOperator::Lt,
                total,
                col("l_shipdate"),
                lit(Scalar::primitive(9131_i32, Nullability::NonNullable)),
            ),
        ])
        .expect("2 bounds")
        .bind(&st_dt)?;
        let bp_between = Blueprint::compile(&st_dt, Some(nonnull_ship.clone()), ColMask::all())?;
        assert_eq!(bp_between.conjuncts.len(), 1);
        assert!(bp_between.conjuncts[0].eval.is::<super::Between>());
        assert!(!bp.conjuncts[1].eval.is::<super::Between>());
        assert_eq!(
            eval_tri_bool(&batch, &bp_between.conjuncts[0].eval)?,
            eval_tri_bool(&batch, &nonnull_ship)?
        );

        Ok(())
    }
}
