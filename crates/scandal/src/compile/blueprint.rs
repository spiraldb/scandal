//! Immutable `Blueprint` produced by Stage 1 compilation over open `BoundExpression`s.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_error::VortexResult;
use vortex_expr::ScalarFnExprExt;
use vortex_expr::traversal::{NodeExt, Transformed};
use vortex_functions::select::{FieldSelection, Select};

use crate::plan::{AggRequest, ColMask, Emit, FieldId, FieldMask, FieldPath, SlotId};

use super::dict_pushdown::DictPushdownCompiler;
use super::evidence::EvidenceEvaluator;
use super::mask::QueryMasks;
use super::stats_expr::CompiledConjunct;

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

/// Immutable compiled query blueprint produced by Stage 1 compilation.
#[derive(Clone, Debug, PartialEq)]
pub struct Blueprint {
    raw_filter: Option<BoundExpression>,
    pub conjuncts: Vec<CompiledConjunct>,
    pub masks: QueryMasks,
    pub emit: Emit,
    /// Deterministic ordered table of interned [`FieldPath`]s (`SlotId(0..slots.len())`).
    pub slots: Arc<[FieldPath]>,
    slot_by_path: FxHashMap<FieldPath, SlotId>,
    slot_by_field_id: FxHashMap<FieldId, SlotId>,
    /// `Some(col)` iff `emit` is `Emit::Aggregate` where ALL aggregates are `Min`/`Max` on the
    /// exact same top-level `col` (enabling single-column extremal self-pruning).
    pub extremal_self_prune_col: Option<FieldId>,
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
        Ok(Self::compile_emit_inner(filter, emit, Some(project_masks)))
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
        Self::compile_emit_inner(filter, emit, None)
    }

    fn compile_emit_inner(
        filter: Option<BoundExpression>,
        emit: Emit,
        explicit_project_masks: Option<&[FieldMask]>,
    ) -> Self {
        let emit = Self::normalize_emit(emit);
        let raw_conjuncts: Vec<BoundExpression> = match &filter {
            Some(f) => Self::split_conjuncts(f),
            None => Vec::new(),
        };
        let masks = QueryMasks::compute_for_emit_with_explicit_masks(
            &raw_conjuncts,
            &emit,
            explicit_project_masks,
        );
        let extremal_self_prune_col = match &emit {
            Emit::Project(_) => None,
            Emit::Aggregate(reqs) => Self::compute_extremal_self_prune_col(reqs),
        };

        let mut slots_vec: Vec<FieldPath> = Vec::new();
        let mut slot_by_path: FxHashMap<FieldPath, SlotId> = FxHashMap::default();
        for col_mask in [&masks.project_cols, &masks.agg_cols] {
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

        let conjuncts = raw_conjuncts
            .into_iter()
            .zip(masks.filter_cols.iter().cloned())
            .map(|(eval, filter_cols)| {
                let falsify_proof = EvidenceEvaluator::compile_falsify(&eval);
                let satisfy_proof = EvidenceEvaluator::compile_satisfy(&eval);
                let dict_pushdown = DictPushdownCompiler::check(&eval);
                let single_col_expr = DictPushdownCompiler::rewrite_single_column(&eval);
                let (single_col_falsify, single_col_satisfy) = match &single_col_expr {
                    Some((_, col_expr)) => (
                        EvidenceEvaluator::compile_falsify(col_expr),
                        EvidenceEvaluator::compile_satisfy(col_expr),
                    ),
                    None => (None, None),
                };
                CompiledConjunct {
                    eval,
                    falsify_proof,
                    satisfy_proof,
                    filter_cols,
                    dict_pushdown,
                    single_col_expr,
                    single_col_falsify,
                    single_col_satisfy,
                }
            })
            .collect();

        Self {
            raw_filter: filter,
            conjuncts,
            masks,
            emit,
            slots: Arc::from(slots_vec),
            slot_by_path,
            slot_by_field_id,
            extremal_self_prune_col,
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
    }

    /// Returns a copy of this `Blueprint` re-compiled for `emit` while preserving `self.raw_filter`.
    #[must_use]
    pub fn with_emit(&self, emit: Emit) -> Self {
        Self::compile_emit(self.raw_filter.clone(), emit)
    }

    /// Returns `true` iff `self.emit` is [`Emit::Aggregate`].
    #[inline]
    #[must_use]
    pub const fn is_aggregate(&self) -> bool {
        matches!(self.emit, Emit::Aggregate(_))
    }

    /// Returns the projection [`BoundExpression`] when `self.emit` is [`Emit::Project`].
    #[inline]
    #[must_use]
    pub const fn projection(&self) -> Option<&BoundExpression> {
        match &self.emit {
            Emit::Project(expr) => Some(expr),
            Emit::Aggregate(_) => None,
        }
    }

    /// Returns the slice of [`AggRequest`]s when `self.emit` is [`Emit::Aggregate`], or `&[]` for `Emit::Project`.
    #[inline]
    #[must_use]
    pub fn aggregates(&self) -> &[AggRequest] {
        match &self.emit {
            Emit::Project(_) => &[],
            Emit::Aggregate(reqs) => reqs,
        }
    }

    /// Looks up the dense [`SlotId`] assigned to an explicit [`FieldPath`], if interned.
    #[must_use]
    pub fn slot_for_path(&self, path: &FieldPath) -> Option<SlotId> {
        self.slot_by_path.get(path).copied()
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
        let Emit::Project(proj) = emit else {
            return emit;
        };
        let normalized = proj
            .clone()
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
            .map_or(proj, Transformed::into_inner);
        Emit::Project(normalized)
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
        deduped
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
            out.push(expr.clone());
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

        match unique_rem_branches.len() {
            0 => {}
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
