//! Immutable `ScanProgram` produced by Stage 1 compilation over open `BoundExpression`s.

mod dict_projection;
pub(crate) use dict_projection::DictProjectionNode;
mod dynamic;
pub mod eq_set;
mod intervals;
#[cfg(test)]
mod membership_scaling;
mod partials;
pub(crate) use partials::PartialMergeStrategy;
mod residual;
pub(crate) use residual::ResidualConjuncts;
#[cfg(test)]
mod tests;

pub use eq_set::EqSet;

use std::fmt;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::ScalarFnExprExt;
use vortex_expr::traversal::{NodeExt, Transformed};
use vortex_functions::select::{FieldSelection, Select};
use vortex_session::VortexSession;

use crate::plan::{
    AggRequest, BoundFieldExt, ColumnSelection, DynamicExprUpdates, Emit, Field, FieldMask,
    FieldOrdinal, FieldPath, FieldSource, SlotId, UnnestSpec,
};

use super::dict_pushdown::DictPushdownCompiler;
use super::evidence::EvidenceEvaluator;
use super::mask::{ScanMasks, UnnestMaskSplit, apply_bound_rebound};
use super::stats_expr::{CompiledConjunct, CompiledSubStructExpr};
use partials::AggregatePartialPolicy;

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
pub(crate) struct CompiledUnnest {
    pub masks: UnnestMaskSplit,
    pub elem_conjuncts: Vec<CompiledConjunct>,
    updates: SharedDynamicUpdates,
}

impl CompiledUnnest {
    /// Separate from row-predicate slots. A new element generation invalidates
    /// layout hints but never discharges a row predicate.
    pub(crate) fn updates(&self) -> impl Iterator<Item = &DynamicExprUpdates> {
        self.updates.0.iter().flatten()
    }
}

/// Immutable compiled request program produced by Stage 1 compilation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScanProgram {
    pub(crate) conjuncts: Vec<CompiledConjunct>,
    pub(crate) masks: ScanMasks,
    pub(crate) emit: Arc<Emit>,
    /// Aligned with aggregate requests, independent of interned field paths.
    partials: Box<[AggregatePartialPolicy]>,
    /// Precompiled element conjuncts and mask split when `self.emit` is [`Emit::Unnest`].
    pub(crate) unnest: Option<Arc<CompiledUnnest>>,
    /// Precompiled dict-pushdown lookup tree when `self.emit` is [`Emit::Project`].
    dict_projection: Option<DictProjectionNode>,
    /// `true` iff scalar `Emit::Aggregate` has at least one non-root pure-field aggregate
    /// that can potentially be answered by field-level `Plan::Zoned` metadata.
    has_pure_field_aggregates: bool,
    /// `true` iff grouped `Emit::Aggregate` has a single non-float static pure-field key
    /// and all non-row-count measures are pure-field paths eligible for metadata groups.
    has_metadata_groups: bool,
    /// Top-level field ordinals referenced by pure-field aggregates / metadata groups.
    metadata_agg_top_cols: SmallVec<[FieldOrdinal; 4]>,
    /// `true` if any pure-field aggregate / group key uses a nested (`parts.len() > 1`) or
    /// unresolved path that requires inspecting nested plans rather than top-level ordinals.
    metadata_agg_has_nested: bool,
    /// Deterministic ordered table of interned [`FieldPath`]s (`SlotId(0..slots.len())`).
    pub(crate) slots: Arc<[FieldPath]>,
    slot_by_path: FxHashMap<FieldPath, SlotId>,
    slot_by_field_id: FxHashMap<FieldOrdinal, SlotId>,
    /// Inverse of flat filter masks. A nested path or whole-root predicate
    /// needs layout-specific matching, so leave that case unindexed.
    field_consumers: Option<FxHashMap<FieldOrdinal, SmallVec<[usize; 1]>>>,
    /// `Some(col)` for a scalar aggregate where all measures are `Min`/`Max` on the
    /// exact same top-level `col` (enabling single-column extremal self-pruning).
    pub(crate) extremal_self_prune_col: Option<FieldOrdinal>,
    /// Scan-shared monotonic `DynamicExprUpdates` trackers aligned 1-to-1 with `self.conjuncts`
    /// so lazily-spawned workers observe the exact same `dyn_gen` as existing workers.
    dyn_updates: SharedDynamicUpdates,
}

impl ScanProgram {
    /// Compiles an optional bound filter predicate and a `ColumnSelection` projection against `root_dtype`
    /// into an immutable `ScanProgram` (`Emit::Project(BoundExpression)`).
    #[cfg(test)]
    pub fn compile(
        root_dtype: &DType,
        filter: Option<BoundExpression>,
        project_cols: ColumnSelection,
    ) -> VortexResult<Self> {
        Self::compile_columns(root_dtype, filter, project_cols, None)
    }

    pub(crate) fn compile_columns(
        root_dtype: &DType,
        filter: Option<BoundExpression>,
        project_cols: ColumnSelection,
        session: Option<&VortexSession>,
    ) -> VortexResult<Self> {
        let projection = project_cols.bind(root_dtype)?;
        Ok(Self::compile_emit_inner(
            filter,
            None,
            projection.emit()?,
            Some(projection.masks()),
            session,
        ))
    }

    #[cfg(test)]
    /// Compiles an optional bound filter predicate with full-row projection (`root()`) against `root_dtype`.
    #[must_use]
    pub fn project_all(root_dtype: &DType, filter: Option<BoundExpression>) -> Self {
        Self::compile_emit(filter, Emit::project_all(root_dtype))
    }

    /// Compiles an optional bound filter predicate and an already-bound projection `BoundExpression`
    /// (`Emit::Project`).
    #[must_use]
    #[cfg(test)]
    pub fn compile_project(filter: Option<BoundExpression>, project: BoundExpression) -> Self {
        Self::compile_emit(filter, Emit::Project(project))
    }

    /// Compiles an optional bound filter predicate and explicit nested [`FieldMask`]s against `root_dtype`.
    pub fn compile_masks(
        root_dtype: &DType,
        filter: Option<BoundExpression>,
        project_masks: &[FieldMask],
        session: Option<&VortexSession>,
    ) -> VortexResult<Self> {
        Self::compile_columns(
            root_dtype,
            filter,
            ColumnSelection::from(project_masks),
            session,
        )
    }

    /// Compiles an optional bound filter predicate and open [`AggRequest`]s into a `ScanProgram` (`Emit::Aggregate`).
    #[must_use]
    #[cfg(test)]
    pub fn compile_aggregates(
        filter: Option<BoundExpression>,
        aggregates: Vec<AggRequest>,
    ) -> Self {
        Self::compile_emit(filter, Emit::scalar_aggregate(aggregates))
    }

    /// Compiles an optional bound filter predicate and the requested output.
    #[must_use]
    pub fn compile_emit(filter: Option<BoundExpression>, emit: Emit) -> Self {
        Self::compile_emit_inner(filter, None, emit, None, None)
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
        Self::compile_emit_inner(filter, None, emit, None, Some(session))
    }

    pub(crate) fn compile_with_advisory_filter(
        required: Option<BoundExpression>,
        advisory: Option<BoundExpression>,
        emit: Emit,
        session: &VortexSession,
    ) -> Self {
        Self::compile_emit_inner(required, advisory, emit, None, Some(session))
    }

    fn compile_emit_inner(
        required: Option<BoundExpression>,
        advisory: Option<BoundExpression>,
        emit: Emit,
        explicit_project_masks: Option<&[FieldMask]>,
        session: Option<&VortexSession>,
    ) -> Self {
        let emit = Self::normalize_emit(emit);
        let (raw_conjuncts, required_count) =
            Self::split_conjuncts(required.as_ref(), advisory.as_ref());
        let masks = ScanMasks::compute_for_emit_with_explicit_masks(
            &raw_conjuncts,
            &emit,
            explicit_project_masks,
        );
        let extremal_self_prune_col = if emit.is_scalar_aggregate() {
            Self::compute_extremal_self_prune_col(emit.aggregates())
        } else {
            None
        };

        let mut slots_vec: Vec<FieldPath> = Vec::new();
        let mut slot_by_path: FxHashMap<FieldPath, SlotId> = FxHashMap::default();
        for column_selection in std::iter::once(&masks.output_cols).chain(masks.filter_cols.iter())
        {
            if let Some(fms) = column_selection.field_masks() {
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
        let mut slot_by_field_id: FxHashMap<FieldOrdinal, SlotId> = FxHashMap::default();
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

        let conjuncts: Vec<CompiledConjunct> = raw_conjuncts
            .into_iter()
            .zip(masks.filter_cols.iter().cloned())
            .enumerate()
            .map(|(index, (eval, filter_cols))| {
                let mut conjunct =
                    Self::compile_single_conjunct(eval, filter_cols, session, &mut exec_ctx);
                conjunct.advisory = index >= required_count && matches!(emit, Emit::Project(_));
                conjunct
            })
            .collect();
        let field_consumers = if conjuncts.len() > 1 {
            let mut consumers = FxHashMap::<FieldOrdinal, SmallVec<[usize; 1]>>::default();
            masks
                .filter_cols
                .iter()
                .enumerate()
                .try_for_each(|(idx, cols)| {
                    for &id in cols.indices()? {
                        consumers.entry(id).or_default().push(idx);
                    }
                    Some(())
                })
                .map(|()| consumers)
        } else {
            None
        };
        let dyn_updates = SharedDynamicUpdates(
            conjuncts
                .iter()
                .map(|c| DynamicExprUpdates::new(&c.eval))
                .collect(),
        );

        let unnest = match &emit {
            Emit::Unnest(spec) => {
                let split = ScanMasks::split_unnest_masks(spec);
                let mut elem_conjuncts = Vec::new();
                if let Some(ef) = &spec.element_filter {
                    let (raw_elem, _) = Self::split_conjuncts(Some(ef), None);
                    let elem_masks_q = ScanMasks::compute_for_emit(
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
                }
                Some(Arc::new(CompiledUnnest {
                    masks: split,
                    updates: SharedDynamicUpdates(
                        spec.element_filter
                            .iter()
                            .chain(&spec.post_filter)
                            .chain([&spec.projection])
                            .map(DynamicExprUpdates::new)
                            .collect(),
                    ),
                    elem_conjuncts,
                }))
            }
            Emit::Project(_) | Emit::Aggregate { .. } => None,
        };

        let partials = AggregatePartialPolicy::compile(&emit);
        let dict_projection = match &emit {
            Emit::Project(proj) => Some(DictProjectionNode::compile(proj)),
            Emit::Aggregate { .. } | Emit::Unnest(_) => None,
        };
        let (
            has_pure_field_aggregates,
            has_metadata_groups,
            metadata_agg_top_cols,
            metadata_agg_has_nested,
        ) = Self::compile_metadata_aggregate_hints(&emit, &partials);

        Self {
            partials,
            conjuncts,
            masks,
            emit: Arc::new(emit),
            unnest,
            dict_projection,
            has_pure_field_aggregates,
            has_metadata_groups,
            metadata_agg_top_cols,
            metadata_agg_has_nested,
            slots: Arc::from(slots_vec),
            slot_by_path,
            slot_by_field_id,
            field_consumers,
            extremal_self_prune_col,
            dyn_updates,
        }
    }

    fn compile_metadata_aggregate_hints(
        emit: &Emit,
        partials: &[AggregatePartialPolicy],
    ) -> (bool, bool, SmallVec<[FieldOrdinal; 4]>, bool) {
        let Emit::Aggregate {
            keys,
            measures: aggregates,
        } = emit
        else {
            return (false, false, SmallVec::new(), false);
        };
        let root_dt = ScanMasks::aggregate_root_dtype(emit);
        let root_sf = root_dt.and_then(DType::as_struct_fields_opt);
        let mut top_cols = SmallVec::<[FieldOrdinal; 4]>::new();
        let mut has_nested = false;
        let mut record_path = |path: &FieldPath| {
            if path.parts().len() == 1
                && let Field::Name(name) = &path.parts()[0]
                && let Some(sf) = root_sf
                && let Some(idx) = sf.find(name)
            {
                let ord = FieldOrdinal(idx);
                if !top_cols.contains(&ord) {
                    top_cols.push(ord);
                }
            } else {
                has_nested = true;
            }
        };

        if keys.is_empty() {
            let mut any_pure = false;
            for (slot, req) in aggregates.iter().enumerate() {
                if partials.get(slot).is_some_and(|p| !p.is_stable_input()) {
                    continue;
                }
                if let Some(path) = req.pure_field_path().filter(|p| !p.is_root()) {
                    any_pure = true;
                    record_path(&path);
                }
            }
            (any_pure, false, top_cols, has_nested)
        } else {
            let [key] = keys.as_slice() else {
                return (false, false, SmallVec::new(), false);
            };
            if key.dtype().is_float()
                || DynamicExprUpdates::new(key).is_some()
                || partials.iter().any(|p| !p.is_stable_input())
            {
                return (false, false, SmallVec::new(), false);
            }
            let Some(key_path) = key.pure_field_path().filter(|p| !p.is_root()) else {
                return (false, false, SmallVec::new(), false);
            };
            record_path(&key_path);
            for req in aggregates {
                if req.is_row_count() {
                    continue;
                }
                let Some(path) = req.pure_field_path().filter(|p| !p.is_root()) else {
                    return (false, false, SmallVec::new(), false);
                };
                record_path(&path);
            }
            (false, true, top_cols, has_nested)
        }
    }

    pub(crate) fn compile_single_conjunct(
        eval: BoundExpression,
        filter_cols: ColumnSelection,
        session: Option<&VortexSession>,
        exec_ctx: &mut ExecutionCtx,
    ) -> CompiledConjunct {
        let compile_falsify = |expr: &BoundExpression| {
            let raw = match session {
                Some(s) => EvidenceEvaluator::compile_falsify_with_session(expr, s),
                None => EvidenceEvaluator::compile_falsify(expr),
            };
            raw.and_then(|p| {
                super::evidence::CompiledProof::compile(p)
                    .ok()
                    .map(Arc::new)
            })
        };
        let compile_satisfy = |expr: &BoundExpression| {
            let raw = match session {
                Some(s) => EvidenceEvaluator::compile_satisfy_with_session(expr, s),
                None => EvidenceEvaluator::compile_satisfy(expr),
            };
            raw.and_then(|p| {
                super::evidence::CompiledProof::compile(p)
                    .ok()
                    .map(Arc::new)
            })
        };

        let eval = super::membership::prepare_membership(eval);
        let is_dynamic = DynamicExprUpdates::new(&eval).is_some();
        let snap = if is_dynamic {
            Self::snapshot_dynamic_expr(&eval)
        } else {
            eval.clone()
        };
        let falsify_proof = compile_falsify(&snap);
        let satisfy_proof = (!is_dynamic).then(|| compile_satisfy(&eval)).flatten();

        let single_col_expr = DictPushdownCompiler::rewrite_single_column(&eval);
        let dict_pushdown = DictPushdownCompiler::check_rewrite(single_col_expr.as_ref(), true);
        let dict_pushdown_non_nullable =
            DictPushdownCompiler::check_rewrite(single_col_expr.as_ref(), false);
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
        let dict_pushdown_path =
            DictPushdownCompiler::check_rewrite(single_path_expr.as_ref(), true);
        let dict_pushdown_path_non_nullable =
            DictPushdownCompiler::check_rewrite(single_path_expr.as_ref(), false);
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

        let eq_set = EqSet::extract(&eval);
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
            dict_pushdown_non_nullable,
            dict_pushdown_path,
            dict_pushdown_path_non_nullable,
            single_col_expr,
            single_col_falsify,
            single_col_satisfy,
            single_path_expr,
            single_path_falsify,
            single_path_satisfy,
            single_path_null_can_satisfy,
            advisory: false,
            eq_set,
            is_infallible,
            sub_struct_expr,
        }
    }

    fn compile_sub_struct_expr(
        eval: &BoundExpression,
        filter_cols: &ColumnSelection,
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
        match self.emit() {
            Emit::Project(proj) => Self::find_expr_root_dtype(proj),
            Emit::Aggregate { .. } => ScanMasks::aggregate_root_dtype(self.emit()),
            Emit::Unnest(spec) => None.or_else(|| {
                spec.post_filter
                    .as_ref()
                    .and_then(Self::find_expr_root_dtype)
            }),
        }
    }

    /// Batch type under default delivery. Scalar aggregates retain state on workers.
    #[must_use]
    pub fn expected_output_dtype(&self) -> Option<DType> {
        match self.emit() {
            Emit::Project(proj) => Some(proj.dtype().clone()),
            Emit::Unnest(spec) => Some(spec.projection.dtype().clone()),
            Emit::Aggregate {
                keys,
                measures: aggs,
            } if !keys.is_empty() => {
                let names = crate::scan::group_by::group_by_field_names(keys.len(), aggs.len());
                let mut fields = Vec::with_capacity(keys.len() + aggs.len());
                for k in keys {
                    fields.push(k.dtype().clone());
                }
                for req in aggs {
                    fields.push(req.partial_dtype()?);
                }
                Some(DType::Struct(
                    vortex_array::dtype::StructFields::new(names, fields),
                    vortex_array::dtype::Nullability::NonNullable,
                ))
            }
            Emit::Aggregate { .. } => None,
        }
    }

    pub(super) fn find_expr_root_dtype(expr: &BoundExpression) -> Option<&DType> {
        ScanMasks::find_root_in_expr(expr)
    }

    /// Returns the shared monotonic `DynamicExprUpdates` trackers aligned 1-to-1 with `conjuncts`.
    #[inline]
    #[must_use]
    pub fn dyn_updates(&self) -> &Arc<[Option<DynamicExprUpdates>]> {
        &self.dyn_updates.0
    }

    /// Compiled predicates in the same order as the filter masks.
    #[must_use]
    pub const fn conjuncts(&self) -> &[CompiledConjunct] {
        self.conjuncts.as_slice()
    }

    /// Column requirements derived from the filter and output.
    #[must_use]
    pub const fn masks(&self) -> &ScanMasks {
        &self.masks
    }

    /// Normalized output expression or reduction.
    #[must_use]
    pub fn emit(&self) -> &Emit {
        &self.emit
    }

    /// Whether this request aggregates rows, with or without grouping keys.
    #[must_use]
    pub fn is_aggregate(&self) -> bool {
        self.emit.is_aggregate()
    }

    /// Whether this request has a single global group.
    #[must_use]
    pub fn is_scalar_aggregate(&self) -> bool {
        self.emit.is_scalar_aggregate()
    }

    /// Whether this request emits states per observed key.
    #[must_use]
    pub fn is_grouped_aggregate(&self) -> bool {
        self.emit.is_grouped_aggregate()
    }

    /// Returns `true` iff `self.emit` is [`Emit::Unnest`].
    #[inline]
    #[must_use]
    pub fn is_unnest(&self) -> bool {
        matches!(self.emit(), Emit::Unnest(_))
    }

    /// Returns the [`UnnestSpec`] when `self.emit` is [`Emit::Unnest`].
    #[inline]
    #[must_use]
    pub fn unnest_spec(&self) -> Option<&UnnestSpec> {
        match self.emit() {
            Emit::Unnest(spec) => Some(spec.as_ref()),
            Emit::Project(_) | Emit::Aggregate { .. } => None,
        }
    }

    /// Returns the precompiled [`CompiledUnnest`] when `self.emit` is [`Emit::Unnest`].
    #[inline]
    #[must_use]
    pub fn compiled_unnest(&self) -> Option<&CompiledUnnest> {
        self.unnest.as_deref()
    }

    /// Returns a cheap `Arc` clone of the precompiled [`CompiledUnnest`] when `self.emit` is [`Emit::Unnest`].
    #[inline]
    #[must_use]
    pub fn compiled_unnest_arc(&self) -> Option<Arc<CompiledUnnest>> {
        self.unnest.clone()
    }

    /// Returns the precompiled dict-pushdown projection table when `self.emit` is [`Emit::Project`].
    #[inline]
    #[must_use]
    pub(crate) fn dict_projection(&self) -> Option<&DictProjectionNode> {
        self.dict_projection.as_ref()
    }

    /// Whether this scalar aggregate program has any pure-field measures eligible for
    /// field-level `Plan::Zoned` metadata aggregation.
    #[inline]
    #[must_use]
    pub const fn has_pure_field_aggregates(&self) -> bool {
        self.has_pure_field_aggregates
    }

    /// Whether this grouped aggregate program is eligible for field-level `Plan::Zoned`
    /// constant-key metadata grouping.
    #[inline]
    #[must_use]
    pub const fn has_metadata_groups(&self) -> bool {
        self.has_metadata_groups
    }

    /// Synchronous fast check for whether `fields` can possibly answer any field-level
    /// metadata aggregate or metadata group. Returns `false` when no candidate field is
    /// a resident `Plan::Zoned` (or deferred/nested), allowing `start_project_phase` to
    /// bypass `start_field_aggregates` without spawning a boxed `NodeTask` / `FormatJob`.
    #[must_use]
    pub(crate) fn may_use_field_aggregates(&self, fields: &dyn FieldSource, grouped: bool) -> bool {
        let eligible = if grouped {
            self.has_metadata_groups()
        } else {
            self.has_pure_field_aggregates()
        };
        if !eligible {
            return false;
        }
        if self.metadata_agg_has_nested {
            return true;
        }
        if grouped {
            // Metadata groups require ALL referenced fields to share a common zone partition.
            // If any resident top-level field has no zone partition, metadata groups cannot run.
            !self.metadata_agg_top_cols.is_empty()
                && self.metadata_agg_top_cols.iter().all(|&ord| {
                    fields
                        .resident_field_plan(ord)
                        .is_none_or(|p| p.zone_partition().is_some())
                })
        } else {
            self.metadata_agg_top_cols.iter().any(|&ord| {
                fields
                    .resident_field_plan(ord)
                    .is_none_or(|p| p.zone_partition().is_some())
            })
        }
    }

    /// Measures for either aggregate shape, in slot order.
    #[must_use]
    pub fn aggregates(&self) -> &[AggRequest] {
        self.emit.aggregates()
    }

    /// Grouping expressions and measures for keyed output only.
    #[must_use]
    pub fn group_by(&self) -> Option<(&[BoundExpression], &[AggRequest])> {
        self.emit.group_by()
    }

    /// Looks up the dense [`SlotId`] assigned to an explicit [`FieldPath`], if interned.
    #[must_use]
    pub fn slot_for_path(&self, path: &FieldPath) -> Option<SlotId> {
        self.slot_by_path.get(path).copied()
    }

    /// Returns a collision-free [`SlotId`] for top-level `field_ordinal` (used by `ColumnCache`).
    #[must_use]
    pub fn slot_for_field_ordinal(&self, field_ordinal: FieldOrdinal) -> SlotId {
        self.slot_by_field_id
            .get(&field_ordinal)
            .copied()
            .unwrap_or_else(|| {
                SlotId(
                    self.slots
                        .len()
                        .saturating_add(self.slot_by_field_id.len())
                        .saturating_add(field_ordinal.0),
                )
            })
    }

    /// Inverse of slot_for_field_ordinal. Nested slots have their own paths.
    pub(crate) fn field_for_slot(&self, slot: SlotId) -> Option<FieldOrdinal> {
        let index = slot.0.checked_sub(self.slots.len())?;
        let field = self
            .masks
            .total_cols
            .indices()
            .and_then(|fields| fields.get(index).copied())
            .unwrap_or_else(|| FieldOrdinal(index - self.slot_by_field_id.len()));
        debug_assert_eq!(self.slot_for_field_ordinal(field), slot);
        Some(field)
    }

    pub(crate) fn field_consumers(&self, id: FieldOrdinal) -> Option<&[usize]> {
        let consumers = self.field_consumers.as_ref()?;
        Some(consumers.get(&id).map_or(&[], SmallVec::as_slice))
    }

    /// Normalizes `Select(Exclude)` into `Select(Include)` so `decode_morsel` can decode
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
            other @ Emit::Aggregate { .. } => other,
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

    fn compute_extremal_self_prune_col(aggregates: &[AggRequest]) -> Option<FieldOrdinal> {
        if aggregates.is_empty() {
            return None;
        }
        let mut target: Option<FieldOrdinal> = None;
        for req in aggregates {
            if !(req.func().is::<Min>() || req.func().is::<Max>()) {
                return None;
            }
            let col = req.top_field_ordinal()?;
            match target {
                Some(existing) if existing != col => return None,
                None => target = Some(col),
                Some(_) => {}
            }
        }
        target
    }
}
