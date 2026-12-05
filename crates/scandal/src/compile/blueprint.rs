//! Immutable `Blueprint` / `CompiledQuery` produced by Stage 1 compilation.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;

use crate::plan::{AggRequest, ColMask, Emit, FieldId, FieldMask, FieldPath, SlotId};

use super::conjunct::{ConjunctSplitter, PredicateExpr};
use super::mask::QueryMasks;
use super::stats_expr::{CompiledConjunct, FalsifyExpr, SatisfyExpr};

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

/// Immutable compiled query blueprint produced by Stage 1 (`QueryPlan::compile`).
#[derive(Clone, Debug, PartialEq)]
pub struct Blueprint {
    raw_filter: Option<PredicateExpr>,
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
    /// Compiles a filter predicate and `ColMask` projection into an immutable `Blueprint` (`Emit::Project`).
    #[must_use]
    pub fn compile(filter: Option<&PredicateExpr>, project_cols: ColMask) -> Self {
        let emit = match project_cols.field_masks() {
            Some(fms) => Emit::Project(fms.to_vec()),
            None => Emit::Project(vec![FieldMask::All]),
        };
        Self::build_internal(filter, project_cols, emit)
    }

    /// Compiles a filter predicate and explicit nested [`FieldMask`]s into a `Blueprint` (`Emit::Project`).
    #[must_use]
    pub fn compile_masks(filter: Option<&PredicateExpr>, project_masks: Vec<FieldMask>) -> Self {
        let proj = ColMask::from_masks(project_masks.clone());
        Self::build_internal(filter, proj, Emit::Project(project_masks))
    }

    /// Compiles a filter predicate and open [`AggRequest`]s into a `Blueprint` (`Emit::Aggregate`).
    #[must_use]
    pub fn compile_aggregates(filter: Option<&PredicateExpr>, aggregates: Vec<AggRequest>) -> Self {
        Self::compile_emit(filter, Emit::Aggregate(aggregates))
    }

    /// Compiles a filter predicate and mutually exclusive [`Emit`] (`Project` or `Aggregate`) into a `Blueprint`.
    #[must_use]
    pub fn compile_emit(filter: Option<&PredicateExpr>, emit: Emit) -> Self {
        let proj = match &emit {
            Emit::Project(masks) => ColMask::from_masks(masks.clone()),
            Emit::Aggregate(_) => ColMask::from_indices(Vec::new()),
        };
        Self::build_internal(filter, proj, emit)
    }

    /// Returns a copy of this `Blueprint` re-compiled for `emit` while preserving the original filter.
    #[must_use]
    pub fn with_emit(&self, emit: Emit) -> Self {
        Self::compile_emit(self.raw_filter.as_ref(), emit)
    }

    /// Returns `true` iff `self.emit` is [`Emit::Aggregate`].
    #[inline]
    #[must_use]
    pub const fn is_aggregate(&self) -> bool {
        matches!(self.emit, Emit::Aggregate(_))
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

    fn build_internal(filter: Option<&PredicateExpr>, project_cols: ColMask, emit: Emit) -> Self {
        let raw_conjuncts = ConjunctSplitter::split(filter);
        let masks = QueryMasks::compute_for_emit(&raw_conjuncts, project_cols, &emit);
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
            .map(|(eval, filter_cols)| CompiledConjunct {
                falsify: FalsifyExpr::compile(&eval),
                satisfy: SatisfyExpr::compile(&eval),
                eval,
                filter_cols,
            })
            .collect();

        Self {
            raw_filter: filter.cloned(),
            conjuncts,
            masks,
            emit,
            slots: Arc::from(slots_vec),
            slot_by_path,
            slot_by_field_id,
            extremal_self_prune_col,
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
