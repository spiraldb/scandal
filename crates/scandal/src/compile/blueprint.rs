//! Immutable `Blueprint` / `CompiledQuery` produced by Stage 1 compilation.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;

use crate::plan::{ColMask, FieldId, FieldMask, FieldPath, SlotId};

use super::conjunct::{ConjunctSplitter, PredicateExpr};
use super::fn_props::AggregateFnProperties;
use super::mask::QueryMasks;
use super::stats_expr::{CompiledConjunct, FalsifyExpr, SatisfyExpr};

/// Overflow handling for `AggKind::Sum` (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SumOverflow {
    Checked,
    Wrapping,
    Saturating,
}

/// Empty-input behavior for `AggKind::Sum` (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SumEmpty {
    Null,
    Zero,
}

/// NaN policy for `AggKind::Sum` (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SumNanPolicy {
    Propagate,
    Skip,
}

/// Float ordering for `MIN`/`MAX` aggregates (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AggFloatOrder {
    SkipNaN,
    TotalOrderNaNHigh,
}

/// Parameterized aggregate specification for Stage 1 compilation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AggKind {
    CountStar,
    Sum {
        col: FieldId,
        accum_type: DType,
        overflow: SumOverflow,
        empty: SumEmpty,
        nan_policy: SumNanPolicy,
    },
    Min {
        col: FieldId,
        order: AggFloatOrder,
    },
    Max {
        col: FieldId,
        order: AggFloatOrder,
    },
    First {
        col: FieldId,
    },
    Last {
        col: FieldId,
    },
    GroupBy {
        key_cols: Vec<FieldId>,
        aggs: Vec<AggKind>,
    },
    /// Host-defined aggregate governed by [`AggregateFnProperties`].
    Custom {
        func: Arc<dyn AggregateFnProperties>,
        col: FieldId,
    },
}

/// Immutable compiled query blueprint produced by Stage 1 (`QueryPlan::compile`).
#[derive(Clone, Debug, PartialEq)]
pub struct Blueprint {
    pub conjuncts: Vec<CompiledConjunct>,
    pub masks: QueryMasks,
    pub aggregates: Vec<AggKind>,
    /// Deterministic ordered table of interned [`FieldPath`]s (`SlotId(0..slots.len())`).
    pub slots: Arc<[FieldPath]>,
    slot_by_path: FxHashMap<FieldPath, SlotId>,
    slot_by_field_id: FxHashMap<FieldId, SlotId>,
    /// `Some(col)` iff ALL aggregates are `Min`/`Max` on the exact same `col`
    /// (enabling single-column extremal self-pruning).
    pub extremal_self_prune_col: Option<FieldId>,
}

impl Blueprint {
    /// Compiles a filter predicate, projection mask, and aggregates into an immutable `Blueprint`.
    #[must_use]
    pub fn compile(
        filter: Option<&PredicateExpr>,
        project_cols: ColMask,
        aggregates: Vec<AggKind>,
    ) -> Self {
        let raw_conjuncts = ConjunctSplitter::split(filter);
        let masks = QueryMasks::compute(&raw_conjuncts, project_cols, &aggregates);
        let extremal_self_prune_col = Self::compute_extremal_self_prune_col(&aggregates);

        let mut slots_vec: Vec<FieldPath> = Vec::new();
        let mut slot_by_path: FxHashMap<FieldPath, SlotId> = FxHashMap::default();
        if let Some(fms) = masks.project_cols.field_masks() {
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
            conjuncts,
            masks,
            aggregates,
            slots: Arc::from(slots_vec),
            slot_by_path,
            slot_by_field_id,
            extremal_self_prune_col,
        }
    }

    /// Compiles a filter predicate, explicit nested [`FieldMask`]s, and aggregates into a `Blueprint`.
    #[must_use]
    pub fn compile_masks(
        filter: Option<&PredicateExpr>,
        project_masks: Vec<FieldMask>,
        aggregates: Vec<AggKind>,
    ) -> Self {
        Self::compile(filter, ColMask::from_masks(project_masks), aggregates)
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

    fn compute_extremal_self_prune_col(aggregates: &[AggKind]) -> Option<FieldId> {
        if aggregates.is_empty() {
            return None;
        }
        let mut target: Option<FieldId> = None;
        for agg in aggregates {
            let col = match agg {
                AggKind::Min { col, .. } | AggKind::Max { col, .. } => *col,
                _ => return None,
            };
            match target {
                Some(existing) if existing != col => return None,
                None => target = Some(col),
                Some(_) => {}
            }
        }
        target
    }
}
