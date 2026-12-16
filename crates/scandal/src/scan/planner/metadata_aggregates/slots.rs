//! An aggregate owes one contribution per selected row. A successful
//! reduction transfers states to exactly one consumer. Only the remaining
//! row obligations may be copied into child subtrees.

use std::borrow::Cow;
use std::sync::Arc;

use vortex_array::scalar::Scalar;

use super::ZoneAggregateCoverage;
use super::projections::{AggregateProjection, ProjectionLayout};
use crate::compile::ScanMasks;
use crate::compile::program::PartialMergeStrategy;
use crate::kernel::zone_set::ZoneSet;
use crate::plan::{AggRequest, ColumnSelection, Plan, RowSet, RowSpan};

/// The ordinary case has no overrides. Inside a split demand, None inherits
/// the current selection. An empty set means a whole-slot answer, which
/// remains valid even if an unopened file has only an estimated extent.
#[derive(Clone, Debug, Default)]
pub(crate) struct ResidualAggregateRows(Option<Arc<Vec<Option<RowSet>>>>);

impl ResidualAggregateRows {
    pub(in crate::scan) fn uses_common_selection(&self) -> bool {
        self.0.is_none()
    }

    pub(in crate::scan) fn outstanding(&self, slot: usize) -> bool {
        !self
            .0
            .as_ref()
            .and_then(|slots| slots[slot].as_ref())
            .is_some_and(RowSet::is_empty)
    }

    /// A residual subset cannot be answered by a summary covering every row.
    pub(in crate::scan) fn needs_whole(&self, slot: usize) -> bool {
        self.0.as_ref().is_none_or(|slots| slots[slot].is_none())
    }

    pub(in crate::scan) fn consume_whole(&mut self, slot: usize, count: usize) {
        let rows = self.0.get_or_insert_with(|| Arc::new(vec![None; count]));
        Arc::make_mut(rows)[slot] = Some(RowSet::empty());
    }

    pub(in crate::scan) fn descend(&mut self, span: RowSpan) {
        let Some(slots) = &mut self.0 else { return };
        if slots.iter().flatten().all(RowSet::is_empty) {
            return;
        }
        for rows in Arc::make_mut(slots).iter_mut().flatten() {
            *rows = span.selection_to_local(rows);
        }
    }

    fn rows(&self, slot: usize, active: &RowSet) -> RowSet {
        self.0
            .as_ref()
            .and_then(|a| a[slot].as_ref())
            .map_or_else(|| active.clone(), |rows| rows.intersect(active))
    }
}

/// Keep format responses aligned with output slots even when a parent
/// already answered a subset. The common case borrows the compiled slice.
pub(in crate::scan) struct MeasureRequests<'a> {
    pub(in crate::scan) requests: Cow<'a, [AggRequest]>,
    slots: Vec<usize>,
}

impl<'a> MeasureRequests<'a> {
    pub(in crate::scan) fn select(
        requests: &'a [AggRequest],
        eligible: impl Fn(usize) -> bool,
    ) -> Self {
        let Some(skip) = (0..requests.len()).find(|&slot| !eligible(slot)) else {
            return Self {
                requests: Cow::Borrowed(requests),
                slots: Vec::new(),
            };
        };
        let slots: Vec<_> = (0..skip)
            .chain((skip + 1..requests.len()).filter(|&slot| eligible(slot)))
            .collect();
        let requests = Cow::Owned(slots.iter().map(|&slot| requests[slot].clone()).collect());
        Self { requests, slots }
    }

    pub(in crate::scan) fn slots(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.requests.len()).map(|i| self.slots.get(i).copied().unwrap_or(i))
    }
}

/// Move-only staging for a subtree or a terminal batch. No states are shared
/// with a split or stolen child. Projection groups are built only for a
/// terminal batch that still needs physical inputs.
#[derive(Debug)]
pub(crate) struct AggregateInputs {
    pub(in crate::scan) partials: Vec<Vec<Scalar>>,
    pub(in crate::scan) remaining: Vec<RowSet>,
    pub(in crate::scan) projections: Vec<AggregateProjection>,
    pub(in crate::scan) columns: ColumnSelection,
}

impl AggregateInputs {
    pub(in crate::scan) fn new(
        slot_count: usize,
        demand: &ResidualAggregateRows,
        active: &RowSet,
    ) -> Self {
        Self {
            partials: vec![Vec::new(); slot_count],
            remaining: (0..slot_count).map(|i| demand.rows(i, active)).collect(),
            projections: Vec::new(),
            columns: ColumnSelection::from_indices(Vec::new()),
        }
    }

    pub(in crate::scan) fn count(&mut self, slot: usize) {
        let rows = std::mem::take(&mut self.remaining[slot]);
        if !rows.is_empty() {
            self.partials[slot].push(Scalar::from(rows.len()));
        }
    }

    /// A state is indivisible. A child zone crossing even one already
    /// consumed row cannot replace its remaining rows. Never reorder a
    /// checked or order-sensitive aggregate without a separate proof.
    pub(in crate::scan) fn offer(
        &mut self,
        slot: usize,
        coverage: &ZoneAggregateCoverage,
        column: Vec<Option<Scalar>>,
        merge_strategy: PartialMergeStrategy,
    ) {
        if merge_strategy == PartialMergeStrategy::NeedsProof {
            return;
        }
        let selected = coverage.eligible_zones();
        let remaining = &self.remaining[slot];
        if remaining.is_empty()
            || column.len() != selected.selected_count()
            || column.iter().all(Option::is_none)
        {
            return;
        }
        let all = remaining.len() == coverage.rows.len();
        let allowed = (!all).then(|| ZoneSet::whole(coverage.bounds(), remaining));
        let consumed_zones: Vec<_> = selected
            .ordinals()
            .zip(&column)
            .map(|(zone, value)| {
                value.is_some() && allowed.as_ref().is_none_or(|set| set.contains(zone))
            })
            .collect();
        if !consumed_zones.contains(&true) {
            return;
        }
        let residual_rows = coverage.residual_rows(&consumed_zones);
        let residual_rows = if all {
            residual_rows
        } else {
            remaining.intersect(&residual_rows)
        };
        if merge_strategy != PartialMergeStrategy::Reorderable && !residual_rows.is_empty() {
            return;
        }
        self.remaining[slot] = residual_rows;
        self.partials[slot].extend(
            column
                .into_iter()
                .zip(consumed_zones)
                .filter_map(|(value, ok)| value.filter(|_| ok)),
        );
    }

    pub(in crate::scan) fn complete(&self) -> bool {
        self.remaining.iter().all(RowSet::is_empty)
    }

    pub(in crate::scan) fn changed(&self) -> bool {
        self.partials.iter().any(|states| !states.is_empty())
    }

    /// A row is still owed if any measure needs its input.
    pub(in crate::scan) fn residual_rows(&self, active: &RowSet) -> RowSet {
        if self.remaining.iter().any(|rows| rows.len() == active.len()) {
            active.clone()
        } else {
            self.remaining
                .iter()
                .fold(RowSet::empty(), |acc, rows| acc.union(rows))
        }
    }

    /// Descend on the union. If all slots agree, a single ordinary row
    /// selection once again expresses every obligation.
    pub(in crate::scan) fn split(
        self,
        active: &RowSet,
        demand: &mut ResidualAggregateRows,
    ) -> RowSet {
        let union = self.residual_rows(active);
        demand.0 = self
            .remaining
            .iter()
            .any(|rows| rows.len() != union.len())
            .then(|| {
                Arc::new(
                    self.remaining
                        .into_iter()
                        .map(|rows| (rows.len() != union.len()).then_some(rows))
                        .collect(),
                )
            });
        union
    }

    pub(in crate::scan) fn plan(
        mut self,
        requests: &[AggRequest],
        plan: &Plan,
        active: &RowSet,
        shared_batch: impl FnOnce(&ColumnSelection) -> bool,
    ) -> Box<Self> {
        let dtype = plan.dtype();
        self.columns = ScanMasks::aggregate_columns(
            requests
                .iter()
                .zip(&self.remaining)
                .filter_map(|(req, rows)| (!rows.is_empty()).then_some(req)),
            dtype,
        );
        let split = self
            .remaining
            .iter()
            .any(|rows| !rows.is_empty() && rows.len() != active.len());
        let layout = if !split || shared_batch(&self.columns) {
            ProjectionLayout::Shared
        } else {
            ProjectionLayout::resolve(plan, &self.columns)
        };
        self.projections =
            AggregateProjection::plan(requests, &self.remaining, dtype, active, layout);
        Box::new(self)
    }
}
