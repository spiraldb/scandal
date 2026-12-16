//! Physical spans and masks in segment-local coordinates.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail};

use crate::format::ExpansionRequest;
use crate::kernel::RowSet;
use crate::plan::{DeleteSource, PartitionSequence, Plan, RowRestriction, RowSpan};
use crate::split::window::{WindowedDeleteSource, WindowedPlan};

use super::SplitterStats;
use super::frontier::FrontierSlot;

#[derive(Clone, Debug)]
pub(super) struct PlanSegment {
    pub(super) root_row_range: Range<u64>,
    pub(super) plan: Arc<Plan>,
    pub(super) pending_deletes: Option<Arc<dyn DeleteSource>>,
    pub(super) deleted: Option<RowSet>,
    pub(super) restriction: Option<RowRestriction>,
    pub(super) estimated_live_rows: u64,
}

impl PlanSegment {
    pub(super) fn lazy_demand(
        &self,
        lazy: &dyn crate::plan::LazyNode,
        request: &Arc<ExpansionRequest>,
    ) -> Option<Arc<ExpansionRequest>> {
        if crate::operator::scan::Cardinality::of_node(lazy)
            == crate::operator::scan::Cardinality::Exact(0)
        {
            return None;
        }
        let bound = if self.has_restrictions() {
            Arc::new(request.for_window(lazy.dtype()))
        } else {
            Arc::clone(request)
        };
        (lazy.prune(&bound.demand_for(lazy.dtype())) != crate::plan::PruneDecision::CannotMatch)
            .then_some(bound)
    }
    pub(super) fn split_virtual_runs(
        self,
        ideal_split_rows: u64,
        target_splits: usize,
        next: &mut Vec<FrontierSlot>,
    ) -> VortexResult<()> {
        // Cut a large virtual sequence at physical child boundaries. The
        // resulting windows still resolve their descriptors on demand.
        let runs = usize::try_from(self.estimated_live_rows.div_ceil(ideal_split_rows))
            .unwrap_or(target_splits);
        let global = RowSpan::new(self.root_row_range);
        for (plan, rows) in self.plan.split_runs(runs, None)? {
            if rows.is_empty() {
                continue;
            }
            next.push(FrontierSlot::Ready(PlanSegment {
                root_row_range: global.range_to_parent(rows.clone()),
                estimated_live_rows: rows.end - rows.start,
                plan,
                pending_deletes: None,
                deleted: None,
                restriction: None,
            }));
        }
        Ok(())
    }
    pub(super) fn apply_field_proofs(
        &mut self,
        request: &ExpansionRequest,
        stats: &mut SplitterStats,
    ) -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(request.session().clone());
        let plan = Arc::clone(&self.plan);
        let mut fields = plan.field_proofs();
        for conjunct in request.open_conjuncts() {
            let Some(proof) = &conjunct.falsify_proof else {
                continue;
            };
            let Some(result) = fields.evaluate(proof, &mut ctx)? else {
                continue;
            };
            stats.zones_evaluated += result.bounds.len();
            if result.mask.all_false() {
                continue;
            }
            let before = self.estimated_live_rows;
            // Keep stored visibility independent of the request.
            self.restrict(RowRestriction::Exclude(result.rows()));
            stats.pruned_rows = stats
                .pruned_rows
                .saturating_add(before - self.estimated_live_rows);
            if self.estimated_live_rows == 0 {
                break;
            }
        }
        Ok(())
    }

    pub(super) fn has_restrictions(&self) -> bool {
        self.restriction.is_some() || self.deleted.is_some() || self.pending_deletes.is_some()
    }

    /// The original physical span is fixed when a segment is placed.
    pub(super) fn physical_rows(&self) -> u64 {
        self.root_row_range.end - self.root_row_range.start
    }

    pub(super) fn live_rows(&self) -> RowSet {
        let mut rows = RowSet::from_range(0..self.physical_rows());
        if let Some(restriction) = &self.restriction {
            rows = restriction.apply(&rows);
        }
        if let Some(deleted) = &self.deleted {
            rows = rows.difference(deleted);
        }
        rows
    }

    pub(super) fn restrict(&mut self, restriction: RowRestriction) {
        self.restriction = Some(match self.restriction.take() {
            None => restriction,
            Some(existing) => {
                let domain = RowSet::from_range(0..self.physical_rows());
                RowRestriction::Include(restriction.apply(&existing.apply(&domain)))
            }
        });
        self.estimated_live_rows = self.live_rows().len();
    }

    /// Each mask moves to the child's origin independently. Taking a complement
    /// of the combined live rows would turn request pruning into stored deletes.
    pub(super) fn child(&self, span: RowSpan, plan: Arc<Plan>) -> Self {
        let pending_deletes = self.pending_deletes.as_ref().map(|source| {
            Arc::new(WindowedDeleteSource::new(
                Arc::clone(source),
                span.parent_row_range(),
            )) as Arc<dyn DeleteSource>
        });
        let mut child = Self {
            root_row_range: RowSpan::new(self.root_row_range.clone())
                .range_to_parent(span.parent_row_range()),
            plan,
            pending_deletes,
            deleted: self
                .deleted
                .as_ref()
                .map(|d| span.selection_to_local(d))
                .filter(|d| !d.is_empty()),
            restriction: self.restriction.as_ref().map(|r| r.local(span)),
            estimated_live_rows: span.row_count(),
        };
        child.estimated_live_rows = child.live_rows().len();
        child
    }

    fn require_extent(plan: &Plan) -> VortexResult<u64> {
        let Some(count) = plan.row_domain().exact_rows() else {
            vortex_bail!("splitting requires exact physical row counts; expand lazy files first");
        };
        Ok(count)
    }

    pub(super) fn finish_lazy_segment(
        mut seg: PlanSegment,
        expanded: Arc<Plan>,
        stats: &mut SplitterStats,
    ) -> VortexResult<Option<PlanSegment>> {
        let orig_rows = seg.physical_rows();
        let new_rows = Self::require_extent(&expanded)?;
        if new_rows == 0 {
            stats.segments_pruned += 1;
            stats.pruned_rows = stats.pruned_rows.saturating_add(seg.estimated_live_rows);
            return Ok(None);
        }
        if new_rows != orig_rows {
            vortex_bail!(
                "lazy expansion changed physical row count from {orig_rows} to {new_rows}"
            );
        }
        seg.plan = expanded;
        seg.estimated_live_rows = seg.live_rows().len();
        Ok(Some(seg))
    }

    pub(super) fn finish_zoned_segment(
        mut seg: PlanSegment,
        data: Arc<Plan>,
        runs_opt: Option<Vec<Range<u64>>>,
        next_candidates: &mut Vec<FrontierSlot>,
        stats: &mut SplitterStats,
    ) -> VortexResult<()> {
        let Some(runs) = runs_opt else {
            seg.plan = data;
            next_candidates.push(FrontierSlot::Unresolved(seg));
            return Ok(());
        };
        let before = seg.estimated_live_rows;
        let mut after = 0;
        // A lazy or opaque node retains its original coordinate system.
        if Self::has_opaque_window(&data) {
            seg.plan = data;
            seg.restrict(RowRestriction::Include(RowSet::from_ranges(runs)));
            after = seg.estimated_live_rows;
            if after > 0 {
                next_candidates.push(FrontierSlot::Unresolved(seg));
            }
        } else {
            for range in runs {
                let child = seg.child(
                    RowSpan::new(range.clone()),
                    WindowedPlan::slice(&data, range)?,
                );
                if child.estimated_live_rows > 0 {
                    after += child.estimated_live_rows;
                    next_candidates.push(FrontierSlot::Unresolved(child));
                }
            }
        }
        stats.pruned_rows = stats
            .pruned_rows
            .saturating_add(before.saturating_sub(after));
        if after == 0 {
            stats.segments_pruned += 1;
        }
        Ok(())
    }

    pub(super) fn apply_delete_mask(
        mut self,
        mask: &RowSet,
        stats: &mut SplitterStats,
    ) -> Option<PlanSegment> {
        let total = self.physical_rows();
        let valid_domain = RowSet::from_range(0..total);
        let before = self.estimated_live_rows;
        let merged_del = match self.deleted.take() {
            Some(prev) => prev.union(&mask.intersect(&valid_domain)),
            None => mask.intersect(&valid_domain),
        };
        self.deleted = (!merged_del.is_empty()).then_some(merged_del);
        self.estimated_live_rows = self.live_rows().len();
        stats.deleted_rows = stats
            .deleted_rows
            .saturating_add(before.saturating_sub(self.estimated_live_rows));
        if self.estimated_live_rows == 0 {
            stats.segments_pruned += 1;
            return None;
        }
        Some(self)
    }

    pub(super) fn has_opaque_window(plan: &Plan) -> bool {
        match plan {
            Plan::Lazy(_) | Plan::AsyncLeaf(_) => true,
            Plan::Selected { data, .. }
            | Plan::Deleted { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. } => Self::has_opaque_window(data),
            Plan::Dict { codes, .. } => Self::has_opaque_window(codes),
            Plan::Concat(PartitionSequence::Stored(children)) => {
                children.iter().any(|child| Self::has_opaque_window(child))
            }
            Plan::List {
                mapping, validity, ..
            } => {
                mapping.columns().any(|p| Self::has_opaque_window(p))
                    || validity.as_deref().is_some_and(Self::has_opaque_window)
            }
            Plan::Empty { .. }
            | Plan::Struct { .. }
            | Plan::Leaf(_)
            | Plan::Concat(PartitionSequence::OnDemand(_)) => false,
        }
    }
}
