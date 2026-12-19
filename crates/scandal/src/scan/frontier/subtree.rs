//! Facts and resources inherited by descendants of a pending subtree.
use super::{ExpansionPermit, PartitionRun, RowPlacement, ZoneRecheck};
use crate::plan::{PartitionSequence, Plan, RootIndex};
use crate::scan::planner::metadata_aggregates::ResidualAggregateRows;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::sync::Arc;

/// Input order is independent of claim order. Siblings can each start at
/// row zero when file extents are unknown, so compare physical indices
/// before comparing slices within the same leaf. Cloning a slice key only
/// shares its path. Ordinary scans never allocate one.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SourcePosition {
    path: Option<Arc<SourcePath>>,
    slice_row_start: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct SourcePath {
    scan: Arc<()>,
    physical_indices: SmallVec<[usize; 4]>,
}

impl SourcePosition {
    pub(crate) fn root() -> Self {
        Self {
            path: Some(Arc::default()),
            slice_row_start: 0,
        }
    }

    pub(crate) fn same_scan(&self, other: &Self) -> bool {
        self.path
            .as_ref()
            .zip(other.path.as_ref())
            .is_some_and(|(a, b)| Arc::ptr_eq(&a.scan, &b.scan))
    }

    fn descend(&mut self, physical_index: usize) {
        if let Some(path) = &mut self.path {
            Arc::make_mut(path).physical_indices.push(physical_index);
        }
    }

    pub(crate) fn at_row(&self, start: u64) -> Self {
        Self {
            path: self.path.clone(),
            slice_row_start: start,
        }
    }
}

/// Values inherited by subtrees, payloads, pending operations and stolen work.
/// Zone rechecks track the last dynamic generations applied to retained zone evidence.
#[derive(Clone, Debug, Default)]
pub(crate) struct SubtreeContext {
    pub(crate) row_placement: RowPlacement,
    pub(crate) root_index: Option<Arc<dyn RootIndex>>,
    pub(crate) residual_aggregate_rows: ResidualAggregateRows,
    /// The first resident aggregate decision owns zone telemetry across
    /// descendants. Later field answers can still reduce residual rows.
    pub(crate) reported_aggregate_zones: bool,
    pub(crate) position: SourcePosition,
    /// A physical child may have its own exact extent without covering the scan.
    pub(crate) partitioned: bool,
    /// Persisted result keys cannot encode a request restriction, even when
    /// this child happens to be fully selected.
    pub(crate) request_restricted: bool,
    pub(crate) zone_rechecks: SmallVec<[ZoneRecheck; 1]>,
    /// A span already split from its owner must not split again, even at offset zero.
    /// Credit only zone starts in that span when a dynamic proof advances.
    pub(crate) owner_span_start: Option<u64>,
    pub(super) zone_ranking: Option<Arc<super::run_source::ZoneRankingSource>>,
    /// Number of peer file partitions above this subtree (0/1 for single-file scans).
    pub(crate) peer_partitions: usize,
    pub(crate) resources: SubtreeResources,
}

/// Ownership moves with execution. A traversal cursor can outlive its shared resources.
#[derive(Clone, Debug, Default)]
pub(crate) struct SubtreeResources {
    pub(crate) expansion_permit: Option<Arc<ExpansionPermit>>,
    /// Retain a racing filter page only until its subtree is pruned or consumed.
    pub(crate) speculative: Option<Arc<(Option<crate::io::ReadBatch>, crate::io::IoScope)>>,
    /// Shared read-reuse scope for sibling sub-windows of an adaptively split owner.
    /// Drops automatically when the last sub-window completes or cancels.
    pub(crate) owner_io_scope: Option<Arc<crate::io::IoScope>>,
}

impl SubtreeContext {
    /// Returns the number of peer file partitions above this subtree (`>= 1`).
    #[inline]
    pub(crate) fn peer_partitions(&self) -> usize {
        self.peer_partitions.max(1)
    }

    /// Multiplies the enclosing peer file partition count when crossing a non-chunk concat.
    #[inline]
    pub(crate) fn record_peer_partitions(&mut self, count: usize) {
        if count > 1 {
            self.peer_partitions = self.peer_partitions().saturating_mul(count);
        }
    }

    pub(crate) fn root(
        domain: crate::RowDomain,
        reverse: bool,
        index: Option<Arc<dyn RootIndex>>,
    ) -> Self {
        Self {
            row_placement: RowPlacement::root(0, domain, reverse),
            root_index: index,
            ..Self::default()
        }
    }

    /// Transparent wrappers keep their physical domain even when they
    /// restrict the live selection. Bind once at the first compacting
    /// expansion or terminal, after crossing any directory boundaries.
    pub(crate) fn bind_root_index(&mut self, plan: &mut Arc<Plan>, root_deletes: bool) {
        if self.root_index.is_none() {
            return;
        }
        let mut child = plan.as_ref();
        while let Plan::Indexed { data, .. } | Plan::Zoned { data, .. } = child {
            child = data;
        }
        match child {
            Plan::Concat(_) | Plan::Selected { .. } | Plan::Deleted { .. } => return,
            Plan::Lazy(node)
                if !root_deletes
                    && (node.metadata_source().is_some() || node.resident_plan().is_some()) =>
            {
                return;
            }
            _ => {}
        }
        if let Some(index) = self.root_index.take()
            && let RowPlacement::Root { physical_span, .. } = self.row_placement
            && let Some(evidence) = index.bind_physical_rows(physical_span.parent_row_range())
        {
            *plan = Arc::new(Plan::indexed(Arc::clone(plan), evidence));
        }
    }
}

/// A split shares the outstanding claim count. Stale cursors may outlive
/// their last claim, so the final child takes the run's reference.
#[derive(Debug)]
pub(super) struct SharedRunResources {
    remaining_children: usize,
    resources: SubtreeResources,
}

impl PartitionRun {
    pub(super) fn share_resources(mut self) -> Self {
        let resources = std::mem::take(&mut self.subtree_context.resources);
        let remaining_children = self.claim_count();
        if remaining_children != 0
            && (resources.expansion_permit.is_some()
                || resources.speculative.is_some()
                || resources.owner_io_scope.is_some())
        {
            self.shared_resources = Some(Arc::new(Mutex::new(SharedRunResources {
                remaining_children,
                resources,
            })));
        }
        self
    }

    pub(crate) fn child_context(
        &self,
        physical_index: usize,
        row_placement: RowPlacement,
    ) -> SubtreeContext {
        let mut subtree_context = self.subtree_context.clone();
        subtree_context.partitioned = true;
        subtree_context.position.descend(physical_index);
        subtree_context.row_placement = row_placement;
        if let Some(shared) = &self.shared_resources {
            let mut shared_resources = shared.lock();
            debug_assert!(shared_resources.remaining_children > 0);
            shared_resources.remaining_children -= 1;
            subtree_context.resources = if shared_resources.remaining_children == 0 {
                std::mem::take(&mut shared_resources.resources)
            } else {
                shared_resources.resources.clone()
            };
        }
        subtree_context
    }

    pub(crate) fn may_need_expansion_permit(&self) -> bool {
        self.may_need_expansion_permit
            && self
                .shared_resources
                .as_ref()
                .is_none_or(|c| c.lock().resources.expansion_permit.is_none())
    }

    pub(super) fn needs_expansion_permit(&self, ordinal: usize) -> bool {
        self.may_need_expansion_permit()
            && match self.source.children() {
                None => false,
                Some(PartitionSequence::Stored(children)) => {
                    children.needs_expansion_permit(self.physical_index(ordinal))
                }
                // A sequence may reveal a file only after materialization. Reserve
                // before advancing its cursor to bound discovery on virtual tables.
                Some(PartitionSequence::OnDemand(_)) => self.may_need_expansion_permit,
            }
    }
}
