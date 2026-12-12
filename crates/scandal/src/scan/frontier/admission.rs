//! File admission follows work until the last descendant retires.
//! Only the counter and notifier are shared with a permit. A queued child
//! therefore cannot keep the frontier that owns it alive.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use smallvec::SmallVec;

use super::{Frontier, PartitionRun, Placement, RetainedEvidence};
use crate::plan::{Plan, RegionIndex, RowSequence};
use crate::scan::planner::fold::AggregateDemand;
use crate::sync::WaitQueue;

#[derive(Debug)]
pub(super) struct Admission {
    limit: AtomicUsize,
    active: AtomicUsize,
    peak: AtomicUsize,
}

impl Default for Admission {
    fn default() -> Self {
        Self {
            limit: AtomicUsize::new(usize::MAX),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }
}

pub(crate) type LazyScoutPermit = Arc<RegionGrant>;

#[derive(Debug)]
pub(crate) struct RegionGrant {
    pool: Arc<Admission>,
    waiters: WaitQueue,
}

impl Drop for RegionGrant {
    fn drop(&mut self) {
        self.pool.active.fetch_sub(1, Ordering::AcqRel);
        let _ = self.waiters.notify_all();
    }
}

/// Input order is independent of claim order. Siblings can each start at
/// row zero when file extents are unknown, so compare physical ordinals
/// before comparing slices within the same leaf. Cloning a slice key only
/// shares its path. Ordinary scans never allocate one.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SourcePosition {
    path: Option<Arc<SourcePath>>,
    row: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct SourcePath {
    scan: Arc<()>,
    ordinals: SmallVec<[usize; 4]>,
}

impl SourcePosition {
    pub(crate) fn root() -> Self {
        Self {
            path: Some(Arc::default()),
            row: 0,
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
            Arc::make_mut(path).ordinals.push(physical_index);
        }
    }

    pub(crate) fn at_row(&self, start: u64) -> Self {
        Self {
            path: self.path.clone(),
            row: start,
        }
    }
}

/// A file slot is provisional until its first in-file split. Descendants
/// then share it, even through conservative virtual chunk descriptions.
/// They must never wait for a second slot held by their own siblings.
#[derive(Clone, Debug)]
pub(crate) enum FileGrant {
    Reserved(LazyScoutPermit),
    InFile(LazyScoutPermit),
}

impl FileGrant {
    pub(crate) fn permit(&self) -> &LazyScoutPermit {
        match self {
            Self::Reserved(g) | Self::InFile(g) => g,
        }
    }
}

/// Values inherited by visits, payloads, pending operations and stolen work.
/// Only the evidence vector determines whether proofs need revalidation.
#[derive(Clone, Debug, Default)]
pub(crate) struct RegionContext {
    pub(crate) placement: Placement,
    pub(crate) index: Option<Arc<dyn RegionIndex>>,
    pub(crate) aggregates: AggregateDemand,
    pub(crate) position: SourcePosition,
    /// A physical child may have its own exact extent without covering the scan.
    pub(crate) partitioned: bool,
    pub(crate) evidence: SmallVec<[RetainedEvidence; 1]>,
    /// A ranked span keeps its owner's row origin. Credit only zone starts
    /// within this particular visit when a dynamic proof advances.
    pub(crate) visit_offset: u64,
    pub(super) hints: Option<Arc<super::visits::ZoneHints>>,
    pub(crate) grant: Option<FileGrant>,
    /// Retain a racing filter page only until its region is pruned or consumed.
    pub(crate) speculative: Option<Arc<crate::io::IoScope>>,
}

impl RegionContext {
    pub(crate) fn root(plan: &Plan, reverse: bool, index: Option<Arc<dyn RegionIndex>>) -> Self {
        Self {
            placement: Placement::root(0, plan.row_domain(), reverse),
            index,
            ..Self::default()
        }
    }

    /// Transparent wrappers keep their physical domain even when they
    /// restrict the live selection. Bind once at the first compacting
    /// expansion or terminal, after crossing any directory boundaries.
    pub(crate) fn bind_index(&mut self, plan: &mut Arc<Plan>, root_deletes: bool) {
        if self.index.is_none() {
            return;
        }
        match plan.as_ref() {
            Plan::RowSequence(_) | Plan::Indexed { .. } | Plan::Deleted { .. } => return,
            Plan::Lazy(node)
                if !root_deletes
                    && (node.discovery().is_some() || node.file_layout().is_some()) =>
            {
                return;
            }
            _ => {}
        }
        if let Some(index) = self.index.take()
            && let Placement::Root { span, .. } = self.placement
            && let Some(evidence) = index.bind(span.rows())
        {
            *plan = Arc::new(Plan::Indexed {
                data: Arc::clone(plan),
                evidence,
            });
        }
    }
}

/// A split shares the outstanding claim count. Stale cursors may outlive
/// their last claim, so the final child takes the run's reference.
#[derive(Debug)]
pub(super) struct RunGrant {
    remaining: usize,
    grant: Option<LazyScoutPermit>,
}

impl PartitionRun {
    pub(super) fn share_grant(mut self) -> Self {
        // A lazy manifest initially needs a file slot itself. Once it
        // reveals independent files, each child competes for its own slot.
        // Only partitions inside the same open file share its grant.
        let permit = match self.retained_evidence.grant.take() {
            Some(FileGrant::Reserved(_))
                if self
                    .source
                    .children()
                    .is_some_and(RowSequence::may_open_files) =>
            {
                None
            }
            Some(FileGrant::Reserved(grant) | FileGrant::InFile(grant)) => Some(grant),
            None => None,
        };
        self.grant = permit.map(|grant| {
            Arc::new(Mutex::new(RunGrant {
                remaining: self.grant_count(),
                grant: Some(grant),
            }))
        });
        self
    }

    pub(crate) fn child_context(
        &self,
        physical: usize,
        permit: Option<LazyScoutPermit>,
    ) -> RegionContext {
        let mut context = self.retained_evidence.clone();
        context.partitioned = true;
        context.position.descend(physical);
        context.grant = match &self.grant {
            None => permit.map(FileGrant::Reserved),
            Some(shared) => {
                let mut run = shared.lock();
                run.remaining -= 1;
                let grant = if run.remaining == 0 {
                    run.grant.take()
                } else {
                    run.grant.clone()
                };
                grant.map(FileGrant::InFile)
            }
        };
        context
    }

    pub(crate) fn needs_admission(&self) -> bool {
        self.grant.is_none() && self.is_lazy_parent
    }

    pub(super) fn needs_grant(&self, idx: usize) -> bool {
        self.grant.is_none()
            && match self.source.children() {
                None => false,
                Some(RowSequence::Stored(children)) => {
                    children.needs_file_grant(self.physical_index(idx))
                }
                // A sequence may reveal a file only after materialization. Reserve
                // before advancing its cursor to bound discovery on virtual tables.
                Some(RowSequence::OnDemand(_)) => self.is_lazy_parent,
            }
    }
}

impl Frontier {
    pub(crate) fn set_lazy_scout_limit(&self, limit: usize) {
        self.admission.limit.store(limit.max(1), Ordering::Release);
        self.notify_waiters();
    }

    pub(crate) fn lazy_scout_counts(&self) -> (usize, usize) {
        (
            self.admission.active.load(Ordering::Acquire),
            self.admission.peak.load(Ordering::Acquire),
        )
    }

    pub(crate) fn lazy_scout_limit(&self) -> usize {
        self.admission.limit.load(Ordering::Acquire)
    }

    /// Called under the frontier lock. Drop may return capacity concurrently.
    pub(super) fn reserve(
        &self,
        needed: bool,
        reserve_head: bool,
    ) -> Option<Option<LazyScoutPermit>> {
        let limit = self.lazy_scout_limit();
        if !needed || limit == usize::MAX {
            return Some(None);
        }
        let available = limit.saturating_sub(usize::from(reserve_head));
        if self.admission.active.load(Ordering::Acquire) >= available {
            return None;
        }
        let active = self.admission.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.admission.peak.fetch_max(active, Ordering::Relaxed);
        Some(Some(Arc::new(RegionGrant {
            pool: Arc::clone(&self.admission),
            waiters: self.waiters.clone(),
        })))
    }
}
