//! Unordered discovery belongs to the scan. Workers take one admitted child,
//! never a range of unopened files. The ordinal is already in planner order.
//! A virtual sequence contributes one constant-size head regardless of size.

use std::cmp::Reverse;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::{DiscoveryGuard, ExpansionPermit, Frontier, PartitionRun};
use crate::plan::{LazyNode, PartitionSequence};

#[derive(Debug)]
enum RunOrdinals {
    Range(Range<usize>),
    Selected(std::vec::IntoIter<usize>),
}

impl RunOrdinals {
    fn first(&self) -> Option<usize> {
        match self {
            Self::Range(range) => range.clone().next(),
            Self::Selected(ordinals) => ordinals.as_slice().first().copied(),
        }
    }

    fn advance(&mut self) {
        match self {
            Self::Range(range) => {
                range.next();
            }
            Self::Selected(ordinals) => {
                ordinals.next();
            }
        }
    }
}

#[derive(Debug)]
struct DiscoveryRun {
    run: Arc<PartitionRun>,
    ordinals: RunOrdinals,
    rank: u64,
}

#[derive(Debug, Default)]
pub(super) struct DiscoveryQueue {
    files: Vec<DiscoveryRun>,
    ready: Vec<DiscoveryRun>,
    next_rank: u64,
    unclaimed: u128,
}

impl DiscoveryQueue {
    pub(super) fn unclaimed(&self) -> u128 {
        self.unclaimed
    }

    fn take(lane: &mut Vec<DiscoveryRun>) -> Option<(Arc<PartitionRun>, usize)> {
        let source = lane.last_mut()?;
        let ordinal = source.ordinals.first()?;
        source.ordinals.advance();
        let run = Arc::clone(&source.run);
        if source.ordinals.first().is_none() {
            lane.pop();
        }
        Some((run, ordinal))
    }

    fn ready_first(&self) -> bool {
        let Some(ready) = self.ready.last() else {
            return false;
        };
        self.files.last().is_none_or(|files| {
            (Reverse(ready.rank), ready.ordinals.first())
                < (Reverse(files.rank), files.ordinals.first())
        })
    }
}

pub(crate) struct MetadataOpen {
    pub ordinal: usize,
    pub physical_index: usize,
    pub run: Arc<PartitionRun>,
    pub row_placement: super::RowPlacement,
    pub discovery_guard: DiscoveryGuard,
    pub node: Arc<dyn LazyNode>,
    pub expansion_permit: Option<Arc<ExpansionPermit>>,
}

pub(crate) enum DiscoveryResult {
    Empty,
    Blocked,
    Child(
        Arc<PartitionRun>,
        usize,
        Option<Arc<ExpansionPermit>>,
        DiscoveryGuard,
    ),
}

impl Frontier {
    /// Split only *known* mixed inputs into two lanes. This work runs before
    /// taking the lock. Files alone and opaque sequences need no ordinal array.
    pub(crate) fn push_discovery(&self, run: Arc<PartitionRun>) {
        debug_assert!(run.may_need_expansion_permit());
        let (first, end) = run.cursor.snapshot();
        let count = end - first;
        if count == 0 {
            return;
        }
        let (files, ready) = if let Some(PartitionSequence::Stored(children)) =
            run.source.children()
            && children.partitions_that_may_need_expansion_permits() < children.len()
        {
            let (files, ready): (Vec<_>, Vec<_>) =
                (first..end).partition(|&i| run.needs_expansion_permit(i));
            (
                (!files.is_empty()).then(|| RunOrdinals::Selected(files.into_iter())),
                (!ready.is_empty()).then(|| RunOrdinals::Selected(ready.into_iter())),
            )
        } else {
            (Some(RunOrdinals::Range(first..end)), None)
        };

        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        let queue = &mut state.discovery;
        // Newly exposed sources precede their manifests. Otherwise a wide
        // virtual parent can fill memory before its first file is opened.
        let rank = queue.next_rank;
        queue.next_rank += 1;
        queue.unclaimed += count as u128;
        if let Some(ordinals) = ready {
            queue.ready.push(DiscoveryRun {
                run: Arc::clone(&run),
                ordinals,
                rank,
            });
        }
        if let Some(ordinals) = files {
            queue.files.push(DiscoveryRun {
                run,
                ordinals,
                rank,
            });
        }
        self.has_discovery.store(true, Ordering::Release);
        self.sync_unclaimed_hint(&state);
        drop(state);
        self.notify_waiters();
    }

    pub(crate) fn has_discovery(&self) -> bool {
        self.has_discovery.load(Ordering::Acquire)
    }

    /// Inspect a single descriptor without holding the frontier across format
    /// code. Revalidate its ordinal under the same lock as expansion permit acquisition.
    /// An unknown descriptor leaves the subtree untouched for demand.
    pub(crate) fn discover_metadata(self: &Arc<Self>) -> Option<MetadataOpen> {
        let (run, ordinal) = {
            let state = self.state.lock();
            if !state.queued_subtrees.is_empty() || !state.open_retries.is_empty() {
                return None;
            }
            let source = state.discovery.files.last()?;
            (Arc::clone(&source.run), source.ordinals.first()?)
        };
        let (physical_index, row_placement, node) = run.descriptor(ordinal)?;
        let mut state = self.state.lock();
        if state.closed || !state.queued_subtrees.is_empty() || !state.open_retries.is_empty() {
            return None;
        }
        let source = state.discovery.files.last_mut()?;
        if !Arc::ptr_eq(&run, &source.run) || source.ordinals.first() != Some(ordinal) {
            return None;
        }
        let expansion_permit = self.try_acquire_expansion_permit(true, false)?;
        DiscoveryQueue::take(&mut state.discovery.files)?;
        state.discovery.unclaimed -= 1;
        let discovery_guard = self.discovery_guard(&mut state);
        self.has_discovery
            .store(state.discovery.unclaimed != 0, Ordering::Release);
        self.sync_unclaimed_hint(&state);
        Some(MetadataOpen {
            ordinal,
            physical_index,
            run,
            row_placement,
            discovery_guard,
            node,
            expansion_permit,
        })
    }

    /// Reserve and advance together, then let the caller invoke the format
    /// outside the lock. A saturated pool can never hide a known ready child.
    pub(crate) fn discover(self: &Arc<Self>, allow_file: bool) -> DiscoveryResult {
        if !self.has_discovery() {
            return DiscoveryResult::Empty;
        }
        let mut state = self.state.lock();
        // Failed speculation pauses further discovery until a required
        // subtree consumes the retry, bounding this lane by outstanding opens.
        if !state.open_retries.is_empty() {
            return DiscoveryResult::Empty;
        }
        let queue = &mut state.discovery;
        if queue.unclaimed == 0 {
            return DiscoveryResult::Empty;
        }
        let (lane, expansion_permit) = if queue.ready_first() {
            (&mut queue.ready, None)
        } else if allow_file
            && let Some(expansion_permit) = self.try_acquire_expansion_permit(true, false)
        {
            (&mut queue.files, expansion_permit)
        } else if !queue.ready.is_empty() {
            (&mut queue.ready, None)
        } else {
            return DiscoveryResult::Blocked;
        };
        let Some((run, ordinal)) = DiscoveryQueue::take(lane) else {
            return DiscoveryResult::Empty;
        };
        queue.unclaimed -= 1;
        if queue.unclaimed == 0 {
            self.has_discovery.store(false, Ordering::Release);
        }
        self.sync_unclaimed_hint(&state);
        let discovery_guard = self.discovery_guard(&mut state);
        DiscoveryResult::Child(run, ordinal, expansion_permit, discovery_guard)
    }
}

#[cfg(all(test, target_pointer_width = "64", not(all(loom, feature = "loom"))))]
mod tests {
    use std::ops::Range;
    use std::sync::Arc;

    use vortex_array::dtype::DType;
    use vortex_error::{VortexResult, vortex_bail};

    use super::{DiscoveryResult, Frontier, PartitionRun, PartitionSequence};
    use crate::format::SubtreeDemand;
    use crate::io::{IoLimits, IoScheduler};
    use crate::plan::{PartitionRowIndex, PartitionSource, Plan, RowSet, SeekGranularity};

    #[derive(Debug)]
    struct SparseDirectory;

    impl PartitionSource for SparseDirectory {
        fn partition_count(&self) -> usize {
            (1usize << 32) + 1
        }
        fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
            Some(self)
        }

        fn dtype(&self) -> &DType {
            &DType::Null
        }
        fn partition_plan(&self, _: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
            vortex_bail!("discovery must not materialize an address")
        }
    }

    impl PartitionRowIndex for SparseDirectory {
        fn row_count(&self) -> u64 {
            self.partition_count() as u64
        }

        fn partition_row_range(&self, idx: usize) -> Range<u64> {
            idx as u64..idx as u64 + 1
        }
    }

    #[test]
    fn nested_reduction_orders_sparse_subtrees_by_source_then_slice() {
        let sequence = PartitionSequence::OnDemand(Arc::new(SparseDirectory));
        let run = |subtree_context| PartitionRun::from_subtree(&sequence, subtree_context);
        let last = 1_usize << 32;
        let (reverse, _) = PartitionRun::from_sequence(0, &sequence, true, SeekGranularity::Row)
            .with_selection(RowSet::from_indices(vec![0, last as u64]).unwrap(), false)
            .unwrap();
        let subtree_context = crate::scan::frontier::SubtreeContext {
            position: crate::scan::frontier::SourcePosition::root(),
            ..Default::default()
        };
        let mut reverse = reverse;
        reverse.subtree_context.position = subtree_context.position.clone();
        let later = reverse.child_context(reverse.physical_index(0), Default::default());
        let earlier = reverse.child_context(reverse.physical_index(1), Default::default());
        assert!(earlier.partitioned);
        assert_eq!(
            later.position,
            run(subtree_context)
                .child_context(last, Default::default())
                .position
        );
        let first_file = run(earlier);
        let second_file = run(later);
        let a = first_file.child_context(last, Default::default()).position;
        let b = second_file.child_context(0, Default::default()).position;
        assert!(a.at_row(0) < a.at_row(u64::MAX));
        assert!(a.at_row(u64::MAX) < b.at_row(0));
    }

    #[test]
    fn exhausted_split_cursors_hold_neither_file_nor_speculative_scope() {
        let frontier = Frontier::new();
        frontier.set_max_expansion_permits_per_scan(1);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = Arc::new((None, scheduler.scope()));
        let retained = Arc::downgrade(&scope);
        let (mut run, _) = PartitionRun::from_sequence(
            0,
            &PartitionSequence::OnDemand(Arc::new(SparseDirectory)),
            false,
            SeekGranularity::Row,
        )
        .with_selection(RowSet::from_indices(vec![0, 1_u64 << 32]).unwrap(), false)
        .unwrap();
        run.subtree_context.resources.speculative = Some(scope);
        run.subtree_context.resources.expansion_permit =
            frontier.try_acquire_expansion_permit(true, false).unwrap();
        let run = run.bind_subtree(None);
        let stolen = run.with_cursor(run.cursor.try_bisect().unwrap());
        let claim = |r: &PartitionRun| {
            let ordinal = r.cursor.claim_next().unwrap();
            r.child_context(r.physical_index(ordinal), r.row_placement())
        };
        drop(claim(&stolen));
        assert!(retained.upgrade().is_some());
        assert!(frontier.try_acquire_expansion_permit(true, false).is_none());
        let last = claim(&run);
        assert!(retained.upgrade().is_some());
        assert!(frontier.try_acquire_expansion_permit(true, false).is_none());
        drop(last);
        assert!(retained.upgrade().is_none());
        assert_eq!(frontier.expansion_permit_counts(), (0, 1));
        drop((run, stolen));
    }

    #[test]
    fn sparse_discovery_does_not_alias_large_ordinals() {
        let frontier = Arc::new(Frontier::new());
        let (run, _) = PartitionRun::from_sequence(
            0,
            &PartitionSequence::OnDemand(Arc::new(SparseDirectory)),
            false,
            SeekGranularity::Row,
        )
        .with_selection(RowSet::from_indices(vec![0, 1_u64 << 32]).unwrap(), false)
        .unwrap();
        frontier.push_discovery(Arc::new(run));
        for expected in [0, 1_usize << 32] {
            let DiscoveryResult::Child(run, ordinal, _, _discovery_guard) = frontier.discover(true)
            else {
                panic!("missing selected file")
            };
            assert_eq!(run.physical_index(ordinal), expected);
            assert_eq!(
                run.delivery_range_hint(ordinal).unwrap().start,
                expected as u64
            );
        }
        assert!(frontier.is_exhausted());
    }
}
