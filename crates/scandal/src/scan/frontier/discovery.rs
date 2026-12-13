//! Unordered discovery belongs to the scan. Workers take one admitted child,
//! never a range of unopened files. The ordinal is already in planner order.
//! A virtual sequence contributes one constant-size head regardless of size.

use std::cmp::Reverse;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::{DiscoveryHold, Frontier, LazyScoutPermit, PartitionRun};
use crate::plan::{LazyNode, RowSequence};

#[derive(Debug)]
enum Ordinals {
    Range(Range<usize>),
    Selected(std::vec::IntoIter<usize>),
}

impl Ordinals {
    fn first(&self) -> Option<usize> {
        match self {
            Self::Range(range) => range.clone().next(),
            Self::Selected(indices) => indices.as_slice().first().copied(),
        }
    }

    fn advance(&mut self) {
        match self {
            Self::Range(range) => {
                range.next();
            }
            Self::Selected(indices) => {
                indices.next();
            }
        }
    }
}

#[derive(Debug)]
struct Source {
    run: Arc<PartitionRun>,
    indices: Ordinals,
    rank: u64,
}

#[derive(Debug, Default)]
pub(super) struct Discovery {
    files: Vec<Source>,
    ready: Vec<Source>,
    next_rank: u64,
    unclaimed: u128,
}

impl Discovery {
    pub(super) fn unclaimed(&self) -> u128 {
        self.unclaimed
    }

    fn take(lane: &mut Vec<Source>) -> Option<(Arc<PartitionRun>, usize)> {
        let source = lane.last_mut()?;
        let index = source.indices.first()?;
        source.indices.advance();
        let run = Arc::clone(&source.run);
        if source.indices.first().is_none() {
            lane.pop();
        }
        Some((run, index))
    }

    fn ready_first(&self) -> bool {
        let Some(ready) = self.ready.last() else {
            return false;
        };
        self.files.last().is_none_or(|files| {
            (Reverse(ready.rank), ready.indices.first())
                < (Reverse(files.rank), files.indices.first())
        })
    }
}

pub(crate) struct MetadataClaim {
    pub physical: usize,
    pub run: Arc<PartitionRun>,
    pub placement: super::Placement,
    pub hold: DiscoveryHold,
    pub node: Arc<dyn LazyNode>,
    pub grant: Option<LazyScoutPermit>,
}

pub(crate) enum DiscoveryClaim {
    Empty,
    Blocked,
    Child(
        Arc<PartitionRun>,
        usize,
        Option<LazyScoutPermit>,
        DiscoveryHold,
    ),
}

impl Frontier {
    /// Split only *known* mixed inputs into two lanes. This work runs before
    /// taking the lock. Files alone and opaque sequences need no index array.
    pub(crate) fn push_discovery(&self, run: Arc<PartitionRun>) {
        debug_assert!(run.needs_admission());
        let (first, end) = run.cursor.snapshot();
        let count = end - first;
        if count == 0 {
            return;
        }
        let (files, ready) = if let Some(RowSequence::Stored(children)) = run.source.children()
            && children.file_visits() < children.len()
        {
            let (files, ready): (Vec<_>, Vec<_>) = (first..end).partition(|&i| run.needs_grant(i));
            (
                (!files.is_empty()).then(|| Ordinals::Selected(files.into_iter())),
                (!ready.is_empty()).then(|| Ordinals::Selected(ready.into_iter())),
            )
        } else {
            (Some(Ordinals::Range(first..end)), None)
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
        if let Some(indices) = ready {
            queue.ready.push(Source {
                run: Arc::clone(&run),
                indices,
                rank,
            });
        }
        if let Some(indices) = files {
            queue.files.push(Source { run, indices, rank });
        }
        self.has_discovery.store(true, Ordering::Release);
        drop(state);
        self.notify_waiters();
    }

    pub(crate) fn has_discovery(&self) -> bool {
        self.has_discovery.load(Ordering::Acquire)
    }

    /// Inspect a single descriptor without holding the frontier across format
    /// code. Revalidate its ordinal under the same lock as grant acquisition.
    /// An unknown descriptor leaves the visit untouched for demand.
    pub(crate) fn discover_metadata(self: &Arc<Self>) -> Option<MetadataClaim> {
        let (run, index) = {
            let state = self.state.lock();
            if !state.queue.is_empty() || !state.retries.is_empty() {
                return None;
            }
            let source = state.discovery.files.last()?;
            (Arc::clone(&source.run), source.indices.first()?)
        };
        let (physical, placement, node) = run.descriptor(index)?;
        let mut state = self.state.lock();
        if state.closed || !state.queue.is_empty() || !state.retries.is_empty() {
            return None;
        }
        let source = state.discovery.files.last_mut()?;
        if !Arc::ptr_eq(&run, &source.run) || source.indices.first() != Some(index) {
            return None;
        }
        let grant = self.reserve(true, false)?;
        Discovery::take(&mut state.discovery.files)?;
        state.discovery.unclaimed -= 1;
        let hold = self.hold(&mut state);
        self.has_discovery
            .store(state.discovery.unclaimed != 0, Ordering::Release);
        Some(MetadataClaim {
            physical,
            run,
            placement,
            hold,
            node,
            grant,
        })
    }

    /// Reserve and advance together, then let the caller invoke the format
    /// outside the lock. A saturated pool can never hide a known ready child.
    pub(crate) fn discover(self: &Arc<Self>, allow_file: bool) -> DiscoveryClaim {
        if !self.has_discovery() {
            return DiscoveryClaim::Empty;
        }
        let mut state = self.state.lock();
        // Failed speculation pauses further discovery until a required
        // visit consumes the retry, bounding this lane by outstanding opens.
        if !state.retries.is_empty() {
            return DiscoveryClaim::Empty;
        }
        let queue = &mut state.discovery;
        if queue.unclaimed == 0 {
            return DiscoveryClaim::Empty;
        }
        let (lane, permit) = if queue.ready_first() {
            (&mut queue.ready, None)
        } else if allow_file && let Some(permit) = self.reserve(true, false) {
            (&mut queue.files, permit)
        } else if !queue.ready.is_empty() {
            (&mut queue.ready, None)
        } else {
            return DiscoveryClaim::Blocked;
        };
        let Some((run, index)) = Discovery::take(lane) else {
            return DiscoveryClaim::Empty;
        };
        queue.unclaimed -= 1;
        if queue.unclaimed == 0 {
            self.has_discovery.store(false, Ordering::Release);
        }
        let hold = self.hold(&mut state);
        DiscoveryClaim::Child(run, index, permit, hold)
    }
}

#[cfg(all(test, target_pointer_width = "64", not(all(loom, feature = "loom"))))]
mod tests {
    use std::ops::Range;
    use std::sync::Arc;

    use vortex_array::dtype::DType;
    use vortex_error::{VortexResult, vortex_bail};

    use super::{DiscoveryClaim, Frontier, PartitionRun, RowSequence};
    use crate::io::{IoLimits, IoScheduler};
    use crate::plan::{PartitionIndex, PartitionSource, Plan, RowSet, ScanQuery, SeekGranularity};

    #[derive(Debug)]
    struct SparseDirectory;

    impl PartitionSource for SparseDirectory {
        fn region_count(&self) -> usize {
            (1usize << 32) + 1
        }
        fn positions(&self) -> Option<&dyn PartitionIndex> {
            Some(self)
        }

        fn dtype(&self) -> &DType {
            &DType::Null
        }
        fn materialize(&self, _: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
            vortex_bail!("discovery must not materialize an address")
        }
    }

    impl PartitionIndex for SparseDirectory {
        fn row_count(&self) -> u64 {
            self.region_count() as u64
        }

        fn child_row_range(&self, idx: usize) -> Range<u64> {
            idx as u64..idx as u64 + 1
        }
    }

    #[test]
    fn nested_reduction_orders_sparse_visits_by_source_then_slice() {
        let sequence = RowSequence::OnDemand(Arc::new(SparseDirectory));
        let run = |context| PartitionRun::for_region(&sequence, context);
        let last = 1_usize << 32;
        let (reverse, _) = PartitionRun::from_sequence(0, &sequence, true, SeekGranularity::Row)
            .with_selection(RowSet::from_indices(vec![0, last as u64]), false)
            .unwrap();
        let context = crate::scan::frontier::RegionContext {
            position: crate::scan::frontier::SourcePosition::root(),
            ..Default::default()
        };
        let mut reverse = reverse;
        reverse.retained_evidence.position = context.position.clone();
        let later = reverse.child_context(reverse.physical_index(0), Default::default());
        let earlier = reverse.child_context(reverse.physical_index(1), Default::default());
        assert!(earlier.partitioned);
        assert_eq!(
            later.position,
            run(context)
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
        frontier.set_lazy_scout_limit(1);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = Arc::new((None, scheduler.scope()));
        let retained = Arc::downgrade(&scope);
        let (mut run, _) = PartitionRun::from_sequence(
            0,
            &RowSequence::OnDemand(Arc::new(SparseDirectory)),
            false,
            SeekGranularity::Row,
        )
        .with_selection(RowSet::from_indices(vec![0, 1_u64 << 32]), false)
        .unwrap();
        run.retained_evidence.resources.speculative = Some(scope);
        run.retained_evidence.resources.file = frontier.reserve(true, false).unwrap();
        let run = run.bind_region(None);
        let stolen = run.split(run.cursor.try_split().unwrap());
        let claim = |r: &PartitionRun| {
            let ordinal = r.cursor.claim_next().unwrap();
            r.child_context(r.physical_index(ordinal), r.placement())
        };
        drop(claim(&stolen));
        assert!(retained.upgrade().is_some());
        assert!(frontier.reserve(true, false).is_none());
        let last = claim(&run);
        assert!(retained.upgrade().is_some());
        assert!(frontier.reserve(true, false).is_none());
        drop(last);
        assert!(retained.upgrade().is_none());
        assert_eq!(frontier.lazy_scout_counts(), (0, 1));
        drop((run, stolen));
    }

    #[test]
    fn sparse_discovery_does_not_alias_large_ordinals() {
        let frontier = Arc::new(Frontier::new());
        let (run, _) = PartitionRun::from_sequence(
            0,
            &RowSequence::OnDemand(Arc::new(SparseDirectory)),
            false,
            SeekGranularity::Row,
        )
        .with_selection(RowSet::from_indices(vec![0, 1_u64 << 32]), false)
        .unwrap();
        frontier.push_discovery(Arc::new(run));
        for expected in [0, 1_usize << 32] {
            let DiscoveryClaim::Child(run, index, _, _hold) = frontier.discover(true) else {
                panic!("missing selected file")
            };
            assert_eq!(run.physical_index(index), expected);
            assert_eq!(run.row_range(index).unwrap().start, expected as u64);
        }
        assert!(frontier.is_exhausted());
    }
}
