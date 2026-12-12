//! Unordered discovery belongs to the scan. Workers take one admitted child,
//! never a range of unopened files. The ordinal is already in planner order.
//! A virtual sequence contributes one constant-size head regardless of size.

use std::cmp::Reverse;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::{ConcatRun, Frontier, LazyScoutPermit, RunSource};
use crate::plan::RowSet;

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
    run: Arc<ConcatRun>,
    indices: Ordinals,
    rank: u64,
}

#[derive(Debug, Default)]
pub(super) struct Discovery {
    files: Vec<Source>,
    ready: Vec<Source>,
    next_rank: u64,
    unclaimed: usize,
}

impl Discovery {
    pub(super) fn unclaimed(&self) -> usize {
        self.unclaimed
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

pub(crate) enum DiscoveryClaim {
    Empty,
    Blocked,
    Child(Arc<ConcatRun>, usize, Option<LazyScoutPermit>),
}

impl Frontier {
    /// Split only *known* mixed inputs into two lanes. This work runs before
    /// taking the lock. Files alone and opaque sequences need no index array.
    pub(crate) fn push_discovery(&self, run: Arc<ConcatRun>) {
        debug_assert!(run.needs_admission());
        // Virtual ordinals are native-width. Only the bisectable execution
        // cursor packs a pair of u32s into one atomic word.
        let count = match &run.source {
            RunSource::Sequence { sequence, .. } => sequence.len(),
            RunSource::Eager { children, .. } => children.len(),
        };
        if count == 0 {
            return;
        }
        let mut pending = count;
        let (files, ready) = if let RunSource::Sequence {
            sequence,
            selection: Some(selection),
            ..
        } = &run.source
            && let RowSet::Indices(rows) = &selection.live_rows
            && rows.len() < pending
        {
            // Resolve only the distinct ordinal addresses. A sparse point
            // selection must not walk the directory or open any child here.
            let mut indices = Vec::new();
            let mut end = 0;
            for &row in rows.iter() {
                if row >= end
                    && let Some(index) = sequence.child_index_at_row(row)
                {
                    end = sequence.child_row_range(index).end;
                    indices.push(index);
                }
            }
            pending = indices.len();
            if pending == 0 {
                return;
            }
            (Ordinals::Selected(indices.into_iter()), None)
        } else if matches!(run.source, RunSource::Eager { .. })
            && (0..count).any(|i| !run.needs_grant(i))
        {
            let (files, ready): (Vec<_>, Vec<_>) = (0..count).partition(|&i| run.needs_grant(i));
            (
                Ordinals::Selected(files.into_iter()),
                Some(Ordinals::Selected(ready.into_iter())),
            )
        } else {
            (Ordinals::Range(0..count), None)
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
        queue.unclaimed = queue.unclaimed.saturating_add(pending);
        if let Some(indices) = ready {
            queue.ready.push(Source {
                run: Arc::clone(&run),
                indices,
                rank,
            });
        }
        queue.files.push(Source {
            run,
            indices: files,
            rank,
        });
        self.has_discovery.store(true, Ordering::Release);
        drop(state);
        self.notify_waiters();
    }

    pub(crate) fn has_discovery(&self) -> bool {
        self.has_discovery.load(Ordering::Acquire)
    }

    /// Reserve and advance together, then let the caller invoke the format
    /// outside the lock. A saturated pool can never hide a known ready child.
    pub(crate) fn discover(&self, allow_file: bool) -> DiscoveryClaim {
        if !self.has_discovery() {
            return DiscoveryClaim::Empty;
        }
        let mut state = self.state.lock();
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
        let Some(source) = lane.last_mut() else {
            return DiscoveryClaim::Empty;
        };
        let Some(index) = source.indices.first() else {
            return DiscoveryClaim::Empty;
        };
        source.indices.advance();
        let run = Arc::clone(&source.run);
        if source.indices.first().is_none() {
            lane.pop();
        }
        queue.unclaimed -= 1;
        if queue.unclaimed == 0 {
            self.has_discovery.store(false, Ordering::Release);
        }
        state.active_scouts += 1;
        DiscoveryClaim::Child(run, index, permit)
    }
}

#[cfg(all(test, target_pointer_width = "64", not(all(loom, feature = "loom"))))]
mod tests {
    use std::ops::Range;
    use std::sync::Arc;

    use vortex_array::dtype::DType;
    use vortex_error::{VortexResult, vortex_bail};

    use super::{ConcatRun, DiscoveryClaim, Frontier, RowSet};
    use crate::plan::{Plan, PlanSequence, ScanQuery, SeekGranularity};

    #[derive(Debug)]
    struct SparseDirectory;

    impl PlanSequence for SparseDirectory {
        fn len(&self) -> usize {
            (1usize << 32) + 1
        }
        fn row_count(&self) -> u64 {
            self.len() as u64
        }
        fn dtype(&self) -> &DType {
            &DType::Null
        }
        fn child_row_range(&self, idx: usize) -> Range<u64> {
            idx as u64..idx as u64 + 1
        }
        fn materialize(&self, _: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
            vortex_bail!("discovery must not materialize an address")
        }
    }

    #[test]
    fn sparse_discovery_does_not_alias_large_ordinals() {
        let frontier = Frontier::new();
        let run = ConcatRun::from_sequence(0, Arc::new(SparseDirectory), SeekGranularity::Row)
            .with_selection(RowSet::from_indices(vec![0, 1_u64 << 32]), false);
        frontier.push_discovery(Arc::new(run));
        for expected in [0, 1_usize << 32] {
            let DiscoveryClaim::Child(run, index, _) = frontier.discover(true) else {
                panic!("missing selected file")
            };
            assert_eq!(index, expected);
            assert_eq!(run.row_range(index).unwrap().start, expected as u64);
            frontier.finish_scout();
        }
        assert!(frontier.is_exhausted());
    }
}
