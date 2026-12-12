//! Ordered LIMIT admission. Index only the next child of each open run, never its tail.
//! A worker removes that head under the frontier lock, then discovers and publishes its
//! successor outside the lock before doing any I/O. A format callback cannot stall peers.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::{Arc, Weak};

use super::{
    Frontier, FrontierState, FrontierWork, LazyScoutPermit, PartitionRun, RegionContext,
    SatisfactionVec,
};

type Ready = (FrontierWork, SatisfactionVec, RegionContext);

#[derive(Debug)]
pub(crate) enum PrefixWork {
    Ready(Box<Ready>),
    Run(Arc<PartitionRun>, usize),
}

#[derive(Debug)]
struct Head {
    start: u64,
    serial: u64,
    work: PrefixWork,
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        (other.start, other.serial).cmp(&(self.start, self.serial))
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.start == other.start && self.serial == other.serial
    }
}

impl Eq for Head {}

#[derive(Debug, Default)]
pub(super) struct PrefixQueue {
    heads: BinaryHeap<Head>,
    pioneer: Option<(u64, Weak<super::admission::RegionGrant>)>,
    serial: u64,
    pub(super) unclaimed: u128,
}

impl PrefixQueue {
    fn push(&mut self, start: u64, work: PrefixWork) {
        self.heads.push(Head {
            start,
            serial: self.serial,
            work,
        });
        self.serial = self.serial.wrapping_add(1);
    }
}

impl FrontierState {
    /// Only ordered scans with a row limit call this. Other scans keep the DFS queue
    /// and bisect-on-steal policy, without paying for a heap or ordered comparisons.
    fn index_new_work(&mut self) {
        for visit in self.queue.drain(..) {
            let item = visit.work;
            let start = match &item.0 {
                FrontierWork::Lease(lease) => lease.row_range.start,
                FrontierWork::Scout(scout) => scout.row_range.start,
            };
            self.prefix.unclaimed += 1;
            self.prefix.push(start, PrefixWork::Ready(Box::new(item)));
        }
        for run in self.runs.drain(..) {
            let (first, end) = run.cursor.snapshot();
            let count = end - first;
            if count == 0 {
                continue;
            }
            // Selection may skip a prefix. Its start is known without
            // invoking a format callback while holding the frontier lock.
            let start = run.first_start();
            self.prefix.unclaimed += count as u128;
            self.prefix.push(start, PrefixWork::Run(run, first));
        }
    }
}

impl Frontier {
    pub(crate) fn take_prefix(
        &self,
        expected: u64,
        allows: impl FnOnce(u64) -> bool,
    ) -> Option<(PrefixWork, Option<LazyScoutPermit>)> {
        let (work, permit) = {
            let mut state = self.state.lock();
            state.index_new_work();
            if !allows(state.prefix.heads.peek()?.start) {
                return None;
            }
            let next = state.prefix.heads.peek()?;
            let needs = match &next.work {
                PrefixWork::Ready(item) => item.0.needs_grant(&item.2),
                PrefixWork::Run(run, index) => run.needs_grant(*index),
            };
            // Reserve space for undiscovered work at the ordered head.
            // Once that file is active, all remaining slots can overlap it.
            let pioneer_active = state
                .prefix
                .pioneer
                .as_ref()
                .is_some_and(|(start, grant)| *start == expected && grant.strong_count() != 0);
            let mut permit = self.reserve(needs, next.start > expected && !pioneer_active)?;
            if next.start == expected
                && let Some(grant) = &permit
            {
                state.prefix.pioneer = Some((expected, Arc::downgrade(grant)));
            }
            let mut head = state.prefix.heads.pop()?;
            if let PrefixWork::Ready(item) = &mut head.work
                && let Some(grant) = permit.take()
            {
                item.0.attach(&mut item.2, grant);
            }
            state.prefix.unclaimed -= 1;
            if !matches!(&head.work, PrefixWork::Ready(item) if matches!(&item.0, FrontierWork::Lease(_)))
            {
                state.active_scouts += 1;
            }
            (head.work, permit)
        };
        if let PrefixWork::Run(run, index) = &work {
            // The heap exclusively owns this run. No lookahead or steal is allowed
            // to advance the same cursor outside this path.
            let claimed = run.cursor.claim_at(*index);
            debug_assert_eq!(claimed, Some(*index));
            if run.cursor.remaining() > 0 {
                let next = *index + 1;
                if let Some(range) = run.row_range(next) {
                    let mut state = self.state.lock();
                    if !state.closed {
                        state
                            .prefix
                            .push(range.start, PrefixWork::Run(Arc::clone(run), next));
                        drop(state);
                        let _ = self.waiters.notify_one();
                    }
                }
            }
        }
        Some((work, permit))
    }
}

#[cfg(all(test, target_pointer_width = "64", not(all(loom, feature = "loom"))))]
mod tests {
    use std::ops::Range;
    use std::sync::Arc;

    use roaring::RoaringTreemap;
    use vortex_array::dtype::DType;
    use vortex_array::scalar::Scalar;
    use vortex_error::VortexResult;

    use super::{Frontier, PartitionRun, PrefixWork};
    use crate::plan::{
        ConstantLeaf, PartitionIndex, PartitionSource, Plan, RowSequence, RowSet, ScanQuery,
        SeekGranularity,
    };

    #[derive(Debug)]
    struct VirtualChunks;

    impl PartitionSource for VirtualChunks {
        fn may_open_files(&self) -> bool {
            false
        }

        fn region_count(&self) -> usize {
            (1usize << 32) + 2
        }

        fn positions(&self) -> Option<&dyn PartitionIndex> {
            Some(self)
        }

        fn dtype(&self) -> &DType {
            &DType::Null
        }

        fn materialize(&self, index: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
            assert!(index < self.region_count());
            Ok(ConstantLeaf::new(Scalar::null(DType::Null), 1).into_plan())
        }
    }

    impl PartitionIndex for VirtualChunks {
        fn row_count(&self) -> u64 {
            self.region_count() as u64
        }

        fn child_row_range(&self, index: usize) -> Range<u64> {
            index as u64..index as u64 + 1
        }
    }

    #[test]
    fn sparse_visit_count_is_independent_of_point_representation() {
        let points: Vec<_> = (0..=4096_u64).map(|i| i << 20).collect();
        for rows in [
            RowSet::Indices(points.clone().into()),
            RowSet::from_sorted_unique_indices(points.clone()),
        ] {
            let (run, _) = PartitionRun::from_sequence(
                0,
                &RowSequence::OnDemand(Arc::new(VirtualChunks)),
                false,
                SeekGranularity::Row,
            )
            .with_selection(rows, false)
            .unwrap();
            assert_eq!(run.cursor.remaining(), points.len());
            for (ordinal, &point) in points.iter().enumerate() {
                assert_eq!(run.row_range(ordinal), Some(point..point + 1));
            }
        }
    }

    #[test]
    fn reverse_steal_across_a_billion_row_gap_keeps_only_two_dense_runs() {
        let end = VirtualChunks.row_count();
        let width = 1_u64 << 29;
        let mut bitmap = RoaringTreemap::new();
        bitmap.insert_range(0..width);
        bitmap.insert_range(end - width..end);
        for rows in [
            RowSet::from_ranges([0..width, end - width..end]),
            RowSet::from_roaring(bitmap),
        ] {
            let (run, _) = PartitionRun::from_sequence(
                0,
                &RowSequence::OnDemand(Arc::new(VirtualChunks)),
                true,
                SeekGranularity::Row,
            )
            .with_selection(rows, false)
            .unwrap();
            let tail = run.split(run.cursor.try_split().unwrap());
            assert_eq!(run.cursor.remaining(), width as usize);
            assert_eq!(tail.cursor.remaining(), width as usize);
            let boundary = width as usize;
            assert_eq!(run.gap_after(boundary - 2), None);
            assert_eq!(run.gap_after(boundary - 1), Some(width..end - width));
            assert_eq!(tail.row_range(boundary), Some(end - width..end - width + 1));
            assert_eq!(tail.physical_index(boundary), boundary - 1);
        }
    }

    #[test]
    fn bisect_and_ordered_prefix_reach_the_last_virtual_chunks() {
        let first = u32::MAX as usize;
        let end = VirtualChunks.region_count();
        let run = || {
            Arc::new(PartitionRun::from_sequence(
                0,
                &RowSequence::OnDemand(Arc::new(VirtualChunks)),
                false,
                SeekGranularity::Row,
            ))
        };
        let frontier = Frontier::new();
        frontier.push_partition_run(run());
        let (owner, _) = frontier.steal_run().unwrap();
        assert_eq!(owner.cursor.claim_batch(first), Some((0, first)));
        let (tail, stolen) = frontier.steal_run().unwrap();
        assert!(stolen);
        assert_eq!(owner.cursor.claim_next(), Some(first));
        for index in first + 1..end {
            assert_eq!(tail.cursor.claim_next(), Some(index));
            assert_eq!(
                tail.materialize_child(index, None).unwrap().unwrap().0,
                VirtualChunks.child_row_range(index)
            );
        }
        assert!(frontier.is_exhausted());

        // Restrict the real ordered run to the final three children. The
        // successor publication must carry the head across the 32-bit boundary.
        let frontier = Frontier::new();
        let (ordered, _) = PartitionRun::from_sequence(
            0,
            &RowSequence::OnDemand(Arc::new(VirtualChunks)),
            false,
            SeekGranularity::Row,
        )
        .with_selection(RowSet::from_range(first as u64..end as u64), false)
        .unwrap();
        frontier.push_partition_run(Arc::new(ordered));
        assert_eq!(frontier.unclaimed_work(), 3);
        for index in first..end {
            let Some((PrefixWork::Run(run, ordinal), _)) =
                frontier.take_prefix(index as u64, |start| start == index as u64)
            else {
                panic!("missing ordered child {index}")
            };
            assert_eq!(ordinal, index);
            assert_eq!(run.cursor.snapshot(), (index + 1, end));
            frontier.finish_scout();
        }
        assert!(frontier.is_exhausted());
    }
}
