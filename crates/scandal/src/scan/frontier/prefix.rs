//! Ordered admission. Index only the next child of each open run, never its tail.
//! A worker removes that head under the frontier lock, then discovers and publishes its
//! successor outside the lock before doing any I/O. A format callback cannot stall peers.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::{Arc, Weak};

use super::{DiscoveryGuard, ExpansionPermit, Frontier, PartitionRun, QueuedSubtree};
use crate::scan::planner::traversal::SubtreeStep;

#[derive(Debug)]
pub(in crate::scan) enum PrefixWork {
    Ready(Box<QueuedSubtree>),
    Run(Arc<PartitionRun>, usize),
}

impl PrefixWork {
    fn step(&self) -> SubtreeStep {
        match self {
            Self::Ready(queued_subtree) => queued_subtree.step,
            Self::Run(run, ordinal) => run.next_step(*ordinal),
        }
    }
}

#[derive(Debug)]
struct Head {
    delivery_row_start: u64,
    serial: u64,
    work: PrefixWork,
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        (other.delivery_row_start, other.serial).cmp(&(self.delivery_row_start, self.serial))
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.delivery_row_start == other.delivery_row_start && self.serial == other.serial
    }
}

impl Eq for Head {}

#[derive(Debug, Default)]
pub(super) struct PrefixQueue {
    heads: BinaryHeap<Head>,
    pioneer: Option<(u64, Weak<super::expansion_permits::ExpansionPermit>)>,
    serial: u64,
    pub(super) unclaimed: u128,
}

impl PrefixQueue {
    pub(super) fn has_head(&self) -> bool {
        !self.heads.is_empty()
    }

    fn push(&mut self, delivery_row_start: u64, work: PrefixWork) {
        self.heads.push(Head {
            delivery_row_start,
            serial: self.serial,
            work,
        });
        self.serial = self.serial.wrapping_add(1);
    }
    pub(super) fn offer_ready(&mut self, item: QueuedSubtree) {
        let delivery_row_start = item
            .subtree
            .subtree_context
            .row_placement
            .delivery_row_range()
            .map_or(0, |range| range.start);
        self.unclaimed += 1;
        self.push(delivery_row_start, PrefixWork::Ready(Box::new(item)));
    }

    pub(super) fn offer_run(&mut self, run: Arc<PartitionRun>) {
        let (first, end) = run.cursor.snapshot();
        if first < end {
            self.unclaimed += (end - first) as u128;
            self.push(run.first_delivery_row_start(), PrefixWork::Run(run, first));
        }
    }
}

impl Frontier {
    /// Lookahead can also start before the first payload has supplied
    /// a coalescing profile. Inspect the same head the next turn would claim.
    pub(in crate::scan) fn has_lazy_prefix(&self) -> bool {
        if !self.uses_prefix() {
            return false;
        }
        self.state
            .lock()
            .prefix
            .heads
            .peek()
            .is_some_and(|head| head.work.step() == SubtreeStep::Expand)
    }

    pub(in crate::scan) fn take_prefix(
        self: &Arc<Self>,
        admit: impl FnOnce(u64, SubtreeStep, Option<usize>) -> Option<u64>,
    ) -> Option<(PrefixWork, Option<Arc<ExpansionPermit>>, DiscoveryGuard)> {
        // Keep the pioneer charged through reservation, including the
        // unsuccessful path. Drop the pin only after releasing the mutex.
        let pioneer;
        let (work, expansion_permit, discovery_guard) = {
            let mut state = self.state.lock();
            let next = state.prefix.heads.peek()?;
            let (needs, ordinal_count) = match &next.work {
                PrefixWork::Ready(item) => (item.needs_expansion_permit, None),
                PrefixWork::Run(run, ordinal) => (
                    run.needs_expansion_permit(*ordinal),
                    Some(run.ordinal_count),
                ),
            };
            let expected = admit(next.delivery_row_start, next.work.step(), ordinal_count)?;
            // Reserve space for undiscovered work at the ordered head.
            // Once that file is active, all remaining slots can overlap it.
            pioneer = state
                .prefix
                .pioneer
                .as_ref()
                .filter(|(delivery_row_start, _)| *delivery_row_start == expected)
                .and_then(|(_, expansion_permit)| expansion_permit.upgrade());
            let mut expansion_permit = self.try_acquire_expansion_permit(
                needs,
                next.delivery_row_start > expected && pioneer.is_none(),
            )?;
            if next.delivery_row_start == expected
                && let Some(expansion_permit) = &expansion_permit
            {
                state.prefix.pioneer = Some((expected, Arc::downgrade(expansion_permit)));
            }
            let mut head = state.prefix.heads.pop()?;
            if let PrefixWork::Ready(item) = &mut head.work
                && let Some(expansion_permit) = expansion_permit.take()
            {
                item.subtree.pending_expansion_permit = Some(expansion_permit);
            }
            state.prefix.unclaimed -= 1;
            self.sync_unclaimed_hint(&state);
            (
                head.work,
                expansion_permit,
                self.discovery_guard(&mut state),
            )
        };
        if let PrefixWork::Run(run, ordinal) = &work {
            // The heap exclusively owns this run. No lookahead or steal is allowed
            // to advance the same cursor outside this path.
            let claimed = run.cursor.claim_at(*ordinal);
            debug_assert_eq!(claimed, Some(*ordinal));
        }
        Some((work, expansion_permit, discovery_guard))
    }

    /// Derive the next head from the validated current end and any proven
    /// sparse gap. No speculative lookup can strand an unclaimed suffix.
    pub(crate) fn advance_prefix(&self, run: &Arc<PartitionRun>, delivery_row_start: u64) -> bool {
        let (next, end) = run.cursor.snapshot();
        if next == end {
            return false;
        }
        let mut state = self.state.lock();
        if state.closed {
            return false;
        }
        state
            .prefix
            .push(delivery_row_start, PrefixWork::Run(Arc::clone(run), next));
        self.sync_unclaimed_hint(&state);
        drop(state);
        let _ = self.waiters.notify_one();
        true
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
    use crate::format::SubtreeDemand;
    use crate::plan::{
        ConstantLeaf, PartitionRowIndex, PartitionSequence, PartitionSource, Plan, RowSet,
        SeekGranularity,
    };

    #[derive(Debug)]
    struct VirtualChunks;

    impl PartitionSource for VirtualChunks {
        fn may_need_expansion_permit(&self) -> bool {
            false
        }

        fn partition_count(&self) -> usize {
            (1usize << 32) + 2
        }

        fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
            Some(self)
        }

        fn dtype(&self) -> &DType {
            &DType::Null
        }

        fn partition_plan(
            &self,
            index: usize,
            _: Option<&SubtreeDemand>,
        ) -> VortexResult<Arc<Plan>> {
            assert!(index < self.partition_count());
            Ok(ConstantLeaf::new(Scalar::null(DType::Null), 1).into_plan())
        }
    }

    impl PartitionRowIndex for VirtualChunks {
        fn row_count(&self) -> u64 {
            self.partition_count() as u64
        }

        fn partition_row_range(&self, index: usize) -> Range<u64> {
            index as u64..index as u64 + 1
        }
    }

    #[test]
    fn sparse_ordinal_count_is_independent_of_point_representation() {
        let points: Vec<_> = (0..=4096_u64).map(|i| i << 20).collect();
        for rows in [
            RowSet::indexed(points.clone().into()).unwrap(),
            RowSet::from_indices(points.clone()).unwrap(),
        ] {
            let (run, _) = PartitionRun::from_sequence(
                0,
                &PartitionSequence::OnDemand(Arc::new(VirtualChunks)),
                false,
                SeekGranularity::Row,
            )
            .with_selection(rows, false)
            .unwrap();
            assert_eq!(run.cursor.remaining(), points.len());
            for (ordinal, &point) in points.iter().enumerate() {
                assert_eq!(run.delivery_range_hint(ordinal), Some(point..point + 1));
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
            RowSet::from_roaring(bitmap).unwrap(),
        ] {
            let (run, _) = PartitionRun::from_sequence(
                0,
                &PartitionSequence::OnDemand(Arc::new(VirtualChunks)),
                true,
                SeekGranularity::Row,
            )
            .with_selection(rows, false)
            .unwrap();
            let tail = run.with_cursor(run.cursor.try_bisect().unwrap());
            assert_eq!(run.cursor.remaining(), width as usize);
            assert_eq!(tail.cursor.remaining(), width as usize);
            let boundary = width as usize;
            assert_eq!(run.gap_after(boundary - 2), None);
            assert_eq!(run.gap_after(boundary - 1), Some(width..end - width));
            assert_eq!(
                tail.delivery_range_hint(boundary),
                Some(end - width..end - width + 1)
            );
            assert_eq!(tail.physical_index(boundary), boundary - 1);
        }
    }

    #[test]
    fn bisect_and_ordered_prefix_reach_the_last_virtual_chunks() {
        let first = u32::MAX as usize;
        let end = VirtualChunks.partition_count();
        let run = || {
            Arc::new(PartitionRun::from_sequence(
                0,
                &PartitionSequence::OnDemand(Arc::new(VirtualChunks)),
                false,
                SeekGranularity::Row,
            ))
        };
        let frontier = Arc::new(Frontier::new());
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
                Some(VirtualChunks.partition_row_range(index))
            );
        }
        assert!(frontier.is_exhausted());

        // Restrict the real ordered run to the final three children. The
        // successor publication must carry the head across the 32-bit boundary.
        let frontier = Arc::new(Frontier {
            traversal_mode: super::super::TraversalMode::OrderedOutput,
            ..Default::default()
        });
        let (ordered, _) = PartitionRun::from_sequence(
            0,
            &PartitionSequence::OnDemand(Arc::new(VirtualChunks)),
            false,
            SeekGranularity::Row,
        )
        .with_selection(RowSet::from_range(first as u64..end as u64), false)
        .unwrap();
        frontier.push_partition_run(Arc::new(ordered));
        assert_eq!(frontier.unclaimed_work(), 3);
        for index in first..end {
            let Some((PrefixWork::Run(run, ordinal), _, _discovery_guard)) =
                frontier.take_prefix(|start, _, _| (start == index as u64).then_some(start))
            else {
                panic!("missing ordered child {index}")
            };
            assert_eq!(ordinal, index);
            frontier.advance_prefix(
                &run,
                run.child(index)
                    .unwrap()
                    .row_placement
                    .delivery_row_range()
                    .unwrap()
                    .end,
            );
            assert_eq!(run.cursor.snapshot(), (index + 1, end));
        }
        assert!(frontier.is_exhausted());
    }
}
