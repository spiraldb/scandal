//! Ordered LIMIT admission. Index only the next child of each open run, never its tail.
//! A worker removes that head under the frontier lock, then discovers and publishes its
//! successor outside the lock before doing any I/O. A format callback cannot stall peers.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;

use super::{
    ConcatRun, Frontier, FrontierState, FrontierWork, LeaseEvidenceVec, RunSource, SatisfactionVec,
};

type Ready = (FrontierWork, SatisfactionVec, LeaseEvidenceVec);

#[derive(Debug)]
pub(crate) enum PrefixWork {
    Ready(Box<Ready>),
    Run(Arc<ConcatRun>, u32),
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
    serial: u64,
    pub(super) unclaimed: usize,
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
        for item in self.queue.drain(..) {
            let start = match &item.0 {
                FrontierWork::Lease(lease) => lease.row_range.start,
                FrontierWork::Scout(scout) => scout.row_range.start,
            };
            self.prefix.unclaimed += 1;
            self.prefix.push(start, PrefixWork::Ready(Box::new(item)));
        }
        for run in self.runs.drain(..) {
            let count = run.cursor.remaining();
            if count == 0 {
                continue;
            }
            // Runs are registered once, before the first claim. Sequence ranges
            // partition their entire parent and therefore begin at base_offset.
            let start = match &run.source {
                RunSource::Eager { row_ranges, .. } => row_ranges[0].start,
                RunSource::Sequence { base_offset, .. } => *base_offset,
            };
            self.prefix.unclaimed += count as usize;
            self.prefix.push(start, PrefixWork::Run(run, 0));
        }
    }
}

impl Frontier {
    pub(crate) fn take_prefix(&self, allows: impl FnOnce(u64) -> bool) -> Option<PrefixWork> {
        let work = {
            let mut state = self.state.lock();
            state.index_new_work();
            if !allows(state.prefix.heads.peek()?.start) {
                return None;
            }
            let head = state.prefix.heads.pop()?;
            state.prefix.unclaimed -= 1;
            if !matches!(&head.work, PrefixWork::Ready(item) if matches!(&item.0, FrontierWork::Lease(_)))
            {
                state.active_scouts += 1;
            }
            head.work
        };
        if let PrefixWork::Run(run, index) = &work {
            // The heap exclusively owns this run. No lookahead or steal is allowed
            // to advance the same cursor outside this path.
            let claimed = run.cursor.claim_at(*index);
            debug_assert_eq!(claimed, Some(*index));
            if run.cursor.remaining() > 0 {
                let next = *index + 1;
                if let Some(range) = run.row_range(next as usize) {
                    self.state
                        .lock()
                        .prefix
                        .push(range.start, PrefixWork::Run(Arc::clone(run), next));
                    let _ = self.waiters.notify_one();
                }
            }
        }
        Some(work)
    }
}
