//! Expand the metadata needed to balance [Split]s with the sans-I/O [Splitter].
//!
//! An optional `ScanRequest` enables file and zone pruning. Each split carries
//! a root row range, an estimate of live rows and a windowed plan.

mod builder;
mod classify;
mod frontier;
mod partition;
mod segment;
#[cfg(test)]
mod tests;

use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use vortex_error::VortexResult;

use crate::format::ExpansionRequest;
use crate::io::IoScheduler;
use crate::plan::Plan;
use crate::sync::{WaitQueue, Waiter};

pub use builder::SplitterBuilder;
use frontier::Frontier;

/// A balanced, self-contained distributed partition of a `Plan` (`DESIGN.md` §1).
#[derive(Clone, Debug)]
pub struct Split {
    /// Global ordinal row range `[start..end)` covered by this split in the root `Plan`.
    pub root_row_range: Range<u64>,
    /// Estimated (or exact post-prune / post-delete) surviving rows in this split.
    pub estimated_live_rows: u64,
    /// Self-contained executable `Plan` scoped strictly to this split's assigned rows.
    pub plan: Arc<Plan>,
}

impl Split {
    /// Builds a serializable [`crate::split::SplitDescriptor`] for this split.
    #[must_use]
    pub fn descriptor(&self) -> crate::split::SplitDescriptor {
        let mut objects = Vec::new();
        crate::split::wire::collect_object_descriptors(&self.plan, &mut objects);
        crate::split::SplitDescriptor::new(
            self.root_row_range.clone(),
            self.estimated_live_rows,
            objects,
            Vec::new(),
        )
    }
}

/// Explicit observable state of [`Splitter`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SplitterState {
    Pending,
    Expanding,
    Done,
}

/// Progress result returned by [`Splitter::step`].
#[derive(Debug)]
pub enum SplitterProgress {
    Blocked(Waiter),
    Done(Vec<Split>),
}

/// Controls how deeply [`Splitter`] expands `Plan::Lazy` hierarchies.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ExpansionDepth {
    /// Expands `Plan::Lazy` nodes down to concrete file/chunk plans (capturing footer metadata
    /// and allowing in-process `Scan` execution directly on `Split::plan`), while keeping whole
    /// files/chunks intact whenever they already balance across `target_splits`.
    ToConcretePlans,
    /// Expands `Plan::Lazy` breadth-first level-by-level and stops expanding further `Plan::Lazy`
    /// children as soon as unfiltered segments can already balance `target_splits` (`DESIGN.md` §1).
    MinimalHierarchy,
}

/// Telemetry counters recorded by [`Splitter`] during metadata expansion and pruning.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SplitterStats {
    pub lazy_expansions: usize,
    pub zones_evaluated: usize,
    /// Physical segments eliminated in full during discovery and pruning.
    pub segments_pruned: usize,
    pub pruned_rows: u64,
    pub delete_sources_resolved: usize,
    pub deleted_rows: u64,
}

#[derive(Debug)]
enum SplitterPhase {
    Pending {
        root_plan: Arc<Plan>,
        total: u64,
        request: Box<ExpansionRequest>,
    },
    Expanding(Frontier),
    Done,
}

/// Sans-IO distributed partitioner (`Scan::splitter(plan, target_splits)`).
#[derive(Debug)]
pub struct Splitter {
    target_splits: usize,
    scheduler: Arc<IoScheduler>,
    expansion_depth: ExpansionDepth,
    respect_seek_granularity: bool,
    wake_queue: Arc<WaitQueue>,
    stats: SplitterStats,
    phase: SplitterPhase,
}

impl Splitter {
    /// Configure partitioning of a physical plan.
    pub fn builder(plan: Arc<Plan>, target_splits: usize) -> SplitterBuilder {
        SplitterBuilder::new(plan, target_splits)
    }

    /// Returns the current [`SplitterState`].
    #[must_use]
    pub const fn state(&self) -> SplitterState {
        match self.phase {
            SplitterPhase::Pending { .. } => SplitterState::Pending,
            SplitterPhase::Expanding(_) => SplitterState::Expanding,
            SplitterPhase::Done => SplitterState::Done,
        }
    }

    /// Returns accumulated [`SplitterStats`].
    #[must_use]
    pub const fn stats(&self) -> SplitterStats {
        self.stats
    }

    /// Returns the bound [`IoScheduler`].
    #[must_use]
    pub const fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.scheduler
    }

    /// Capture dynamic predicates on the first call, then discover metadata
    /// until blocked or ready to balance. Discovery errors terminate the split.
    pub fn step(&mut self) -> VortexResult<SplitterProgress> {
        let mut frontier = match std::mem::replace(&mut self.phase, SplitterPhase::Done) {
            SplitterPhase::Done => return Ok(SplitterProgress::Done(Vec::new())),
            SplitterPhase::Pending {
                root_plan,
                total,
                mut request,
            } => {
                if total == 0 {
                    return Ok(SplitterProgress::Done(Vec::new()));
                }
                request.snapshot_predicates();
                Frontier::seed(root_plan, total, Arc::from(request))
            }
            SplitterPhase::Expanding(frontier) => frontier,
        };
        // Capture the epoch before polling so even a synchronous wake is visible.
        let waiter = self.wake_queue.waiter();
        let waker = Waker::from(Arc::clone(&self.wake_queue));
        let mut cx = Context::from_waker(&waker);
        match frontier.poll(
            &mut cx,
            self.target_splits,
            self.expansion_depth,
            &self.scheduler,
            &mut self.stats,
        )? {
            Poll::Pending => {
                self.phase = SplitterPhase::Expanding(frontier);
                Ok(SplitterProgress::Blocked(waiter))
            }
            Poll::Ready(segments) => Ok(SplitterProgress::Done(
                self.partition_segments(segments, &frontier.request)?,
            )),
        }
    }
}
