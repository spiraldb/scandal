//! `Splitter`: partitions a `Plan` into `n` distributed `Split`s.

use std::ops::Range;
use std::sync::Arc;

use crate::plan::Plan;
use crate::sync::Waiter;

/// A distributed partition of a `Plan`.
#[derive(Clone, Debug)]
pub struct Split {
    pub row_range: Range<u64>,
    pub plan: Arc<Plan>,
}

/// Explicit state machine for `Splitter`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SplitState {
    Pending,
    Done,
}

/// Progress result from `Splitter::step`.
#[derive(Debug)]
pub enum SplitProgress {
    Blocked(Waiter),
    Done(Vec<Split>),
}

/// Partitions a `Plan` into `n` balanced `Split`s.
#[derive(Debug)]
pub struct Splitter {
    plan: Arc<Plan>,
    n: usize,
    state: SplitState,
}

impl Splitter {
    /// Creates a new `Splitter` targeting `n` partitions.
    #[must_use]
    pub fn new(plan: Arc<Plan>, n: usize) -> Self {
        Self {
            plan,
            n: n.max(1),
            state: SplitState::Pending,
        }
    }

    /// Returns the current `SplitState`.
    #[must_use]
    pub fn state(&self) -> SplitState {
        self.state
    }

    /// Advances splitting and returns `SplitProgress::Done(splits)`.
    pub fn step(&mut self) -> SplitProgress {
        self.state = SplitState::Done;
        let total = self.plan.row_count();
        if total == 0 {
            return SplitProgress::Done(Vec::new());
        }
        let n_u64 = u64::try_from(self.n).unwrap_or(u64::MAX).min(total);
        let base = total / n_u64;
        let rem = total % n_u64;
        let mut splits = Vec::with_capacity(usize::try_from(n_u64).unwrap_or(0));
        let mut start = 0;
        for i in 0..n_u64 {
            let len = base + u64::from(i < rem);
            let end = start + len;
            splits.push(Split {
                row_range: start..end,
                plan: Arc::clone(&self.plan),
            });
            start = end;
        }
        SplitProgress::Done(splits)
    }
}
