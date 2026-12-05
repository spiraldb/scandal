//! Coarse lock-amortized `Frontier` (`Scout` back / pruned `Lease` front) with `ConcatRun` bisect-on-steal.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::Mutex;
use smallvec::SmallVec;

use crate::kernel::Cursor;
use crate::plan::{ConjunctSatisfaction, Plan, RowSet, SeekGranularity};

/// Inline-allocated per-conjunct satisfaction vector (`0` heap allocs for `<= 8` conjuncts on `None`/`All`).
pub type SatisfactionVec = SmallVec<[ConjunctSatisfaction; 8]>;

/// A metadata-scout unit at the back of the `Frontier`.
#[derive(Clone, Debug)]
pub struct Scout {
    pub row_range: Range<u64>,
    pub plan: Arc<Plan>,
}

/// A pruned work unit at the front of the `Frontier` (DFS priority for TTFB / `LIMIT`).
#[derive(Clone, Debug)]
pub struct Lease {
    pub row_range: Range<u64>,
    pub live_rows: RowSet,
    pub plan: Arc<Plan>,
}

/// Work item popped from `Frontier`.
#[derive(Clone, Debug)]
pub enum FrontierWork {
    Lease(Lease),
    Scout(Scout),
}

/// Shared multi-child `Plan::Concat` run backed by a single-`AtomicU64` `Cursor` for bisect-on-steal.
#[derive(Debug)]
pub struct ConcatRun {
    pub cursor: Cursor,
    pub children: Arc<[Arc<Plan>]>,
    pub row_offsets: Arc<[u64]>,
    pub owned: AtomicBool,
    pub(crate) satisfaction: SatisfactionVec,
}

impl ConcatRun {
    /// Creates a new `ConcatRun` over `children` starting at `base_offset`.
    #[must_use]
    pub fn new(
        base_offset: u64,
        children: Vec<Arc<Plan>>,
        seek_granularity: SeekGranularity,
    ) -> Self {
        let mut row_offsets = Vec::with_capacity(children.len() + 1);
        let mut off = base_offset;
        row_offsets.push(off);
        for c in &children {
            off = off.saturating_add(c.row_count());
            row_offsets.push(off);
        }
        let count = u32::try_from(children.len()).unwrap_or(u32::MAX);
        Self {
            cursor: Cursor::new(0, count, seek_granularity),
            children: Arc::from(children),
            row_offsets: Arc::from(row_offsets),
            owned: AtomicBool::new(false),
            satisfaction: SatisfactionVec::new(),
        }
    }

    #[must_use]
    pub(crate) fn with_satisfaction(mut self, satisfaction: SatisfactionVec) -> Self {
        self.satisfaction = satisfaction;
        self
    }
}

/// Coarse lock-amortized `Frontier` (`Lease`s at front, `Scout`s at back, `ConcatRun`s for bisect-on-steal).
#[derive(Debug, Default)]
pub struct Frontier {
    inner: Mutex<VecDeque<(FrontierWork, SatisfactionVec)>>,
    runs: Mutex<Vec<Arc<ConcatRun>>>,
    active_scouts: AtomicUsize,
}

impl Frontier {
    /// Creates an empty `Frontier`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Pushes a pruned `Lease` to the front (DFS priority for TTFB / `LIMIT`).
    pub fn push_lease(&self, lease: Lease) {
        self.push_lease_with_satisfaction(lease, SatisfactionVec::new());
    }

    pub(crate) fn push_lease_with_satisfaction(&self, lease: Lease, satisfaction: SatisfactionVec) {
        self.inner
            .lock()
            .push_front((FrontierWork::Lease(lease), satisfaction));
    }

    /// Pushes a `Scout` to the back.
    pub fn push_scout(&self, scout: Scout) {
        self.push_scout_with_satisfaction(scout, SatisfactionVec::new());
    }

    pub(crate) fn push_scout_with_satisfaction(&self, scout: Scout, satisfaction: SatisfactionVec) {
        self.inner
            .lock()
            .push_back((FrontierWork::Scout(scout), satisfaction));
    }

    /// Registers a multi-child `ConcatRun` for lock-free `Cursor::claim_next` + `try_split` stealing.
    pub fn push_concat_run(&self, run: Arc<ConcatRun>) {
        self.runs.lock().push(run);
    }

    /// Pops the next unit of work (`Lease`s first, then `Scout`s).
    /// Increments `active_scouts` when returning a `Scout`.
    #[must_use]
    pub fn pop(&self) -> Option<FrontierWork> {
        self.pop_with_satisfaction().map(|(work, _)| work)
    }

    #[must_use]
    pub(crate) fn pop_with_satisfaction(&self) -> Option<(FrontierWork, SatisfactionVec)> {
        let (work, satisfaction) = self.inner.lock().pop_front()?;
        if matches!(work, FrontierWork::Scout(_)) {
            self.active_scouts.fetch_add(1, Ordering::AcqRel);
        }
        Some((work, satisfaction))
    }

    /// Claims the next chunk from an active `ConcatRun`, or bisect-steals via `Cursor::try_split()`.
    /// Returns `(ConcatRun, was_stolen)`.
    #[must_use]
    pub fn steal_run(&self) -> Option<(Arc<ConcatRun>, bool)> {
        let mut runs = self.runs.lock();
        for run in runs.iter() {
            if run.cursor.remaining() > 0 {
                if !run.owned.swap(true, Ordering::AcqRel) {
                    return Some((Arc::clone(run), false));
                }
                if let Some(stolen_cursor) = run.cursor.try_split() {
                    let stolen_run = Arc::new(ConcatRun {
                        cursor: stolen_cursor,
                        children: Arc::clone(&run.children),
                        row_offsets: Arc::clone(&run.row_offsets),
                        owned: AtomicBool::new(true),
                        satisfaction: run.satisfaction.clone(),
                    });
                    runs.push(Arc::clone(&stolen_run));
                    return Some((stolen_run, true));
                }
                return Some((Arc::clone(run), false));
            }
        }
        None
    }

    /// Marks a `Scout` expansion as started.
    pub fn begin_scout(&self) {
        self.active_scouts.fetch_add(1, Ordering::AcqRel);
    }

    /// Marks a `Scout` expansion as finished.
    pub fn finish_scout(&self) {
        self.active_scouts.fetch_sub(1, Ordering::AcqRel);
    }

    /// Returns `true` if the frontier is empty and no scouts are actively expanding.
    #[must_use]
    pub fn is_exhausted(&self) -> bool {
        let empty = self.inner.lock().is_empty();
        let runs_done = self.runs.lock().iter().all(|r| r.cursor.remaining() == 0);
        empty && runs_done && self.active_scouts.load(Ordering::Acquire) == 0
    }
}
