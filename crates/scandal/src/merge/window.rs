//! Choose one window and describe its reads without submitting anything.
//! The planner moves as a unit, including the tournament retained between
//! passthrough zones. Only the returned window may advance the driver.

use std::ops::Range;

use vortex_error::VortexResult;

use super::ahead::Offers;
use super::cluster::{MergeRunCursor, ZoneClusterPlanner};
use super::key::MergeKey;
use super::overlap::Overlap;
use super::plan_io::{MergeListCache, MergePlanIo};
use super::projection::MergeProjection;
use crate::io::IoScheduler;
use crate::kernel::{DuplicateKeyPolicy, SortOrder};
use crate::operator::ordered::ZoneKeySpans;
use crate::plan::IoRequest;
use crate::plan::ordered::OrderedWindow;

#[derive(Debug)]
pub(super) struct WindowPlanner<K> {
    runs: Vec<MergeRunCursor<K>>,
    initial: Vec<(usize, ZoneKeySpans<K>)>,
    heads: Option<ZoneClusterPlanner<K>>,
    exhausted: bool,
    order: SortOrder,
}

#[derive(Debug)]
pub(super) enum Window<K> {
    Passthrough {
        source_idx: usize,
        source_row_range: Range<u64>,
    },
    Keys {
        overlap: Overlap<K>,
        windows: Vec<Option<OrderedWindow>>,
        lists: MergeListCache,
        requests: Vec<IoRequest>,
        reuse: bool,
        offers: Offers,
    },
}

impl<K: MergeKey> WindowPlanner<K> {
    pub fn new(
        runs: Vec<MergeRunCursor<K>>,
        initial: Vec<(usize, ZoneKeySpans<K>)>,
        order: SortOrder,
    ) -> Self {
        let exhausted = runs.iter().all(|run| run.zones.is_empty());
        Self {
            runs,
            initial,
            heads: None,
            exhausted,
            order,
        }
    }

    pub const fn exhausted(&self) -> bool {
        self.exhausted
    }

    pub fn install(&mut self, spans: Vec<(usize, ZoneKeySpans<K>)>) {
        self.initial.extend(spans);
    }

    pub fn prepare(
        &mut self,
        active: Option<Overlap<K>>,
        page_rows: usize,
        projection: &MergeProjection,
        scheduler: &IoScheduler,
        policy: DuplicateKeyPolicy,
    ) -> VortexResult<Window<K>> {
        // Validate supplied bounds and decoded replacements in that order.
        // Even a single run may have millions of entries to validate.
        for (index, spans) in std::mem::take(&mut self.initial) {
            let run = &mut self.runs[index];
            run.zones = MergePlanIo::build_run_zones(&run.plan, Some(spans), self.order)?;
        }

        let mut overlap = if let Some(active) = active {
            active
        } else {
            let heads = self
                .heads
                .get_or_insert_with(|| ZoneClusterPlanner::new(&self.runs, self.order));
            // A passthrough reference exposes the original source schema.
            if projection.full
                && projection.uniform
                && let Some((source_idx, source_row_range)) =
                    heads.try_pop_passthrough(&mut self.runs)
            {
                self.exhausted = heads.exhausted();
                return Ok(Window::Passthrough {
                    source_idx,
                    source_row_range,
                });
            }
            let ranges = heads.pop_connected_overlap_cluster(&mut self.runs);
            self.exhausted = heads.exhausted();
            Overlap::new(ranges)
        };

        let windows = overlap.refill(&self.runs, page_rows)?;
        let mut requests = Vec::new();
        let mut lists = MergeListCache::default();
        for (source, window) in windows.iter().enumerate() {
            if let Some(window) = window {
                MergePlanIo::collect_plan_reads_with_lists(
                    &window.plan,
                    &window.rows,
                    &projection.key_mask,
                    window.plan.dtype().is_nullable(),
                    source,
                    &mut lists,
                    &mut requests,
                )?;
            }
        }
        let reuse = overlap.needs_refill();
        let offers = Offers::for_pages(&windows, &requests, projection, scheduler, policy);
        Ok(Window::Keys {
            offers,
            overlap,
            windows,
            lists,
            requests,
            reuse,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;
    use std::task::Wake;
    use std::thread::{self, ThreadId};

    use vortex_array::scalar::Scalar;
    use vortex_error::{VortexResult, vortex_bail};

    use crate::io::IoScheduler;
    use crate::kernel::{DuplicateKeyPolicy, KeyEncode, ProbeKey, SortOrder, ZoneKeySpan};
    use crate::merge::{Merge, MergeKey, MergeProgress};
    use crate::plan::{ColumnSelection, ConstantLeaf, FieldOrdinal};

    #[derive(Clone, Debug)]
    struct EqualKey(ThreadId);

    impl KeyEncode for EqualKey {
        fn encode_le(&self, _: &mut Vec<u8>) {
            unreachable!()
        }
    }

    impl ProbeKey for EqualKey {
        fn cmp_order(&self, _: &Self, _: SortOrder) -> Ordering {
            assert_ne!(thread::current().id(), self.0, "compared zones in driver");
            Ordering::Equal
        }

        fn from_scalar(_: &Scalar) -> Option<Self> {
            None
        }
    }

    impl MergeKey for EqualKey {}

    struct PanicOnWake;

    impl Wake for PanicOnWake {
        fn wake(self: Arc<Self>) {
            panic!("host wake failed");
        }
    }

    #[test]
    fn connected_tournament_moves_off_driver_and_survives_panicking_wake() -> VortexResult<()> {
        let plan = ConstantLeaf::new(Scalar::from(0_i64), 4096).into_plan();
        let key = EqualKey(thread::current().id());
        let run = || {
            let bounds = (0..4096)
                .map(|i| {
                    (
                        i..i + 1,
                        ZoneKeySpan::Bounded {
                            min: key.clone(),
                            max: key.clone(),
                            has_nulls: false,
                        },
                    )
                })
                .collect();
            (Arc::clone(&plan), Some(bounds))
        };
        let mut merge = Merge::builder(
            vec![run(), run()],
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            DuplicateKeyPolicy::KeepAll,
            Arc::new(IoScheduler::default()),
        )
        .with_window_rows(8)
        .start()?;
        let MergeProgress::Compute(work) = merge.step()? else {
            vortex_bail!("expected tournament work");
        };
        assert_eq!(merge.num_sources(), 2);
        assert!(
            merge
                .source_plan(1)
                .is_some_and(|source| Arc::ptr_eq(source, &plan))
        );
        let MergeProgress::Blocked(waiter) = merge.step()? else {
            vortex_bail!("expected pending tournament");
        };
        let _registration = waiter
            .register_scoped(Arc::new(PanicOnWake).into())
            .expect("pending");
        let result = thread::spawn(move || work.execute())
            .join()
            .expect("tournament");
        assert!(catch_unwind(AssertUnwindSafe(|| merge.complete(result))).is_err());
        assert!(waiter.has_advanced());
        let MergeProgress::Compute(keys) = merge.step()? else {
            vortex_bail!("expected key work after tournament");
        };
        drop(keys);
        assert!(merge.step().is_err());
        Ok(())
    }
}
