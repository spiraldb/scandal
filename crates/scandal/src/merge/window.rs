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
                    &crate::plan::ReadBuffers::empty(),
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
