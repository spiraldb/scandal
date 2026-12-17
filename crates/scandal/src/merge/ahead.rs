//! In a merge retaining every input, the tournament determines *when* each
//! payload is needed. Its physical inputs can overlap the remote key read.
//! A source keeps at most one page of revocable interest across peer cuts.

use std::sync::Arc;

use super::plan_io::MergePlanIo;
use super::projection::MergeProjection;
use super::reads::ReadScope;
use crate::io::scheduler::ReadAheadLease;
use crate::io::{IoRequest, IoScheduler};
use crate::kernel::DuplicateKeyPolicy;
use crate::plan::ordered::OrderedWindow;

#[derive(Debug, Default)]
pub(super) struct Offers(Vec<(usize, Vec<IoRequest>)>);

impl Offers {
    pub fn for_pages(
        windows: &[Option<OrderedWindow>],
        keys: &[IoRequest],
        projection: &MergeProjection,
        scheduler: &IoScheduler,
        policy: DuplicateKeyPolicy,
    ) -> Self {
        if policy == DuplicateKeyPolicy::LastWriteWins
            || projection.payload_mask.is_empty()
            || !keys.iter().any(|r| {
                scheduler
                    .latency_profile(r.target.object)
                    .is_some_and(|p| p.is_high_latency())
            })
        {
            return Self::default();
        }
        let share = scheduler.prefetch_headroom_bytes() / windows.len().max(1);
        let mut offers = Vec::new();
        for (source, window) in windows.iter().enumerate() {
            let Some(window) = window else { continue };
            let mut requests = Vec::new();
            // An optional probe must not publish a failure. The ordinary
            // winner path will plan the exact input when it is required.
            if MergePlanIo::collect_plan_reads(
                &window.plan,
                &window.rows,
                &projection.payload_mask,
                false,
                &mut requests,
            )
            .is_err()
            {
                requests.clear();
            }
            let mut remaining = share;
            requests.retain(|r| {
                let Some(left) = remaining.checked_sub(r.target.read.len()) else {
                    return false;
                };
                if !scheduler
                    .latency_profile(r.target.object)
                    .is_some_and(|p| p.is_high_latency())
                {
                    return false;
                }
                remaining = left;
                true
            });
            offers.push((source, requests));
        }
        Self(offers)
    }
}

#[derive(Debug, Default)]
pub(super) struct Lookahead {
    scope: Option<Box<ReadScope>>,
    pages: Vec<Option<ReadAheadLease>>,
}

impl Lookahead {
    pub fn issue(&mut self, scheduler: &Arc<IoScheduler>, offers: Offers) {
        if offers.0.is_empty() {
            return;
        }
        let io = self
            .scope
            .get_or_insert_with(|| Box::new(ReadScope::new(scheduler)));
        for (source, requests) in offers.0 {
            if source >= self.pages.len() {
                self.pages.resize_with(source + 1, || None);
            }
            self.pages[source] = (!requests.is_empty()).then(|| {
                ReadAheadLease::stage_with_hints(
                    scheduler,
                    &mut io.session,
                    &requests,
                    requests.len(),
                )
            });
        }
        io.scope.flush(&mut io.session);
    }
}
