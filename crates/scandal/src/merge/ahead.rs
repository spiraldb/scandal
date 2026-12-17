//! In a merge retaining every input, the tournament determines *when* each
//! payload is needed. Its physical inputs can overlap the remote key read.
//! A source keeps at most one page of revocable interest across peer cuts.

use std::sync::Arc;

use super::key::MergeKey;
use super::overlap::Overlap;
use super::plan_io::MergePlanIo;
use super::projection::MergeProjection;
use crate::io::{IoIntent, IoRequest, IoScheduler, IoScope, ReadHint};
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
            // A combine group can discard null parent structs.
            || (policy == DuplicateKeyPolicy::Combine && projection.struct_nullable)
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
        if share == 0 {
            return Self::default();
        }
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
            if !requests.is_empty() {
                offers.push((source, requests));
            }
        }
        Self(offers)
    }
}

/// Each scope tracks every object it has touched. End its lifetime
/// with this page, even when a longer peer continues for many refills.
#[derive(Debug, Default)]
pub(super) struct Lookahead {
    pages: Vec<Option<IoScope>>,
}

impl Lookahead {
    pub fn issue(&mut self, scheduler: &Arc<IoScheduler>, offers: Offers) {
        for (source, requests) in offers.0 {
            if source >= self.pages.len() {
                self.pages.resize_with(source + 1, || None);
            }
            let scope = scheduler.scope();
            let mut session = scope.session();
            for request in requests {
                session.submit_placed(
                    request.target,
                    IoIntent::Hint(ReadHint::Prefetch),
                    request.placement(),
                );
            }
            scope.flush(&mut session);
            self.pages[source] = Some(scope);
        }
    }

    /// Transfer interest to required payload reads before retiring a page.
    pub fn retire<K: MergeKey>(&mut self, active: Option<&Overlap<K>>) {
        let Some(active) = active else {
            self.pages.clear();
            return;
        };
        for (source, page) in self.pages.iter_mut().enumerate() {
            if !active.has_page(source) {
                *page = None;
            }
        }
    }
}
