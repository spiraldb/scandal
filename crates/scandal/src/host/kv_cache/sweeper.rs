// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! [`BuiltKvCache`]: a configured cache and the background sweeper that deletes expired
//! entries from its object-store tiers.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

use super::object_store::ObjectStoreKvCache;
use crate::cache::{ScanKvCache, TieredKvCache};

/// How often object-store tiers are swept, and how much one sweep may delete.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct SweepSchedule {
    /// Seconds between sweeps; at least 1.
    pub every_secs: u64,
    /// Most objects one sweep deletes per tier, bounding each sweep's request burst.
    pub max_deletes_per_sweep: u64,
}

impl Default for SweepSchedule {
    /// Hourly, up to 10,000 deletes per tier.
    fn default() -> Self {
        Self {
            every_secs: 3_600,
            max_deletes_per_sweep: 10_000,
        }
    }
}

/// A configured KV cache: the scan-facing handle, the tiered backend for per-tier stats, and
/// the object-store tiers to sweep.
#[derive(Debug)]
pub struct BuiltKvCache {
    scan_cache: Arc<ScanKvCache>,
    backend: Arc<TieredKvCache>,
    object_tiers: Vec<Arc<ObjectStoreKvCache>>,
    sweep: Option<SweepSchedule>,
}

impl BuiltKvCache {
    pub(super) fn new(
        scan_cache: Arc<ScanKvCache>,
        backend: Arc<TieredKvCache>,
        object_tiers: Vec<Arc<ObjectStoreKvCache>>,
        sweep: Option<SweepSchedule>,
    ) -> Self {
        Self {
            scan_cache,
            backend,
            object_tiers,
            sweep,
        }
    }

    /// The handle scans use; pass it to `ScanRuntimeBuilder::with_kv_cache` or a table config.
    #[must_use]
    pub fn scan_cache(&self) -> &Arc<ScanKvCache> {
        &self.scan_cache
    }

    /// The tiered backend, for [`TieredKvCache::tier_stats`].
    #[must_use]
    pub fn backend(&self) -> &Arc<TieredKvCache> {
        &self.backend
    }

    /// The object-store tiers, for their own stats or a manual sweep.
    #[must_use]
    pub fn object_tiers(&self) -> &[Arc<ObjectStoreKvCache>] {
        &self.object_tiers
    }

    /// Starts sweeping the object-store tiers on `handle`, or returns `None` when there are none
    /// or sweeping is off. The first sweep runs at once; sweeping stops when the guard drops.
    #[must_use]
    pub fn spawn_sweeper(&self, handle: &tokio::runtime::Handle) -> Option<SweeperGuard> {
        let schedule = self.sweep?;
        if self.object_tiers.is_empty() {
            return None;
        }
        let tiers = self.object_tiers.clone();
        let task = handle.spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(schedule.every_secs.max(1)));
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                for tier in &tiers {
                    // A failed listing is retried at the next tick; readers still refuse
                    // expired entries meanwhile.
                    let _ = tier.sweep_expired(schedule.max_deletes_per_sweep).await;
                }
            }
        });
        Some(SweeperGuard { task })
    }
}

/// Stops a sweeper started by [`BuiltKvCache::spawn_sweeper`] when dropped.
pub struct SweeperGuard {
    task: JoinHandle<()>,
}

impl fmt::Debug for SweeperGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SweeperGuard")
            .field("is_finished", &self.task.is_finished())
            .finish()
    }
}

impl Drop for SweeperGuard {
    fn drop(&mut self) {
        self.task.abort();
    }
}
