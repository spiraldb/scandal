// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Session-scoped Scan v3 runtime, memory budget, and cache configuration on [`VortexSession`].
//!
//! Mirrors [`vortex_array::memory::MemorySessionExt`] and [`vortex_io::session::RuntimeSessionExt`]:
//! callers configure a shared [`ScanRuntime`], [`SegmentBudget`], or [`SegmentPageCache`] (backed
//! by the storage-agnostic S3-FIFO eviction algorithm from Yang et al., SOSP '23) once on
//! [`VortexSession`], and host integrations (`scandal-datafusion`, `scandal-duckdb`,
//! `VortexV3DataSource`) inherit it automatically with zero extra per-table plumbing.
//!
//! By default (`VortexSession::default()`), no background cache is allocated; callers opt in
//! explicitly via [`ScanV3SessionExt::with_scan_runtime`],
//! [`ScanV3SessionExt::with_scan_budget`], or [`ScanV3SessionExt::with_scan_page_cache`].

use std::any::Any;
use std::sync::Arc;
use std::sync::Once;

use vortex_array::buffer::BufferHandle;
use vortex_session::SessionExt;
use vortex_session::SessionGuard;
use vortex_session::SessionVar;
use vortex_session::VortexSession;

use crate::budget::S3FifoCache;
use crate::budget::SegmentBudget;
use crate::io::IoLimits;
use crate::io::ReadTarget;
use crate::runtime::ScanRuntime;

/// Storage-agnostic scan-resistant page/segment cache (using the S3-FIFO eviction algorithm,
/// Yang et al., SOSP '23 — not specific to Amazon S3).
pub type SegmentPageCache = S3FifoCache<ReadTarget, BufferHandle>;

/// Session-scoped Scan v3 runtime, memory budget, and page-cache configuration.
#[derive(Clone, Debug)]
pub struct ScanV3Session {
    runtime: Option<Arc<ScanRuntime>>,
    budget: Option<SegmentBudget>,
    page_cache: Option<Arc<SegmentPageCache>>,
    io_limits: Option<IoLimits>,
    prune_rules_once: Arc<Once>,
}

impl Default for ScanV3Session {
    fn default() -> Self {
        Self {
            runtime: None,
            budget: None,
            page_cache: None,
            io_limits: None,
            prune_rules_once: Arc::new(Once::new()),
        }
    }
}

impl ScanV3Session {
    /// Runs `register` at most once across all threads sharing this session, synchronizing
    /// concurrent callers so none observes partially registered rules.
    pub(crate) fn ensure_prune_rules_once(&self, register: impl FnOnce()) {
        self.prune_rules_once.call_once(register);
    }
    /// Returns the shared [`ScanRuntime`], if configured on this session.
    #[must_use]
    pub fn runtime(&self) -> Option<Arc<ScanRuntime>> {
        self.runtime.clone()
    }

    /// Sets the shared [`ScanRuntime`] for this session.
    pub fn set_runtime(&mut self, runtime: Option<Arc<ScanRuntime>>) {
        self.runtime = runtime;
    }

    /// Returns the effective [`SegmentBudget`] (explicit override, else `runtime.budget()`).
    #[must_use]
    pub fn budget(&self) -> Option<SegmentBudget> {
        self.budget
            .clone()
            .or_else(|| self.runtime.as_ref().map(|rt| (**rt.budget()).clone()))
    }

    /// Sets an explicit shared [`SegmentBudget`] for this session.
    pub fn set_budget(&mut self, budget: Option<SegmentBudget>) {
        self.budget = budget;
    }

    /// Returns the effective [`SegmentPageCache`] (explicit override, else `runtime.page_cache()`).
    #[must_use]
    pub fn page_cache(&self) -> Option<Arc<SegmentPageCache>> {
        self.page_cache.clone().or_else(|| {
            self.runtime
                .as_ref()
                .and_then(|rt| rt.page_cache().cloned())
        })
    }

    /// Sets an explicit shared [`SegmentPageCache`] for this session.
    pub fn set_page_cache(&mut self, cache: Option<Arc<SegmentPageCache>>) {
        self.page_cache = cache;
    }

    /// Returns the effective [`IoLimits`] (explicit override, else `runtime.io_limits()`).
    #[must_use]
    pub fn io_limits(&self) -> Option<IoLimits> {
        self.io_limits
            .or_else(|| self.runtime.as_ref().map(|rt| rt.io_limits()))
    }

    /// Sets explicit [`IoLimits`] for Scan v3 schedulers created under this session.
    pub fn set_io_limits(&mut self, limits: Option<IoLimits>) {
        self.io_limits = limits;
    }
}

impl SessionVar for ScanV3Session {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Extension methods for configuring session-scoped Scan v3 runtime, budget, and caches on
/// [`VortexSession`].
pub trait ScanV3SessionExt: SessionExt {
    /// Returns the session's [`ScanV3Session`] configuration.
    fn scan_v3(&self) -> SessionGuard<'_, ScanV3Session> {
        self.get::<ScanV3Session>()
    }

    /// Returns the configured [`ScanRuntime`], if any.
    fn scan_runtime(&self) -> Option<Arc<ScanRuntime>> {
        self.scan_v3().runtime()
    }

    /// Returns the effective [`SegmentBudget`], if configured on the session or its runtime.
    fn scan_budget(&self) -> Option<SegmentBudget> {
        self.scan_v3().budget()
    }

    /// Returns the effective [`SegmentPageCache`], if configured on the session or its runtime.
    fn scan_page_cache(&self) -> Option<Arc<SegmentPageCache>> {
        self.scan_v3().page_cache()
    }

    /// Returns the effective [`IoLimits`], if configured on the session or its runtime.
    fn scan_io_limits(&self) -> Option<IoLimits> {
        self.scan_v3().io_limits()
    }

    /// Attaches a shared [`ScanRuntime`] to this session and returns the session.
    fn with_scan_runtime(self, runtime: Arc<ScanRuntime>) -> VortexSession {
        let session = self.session();
        let mut cfg = session.get::<ScanV3Session>().clone();
        cfg.set_runtime(Some(runtime));
        session.register(cfg);
        session
    }

    /// Attaches a shared [`SegmentBudget`] to this session and returns the session.
    fn with_scan_budget(self, budget: SegmentBudget) -> VortexSession {
        let session = self.session();
        let mut cfg = session.get::<ScanV3Session>().clone();
        cfg.set_budget(Some(budget));
        session.register(cfg);
        session
    }

    /// Attaches a shared [`SegmentPageCache`] to this session and returns the session.
    fn with_scan_page_cache(self, cache: Arc<SegmentPageCache>) -> VortexSession {
        let session = self.session();
        let mut cfg = session.get::<ScanV3Session>().clone();
        cfg.set_page_cache(Some(cache));
        session.register(cfg);
        session
    }

    /// Attaches [`IoLimits`] for Scan v3 schedulers on this session and returns the session.
    fn with_scan_io_limits(self, limits: IoLimits) -> VortexSession {
        let session = self.session();
        let mut cfg = session.get::<ScanV3Session>().clone();
        cfg.set_io_limits(Some(limits));
        session.register(cfg);
        session
    }
}

impl<S: SessionExt> ScanV3SessionExt for S {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_session_has_no_hidden_runtime_or_cache() {
        let session = VortexSession::empty();
        assert!(session.scan_runtime().is_none());
        assert!(session.scan_budget().is_none());
        assert!(session.scan_page_cache().is_none());
        assert!(session.scan_io_limits().is_none());
    }

    #[test]
    fn session_inherits_budget_and_cache_from_runtime() {
        let rt = ScanRuntime::builder()
            .with_memory_budget_bytes(32 * 1024 * 1024)
            .with_page_cache_bytes(4 * 1024 * 1024, 1024 * 1024)
            .build();
        let session = VortexSession::empty().with_scan_runtime(Arc::clone(&rt));

        assert!(session.scan_runtime().is_some());
        assert_eq!(
            session.scan_budget().map(|b| b.capacity_bytes()),
            Some(32 * 1024 * 1024)
        );
        assert!(session.scan_page_cache().is_some());
        assert!(session.scan_io_limits().is_some());
    }
}
