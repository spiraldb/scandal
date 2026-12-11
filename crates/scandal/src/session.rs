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

use vortex_session::SessionExt;
use vortex_session::SessionGuard;
use vortex_session::SessionVar;
use vortex_session::VortexSession;

use crate::budget::SegmentBudget;
use crate::io::IoLimits;

/// Session-scoped Scan v3 runtime, memory budget, and page-cache configuration.
#[derive(Clone, Debug)]
pub struct ScanV3Session {
    budget: Option<SegmentBudget>,
    io_limits: Option<IoLimits>,
    prune_rules_once: Arc<Once>,
}

impl Default for ScanV3Session {
    fn default() -> Self {
        Self {
            budget: None,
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
    /// Returns the effective [`SegmentBudget`].
    #[must_use]
    pub fn budget(&self) -> Option<SegmentBudget> {
        self.budget.clone()
    }

    /// Sets an explicit shared [`SegmentBudget`] for this session.
    pub fn set_budget(&mut self, budget: Option<SegmentBudget>) {
        self.budget = budget;
    }

    /// Returns the effective [`IoLimits`].
    #[must_use]
    pub fn io_limits(&self) -> Option<IoLimits> {
        self.io_limits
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

    /// Returns the effective [`SegmentBudget`], if configured on the session.
    fn scan_budget(&self) -> Option<SegmentBudget> {
        self.scan_v3().budget()
    }

    /// Returns the effective [`IoLimits`], if configured on the session or its runtime.
    fn scan_io_limits(&self) -> Option<IoLimits> {
        self.scan_v3().io_limits()
    }

    /// Attaches a shared [`SegmentBudget`] to this session and returns the session.
    fn with_scan_budget(self, budget: SegmentBudget) -> VortexSession {
        let session = self.session();
        let mut cfg = session.get::<ScanV3Session>().clone();
        cfg.set_budget(Some(budget));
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
        assert!(session.scan_budget().is_none());
        assert!(session.scan_io_limits().is_none());
    }
}
