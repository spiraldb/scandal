// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Optional [SegmentBudget] and [IoLimits] for hosts using a [VortexSession].
//! The session also coordinates one-time pruning rule registration. Each
//! adapter chooses its scheduler and owns its runtime and caches.

use std::any::Any;
use std::sync::Arc;
use std::sync::Once;

use vortex_session::SessionExt;
use vortex_session::SessionGuard;
use vortex_session::SessionVar;
use vortex_session::VortexSession;

use crate::budget::SegmentBudget;
use crate::io::IoLimits;

/// Scan defaults and one-time rule registration for a Vortex session.
#[derive(Clone, Debug)]
pub struct ScanSession {
    budget: Option<SegmentBudget>,
    io_limits: Option<IoLimits>,
    prune_rules_once: Arc<Once>,
}

impl Default for ScanSession {
    fn default() -> Self {
        Self {
            budget: None,
            io_limits: None,
            prune_rules_once: Arc::new(Once::new()),
        }
    }
}

impl ScanSession {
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

    /// Sets explicit [`IoLimits`] for scan schedulers created under this session.
    pub fn set_io_limits(&mut self, limits: Option<IoLimits>) {
        self.io_limits = limits;
    }
}

impl SessionVar for ScanSession {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Extension methods for configuring scan budgets and I/O limits on
/// [`VortexSession`].
pub trait ScanSessionExt: SessionExt {
    /// Returns the session's [`ScanSession`] configuration.
    fn scan_session(&self) -> SessionGuard<'_, ScanSession> {
        self.get::<ScanSession>()
    }

    /// Returns the effective [`SegmentBudget`], if configured on the session.
    fn scan_budget(&self) -> Option<SegmentBudget> {
        self.scan_session().budget()
    }

    /// Returns the effective [`IoLimits`], if configured on the session.
    fn scan_io_limits(&self) -> Option<IoLimits> {
        self.scan_session().io_limits()
    }

    /// Attaches a shared [`SegmentBudget`] to this session and returns the session.
    fn with_scan_budget(self, budget: SegmentBudget) -> VortexSession {
        let session = self.session();
        let mut cfg = session.get::<ScanSession>().clone();
        cfg.set_budget(Some(budget));
        session.register(cfg);
        session
    }

    /// Attaches [`IoLimits`] for scan schedulers on this session and returns the session.
    fn with_scan_io_limits(self, limits: IoLimits) -> VortexSession {
        let session = self.session();
        let mut cfg = session.get::<ScanSession>().clone();
        cfg.set_io_limits(Some(limits));
        session.register(cfg);
        session
    }
}

impl<S: SessionExt> ScanSessionExt for S {}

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
