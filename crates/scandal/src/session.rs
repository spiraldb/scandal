// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Optional [SegmentBudget] and [IoLimits] for hosts using a [VortexSession],
//! plus unified session bootstrapping ([new_scan_session] / [register_scan_plugins]).
//! The session also coordinates one-time pruning rule registration. Each
//! adapter chooses its scheduler and owns its runtime and caches.

use std::any::Any;
use std::sync::Arc;
use std::sync::Once;

use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::{ArrayKernelsExt, KernelSession};
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::{ArraySession, SessionRegisterExt};
use vortex_expr::stats::StatsSession;
use vortex_session::{SessionExt, SessionGuard, SessionVar, VortexSession};

use crate::budget::SegmentBudget;
use crate::compile::EvidenceEvaluator;
use crate::expr::{Utf8PrefixIn, WrappingIntMath};
use crate::io::IoLimits;

/// Registers Scandal's standard extensions, core scalar kernels (`WrappingIntMath`,
/// `Utf8PrefixIn`), and `EvidenceEvaluator` pruning rules on an existing [`VortexSession`].
///
/// Hosts that start from `vortex::VortexSessionDefault::default()` (for full Vortex array
/// encodings and Arrow/File plugins) can call this or [`ScanSessionExt::with_scan_plugins`]
/// to inherit the exact same ScanDAL plugin stack.
pub fn register_scan_plugins(session: &VortexSession) {
    vortex_expr::initialize(session);
    vortex_functions::initialize(session);
    vortex_temporal::initialize(session);
    session.register_scalar_fn(crate::kernel::decimal::DecimalMath);
    session.register_scalar_fn(crate::kernel::minute::Minute);
    let kernels = session.kernels();
    kernels.register_scalar_fn(WrappingIntMath);
    kernels.register_scalar_fn(Utf8PrefixIn);
    EvidenceEvaluator::register_rules(session);
}

/// Builds a fresh sans-IO core [`VortexSession`] with all standard ScanDAL registries
/// (`ArraySession`, `KernelSession`, `ScalarFnSession`, `AggregateFnSession`, `StatsSession`,
/// `temporal`, `WrappingIntMath`, `Utf8PrefixIn`, and `EvidenceEvaluator` pruning rules).
#[must_use]
pub fn new_scan_session() -> VortexSession {
    let session = VortexSession::empty()
        .with::<DTypeSession>()
        .with::<ArraySession>()
        .with::<KernelSession>()
        .with::<ScalarFnSession>()
        .with::<AggregateFnSession>()
        .with::<MemorySession>()
        .with::<StatsSession>();
    register_scan_plugins(&session);
    session
}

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

/// Extension methods for configuring scan budgets, I/O limits, and ScanDAL plugins on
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

    /// Registers ScanDAL's standard plugins (`temporal`, `uuid`, `WrappingIntMath`,
    /// `Utf8PrefixIn`, and `EvidenceEvaluator` rules) on this session and returns it.
    fn with_scan_plugins(self) -> VortexSession {
        let session = self.session();
        register_scan_plugins(&session);
        session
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
