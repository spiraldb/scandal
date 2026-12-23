//! One movable CPU handoff. Planning, I/O and publication stay with the issuer.

use std::fmt;

use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;

use crate::scan::compute::{ScanResult, ScanWork};

/// An owned, single-use CPU task. Submit pending reads before executing it.
/// Return the result to the issuing instance, even when executing inline.
/// Dropping required work or its result fails the issuing operation.
#[must_use]
pub struct ComputeWork(ScanWork);

/// The result and completion obligation of a [ComputeWork]. It can cross
/// threads. Only the issuing operator may accept it.
#[must_use]
pub struct ComputeResult(ScanResult);

impl ComputeWork {
    pub(crate) fn scan(task: ScanWork) -> Self {
        Self(task)
    }

    /// Whether execution can unlock another wave of reads.
    pub fn unlocks_io(&self) -> bool {
        self.0.unlocks_io()
    }

    /// The first row in scan delivery order.
    pub fn delivery_row_start(&self) -> Option<u64> {
        self.0.delivery_row_start()
    }

    /// Execute using the operator's default session.
    ///
    /// Return the completion to the issuer even when computation failed.
    /// Only the issuer can decide whether the failure still matters.
    pub fn execute(self) -> ComputeResult {
        ComputeResult(self.0.execute())
    }

    /// Execute on the current thread using a reusable host context.
    /// As with [Self::execute], return every completion to its issuer.
    pub fn execute_with(self, ctx: &mut ExecutionCtx) -> ComputeResult {
        ComputeResult(self.0.execute_with(ctx))
    }
}

impl ComputeResult {
    pub(crate) fn into_scan(self) -> VortexResult<ScanResult> {
        Ok(self.0)
    }
}

impl fmt::Debug for ComputeWork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputeWork")
            .field("delivery_row_start", &self.delivery_row_start())
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for ComputeResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputeResult").finish_non_exhaustive()
    }
}
