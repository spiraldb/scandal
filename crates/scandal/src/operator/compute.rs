//! One movable CPU handoff. Planning, I/O and publication stay with the issuer.

use std::fmt;

use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;

use crate::scan::compute::{ScanResult, ScanWork};

#[cfg(any(feature = "probe", feature = "merge"))]
mod serial;
#[cfg(any(feature = "probe", feature = "merge"))]
pub(crate) use serial::SerialCompute;

/// An owned, single-use CPU task. Submit pending reads before executing it.
/// Return the result to the issuing instance, even when executing inline.
/// Dropping required work or its result fails the issuing operation.
#[must_use]
pub struct ComputeWork(Work);

enum Work {
    Scan(ScanWork),
    #[cfg(any(feature = "probe", feature = "merge"))]
    Serial(serial::Job),
}

/// The result and completion obligation of a [ComputeWork]. It can cross
/// threads. Only the issuing operator may accept it.
#[must_use]
pub struct ComputeResult(Output);

enum Output {
    Scan(ScanResult),
    #[cfg(any(feature = "probe", feature = "merge"))]
    Serial(serial::Completed),
}

impl ComputeWork {
    pub(crate) fn scan(task: ScanWork) -> Self {
        Self(Work::Scan(task))
    }

    /// Whether execution can unlock another wave of reads.
    pub fn unlocks_io(&self) -> bool {
        match &self.0 {
            Work::Scan(work) => work.unlocks_io(),
            #[cfg(any(feature = "probe", feature = "merge"))]
            Work::Serial(_) => true,
        }
    }

    /// The first row in scan delivery order. Probes and merges need not
    /// correspond to one contiguous range.
    pub fn delivery_row_start(&self) -> Option<u64> {
        match &self.0 {
            Work::Scan(work) => work.delivery_row_start(),
            #[cfg(any(feature = "probe", feature = "merge"))]
            Work::Serial(_) => None,
        }
    }

    /// Execute using the operator's default session.
    ///
    /// Return the completion to the issuer even when computation failed.
    /// Only the issuer can decide whether the failure still matters.
    pub fn execute(self) -> ComputeResult {
        match self.0 {
            Work::Scan(work) => ComputeResult(Output::Scan(work.execute())),
            #[cfg(any(feature = "probe", feature = "merge"))]
            Work::Serial(job) => {
                let mut ctx = ExecutionCtx::new(
                    job.session
                        .clone()
                        .unwrap_or_else(|| crate::scan::worker::WORKER_SESSION.clone()),
                );
                job.execute_with(&mut ctx)
            }
        }
    }

    /// Execute on the current thread using a reusable host context.
    /// As with [Self::execute], return every completion to its issuer.
    pub fn execute_with(self, ctx: &mut ExecutionCtx) -> ComputeResult {
        match self.0 {
            Work::Scan(work) => ComputeResult(Output::Scan(work.execute_with(ctx))),
            #[cfg(any(feature = "probe", feature = "merge"))]
            Work::Serial(job) => job.execute_with(ctx),
        }
    }
}

impl ComputeResult {
    pub(crate) fn into_scan(self) -> VortexResult<ScanResult> {
        match self.0 {
            Output::Scan(result) => Ok(result),
            #[cfg(any(feature = "probe", feature = "merge"))]
            Output::Serial(_) => {
                vortex_error::vortex_bail!("compute result belongs to a different operator")
            }
        }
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
