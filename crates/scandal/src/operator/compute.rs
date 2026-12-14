//! One movable CPU handoff. Planning, I/O and publication stay with the issuer.

use std::fmt;

use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;

use crate::scan::compute::{ScanResult, ScanWork};

#[cfg(feature = "probe")]
mod serial;
#[cfg(feature = "probe")]
pub(crate) use serial::SerialCompute;

/// An owned, single-use CPU task. Submit pending reads before executing it.
/// Return the result to the issuing instance, even when executing inline.
/// Dropping required work or its result fails the issuing operation.
#[must_use]
pub struct ComputeWork(Work);

enum Work {
    Scan(ScanWork),
    #[cfg(feature = "probe")]
    Serial(serial::Job),
}

/// The result and completion obligation of a [ComputeWork]. It can cross
/// threads. Only the issuing operator may accept it.
#[must_use]
pub struct ComputeResult(Output);

enum Output {
    Scan(ScanResult),
    #[cfg(feature = "probe")]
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
            #[cfg(feature = "probe")]
            Work::Serial(_) => true,
        }
    }

    /// The first row in scan delivery order. Probes and merges need not
    /// correspond to one contiguous range.
    pub fn delivery_row_start(&self) -> Option<u64> {
        match &self.0 {
            Work::Scan(work) => work.delivery_row_start(),
            #[cfg(feature = "probe")]
            Work::Serial(_) => None,
        }
    }

    /// Execute using the operator's default session.
    ///
    /// On a scan error, step the issuing worker again. It has already
    /// recorded the failure unless LIMIT closed the input first. In that
    /// case the host must still drain committed output. Probe and merge
    /// errors are terminal. Only successful results need completion.
    pub fn execute(self) -> VortexResult<ComputeResult> {
        match self.0 {
            Work::Scan(work) => work.execute().map(|v| ComputeResult(Output::Scan(v))),
            #[cfg(feature = "probe")]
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
    /// As with [Self::execute], step the worker again after a scan error
    /// to observe the winning terminal state and any committed output.
    pub fn execute_with(self, ctx: &mut ExecutionCtx) -> VortexResult<ComputeResult> {
        match self.0 {
            Work::Scan(work) => work
                .execute_with(ctx)
                .map(|v| ComputeResult(Output::Scan(v))),
            #[cfg(feature = "probe")]
            Work::Serial(job) => job.execute_with(ctx),
        }
    }
}

impl ComputeResult {
    pub(crate) fn into_scan(self) -> VortexResult<ScanResult> {
        match self.0 {
            Output::Scan(result) => Ok(result),
            #[cfg(feature = "probe")]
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
