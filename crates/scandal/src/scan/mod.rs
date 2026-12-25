//! `Scan`: `Frontier`, `ScanWorker`, `ScanWorkerProgress`, `ComputeWork`, `WorkerStats`.

pub mod agg;
pub mod compute;
pub mod driver;
pub mod frontier;
pub use crate::kernel::group_by;
pub(crate) mod planner;
mod scheduling;
pub use scheduling::observe::{EvidenceCostSnapshot, EvidenceEvent};
pub use scheduling::turn::{SchedulingStopReason, WorkSource};
pub use scheduling::{EvidenceAction, EvidenceSkip};
pub(crate) mod steal;
#[doc(hidden)]
pub use steal::{BenchStealPool, BenchWorkerDeque};
pub(crate) mod unnest;
pub mod worker;

pub use agg::AccumulatorSet;
pub use compute::{ComputeResult, ComputeWork, InlineExecutor, ScanWorkerProgress, WorkerExecutor};
pub(crate) use driver::SubtreeRanking;
pub use driver::{
    EvidencePolicy, PreparedScan, Scan, ScanBuilder, ScanLease, ScanOptions, ScanOrder,
    ScanResourceSnapshot,
};
pub(crate) use frontier::Morsel;
pub use worker::{ScanWorker, WorkerDependencies, WorkerStats, WorkerWaitReason};

#[cfg(test)]
mod request_tests;

#[cfg(test)]
mod tests;
