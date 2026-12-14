//! Full and filtered scans.
//!
//! Pass a [ScanRequest] to [Scan::open] or [crate::format::DirectorySnapshot::prepare].
//! Each [PreparedScan::start] creates an execution. All its workers use
//! [Scan::scheduler]. Both [ScanWorker::step] and [ScanWorker::drive] return
//! [ScanWorkerProgress]. Use [ScanWorker::poll] and [ScanWorker::complete] only
//! when the host takes responsibility for offloading compute.
//! After a worker is done, collect any worker-local aggregate state once.
//! Streamed partials arrive in batches.

pub use crate::format::request::ScanRequest;
#[doc(hidden)]
pub use crate::scan::group_by::build_zone_group_batch;
pub use crate::scan::{
    AccumulatorSet, ComputeResult, EvidenceAction, EvidenceCostSnapshot, EvidenceEvent,
    EvidencePolicy, EvidenceSkip, InlineExecutor, IssuedCompute, PreparedScan, Scan, ScanBuilder,
    ScanLease, ScanOptions, ScanOrder, ScanResourceSnapshot, ScanWorker, ScanWorkerProgress,
    SchedulingStopReason, SubtreeRanking, WorkSource, WorkerDependencies, WorkerExecutor,
    WorkerStats, WorkerStep,
};
#[doc(hidden)]
pub use crate::scan::{BenchStealPool, BenchWorkerDeque};
