//! Full and filtered scans.
//!
//! Pass a [ScanRequest] to [Scan::open] or [crate::Plan::prepare].
//! Each [PreparedScan::start] creates an execution. All its workers use
//! [Scan::scheduler]. Both [ScanWorker::step] and [ScanWorker::drive] return
//! [ScanWorkerProgress]. On [ScanWorkerProgress::Compute], execute the task and pass its result
//! to [ScanWorker::complete]. The inline driver handles this internally.
//! After a worker is done, collect any worker-local aggregate state once.
//! Streamed partials arrive in batches.

pub use crate::format::request::ScanRequest;
pub use crate::kernel::cardinality::{Cardinality, ColumnFacts};
#[doc(hidden)]
pub use crate::scan::group_by::build_zone_group_batch;
pub use crate::scan::{
    AccumulatorSet, ComputeResult, ComputeWork, EvidenceAction, EvidenceCostSnapshot,
    EvidenceEvent, EvidencePolicy, EvidenceSkip, InlineExecutor, PreparedScan, Scan, ScanBuilder,
    ScanLease, ScanOptions, ScanOrder, ScanResourceSnapshot, ScanWorker, ScanWorkerProgress,
    SchedulingStopReason, SubtreeRanking, TraversalPolicy, WorkSource, WorkerDependencies,
    WorkerExecutor, WorkerStats, WorkerWaitReason,
};
#[doc(hidden)]
pub use crate::scan::{BenchStealPool, BenchWorkerDeque};
