//! Full and filtered scans.
//!
//! Pass a [ScanRequest] to [Scan::open] or [crate::format::Layout::prepare].
//! Each [PreparedScan::start] creates an execution. All its workers use
//! [Scan::scheduler]. Both [ScanWorker::step] and [ScanWorker::drive] return
//! [WorkerProgress]. Use [ScanWorker::poll] and [ScanWorker::complete] only
//! when the host takes responsibility for offloading compute.
//! After a worker is done, collect any worker-local aggregate state once.
//! Streamed partials arrive in batches.

pub use crate::ScanRequest;
pub use crate::scan::{
    AccumulatorSet, AccumulatorSlot, ComputeResult, EvidenceAction, EvidenceEvent, EvidencePolicy,
    EvidencePrice, EvidenceSkip, InlineExecutor, IssuedCompute, OrderMode, PreparedScan,
    PriorityOrder, Scan, ScanAdmission, ScanBuilder, ScanOptions, ScanParticipant, ScanWorker,
    WorkerDependencies, WorkerExecutor, WorkerProgress, WorkerStats, WorkerStep,
};
