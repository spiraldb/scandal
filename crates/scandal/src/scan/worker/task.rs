//! Suspended operations carry their inputs, continuations and resource ownership.

use std::sync::Arc;

use smallvec::SmallVec;
use vortex_array::ArrayRef;
use vortex_session::VortexSession;

use super::application::AppliedFields;
use super::kv_cache::ActiveKvLookup;
use super::{evidence, retained, unnest_offsets};
use crate::compile::CompiledConjunct;
use crate::io::ReadBatch;
use crate::plan::{NodeTask, Plan, ReadBuffers, RowSet, ZoneBounds};
use crate::scan::compute::offers::MorselContinuation;
use crate::scan::compute::{AsyncLeafCacheKey, MorselExecution, ReadyCompute};
use crate::scan::frontier::{DiscoveryGuard, PendingSubtree};
use crate::scan::planner::evaluation::FilterCursor;

#[derive(Debug)]
pub(super) struct PreFilterEvidenceTask {
    pub(super) c_idx: usize,
    pub(super) bounds: Option<ZoneBounds>,
    pub(super) task: evidence::EvidenceTask,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "WorkerTask already stores inline payload state for other phases. Keep field waves allocation-free."
)]
pub(super) enum PendingEvidence {
    Resident(NodeTask<evidence::Resident>),
    Retained(NodeTask<retained::Recheck>),
    Subtree {
        subtree: PendingSubtree,
        subtree_evidence: evidence::SubtreeEvidence,
        discovery_guard: DiscoveryGuard,
        task: evidence::EvidenceTask,
    },
    /// Resume at the same filter step after one path probe or a coalesced
    /// wave. Each task identifies its conjunct independently of completion order.
    Fields {
        execution: MorselExecution,
        cursor: FilterCursor,
        selection: FieldSelection,
        carried_bufs: ReadBuffers,
        tasks: SmallVec<[PreFilterEvidenceTask; 1]>,
    },
}

// A wave owns exactly one selection. Later siblings cannot apply against
// stale rows while an earlier result is being intersected.
#[derive(Debug)]
pub(super) enum FieldSelection {
    Ready,
    Applying(NodeTask<AppliedFields>),
}

#[derive(Clone, Debug)]
pub(super) struct UnnestElemZonesTaskArgs {
    pub(super) elem_rows: RowSet,
    pub(super) elem_conjuncts: Vec<CompiledConjunct>,
    pub(super) session: VortexSession,
}

/// Only an independent open can race other work without binding a request.
/// A cache entry belongs to a specific expansion, never to an open.
#[derive(Debug)]
pub(super) enum ExpansionStep {
    RequiredMetadata,
    SpeculativeMetadata,
    Expand {
        scope: crate::plan::ExpansionScope,
        cache: Option<crate::scan::compute::ResultCacheCandidate>,
    },
}

#[derive(Debug)]
pub(super) enum PendingNodeTask {
    Delete {
        subtree: PendingSubtree,
        discovery_guard: DiscoveryGuard,
        task: NodeTask<RowSet>,
    },
    Lazy {
        subtree: PendingSubtree,
        discovery_guard: DiscoveryGuard,
        step: ExpansionStep,
        task: NodeTask<Arc<Plan>>,
    },
    AsyncLeafReads {
        execution: MorselExecution,
        carried_bufs: ReadBuffers,
        tasks: Vec<(AsyncLeafCacheKey, NodeTask<ArrayRef>)>,
        resume_point: MorselContinuation,
    },
    AsyncLeafFilter {
        generation: Option<u64>,
        execution: MorselExecution,
        cursor: FilterCursor,
        eval_rows: RowSet,
        carried_bufs: ReadBuffers,
        task: NodeTask<Option<RowSet>>,
    },
    UnnestElemZones {
        execution: MorselExecution,
        target: crate::scan::unnest::UnnestListTarget,
        offsets_plan: crate::scan::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<crate::scan::unnest::UnnestOffsetsPlan>>,
        carried_bufs: ReadBuffers,
        task: NodeTask<(RowSet, u64)>,
    },
}

#[derive(Debug)]
pub(crate) struct PendingMorselReads {
    pub(in crate::scan) execution: MorselExecution,
    pub(super) resume_point: MorselContinuation,
    pub(in crate::scan) batch: ReadBatch,
    pub(super) carried_bufs: ReadBuffers,
}

impl PendingMorselReads {
    pub(in crate::scan) fn delivery_row_start(&self) -> u64 {
        self.execution.morsel.delivery_row_range().start
    }
}

/// One active in-flight pipeline slot on a [`super::ScanWorker`].
#[derive(Debug)]
pub(super) enum WorkerTask {
    /// A multi-page interval must reach the ordered head before reading elements.
    AwaitHead(Box<unnest_offsets::PendingUnnestPage>),
    PendingEvidence {
        pending: PendingEvidence,
        estimated_bytes: usize,
    },
    PendingNodeTask {
        pending: PendingNodeTask,
        estimated_bytes: usize,
    },
    PendingKv {
        pending: ActiveKvLookup,
        estimated_bytes: usize,
    },
    ReadyCompute {
        work: ReadyCompute,
        estimated_bytes: usize,
    },
}

impl WorkerTask {
    #[inline]
    pub(super) fn estimated_bytes(&self) -> usize {
        match self {
            Self::AwaitHead(page) => page.buffers.total_bytes(),
            Self::PendingEvidence {
                estimated_bytes, ..
            }
            | Self::PendingNodeTask {
                estimated_bytes, ..
            }
            | Self::PendingKv {
                estimated_bytes, ..
            }
            | Self::ReadyCompute {
                estimated_bytes, ..
            } => *estimated_bytes,
        }
    }

    #[inline]
    pub(super) fn is_pending(&self) -> bool {
        !matches!(self, Self::ReadyCompute { .. }) && !self.has_runnable_node()
    }

    #[inline]
    pub(super) fn is_ready_unlock(&self) -> bool {
        matches!(self, Self::ReadyCompute { work, .. } if work.unlocks_io())
            || self.has_runnable_node()
    }

    #[inline]
    pub(super) fn counts_as_pending_expansion(&self) -> bool {
        matches!(
            self,
            Self::PendingNodeTask {
                pending: PendingNodeTask::Lazy { .. },
                ..
            }
        ) || matches!(
            self,
            Self::PendingKv {
                pending,
                ..
            } if pending.counts_as_pending_expansion()
        )
    }
}
