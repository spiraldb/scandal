mod opening;
use crate::format::ExpansionRequest;
use crate::io::read_batch::TaskInputs;
use crate::io::{
    FormatBatch, IoScheduler, IoScope, IoSession, ObjectId, ObjectSpec, ReadBatch, ReadTarget,
};
use crate::kernel::morsel::{DEFAULT_CHUNK_ROWS, DEFAULT_WORKERS};
use crate::plan::ReadBuffers;
use futures::{Stream, StreamExt, TryStreamExt, stream};
pub use opening::{BlockLookahead, OpeningBlocks};
use std::sync::Arc;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};

/// Plan-facing I/O context passed to async plug-in methods.
///
/// An operator polls these futures on its driver. Keep I/O, state transitions
/// and publication there. Submit owned CPU work (parsing, decoding, probing
/// indexes and evaluating expressions) through [IoContext::compute], including
/// when the inputs are resident. Child operations inherit this policy via
/// [IoContext::child_scope].
#[derive(Debug)]
pub struct IoContext<'a> {
    pub(crate) dispatch: crate::plan::FormatDispatch,
    scope: &'a IoScope,
    session: &'a mut IoSession,
    opening_tail: Option<Box<(ObjectId, ByteBuffer)>>,
    pub(crate) task_inputs: Option<&'a Arc<TaskInputs>>,
    pub(crate) file_metadata_sink: Option<&'a Arc<dyn crate::format::FileMetadataSink>>,
    late_mat_gate: crate::kernel::LateMatCostGate,
}

impl<'a> IoContext<'a> {
    /// Borrow the issuing scope and its session for a format operation.
    #[must_use]
    pub fn new(scope: &'a IoScope, session: &'a mut IoSession) -> Self {
        Self {
            scope,
            session,
            opening_tail: None,
            dispatch: scope.format_dispatch.clone(),
            task_inputs: scope.task_inputs.as_ref(),
            file_metadata_sink: None,
            late_mat_gate: crate::kernel::LateMatCostGate::new(),
        }
    }

    /// Only for probes polled once with a no-op waker. Never execute a
    /// scheduled format kernel while checking for an immediate answer.
    pub(crate) fn immediate(&mut self) -> IoContext<'_> {
        let sink = self.file_metadata_sink;
        IoContext {
            dispatch: crate::plan::FormatDispatch::Inspect,
            ..self.for_metadata(sink)
        }
    }

    pub(crate) fn immediate_proof(&mut self) -> IoContext<'_> {
        if self.inline_compute() {
            self.for_metadata(self.file_metadata_sink)
        } else {
            self.immediate()
        }
    }

    pub(crate) fn compute_queue(&self) -> Option<Arc<crate::plan::FormatQueue>> {
        match &self.dispatch {
            crate::plan::FormatDispatch::Operator(queue) => queue.upgrade(),
            _ => None,
        }
    }

    /// A standalone caller supplies its own execution context. Inspection
    /// must decline a kernel even though it never queues one.
    pub(crate) fn inline_compute(&self) -> bool {
        matches!(self.dispatch, crate::plan::FormatDispatch::Inline)
    }

    /// Lend the adapter its observer only for the current metadata operation.
    pub(crate) fn for_metadata<'b>(
        &'b mut self,
        sink: Option<&'b Arc<dyn crate::format::FileMetadataSink>>,
    ) -> IoContext<'b> {
        IoContext {
            scope: self.scope,
            session: self.session,
            opening_tail: None,
            dispatch: self.dispatch.clone(),
            task_inputs: self.task_inputs,
            late_mat_gate: self.late_mat_gate,
            file_metadata_sink: sink,
        }
    }

    /// Configures the active [`crate::kernel::LateMatCostGate`] for format tasks.
    pub const fn set_late_mat_gate(&mut self, gate: crate::kernel::LateMatCostGate) {
        self.late_mat_gate = gate;
    }

    /// Returns the active [`crate::kernel::LateMatCostGate`].
    #[must_use]
    pub const fn late_mat_gate(&self) -> crate::kernel::LateMatCostGate {
        self.late_mat_gate
    }

    /// Returns the `IoScheduler`.
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        self.scope.scheduler()
    }

    /// Describe neighboring metadata that may ride the next required read.
    /// These hints never initiate transfers. The scan scope owns them until
    /// a sibling consumes them or the scan closes.
    pub fn announce_metadata(
        &mut self,
        object: ObjectId,
        ranges: impl Iterator<Item = std::ops::Range<u64>>,
    ) {
        self.scope.announce_metadata(object, ranges);
    }

    /// Prefer a parallel directory over serial pointer chasing when each
    /// continuation costs a network round trip. A host charging retained
    /// buffers must be able to make progress one mandatory block at a time.
    #[must_use]
    pub fn prefer_parallel_discovery(&self, object: ObjectId) -> bool {
        self.admission_width(None) > 1
            && !self
                .scheduler()
                .budget()
                .is_some_and(|budget| budget.reserves_host_io())
            && self
                .scheduler()
                .latency_profile(object)
                .is_some_and(|profile| profile.is_high_latency())
    }

    /// Limit directory lookahead by scheduler concurrency, in-flight credit,
    /// and a standard remote round trip of bytes. Object-specific limits or
    /// a chain of dependencies can still require multiple physical waves.
    #[must_use]
    pub fn admit_directory_batch(&self, blocks: usize, block_bytes: u64) -> bool {
        let limits = self.scheduler().limits();
        let width = limits
            .concurrency
            .min(crate::io::IoLimits::object_storage().concurrency);
        let bytes = (blocks as u64).saturating_mul(block_bytes);
        blocks <= width
            && bytes <= crate::kernel::ObjectLatencyProfile::object_store().round_trip_bytes()
            && (limits.in_flight_bytes == 0 || bytes <= limits.in_flight_bytes as u64)
    }

    /// Bound independent child operations even when physical reads are unlimited.
    /// A smaller execution or storage limit takes precedence. Delete sources and
    /// standalone opens can run without a worker hint.
    #[must_use]
    pub fn admission_width(&self, request: Option<&ExpansionRequest>) -> usize {
        let workers = request
            .map(|request| request.hints().expected_workers)
            .filter(|&workers| workers > 0)
            .unwrap_or(DEFAULT_WORKERS);
        self.scheduler()
            .limits()
            .concurrency
            .min(workers)
            .clamp(1, DEFAULT_WORKERS)
    }

    /// Target rows per task for a column decoded in ordered batches.
    #[must_use]
    pub fn decode_batch_rows(&self, rows: u64) -> u32 {
        u32::try_from(rows.min(DEFAULT_CHUNK_ROWS)).unwrap_or(u32::MAX)
    }

    /// Pipeline decode tasks within a column while preserving output order.
    /// The scheduler separately limits the physical reads these tasks request.
    pub fn ordered_decodes<S>(&self, tasks: S) -> stream::Buffered<S>
    where
        S: Stream,
        S::Item: Future,
    {
        tasks.buffered(DEFAULT_WORKERS)
    }

    /// Poll independent operations in isolated child scopes. Construct each
    /// child only when admitted and drop outstanding siblings on error.
    pub async fn try_for_each_child<T, F>(
        &self,
        request: &ExpansionRequest,
        items: impl IntoIterator<Item = T>,
        mut operation: impl FnMut(T, IoScope) -> F,
    ) -> VortexResult<()>
    where
        F: Future<Output = VortexResult<()>>,
    {
        stream::iter(items)
            .map(|item| operation(item, self.child_scope()))
            .buffer_unordered(self.admission_width(Some(request)))
            .try_collect()
            .await
    }

    /// Register a physical object for this execution before requesting its bytes.
    /// Without a host binding, register directly on the scheduler.
    pub fn bind_object(&self, object: &ObjectSpec) -> VortexResult<ObjectId> {
        self.scope.bind_object(object)
    }

    /// Offer an acknowledged suffix from the same object revision to this open.
    /// A child operation cannot inherit it. The original buffer owns its charge.
    pub fn set_opening_tail(&mut self, id: ObjectId, tail: ByteBuffer) -> VortexResult<()> {
        if !self
            .scheduler()
            .object_len(id)
            .is_some_and(|size| tail.len() as u64 <= size)
        {
            vortex_bail!("opening suffix needs a known extent covering its bytes");
        }
        self.opening_tail = Some(Box::new((id, tail)));
        Ok(())
    }

    /// Consume the host-supplied suffix once, only for its matching binding.
    pub(crate) fn take_opening_tail(&mut self, id: ObjectId) -> Option<ByteBuffer> {
        self.opening_tail
            .take_if(|tail| tail.0 == id)
            .map(|tail| tail.1)
    }

    /// Isolate a nested operation's I/O lifetime while retaining the host binding.
    #[must_use]
    pub fn child_scope(&self) -> IoScope {
        let mut child = self.scope.child();
        child.format_dispatch.clone_from(&self.dispatch);
        child.task_inputs = self.task_inputs.cloned();
        child
    }

    /// Returns the format-agnostic scan-global [`crate::io::MetadataCache`].
    #[must_use]
    pub fn metadata_cache(&self) -> &Arc<crate::io::MetadataCache> {
        self.scheduler().metadata_cache()
    }

    /// Publish all slots and sibling hints before exposing the completion
    /// handle. A format cannot suspend on its own unpublished batch.
    pub fn submit_batch(
        &mut self,
        builder: crate::io::ReadBatchBuilder,
        priority: crate::io::FetchPriority,
    ) -> FormatBatch<'a> {
        FormatBatch::submit(
            self.scope,
            self.session,
            self.task_inputs.map(Arc::as_ref),
            builder,
            priority,
        )
    }

    /// A detached consumer drives its own completion after this context
    /// expires. Its results must remain available without a scope retry.
    pub fn submit_detached(
        &mut self,
        target: ReadTarget,
        priority: crate::io::FetchPriority,
    ) -> ReadBatch {
        let mut builder = crate::io::ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(target);
        self.scope.submit_batch(self.session, builder, priority)
    }

    /// Stage and publish a batch now. The returned batch owns its completion
    /// slots, leaving the context available to issue independent reads.
    /// Buffers are returned in request order, without retaining them in the scope.
    pub fn submit_fetch<T: IntoIterator<Item = ReadTarget>>(
        &mut self,
        targets: T,
        priority: crate::io::FetchPriority,
    ) -> FormatBatch<'a> {
        self.submit_fetches(targets, priority, false)
    }

    fn submit_fetches<T: IntoIterator<Item = ReadTarget>>(
        &mut self,
        targets: T,
        priority: crate::io::FetchPriority,
        retain: bool,
    ) -> FormatBatch<'a> {
        let targets = targets.into_iter();
        let mut builder = crate::io::ReadBatchBuilder::with_capacity(targets.size_hint().0);
        for target in targets {
            builder.add_fetch_retained(target, retain);
        }
        self.submit_batch(builder, priority)
    }

    /// Submits `targets` as `Demand` fetches, flushes on `self.session` under `self.scope`,
    /// and awaits all buffers via `ReadBatch` without spawning sub-scopes or sub-sessions.
    pub async fn fetch(
        &mut self,
        targets: impl IntoIterator<Item = ReadTarget>,
    ) -> VortexResult<ReadBuffers> {
        self.fetch_with_options(targets, crate::io::FetchPriority::Normal, false)
            .await
    }

    /// Submits `targets` as `Demand` fetches with `scope_retain = true` (retaining completed
    /// buffers / tail slabs under `self.scope`), flushes, and awaits all buffers.
    pub async fn fetch_retained(
        &mut self,
        targets: impl IntoIterator<Item = ReadTarget>,
    ) -> VortexResult<ReadBuffers> {
        self.fetch_with_options(targets, crate::io::FetchPriority::Normal, true)
            .await
    }

    /// Submits `targets` with explicit `priority` and `retain_in_scope`, flushes under
    /// `self.scope`, and awaits all buffers.
    pub async fn fetch_with_options(
        &mut self,
        targets: impl IntoIterator<Item = ReadTarget>,
        priority: crate::io::FetchPriority,
        retain_in_scope: bool,
    ) -> VortexResult<ReadBuffers> {
        let batch = self.submit_fetches(targets, priority, retain_in_scope);
        let mut entries = batch.entries().await?;
        for ((target, _), _) in &mut entries {
            if matches!(target.read, crate::io::ByteRead::Suffix { .. }) {
                target.read = target
                    .read
                    .resolve_suffix(self.scheduler().object_len(target.object));
            }
        }
        Ok(ReadBuffers::from_placed_entries(entries))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::FutureExt;
    use vortex_error::vortex_err;

    use super::IoContext;
    use crate::compile::EvidenceEvaluator;
    use crate::format::ScanHints;
    use crate::io::{IoLimits, IoScheduler};
    use crate::operator::scan::ScanRequest;
    use crate::plan::{AggRequest, Emit};

    #[test]
    fn failed_child_cancels_pending_sibling_before_admitting_more() {
        let request = ScanRequest::new(None, Emit::scalar_aggregate(vec![AggRequest::row_count()]))
            .with_hints(ScanHints {
                expected_workers: 2,
                ..ScanHints::default()
            })
            .for_expansion(EvidenceEvaluator::default_session());
        let scope = Arc::new(IoScheduler::new(IoLimits::unlimited(), None)).scope();
        let mut session = scope.session();
        let io = IoContext::new(&scope, &mut session);
        let mut admitted = Vec::new();
        let live = Arc::new(());
        let result = io
            .try_for_each_child(&request, 0..5, |id, child| {
                admitted.push(id);
                let guard = Arc::clone(&live);
                async move {
                    let _resources = (child, guard);
                    if id == 0 {
                        std::future::pending::<()>().await;
                    }
                    Err(vortex_err!("failed child"))
                }
            })
            .now_or_never()
            .expect("second child should fail immediately");
        assert!(result.is_err());
        assert_eq!(admitted, [0, 1]);
        assert_eq!(Arc::strong_count(&live), 1);
    }
}
