// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Sans-IO Tier-1 (`PredicateBitmap`) and Tier-2 (`ScanResult` / `AggregatePartial`) KV cache
//! state-machine transitions inside [`ScanWorker`].

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use futures::future::BoxFuture;
use vortex_array::arrays::StructArray;
use vortex_array::dtype::FieldNames;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use crate::cache::{
    CacheKey, CacheLookupCandidate, CacheNamespace, CacheStoreCandidate, CacheWritePayload,
    CanonicalFingerprint, PlanCacheIdentity, ScanKvCache, decode_aggregate_partials, decode_array,
    decode_row_set,
};
use crate::plan::{BoundExpression, ConjunctSatisfaction, LazyNode, Plan, ReadBuffers, RowSet};
use crate::scan::AccumulatorSet;
use crate::scan::compute::{MorselExecution, ResultCacheCandidate};
use crate::scan::frontier::{SourcePosition, SubtreeContext};
use crate::split::WindowedPlan;

use super::{DiscoveryGuard, PendingNodeTask, PendingSubtree, ScanWorker, WorkerTask};

pub(super) struct ActiveKvLookup {
    fut: BoxFuture<'static, Option<ByteBuffer>>,
    continuation: KvLookupContinuation,
}

impl ActiveKvLookup {
    #[inline]
    pub(super) const fn counts_as_pending_expansion(&self) -> bool {
        matches!(
            self.continuation,
            KvLookupContinuation::SubtreeResult { .. }
        )
    }
}

impl fmt::Debug for ActiveKvLookup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActiveKvLookup")
            .field("continuation", &self.continuation)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(super) enum KvLookupContinuation {
    SubtreeResult {
        subtree: PendingSubtree,
        discovery_guard: DiscoveryGuard,
        subtree_request: crate::format::SubtreeRequest,
        meta: ResultCacheCandidate,
    },
    MorselResult {
        execution: MorselExecution,
        meta: ResultCacheCandidate,
    },
    MorselFilterBitmap {
        execution: MorselExecution,
        order: Vec<usize>,
        step: usize,
        c_idx: usize,
        active_rows: RowSet,
        carried_bufs: ReadBuffers,
    },
}

impl ScanWorker {
    // Both a cache hit and computing a cacheable value on a miss
    // replace consecutive inputs by one partial for the whole tuple.
    // A checked sum may hide intermediate overflow after a prefix. Only
    // the entire input can reuse its state without a concatenation proof.
    fn cacheable_result(&self, rows: Option<u64>, whole_input: bool) -> bool {
        let program = self.planner.request.program();
        (!program.is_aggregate() || self.planner.request.can_concatenate_all() || whole_input)
            && self
                .reduction
                .window()
                .is_none_or(|window| window.permits_tuple(rows))
            && !self.planner.has_any_dynamic_conjunct()
            && !self.emit_depends_on_global_row_idx()
    }

    fn cacheable_lazy_result(
        &self,
        lazy: &Arc<dyn LazyNode>,
        subtree_context: &SubtreeContext,
    ) -> bool {
        // A root can represent the entire scan before its extent is known.
        self.cacheable_result(
            lazy.has_exact_physical_rows()
                .then(|| lazy.estimated_physical_rows()),
            !subtree_context.partitioned && self.is_lazy_root(lazy),
        )
    }

    /// Resolves the storage RTT (`ns`) for a plan slice, consulting `plan_id.object`, registered
    /// `ObjectId`s inside `plan`, `self.scheduling.rtt_ns`, and `scheduler.object_rtt_ns_hint()`
    /// so cold Tier-1 / Tier-2 cache lookups know S3 is `50 ms` BEFORE the first physical GET!
    pub(super) fn resolve_object_rtt_ns(
        &self,
        plan_id: &PlanCacheIdentity,
        plan_opt: Option<&Plan>,
    ) -> u64 {
        if let Some(p) = self
            .registration
            .scheduler
            .latency_profile_by_identity(&plan_id.object)
            && p.rtt_ns > 0
        {
            return p.rtt_ns;
        }
        if let Some(plan) = plan_opt
            && let Some(oid) = WindowedPlan::discover_single_object(plan)
            && let Some(p) = self.registration.scheduler.latency_profile(oid)
            && p.rtt_ns > 0
        {
            return p.rtt_ns;
        }
        if self.scheduling.rtt_ns > 0 {
            return self.scheduling.rtt_ns;
        }
        self.registration.scheduler.object_rtt_ns_hint()
    }

    /// Returns `true` when the active `ScanProgram` emit depends on `vortex.row_idx`
    /// (`row_idx_offset + physical_row_range.start`), which varies with global scan position and therefore
    /// bypasses location-independent Tier-2 `ScanResult` caching.
    pub(super) fn emit_depends_on_global_row_idx(&self) -> bool {
        self.planner.request.program().emit.depends_on_row_idx()
    }

    /// Builds the unsatisfied static conjunct slice for Tier-2 `scan_result_key`, returning `None`
    /// if any conjunct is only `Partial(...)`-satisfied (since partial zone satisfaction depends on
    /// enclosing evidence state not encoded in `unsatisfied_exprs`).
    pub(super) fn collect_unsatisfied_static_conjuncts(
        &self,
        satisfaction_by_slot: &[ConjunctSatisfaction],
    ) -> Option<Vec<BoundExpression>> {
        let mut out = Vec::new();
        for (idx, conj) in self.planner.request.program().conjuncts.iter().enumerate() {
            match satisfaction_by_slot.get(idx) {
                Some(ConjunctSatisfaction::All) => {}
                Some(ConjunctSatisfaction::AllAtGen(_))
                | Some(ConjunctSatisfaction::Partial(_)) => return None,
                None | Some(ConjunctSatisfaction::None) => out.push(conj.eval.clone()),
            }
        }
        Some(out)
    }

    pub(super) fn spawn_kv_lookup(
        kv: &Arc<ScanKvCache>,
        key: CacheKey,
        continuation: KvLookupContinuation,
    ) -> ActiveKvLookup {
        let kv_owned = Arc::clone(kv);
        let fut: BoxFuture<'static, Option<ByteBuffer>> =
            Box::pin(async move { kv_owned.get_single_flight(key).await });
        ActiveKvLookup { fut, continuation }
    }

    pub(super) fn lazy_lookup(
        &self,
        meta: &ResultCacheCandidate,
        delivery_row_range: Option<&Range<u64>>,
    ) -> Option<Arc<ScanKvCache>> {
        let kv = self.registration.options.kv_cache.as_ref()?;
        let ctx = CacheLookupCandidate {
            namespace: meta.key.namespace,
            object_rtt_ns: meta.object_rtt_ns,
            row_count: meta.rows_scanned,
            has_version_token: meta.has_version_token,
        };
        // A whole unordered result can be cached before metadata establishes
        // its extent. Ordered delivery needs the original interval to retire.
        let can_deliver = match delivery_row_range {
            Some(range) => !self.registration.bindings.crosses_segment(range),
            None => self.registration.output.order_buffer().is_none(),
        };
        (can_deliver && kv.should_lookup(&ctx)).then(|| kv.clone())
    }

    pub(super) fn lookup_subtree_result(
        &mut self,
        kv: Arc<ScanKvCache>,
        subtree: PendingSubtree,
        discovery_guard: DiscoveryGuard,
        subtree_request: crate::format::SubtreeRequest,
        meta: ResultCacheCandidate,
    ) -> VortexResult<()> {
        let active = Self::spawn_kv_lookup(
            &kv,
            meta.key,
            KvLookupContinuation::SubtreeResult {
                subtree,
                discovery_guard,
                subtree_request,
                meta,
            },
        );
        self.poll_pending_kv_slot(active, 0)?;
        Ok(())
    }

    /// Computes Tier-2 (`ScanResult` / `AggregatePartial`) store metadata for a `Plan::Lazy` node
    /// even when lookup was skipped by policy (`SecondHitPolicy`), so single-morsel `LazyNode`s
    /// whose inner expanded plan omits `cache_identity()` still record/populate Tier 2!
    pub(super) fn lazy_result_meta(
        &self,
        lazy: &Arc<dyn LazyNode>,
        satisfaction_by_slot: &[ConjunctSatisfaction],
        subtree_context: &SubtreeContext,
    ) -> Option<ResultCacheCandidate> {
        let _ = self.registration.options.kv_cache.as_ref()?;
        if subtree_context.request_restricted
            || !self.cacheable_lazy_result(lazy, subtree_context)
            || self.registration.output.has_row_limit()
        {
            return None;
        }
        let plan_id = lazy.cache_identity()?;
        let unsatisfied = self.collect_unsatisfied_static_conjuncts(satisfaction_by_slot)?;
        let root_dt = self
            .planner
            .request
            .program()
            .root_dtype()
            .unwrap_or_else(|| lazy.dtype());
        let key = CanonicalFingerprint::scan_result_key(
            &plan_id,
            &unsatisfied,
            self.planner.request.program(),
            root_dt,
        )?;
        let object_rtt_ns = self.resolve_object_rtt_ns(&plan_id, None);
        Some(ResultCacheCandidate {
            key,
            has_version_token: plan_id.has_version_token(),
            object_rtt_ns,
            rows_scanned: lazy.estimated_physical_rows(),
            storage_bytes_read: 0,
        })
    }

    /// Borrow a morsel to decide whether to look up a result. The caller moves
    /// execution into a continuation only after the policy admits the lookup.
    pub(super) fn morsel_lookup(
        &self,
        execution: &mut MorselExecution,
    ) -> Option<(Arc<ScanKvCache>, ResultCacheCandidate)> {
        let kv = self.registration.options.kv_cache.as_ref()?;
        let morsel = &execution.morsel;
        let whole_input = !morsel.subtree_context.partitioned
            && morsel.delivery_row_range() == (0..morsel.plan.estimated_physical_rows())
            && morsel.live_rows.len() == morsel.plan.estimated_physical_rows();
        if !self.cacheable_result(Some(morsel.live_rows.len()), whole_input)
            || self
                .registration
                .bindings
                .crosses_segment(&execution.morsel.delivery_row_range())
            || morsel.subtree_context.request_restricted
            || execution.morsel.has_opaque_deletes
        {
            return None;
        }
        let mut plan_id = execution.morsel.plan.cache_identity()?;
        let plan_rows = execution.morsel.plan.estimated_physical_rows();
        if execution.morsel.live_rows.len() < plan_rows {
            let live_digest =
                CanonicalFingerprint::delete_rowset_digest(&execution.morsel.live_rows, true);
            let combined_digest = match plan_id.delete_digest {
                None => live_digest,
                Some(existing) => {
                    let mut h = blake3::Hasher::new();
                    h.update(b"scandal.live_subset.v1");
                    h.update(&existing);
                    h.update(&live_digest);
                    *h.finalize().as_bytes()
                }
            };
            plan_id = plan_id.with_delete_digest(combined_digest);
        }

        let unsatisfied =
            self.collect_unsatisfied_static_conjuncts(&execution.satisfaction_by_slot)?;
        let root_dt = self
            .planner
            .request
            .program()
            .root_dtype()
            .unwrap_or_else(|| execution.morsel.plan.dtype());
        let key = CanonicalFingerprint::scan_result_key(
            &plan_id,
            &unsatisfied,
            self.planner.request.program(),
            root_dt,
        )?;

        let object_rtt_ns = self.resolve_object_rtt_ns(&plan_id, Some(&execution.morsel.plan));
        let has_version_token = plan_id.has_version_token();
        let rows_scanned = execution.morsel.live_rows.len();
        let meta = ResultCacheCandidate {
            key,
            has_version_token,
            object_rtt_ns,
            rows_scanned,
            storage_bytes_read: execution.storage_bytes_read,
        };

        let ctx = CacheLookupCandidate {
            namespace: key.namespace,
            object_rtt_ns,
            row_count: rows_scanned,
            has_version_token,
        };
        if !kv.should_lookup(&ctx) {
            execution.pending_result_cache = Some(meta);
            return None;
        }

        Some((Arc::clone(kv), meta))
    }

    /// Computes the Tier-1 (`PredicateBitmap`) store metadata for static conjunct `c_idx` ONLY
    /// when `eval_rows` covers ALL rows `0..plan.estimated_physical_rows()` (`!is_partial && eval_rows.len() ==
    /// plan.estimated_physical_rows()`), guaranteeing pre-narrowed bitmaps are NEVER stored!
    pub(super) fn build_filter_bitmap_store_meta(
        &self,
        execution: &MorselExecution,
        c_idx: usize,
        eval_rows: &RowSet,
        is_partial: bool,
        filter_req_bytes: u64,
    ) -> Option<ResultCacheCandidate> {
        let _ = self.registration.options.kv_cache.as_ref()?;
        if is_partial || self.planner.has_any_dynamic_conjunct() {
            return None;
        }
        let plan_rows = execution.morsel.plan.estimated_physical_rows();
        if plan_rows == 0 || eval_rows.len() != plan_rows {
            return None;
        }
        let base_plan_id = Self::raw_plan_identity_without_deletes(&execution.morsel.plan)?;
        let root_dt = self
            .planner
            .request
            .program()
            .root_dtype()
            .unwrap_or_else(|| execution.morsel.plan.dtype());
        let pred_key = CanonicalFingerprint::conjunct_key(
            &base_plan_id,
            &self.planner.request.program().conjuncts[c_idx].eval,
            root_dt,
        )?;
        let object_rtt_ns = self.resolve_object_rtt_ns(&base_plan_id, Some(&execution.morsel.plan));
        Some(ResultCacheCandidate {
            key: pred_key,
            has_version_token: base_plan_id.has_version_token(),
            object_rtt_ns,
            rows_scanned: plan_rows,
            storage_bytes_read: filter_req_bytes,
        })
    }

    /// Extracts the underlying physical [`PlanCacheIdentity`] WITHOUT delete-mask digests so a
    /// full-plan `0..plan.estimated_physical_rows()` Tier-1 `PredicateBitmap` can be intersected cleanly with
    /// any current `execution.morsel.live_rows` (including deleted rows) across queries!
    fn raw_plan_identity_without_deletes(plan: &Plan) -> Option<PlanCacheIdentity> {
        let mut id = match plan {
            Plan::Struct { fields, .. } => fields.cache_identity(),
            Plan::Leaf(leaf) => leaf.cache_identity(),
            Plan::Lazy(lazy) => lazy.cache_identity(),
            Plan::WithFileMetadata { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Deleted { data, .. } => Self::raw_plan_identity_without_deletes(data),
            _ => None,
        }?;
        id.delete_digest = None;
        Some(id)
    }

    /// Record the attempt even when policy bypasses the cache.
    pub(super) fn bitmap_lookup(
        &self,
        execution: &mut MorselExecution,
        c_idx: usize,
    ) -> Option<(Arc<ScanKvCache>, CacheKey)> {
        let kv = self.registration.options.kv_cache.as_ref()?;
        if self.planner.has_any_dynamic_conjunct() || execution.kv_probed_conjuncts.contains(&c_idx)
        {
            return None;
        }
        let base_plan_id = Self::raw_plan_identity_without_deletes(&execution.morsel.plan)?;
        let root_dt = self
            .planner
            .request
            .program()
            .root_dtype()
            .unwrap_or_else(|| execution.morsel.plan.dtype());
        let pred_key = CanonicalFingerprint::conjunct_key(
            &base_plan_id,
            &self.planner.request.program().conjuncts[c_idx].eval,
            root_dt,
        )?;
        let object_rtt_ns = self.resolve_object_rtt_ns(&base_plan_id, Some(&execution.morsel.plan));
        let ctx = CacheLookupCandidate {
            namespace: CacheNamespace::PredicateBitmap,
            object_rtt_ns,
            row_count: execution.morsel.plan.estimated_physical_rows(),
            has_version_token: base_plan_id.has_version_token(),
        };
        execution.kv_probed_conjuncts.push(c_idx);
        if !kv.should_lookup(&ctx) {
            return None;
        }

        Some((Arc::clone(kv), pred_key))
    }

    pub(super) fn poll_pending_kv_slot(
        &mut self,
        mut pending: ActiveKvLookup,
        estimated_bytes: usize,
    ) -> VortexResult<bool> {
        let waker = Waker::from(Arc::clone(&self.wake_queue));
        let mut cx = Context::from_waker(&waker);

        let waiter = self.wake_queue.waiter();
        match pending.fut.as_mut().poll(&mut cx) {
            Poll::Pending => {
                self.slots.push(WorkerTask::PendingKv {
                    pending,
                    estimated_bytes,
                });
                Ok(waiter.has_advanced())
            }
            Poll::Ready(hit_opt) => {
                self.on_kv_lookup_ready(pending.continuation, hit_opt)?;
                Ok(true)
            }
        }
    }

    fn on_kv_lookup_ready(
        &mut self,
        continuation: KvLookupContinuation,
        hit_opt: Option<ByteBuffer>,
    ) -> VortexResult<()> {
        match continuation {
            KvLookupContinuation::SubtreeResult {
                subtree,
                discovery_guard,
                subtree_request,
                meta,
            } => {
                if let Some(bytes) = hit_opt
                    && self.try_apply_cached_subtree_result(
                        subtree.subtree_context.row_placement.delivery_row_range(),
                        &subtree.subtree_context.position,
                        bytes,
                    )?
                {
                    return Ok(());
                }
                let Plan::Lazy(lazy) = subtree.plan.as_ref() else {
                    unreachable!()
                };
                let scope = lazy.expansion_scope();
                let task = self.spawn_lazy_task(lazy.clone(), subtree_request);
                self.poll_pending_node_slot(
                    PendingNodeTask::Lazy {
                        subtree,
                        discovery_guard,
                        step: super::ExpansionStep::Expand {
                            scope,
                            cache: Some(meta),
                        },
                        task,
                    },
                    0,
                )?;
                Ok(())
            }
            KvLookupContinuation::MorselResult {
                mut execution,
                meta,
            } => {
                if let Some(bytes) = hit_opt
                    && self.try_apply_cached_subtree_result(
                        Some(execution.morsel.delivery_row_range()),
                        &execution.morsel.subtree_context.position,
                        bytes,
                    )?
                {
                    return Ok(());
                }
                execution.pending_result_cache = Some(meta);
                self.continue_morsel_after_kv_miss(execution)
            }
            KvLookupContinuation::MorselFilterBitmap {
                mut execution,
                order,
                step,
                c_idx,
                mut active_rows,
                carried_bufs,
            } => {
                if let Some(bytes) = hit_opt
                    && let Ok(cached_rows) = decode_row_set(bytes.as_slice())
                {
                    let prev_len = active_rows.len();
                    let next_rows = active_rows.intersect(&cached_rows);
                    let sel_ppm = next_rows
                        .len()
                        .saturating_mul(1_000_000)
                        .checked_div(prev_len)
                        .unwrap_or(0);
                    self.registration
                        .bindings
                        .ewma
                        .record(c_idx, 0, 100, sel_ppm);
                    if next_rows.is_empty() {
                        let delivery_row_range = execution.morsel.delivery_row_range();
                        let result_cache = execution.pending_result_cache.take();
                        drop(carried_bufs);
                        drop(execution);
                        if let Some(rc) = result_cache {
                            self.maybe_enqueue_empty_result_cache(rc);
                        }
                        self.registration.output.mark_pruned(delivery_row_range);
                        return Ok(());
                    }
                    if next_rows.len() < prev_len {
                        let keep_mask =
                            crate::scan::compute::subset_positional_mask(&active_rows, &next_rows);
                        execution.decode_cache.col_cache.narrow_rows(
                            &active_rows,
                            &next_rows,
                            &keep_mask,
                        );
                    }
                    active_rows = next_rows;
                    if let Some(slot) = execution.satisfaction_by_slot.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                    return self.advance_filter_step(
                        execution,
                        order,
                        step + 1,
                        active_rows,
                        &carried_bufs,
                    );
                }
                // Miss or corrupt bitmap bytes: evaluate `c_idx` normally against storage!
                self.advance_filter_step(execution, order, step, active_rows, &carried_bufs)
            }
        }
    }

    // A result key covers every measure for the entire selection. A typed
    // null is a partial state, but an absent slot leaves work to do.
    fn is_complete_aggregate_result(&self, partials: &[Option<Scalar>]) -> bool {
        partials.len() == self.planner.request.program().aggregates().len()
            && partials.iter().all(Option::is_some)
    }

    fn try_merge_cached_partials(
        &mut self,
        position: &SourcePosition,
        bytes: ByteBuffer,
    ) -> VortexResult<bool> {
        let requests = self.planner.request.program().aggregates();
        let Some(dtypes) = AccumulatorSet::expected_partial_dtypes(requests) else {
            return Ok(false);
        };
        let Ok(partials) =
            decode_aggregate_partials(bytes, &dtypes, self.registration.request.session())
        else {
            return Ok(false);
        };
        // Validate before merging even the first partial. A miss retries the
        // full tuple, which would count an already applied prefix twice.
        if !self.is_complete_aggregate_result(&partials) {
            return Ok(false);
        }
        self.reduce_ready(position, None, |state, _| {
            for (idx, partial) in partials.iter().flatten().enumerate() {
                state.merge_partial(idx, partial)?;
            }
            Ok(())
        })?;
        Ok(true)
    }

    fn try_apply_cached_subtree_result(
        &mut self,
        delivery_row_range: Option<Range<u64>>,
        position: &SourcePosition,
        bytes: ByteBuffer,
    ) -> VortexResult<bool> {
        if self.planner.request.program().is_aggregate() {
            let start = delivery_row_range.as_ref().map_or(0, |range| range.start);
            if !self.try_merge_cached_partials(&position.at_row(start), bytes)? {
                return Ok(false);
            }
            self.registration
                .output
                .retire_if_placed(delivery_row_range);
            return Ok(true);
        }

        let Some(expected_dt) = self.planner.request.program().expected_output_dtype() else {
            return Ok(false);
        };
        let Ok(arr) = decode_array(bytes, &expected_dt, self.registration.request.session()) else {
            return Ok(false);
        };
        self.stage_metadata_batch(delivery_row_range, arr)?;
        Ok(true)
    }

    /// Enqueues a non-blocking out-of-band Tier-1 `PredicateBitmap` write.
    pub(super) fn maybe_enqueue_filter_bitmap_write(
        &self,
        meta: ResultCacheCandidate,
        matched_rows: RowSet,
    ) {
        let Some(kv) = &self.registration.options.kv_cache else {
            return;
        };
        let rows_output = matched_rows.len();
        let payload = CacheWritePayload::RowSet(matched_rows);
        let candidate = CacheStoreCandidate {
            namespace: CacheNamespace::PredicateBitmap,
            key: meta.key,
            object_rtt_ns: meta.object_rtt_ns,
            storage_bytes_read: meta.storage_bytes_read,
            rows_scanned: meta.rows_scanned,
            rows_output,
            estimated_bytes: payload.estimated_bytes(),
            has_version_token: meta.has_version_token,
        };
        let _ = kv.maybe_enqueue_write(&candidate, move || payload);
    }

    /// Enqueues a non-blocking out-of-band Tier-2 `ScanResult` write for a materialized array.
    pub(super) fn maybe_enqueue_array_result_cache(
        &self,
        meta: ResultCacheCandidate,
        arr: &ArrayRef,
    ) {
        let Some(kv) = &self.registration.options.kv_cache else {
            return;
        };
        if meta.key.namespace != CacheNamespace::ScanResult {
            return;
        }
        let rows_output = u64::try_from(arr.len()).unwrap_or(u64::MAX);
        let estimated_bytes = usize::try_from(arr.nbytes())
            .unwrap_or(usize::MAX)
            .saturating_add(64);
        let candidate = CacheStoreCandidate {
            namespace: CacheNamespace::ScanResult,
            key: meta.key,
            object_rtt_ns: meta.object_rtt_ns,
            storage_bytes_read: meta.storage_bytes_read,
            rows_scanned: meta.rows_scanned,
            rows_output,
            estimated_bytes,
            has_version_token: meta.has_version_token,
        };
        let _ = kv.maybe_enqueue_write(&candidate, || CacheWritePayload::Array {
            array: arr.clone(),
            session: self.registration.request.session().clone(),
        });
    }

    /// Enqueues a non-blocking out-of-band Tier-2 write for an empty result (`0` surviving rows).
    pub(super) fn maybe_enqueue_empty_result_cache(&self, meta: ResultCacheCandidate) {
        let Some(_kv) = &self.registration.options.kv_cache else {
            return;
        };
        match meta.key.namespace {
            CacheNamespace::AggregatePartial => {
                let reqs = self.planner.request.program().aggregates();
                let Ok(empty_state) = AccumulatorSet::try_new(reqs) else {
                    return;
                };
                let Ok(partials) = empty_state.export_partials() else {
                    return;
                };
                self.maybe_enqueue_agg_partials_cache(meta, partials, 0);
            }
            CacheNamespace::ScanResult => {
                let empty_arr = match self.planner.request.program().expected_output_dtype() {
                    Some(dt) => match &dt {
                        vortex_array::dtype::DType::Struct(sf, nullability) => {
                            let mut cols = Vec::with_capacity(sf.nfields());
                            for fdt in sf.fields() {
                                cols.push(
                                    vortex_array::arrays::ConstantArray::new(
                                        vortex_array::scalar::Scalar::default_value(&fdt),
                                        0,
                                    )
                                    .into_array(),
                                );
                            }
                            let val = if nullability.is_nullable() {
                                Validity::AllValid
                            } else {
                                Validity::NonNullable
                            };
                            StructArray::try_new(sf.names().clone(), cols, 0, val)
                                .ok()
                                .map(IntoArray::into_array)
                        }
                        other => Some(
                            vortex_array::arrays::ConstantArray::new(
                                vortex_array::scalar::Scalar::default_value(other),
                                0,
                            )
                            .into_array(),
                        ),
                    },
                    None => StructArray::try_new(
                        FieldNames::empty(),
                        Vec::new(),
                        0,
                        Validity::NonNullable,
                    )
                    .ok()
                    .map(IntoArray::into_array),
                };
                if let Some(arr) = empty_arr {
                    self.maybe_enqueue_array_result_cache(meta, &arr);
                }
            }
            _ => {}
        }
    }

    /// Enqueues a non-blocking out-of-band Tier-2 `AggregatePartial` write.
    pub(super) fn maybe_enqueue_agg_partials_cache(
        &self,
        meta: ResultCacheCandidate,
        partials: Vec<Option<Scalar>>,
        rows_output: u64,
    ) {
        let Some(kv) = &self.registration.options.kv_cache else {
            return;
        };
        if meta.key.namespace != CacheNamespace::AggregatePartial
            || !self.is_complete_aggregate_result(&partials)
        {
            return;
        }
        let payload = CacheWritePayload::AggregatePartials {
            partials,
            session: self.registration.request.session().clone(),
        };
        let candidate = CacheStoreCandidate {
            namespace: CacheNamespace::AggregatePartial,
            key: meta.key,
            object_rtt_ns: meta.object_rtt_ns,
            storage_bytes_read: meta.storage_bytes_read,
            rows_scanned: meta.rows_scanned,
            rows_output,
            estimated_bytes: payload.estimated_bytes(),
            has_version_token: meta.has_version_token,
        };
        let _ = kv.maybe_enqueue_write(&candidate, move || payload);
    }
}
