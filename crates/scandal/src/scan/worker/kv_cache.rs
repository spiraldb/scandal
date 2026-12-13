// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Sans-IO Tier-1 (`PredicateBitmap`) and Tier-2 (`ScanResult` / `AggregatePartial`) KV cache
//! state-machine transitions inside [`Worker`].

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
    CacheKey, CacheLookupCtx, CacheNamespace, CacheStoreCandidate, CacheWritePayload,
    CanonicalFingerprint, PlanCacheIdentity, ScanKvCache, decode_aggregate_partials, decode_array,
    decode_row_set,
};
use crate::plan::{BoundExpression, ConjunctSatisfaction, LazyNode, Plan, ReadBuffers, RowSet};
use crate::scan::ScanAggState;
use crate::scan::compute::{LeaseState, PendingResultCacheMeta};
use crate::scan::frontier::{RegionContext, SatisfactionVec, SourcePosition};
use crate::split::WindowedPlan;

use super::{PendingNode, PipelineSlot, Worker};

pub(super) struct ActiveKvLookup {
    fut: BoxFuture<'static, Option<ByteBuffer>>,
    continuation: KvLookupContinuation,
}

impl ActiveKvLookup {
    #[inline]
    pub(super) const fn is_scout_lazy(&self) -> bool {
        matches!(
            self.continuation,
            KvLookupContinuation::ScoutLazyResult { .. }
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
    ScoutLazyResult {
        row_range: Range<u64>,
        lazy: Arc<dyn LazyNode>,
        query: crate::format::Region,
        satisfaction: SatisfactionVec,
        retained_evidence: RegionContext,
        meta: PendingResultCacheMeta,
    },
    LeaseResult {
        state: LeaseState,
        meta: PendingResultCacheMeta,
    },
    LeaseFilterBitmap {
        state: LeaseState,
        order: Vec<usize>,
        step: usize,
        c_idx: usize,
        active_rows: RowSet,
        carried_bufs: ReadBuffers,
    },
}

impl Worker {
    // Both a cache hit and computing a cacheable value on a miss
    // replace consecutive inputs by one partial for the whole tuple.
    // A checked sum may hide intermediate overflow after a prefix. Only
    // the entire input can reuse its state without a concatenation proof.
    fn cacheable_result(&self, rows: Option<u64>, whole_input: bool) -> bool {
        let bp = self.planner.request.blueprint();
        (!bp.is_aggregate() || self.planner.request.can_concatenate_all() || whole_input)
            && self
                .reduction
                .window()
                .is_none_or(|window| window.permits_tuple(rows))
            && !self.planner.has_any_dynamic_conjunct()
            && !self.emit_depends_on_global_row_idx()
    }

    fn cacheable_lazy_result(&self, lazy: &Arc<dyn LazyNode>, region: &RegionContext) -> bool {
        // A root can represent the entire scan before its extent is known.
        self.cacheable_result(
            lazy.has_exact_row_count().then(|| lazy.row_count()),
            !region.partitioned && self.is_lazy_root(lazy),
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
            .shared
            .scheduler
            .latency_profile_by_identity(&plan_id.object)
            && p.rtt_ns > 0
        {
            return p.rtt_ns;
        }
        if let Some(plan) = plan_opt
            && let Some(oid) = WindowedPlan::discover_single_object(plan)
            && let Some(p) = self.shared.scheduler.latency_profile(oid)
            && p.rtt_ns > 0
        {
            return p.rtt_ns;
        }
        if self.scheduling.rtt_ns > 0 {
            return self.scheduling.rtt_ns;
        }
        self.shared.scheduler.object_rtt_ns_hint()
    }

    /// Returns `true` when the active `Blueprint` emit depends on `vortex.row_idx`
    /// (`row_idx_offset + row_range.start`), which varies with global scan position and therefore
    /// bypasses location-independent Tier-2 `ScanResult` caching.
    pub(super) fn emit_depends_on_global_row_idx(&self) -> bool {
        self.planner.request.blueprint().emit.depends_on_row_idx()
    }

    /// Builds the unsatisfied static conjunct slice for Tier-2 `scan_result_key`, returning `None`
    /// if any conjunct is only `Partial(...)`-satisfied (since partial zone satisfaction depends on
    /// enclosing evidence state not encoded in `unsatisfied_exprs`).
    pub(super) fn collect_unsatisfied_static_conjuncts(
        &self,
        satisfaction: &[ConjunctSatisfaction],
    ) -> Option<Vec<BoundExpression>> {
        let mut out = Vec::new();
        for (idx, conj) in self
            .planner
            .request
            .blueprint()
            .conjuncts
            .iter()
            .enumerate()
        {
            match satisfaction.get(idx) {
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

    /// Attempts a Tier-2 (`ScanResult` / `AggregatePartial`) lookup on `Plan::Lazy` BEFORE footer
    /// expansion (`lazy.expand_query`). Returns `Ok(true)` if handled (either via immediate hit or
    /// queued async `ActiveKvLookup`), or `Ok(false)` to proceed with normal `expand_query`.
    pub(super) fn try_start_scout_lazy_kv_lookup(
        &mut self,
        row_range: &Range<u64>,
        lazy: &Arc<dyn LazyNode>,
        satisfaction: &SatisfactionVec,
        retained_evidence: &RegionContext,
    ) -> VortexResult<bool> {
        let Some(kv) = self.kv_cache.clone() else {
            return Ok(false);
        };
        if !self.cacheable_lazy_result(lazy, retained_evidence)
            || self.bindings.crosses_segment(row_range)
            || self.shared.output.has_row_limit()
        {
            return Ok(false);
        }
        let Some(plan_id) = lazy.cache_identity() else {
            return Ok(false);
        };
        let Some(unsatisfied) = self.collect_unsatisfied_static_conjuncts(satisfaction) else {
            return Ok(false);
        };
        let root_dt = self
            .planner
            .request
            .blueprint()
            .root_dtype()
            .unwrap_or_else(|| lazy.dtype());
        let Some(key) = CanonicalFingerprint::scan_result_key(
            &plan_id,
            &unsatisfied,
            self.planner.request.blueprint(),
            root_dt,
        ) else {
            return Ok(false);
        };
        let object_rtt_ns = self.resolve_object_rtt_ns(&plan_id, None);
        let ctx = CacheLookupCtx {
            namespace: key.namespace,
            object_rtt_ns,
            row_count: lazy.row_count(),
            has_version_token: plan_id.has_version_token(),
        };
        if !kv.should_lookup(&ctx) {
            return Ok(false);
        }

        let query = self.planner.lazy_scan_query(
            lazy.dtype(),
            satisfaction,
            !retained_evidence.evidence.is_empty(),
            &retained_evidence.aggregates,
        );
        if query.is_empty() {
            return Ok(false);
        }

        let meta = PendingResultCacheMeta {
            key,
            has_version_token: plan_id.has_version_token(),
            object_rtt_ns,
            rows_scanned: lazy.row_count(),
            storage_bytes_read: 0,
        };
        let active = Self::spawn_kv_lookup(
            &kv,
            key,
            KvLookupContinuation::ScoutLazyResult {
                row_range: row_range.clone(),
                lazy: Arc::clone(lazy),
                query,
                satisfaction: satisfaction.clone(),
                retained_evidence: retained_evidence.clone(),
                meta,
            },
        );
        let _ = self.poll_pending_kv_slot(active, 0)?;
        Ok(true)
    }

    /// Computes Tier-2 (`ScanResult` / `AggregatePartial`) store metadata for a `Plan::Lazy` node
    /// even when lookup was skipped by policy (`SecondHitPolicy`), so single-lease `LazyNode`s
    /// whose inner expanded plan omits `cache_identity()` still record/populate Tier 2!
    pub(super) fn build_scout_lazy_fallback_cache_meta(
        &self,
        lazy: &Arc<dyn LazyNode>,
        satisfaction: &[ConjunctSatisfaction],
        retained_evidence: &RegionContext,
    ) -> Option<PendingResultCacheMeta> {
        let _ = self.kv_cache.as_ref()?;
        if !self.cacheable_lazy_result(lazy, retained_evidence)
            || self.shared.output.has_row_limit()
        {
            return None;
        }
        let plan_id = lazy.cache_identity()?;
        let unsatisfied = self.collect_unsatisfied_static_conjuncts(satisfaction)?;
        let root_dt = self
            .planner
            .request
            .blueprint()
            .root_dtype()
            .unwrap_or_else(|| lazy.dtype());
        let key = CanonicalFingerprint::scan_result_key(
            &plan_id,
            &unsatisfied,
            self.planner.request.blueprint(),
            root_dt,
        )?;
        let object_rtt_ns = self.resolve_object_rtt_ns(&plan_id, None);
        Some(PendingResultCacheMeta {
            key,
            has_version_token: plan_id.has_version_token(),
            object_rtt_ns,
            rows_scanned: lazy.row_count(),
            storage_bytes_read: 0,
        })
    }

    /// Attempts a Tier-2 (`ScanResult` / `AggregatePartial`) lookup at `start_lease` once
    /// `Plan::Deleted`, `Plan::Indexed`, and `Plan::Lazy` wrappers have been unwrapped.
    ///
    /// Returns `Ok(true)` if handled (either hit or parked on async `ActiveKvLookup`), or
    /// `Ok(false)` on synchronous miss (populating `state.pending_result_cache` when eligible).
    pub(super) fn try_start_lease_kv_lookup(
        &mut self,
        state: &mut LeaseState,
    ) -> VortexResult<bool> {
        let Some(kv) = self.kv_cache.clone() else {
            return Ok(false);
        };
        let lease = &state.lease;
        let whole_input = !lease.lease_evidence.partitioned
            && lease.row_range == (0..lease.plan.row_count())
            && lease.live_rows.len() == lease.plan.row_count();
        if !self.cacheable_result(Some(lease.live_rows.len()), whole_input)
            || self.bindings.crosses_segment(&state.lease.row_range)
            || state.lease.has_opaque_deletes
        {
            return Ok(false);
        }
        let Some(mut plan_id) = state.lease.plan.cache_identity() else {
            return Ok(false);
        };
        let plan_rows = state.lease.plan.row_count();
        if state.lease.live_rows.len() < plan_rows {
            let live_digest =
                CanonicalFingerprint::delete_rowset_digest(&state.lease.live_rows, true);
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

        let Some(unsatisfied) = self.collect_unsatisfied_static_conjuncts(&state.satisfaction)
        else {
            return Ok(false);
        };
        let root_dt = self
            .planner
            .request
            .blueprint()
            .root_dtype()
            .unwrap_or_else(|| state.lease.plan.dtype());
        let Some(key) = CanonicalFingerprint::scan_result_key(
            &plan_id,
            &unsatisfied,
            self.planner.request.blueprint(),
            root_dt,
        ) else {
            return Ok(false);
        };

        let object_rtt_ns = self.resolve_object_rtt_ns(&plan_id, Some(&state.lease.plan));
        let has_version_token = plan_id.has_version_token();
        let rows_scanned = state.lease.live_rows.len();
        let meta = PendingResultCacheMeta {
            key,
            has_version_token,
            object_rtt_ns,
            rows_scanned,
            storage_bytes_read: state.storage_bytes_read,
        };

        let ctx = CacheLookupCtx {
            namespace: key.namespace,
            object_rtt_ns,
            row_count: rows_scanned,
            has_version_token,
        };
        if !kv.should_lookup(&ctx) {
            state.pending_result_cache = Some(meta);
            return Ok(false);
        }

        let taken_state = std::mem::replace(
            state,
            LeaseState::new(
                crate::scan::frontier::Lease::new(
                    0..0,
                    RowSet::empty(),
                    Arc::clone(&state.lease.plan),
                ),
                SatisfactionVec::new(),
            ),
        );
        let active = Self::spawn_kv_lookup(
            &kv,
            key,
            KvLookupContinuation::LeaseResult {
                state: taken_state,
                meta,
            },
        );
        let _ = self.poll_pending_kv_slot(active, 0)?;
        Ok(true)
    }

    /// Computes the Tier-1 (`PredicateBitmap`) store metadata for static conjunct `c_idx` ONLY
    /// when `eval_rows` covers ALL rows `0..plan.row_count()` (`!is_partial && eval_rows.len() ==
    /// plan.row_count()`), guaranteeing pre-narrowed bitmaps are NEVER stored!
    pub(super) fn build_filter_bitmap_store_meta(
        &self,
        state: &LeaseState,
        c_idx: usize,
        eval_rows: &RowSet,
        is_partial: bool,
        filter_req_bytes: u64,
    ) -> Option<PendingResultCacheMeta> {
        let _ = self.kv_cache.as_ref()?;
        if is_partial || self.planner.has_any_dynamic_conjunct() {
            return None;
        }
        let plan_rows = state.lease.plan.row_count();
        if plan_rows == 0 || eval_rows.len() != plan_rows {
            return None;
        }
        let base_plan_id = Self::raw_plan_identity_without_deletes(&state.lease.plan)?;
        let root_dt = self
            .planner
            .request
            .blueprint()
            .root_dtype()
            .unwrap_or_else(|| state.lease.plan.dtype());
        let pred_key = CanonicalFingerprint::conjunct_key(
            &base_plan_id,
            &self.planner.request.blueprint().conjuncts[c_idx].eval,
            root_dt,
        )?;
        let object_rtt_ns = self.resolve_object_rtt_ns(&base_plan_id, Some(&state.lease.plan));
        Some(PendingResultCacheMeta {
            key: pred_key,
            has_version_token: base_plan_id.has_version_token(),
            object_rtt_ns,
            rows_scanned: plan_rows,
            storage_bytes_read: filter_req_bytes,
        })
    }

    /// Extracts the underlying physical [`PlanCacheIdentity`] WITHOUT delete-mask digests so a
    /// full-plan `0..plan.row_count()` Tier-1 `PredicateBitmap` can be intersected cleanly with
    /// any current `state.live_rows` (including deleted rows) across queries!
    fn raw_plan_identity_without_deletes(plan: &Plan) -> Option<PlanCacheIdentity> {
        let mut id = match plan {
            Plan::Struct { fields, .. } => fields.cache_identity(),
            Plan::Leaf(leaf) => leaf.cache_identity(),
            Plan::Lazy(lazy) => lazy.cache_identity(),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::raw_plan_identity_without_deletes(data)
            }
            _ => None,
        }?;
        id.delete_digest = None;
        Some(id)
    }

    /// Probes Tier-1 (`PredicateBitmap`) before submitting filter I/O for static conjunct `c_idx`.
    /// Returns `Ok(true)` if a lookup was launched (and either completed or parked in `self.slots`).
    pub(super) fn try_start_filter_bitmap_kv_lookup(
        &mut self,
        state: &mut LeaseState,
        order: &[usize],
        step: usize,
        c_idx: usize,
        active_rows: &RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<bool> {
        let Some(kv) = self.kv_cache.clone() else {
            return Ok(false);
        };
        if self.planner.has_any_dynamic_conjunct() || state.kv_probed_conjuncts.contains(&c_idx) {
            return Ok(false);
        }
        let Some(base_plan_id) = Self::raw_plan_identity_without_deletes(&state.lease.plan) else {
            return Ok(false);
        };
        let root_dt = self
            .planner
            .request
            .blueprint()
            .root_dtype()
            .unwrap_or_else(|| state.lease.plan.dtype());
        let Some(pred_key) = CanonicalFingerprint::conjunct_key(
            &base_plan_id,
            &self.planner.request.blueprint().conjuncts[c_idx].eval,
            root_dt,
        ) else {
            return Ok(false);
        };
        let object_rtt_ns = self.resolve_object_rtt_ns(&base_plan_id, Some(&state.lease.plan));
        let ctx = CacheLookupCtx {
            namespace: CacheNamespace::PredicateBitmap,
            object_rtt_ns,
            row_count: state.lease.plan.row_count(),
            has_version_token: base_plan_id.has_version_token(),
        };
        state.kv_probed_conjuncts.push(c_idx);
        if !kv.should_lookup(&ctx) {
            return Ok(false);
        }

        let taken_state = std::mem::replace(
            state,
            LeaseState::new(
                crate::scan::frontier::Lease::new(
                    0..0,
                    RowSet::empty(),
                    Arc::clone(&state.lease.plan),
                ),
                SatisfactionVec::new(),
            ),
        );
        let active = Self::spawn_kv_lookup(
            &kv,
            pred_key,
            KvLookupContinuation::LeaseFilterBitmap {
                state: taken_state,
                order: order.to_vec(),
                step,
                c_idx,
                active_rows: active_rows.clone(),
                carried_bufs: bufs.clone(),
            },
        );
        let _ = self.poll_pending_kv_slot(active, bufs.total_bytes())?;
        Ok(true)
    }

    pub(super) fn poll_pending_kv_slot(
        &mut self,
        mut pending: ActiveKvLookup,
        est_bytes: usize,
    ) -> VortexResult<bool> {
        let waker = Waker::from(Arc::clone(&self.wake_bridge));
        let mut cx = Context::from_waker(&waker);

        loop {
            let waiter = self.wake_queue.waiter();
            match pending.fut.as_mut().poll(&mut cx) {
                Poll::Pending => {
                    if waiter.has_advanced() {
                        continue;
                    }
                    self.slots
                        .push(PipelineSlot::PendingKv { pending, est_bytes });
                    return Ok(false);
                }
                Poll::Ready(hit_opt) => {
                    self.on_kv_lookup_ready(pending.continuation, hit_opt)?;
                    return Ok(true);
                }
            }
        }
    }

    fn on_kv_lookup_ready(
        &mut self,
        continuation: KvLookupContinuation,
        hit_opt: Option<ByteBuffer>,
    ) -> VortexResult<()> {
        match continuation {
            KvLookupContinuation::ScoutLazyResult {
                row_range,
                lazy,
                query,
                satisfaction,
                retained_evidence,
                meta,
            } => {
                if let Some(bytes) = hit_opt
                    && self
                        .try_apply_cached_scan_output_scout(
                            row_range.clone(),
                            &retained_evidence.position,
                            bytes,
                        )
                        .inspect_err(|_| self.shared.frontier.finish_scout())?
                {
                    self.shared.frontier.finish_scout();
                    return Ok(());
                }
                let task = self.spawn_lazy_task(lazy, query);
                let pending_node = PendingNode::ScoutLazy {
                    row_range,
                    satisfaction,
                    retained_evidence,
                    step: super::LazyStep::Expand(Some(meta)),
                    task,
                };
                let _ = self.poll_pending_node_slot(pending_node, 0)?;
                Ok(())
            }
            KvLookupContinuation::LeaseResult { mut state, meta } => {
                if let Some(bytes) = hit_opt
                    && self.try_apply_cached_scan_output_lease(&mut state, bytes)?
                {
                    return Ok(());
                }
                state.pending_result_cache = Some(meta);
                self.continue_lease_after_kv_miss(state)
            }
            KvLookupContinuation::LeaseFilterBitmap {
                mut state,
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
                    self.bindings.ewma.record(c_idx, 0, 100, sel_ppm);
                    if next_rows.is_empty() {
                        let row_range = state.lease.row_range.clone();
                        let span_guard = state.span_guard.take();
                        let result_cache = state.pending_result_cache.take();
                        drop(carried_bufs);
                        drop(state);
                        if let Some(rc) = result_cache {
                            self.maybe_enqueue_empty_result_cache(rc);
                        }
                        if let Some(guard) = span_guard {
                            drop(guard);
                        } else {
                            self.shared.output.mark_pruned(row_range);
                        }
                        return Ok(());
                    }
                    if next_rows.len() < prev_len {
                        let keep_mask =
                            crate::scan::compute::subset_positional_mask(&active_rows, &next_rows);
                        state
                            .selection
                            .col_cache
                            .narrow_rows(&active_rows, &next_rows, &keep_mask);
                    }
                    active_rows = next_rows;
                    if let Some(slot) = state.satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                    return self.advance_filter_step(
                        state,
                        order,
                        step + 1,
                        active_rows,
                        &carried_bufs,
                    );
                }
                // Miss or corrupt bitmap bytes: evaluate `c_idx` normally against storage!
                self.advance_filter_step(state, order, step, active_rows, &carried_bufs)
            }
        }
    }

    // A result key covers every measure for the entire selection. A typed
    // null is a partial state, but an absent slot leaves work to do.
    fn is_complete_aggregate_result(&self, partials: &[Option<Scalar>]) -> bool {
        partials.len() == self.planner.request.blueprint().aggregates().len()
            && partials.iter().all(Option::is_some)
    }

    fn try_fold_cached_aggregate(
        &mut self,
        position: &SourcePosition,
        bytes: ByteBuffer,
    ) -> VortexResult<bool> {
        let requests = self.planner.request.blueprint().aggregates();
        let Some(dtypes) = ScanAggState::expected_partial_dtypes(requests) else {
            return Ok(false);
        };
        let Ok(partials) = decode_aggregate_partials(bytes, &dtypes, self.shared.request.session())
        else {
            return Ok(false);
        };
        // Validate before folding even the first slot. A miss retries the
        // full tuple, which would count an already applied prefix twice.
        if !self.is_complete_aggregate_result(&partials) {
            return Ok(false);
        }
        self.reduce_ready(position, None, |state, _| {
            for (idx, partial) in partials.iter().flatten().enumerate() {
                state.fold_partial(idx, partial)?;
            }
            Ok(())
        })?;
        Ok(true)
    }

    fn try_apply_cached_scan_output_scout(
        &mut self,
        row_range: Range<u64>,
        position: &SourcePosition,
        bytes: ByteBuffer,
    ) -> VortexResult<bool> {
        if self.planner.request.blueprint().is_aggregate() {
            if !self.try_fold_cached_aggregate(&position.at_row(row_range.start), bytes)? {
                return Ok(false);
            }
            self.shared.output.mark_pruned(row_range);
            return Ok(true);
        }

        let Some(expected_dt) = self.planner.request.blueprint().expected_output_dtype() else {
            return Ok(false);
        };
        let Ok(arr) = decode_array(bytes, &expected_dt, self.shared.request.session()) else {
            return Ok(false);
        };
        self.stage_folded_batch(row_range, None, arr)?;
        Ok(true)
    }

    fn try_apply_cached_scan_output_lease(
        &mut self,
        state: &mut LeaseState,
        bytes: ByteBuffer,
    ) -> VortexResult<bool> {
        if self.planner.request.blueprint().is_aggregate() {
            let position = state
                .lease
                .lease_evidence
                .position
                .at_row(state.lease.row_range.start);
            if !self.try_fold_cached_aggregate(&position, bytes)? {
                return Ok(false);
            }
            if let Some(guard) = state.span_guard.take() {
                drop(guard);
            } else {
                self.shared
                    .output
                    .mark_pruned(state.lease.row_range.clone());
            }
            return Ok(true);
        }

        let Some(expected_dt) = self.planner.request.blueprint().expected_output_dtype() else {
            return Ok(false);
        };
        let Ok(arr) = decode_array(bytes, &expected_dt, self.shared.request.session()) else {
            return Ok(false);
        };
        let span_guard = state.span_guard.take();
        let row_range = state.lease.row_range.clone();
        self.stage_folded_batch(row_range, span_guard, arr)?;
        Ok(true)
    }

    /// Enqueues a non-blocking out-of-band Tier-1 `PredicateBitmap` write.
    pub(super) fn maybe_enqueue_filter_bitmap_write(
        &self,
        meta: PendingResultCacheMeta,
        matched_rows: RowSet,
    ) {
        let Some(kv) = &self.kv_cache else {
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
        meta: PendingResultCacheMeta,
        arr: &ArrayRef,
    ) {
        let Some(kv) = &self.kv_cache else {
            return;
        };
        if meta.key.namespace != CacheNamespace::ScanResult {
            return;
        }
        let rows_output = u64::try_from(arr.len()).unwrap_or(u64::MAX);
        let est_bytes = usize::try_from(arr.nbytes())
            .unwrap_or(usize::MAX)
            .saturating_add(64);
        let candidate = CacheStoreCandidate {
            namespace: CacheNamespace::ScanResult,
            key: meta.key,
            object_rtt_ns: meta.object_rtt_ns,
            storage_bytes_read: meta.storage_bytes_read,
            rows_scanned: meta.rows_scanned,
            rows_output,
            estimated_bytes: est_bytes,
            has_version_token: meta.has_version_token,
        };
        let arr_cloned = arr.clone();
        let session = self.shared.request.session().clone();
        let _ = kv.maybe_enqueue_write(&candidate, move || CacheWritePayload::Array {
            array: arr_cloned,
            session,
        });
    }

    /// Enqueues a non-blocking out-of-band Tier-2 write for an empty result (`0` surviving rows).
    pub(super) fn maybe_enqueue_empty_result_cache(&self, meta: PendingResultCacheMeta) {
        let Some(_kv) = &self.kv_cache else {
            return;
        };
        match meta.key.namespace {
            CacheNamespace::AggregatePartial => {
                let reqs = self.planner.request.blueprint().aggregates();
                let Ok(empty_state) = ScanAggState::try_new(reqs) else {
                    return;
                };
                let Ok(partials) = empty_state.export_partials() else {
                    return;
                };
                self.maybe_enqueue_agg_partials_cache(meta, partials, 0);
            }
            CacheNamespace::ScanResult => {
                let empty_arr = match self.planner.request.blueprint().expected_output_dtype() {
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
        meta: PendingResultCacheMeta,
        partials: Vec<Option<Scalar>>,
        rows_output: u64,
    ) {
        let Some(kv) = &self.kv_cache else {
            return;
        };
        if meta.key.namespace != CacheNamespace::AggregatePartial
            || !self.is_complete_aggregate_result(&partials)
        {
            return;
        }
        let payload = CacheWritePayload::AggregatePartials {
            partials,
            session: self.shared.request.session().clone(),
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
