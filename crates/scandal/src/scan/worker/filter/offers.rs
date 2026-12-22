//! Collect optional physical inputs once for both speculative fetches and
//! coalescing hints. Only the issuing worker admits them against live capacity.

use super::*;
use crate::scan::compute::offers::{Admission, Fusion, Offers};

#[cfg(test)]
mod tests;

impl Fusion {
    /// Only a single contiguous payload between already admitted filters
    /// can join this wave. The scheduler still decides the physical span.
    fn payload_bridge(filters: &[IoRequest], payload: &[IoRequest]) -> Option<IoRequest> {
        let &[candidate] = payload else {
            return None;
        };
        let range = candidate.target.read.response_range(None)?;
        if range.is_empty() || !candidate.placement().is_host() {
            return None;
        }
        let mut left = false;
        let mut right = false;
        for filter in filters {
            if filter.target.object == candidate.target.object
                && filter.placement() == candidate.placement()
                && let Some(span) = filter.target.read.response_range(None)
                && !span.is_empty()
            {
                left |= span.end == range.start;
                right |= span.start == range.end;
                if left && right {
                    return Some(candidate);
                }
            }
        }
        None
    }
}

impl ScanWorker {
    pub(super) fn submit_filter_io(
        &mut self,
        mut execution: MorselExecution,
        resume: FilterContinuation,
        reads: ReadDependencies,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        let cursor = resume.filter_cursor();
        let idx = cursor.current();
        let dictionary = matches!(resume, FilterContinuation::DictValues { .. });
        let fusion = self.price_fusion(&mut execution, cursor, dictionary, &reads);
        let observed = self
            .registration
            .bindings
            .ewma
            .selectivity_ppm(idx)
            .unwrap_or(0);
        let hint_codes = dictionary && observed > 0;
        let hint_payload = !matches!(resume, FilterContinuation::DictCodes { .. })
            && observed > 500_000
            && self.registration.options.late_mat_gate.mode
                != crate::kernel::LateMaterializationMode::AlwaysLate;
        // A terminal filter without a payload has no optional reads.
        let no_payload = cursor.remaining().len() == 1
            && matches!(resume, FilterContinuation::Fields { .. })
            && FieldDemand::payload(self.planner.request.program(), &execution.morsel).is_empty();
        if no_payload || (fusion.is_none() && !hint_payload && !hint_codes) {
            return self.submit_io(
                execution,
                MorselContinuation::Filter(resume),
                reads,
                buffers,
            );
        }
        let speculate_lists = self.registration.scheduler.prefetch_headroom_bytes() != 0;
        let admission = Admission {
            resume,
            reads,
            fusion,
            hint_payload,
            hint_codes,
        };
        if has_only_fixed_input_leaves(execution.morsel.plan.as_ref()) {
            let offers = admission.collect(
                &execution,
                &self.compute_snapshot(),
                &buffers,
                speculate_lists,
            );
            return self.admit_filter(execution, buffers, admission, offers);
        }
        self.queue_decode(
            execution,
            buffers,
            MorselOperation::FilterOffers {
                admission: Box::new(admission),
                speculate_lists,
            },
        );
        Ok(())
    }

    pub(in crate::scan::worker) fn admit_filter(
        &mut self,
        mut execution: MorselExecution,
        buffers: ReadBuffers,
        admission: Admission,
        offers: Offers,
    ) -> VortexResult<()> {
        let Admission {
            resume,
            mut reads,
            fusion,
            hint_payload,
            hint_codes,
        } = admission;
        let step = resume.filter_cursor().position();
        if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
            return self.rerun_invalidated_dynamic_filter(execution, &buffers);
        }
        let mut hints = Vec::new();
        if hint_codes {
            hints.extend_from_slice(&offers.codes);
        }
        if hint_payload {
            hints.extend_from_slice(&offers.payload);
        }
        if let Some(fusion) = fusion {
            let bridge = self.maybe_fuse_late_mat_reads(
                &mut execution,
                step,
                &buffers,
                &mut reads,
                fusion,
                offers,
            );
            if !hint_payload {
                hints.extend(bridge);
            }
        }
        self.submit_with_hints(
            execution,
            MorselContinuation::Filter(resume),
            reads,
            buffers,
            hints,
        )
    }

    /// Use [`crate::kernel::LateMatCostGate`] to overlap later filters and payload reads with
    /// the current filter. Only the original filter reads block this step.
    /// Later steps plan their own demand if speculative data is unavailable.
    fn price_fusion(
        &mut self,
        execution: &mut MorselExecution,
        cursor: &FilterCursor,
        dictionary: bool,
        reads: &ReadDependencies,
    ) -> Option<Fusion> {
        if self.planner.request.program().is_unnest()
            || reads.required().is_empty()
            || execution.late_mat_recorded
        {
            return None;
        }
        let first_obj_id = reads.required()[0].target.object;
        let profile = self
            .registration
            .scheduler
            .latency_profile(first_obj_id)
            .unwrap_or_else(ObjectLatencyProfile::in_memory);
        let gate = self.registration.options.late_mat_gate;
        match gate.mode {
            crate::kernel::LateMaterializationMode::AlwaysLate => {
                execution.late_mat_recorded = true;
                self.stats.morsels_with_deferred_reads += 1;
                return None;
            }
            crate::kernel::LateMaterializationMode::Adaptive
                if !gate.can_consider_adaptive_fusion(profile) =>
            {
                execution.late_mat_recorded = true;
                self.stats.morsels_with_deferred_reads += 1;
                return None;
            }
            _ => {}
        }
        let mut observed_ppms: SmallVec<[Option<u64>; 8]> = SmallVec::new();
        // Pricing reads the same residual as admission. It must not
        // publish new proof state while estimating speculative work.
        let residuals = self.planner.residuals(&execution.satisfaction_by_slot);
        let active_rows = &execution.morsel.live_rows;
        for &c_idx in cursor.remaining() {
            if residuals.outstanding(c_idx, active_rows).is_empty() {
                continue;
            }
            observed_ppms.push(self.registration.bindings.ewma.selectivity_ppm(c_idx));
        }
        let row_sel_ppm = gate.combined_selectivity_ppm(&observed_ppms);
        let remaining_conjuncts = observed_ppms.len().saturating_sub(1) as u64;
        let decode_cols = FieldDemand::payload(self.planner.request.program(), &execution.morsel);
        let decode_col_count = decode_cols
            .indices()
            .map(<[_]>::len)
            .or_else(|| decode_cols.field_masks().map(<[_]>::len))
            .unwrap_or(1) as u64;
        let remaining_cols = remaining_conjuncts.saturating_add(decode_col_count).max(1);
        let remaining_bytes = active_rows
            .len()
            .saturating_mul(8)
            .saturating_mul(remaining_cols);
        let step_sel_ppm = observed_ppms.first().copied().flatten().unwrap_or(500_000);
        if gate.mode == crate::kernel::LateMaterializationMode::Adaptive
            && profile.rtt_ns < gate.min_rtt_ns_for_fusion
            && remaining_conjuncts == 0
            && gate.should_short_circuit_nvme(&profile, remaining_bytes, row_sel_ppm)
        {
            execution.late_mat_recorded = true;
            self.stats.morsels_with_deferred_reads += 1;
            return None;
        }

        // Skip fusion when all projected/aggregated outputs can be answered without payload leaf reads
        // (e.g. `COUNT(*)` with empty `decode_cols`).
        if decode_cols.is_empty() && !dictionary && remaining_conjuncts == 0 {
            return None;
        }

        Some(Fusion {
            row_sel_ppm,
            step_sel_ppm,
        })
    }

    fn maybe_fuse_late_mat_reads(
        &mut self,
        execution: &mut MorselExecution,
        step: usize,
        buffers: &ReadBuffers,
        reads: &mut ReadDependencies,
        fusion: Fusion,
        offers: Offers,
    ) -> Option<IoRequest> {
        let gate = self.registration.options.late_mat_gate;
        let Fusion {
            row_sel_ppm,
            step_sel_ppm,
        } = fusion;
        let Offers {
            staged,
            filters: extra_filter_raw,
            payload: extra_payload_raw,
            lists: list_cands,
            codes,
        } = offers;
        let first_obj_id = reads.required()[0].target.object;
        let headroom_bytes = self.registration.scheduler.prefetch_headroom_bytes() as u64;
        let pipelined_morsels = self.estimate_pipelined_wave_morsels();
        let base_end = reads.required().len();
        if !staged {
            reads.extend_missing(codes, buffers);
        }
        reads.extend_missing(extra_filter_raw, buffers);
        let filter_end = reads.requests().len();
        if !staged {
            reads.extend_missing(extra_payload_raw, buffers);
        }
        let payload_end = reads.requests().len();

        // Gate each list on its additional element bytes at the expected selectivity.
        let mut used_list_headroom = 0_u64;
        for cand in list_cands {
            let start = reads.requests().len();
            reads.extend_missing(cand.reqs, buffers);
            let added = &reads.requests()[start..];
            let elem_bytes = ReadDependencies::bytes(added);
            if elem_bytes == 0 {
                reads.truncate(start);
                continue;
            }
            let cand_obj = added[0].target.object;
            let cand_profile = self
                .registration
                .scheduler
                .latency_profile(cand_obj)
                .unwrap_or_else(ObjectLatencyProfile::in_memory);
            let expected_live = ((u128::from(cand.live_rows_len)
                .saturating_mul(u128::from(row_sel_ppm)))
                / 1_000_000) as u64;
            let expected_live = expected_live.max(1).min(cand.list_row_count.max(1));
            let rem_headroom = headroom_bytes.saturating_sub(used_list_headroom);
            if gate
                .evaluate_list_elements_prefetch(
                    cand_profile,
                    elem_bytes,
                    expected_live,
                    cand.list_row_count,
                    cand.single_segment_elements,
                    rem_headroom,
                    pipelined_morsels,
                )
                .should_fuse()
            {
                used_list_headroom = used_list_headroom.saturating_add(elem_bytes);
            } else {
                reads.truncate(start);
            }
        }

        if reads.optional().is_empty() {
            if staged {
                execution.late_mat_recorded = true;
                self.stats.morsels_with_deferred_reads += 1;
            }
            return None;
        }
        let extra_filters = &reads.requests()[base_end..filter_end];
        let payload = &reads.requests()[filter_end..];
        let has_extra_filters = !extra_filters.is_empty();
        let filter_extra_bytes = ReadDependencies::bytes(extra_filters);
        let payload_only_bytes = ReadDependencies::bytes(payload);
        let total_extra_bytes = filter_extra_bytes.saturating_add(payload_only_bytes);
        let obj_id = payload
            .first()
            .or_else(|| extra_filters.first())
            .map_or(first_obj_id, |r| r.target.object);
        let profile = self
            .registration
            .scheduler
            .latency_profile(obj_id)
            .unwrap_or_else(ObjectLatencyProfile::in_memory);

        let eval_bytes = if payload_only_bytes > 0 {
            total_extra_bytes
        } else {
            filter_extra_bytes
        };
        let decision = gate.evaluate_pipelined(
            profile,
            eval_bytes,
            execution.morsel.live_rows.len(),
            row_sel_ppm,
            headroom_bytes,
            pipelined_morsels,
        );

        if !staged && decision.should_fuse() {
            if has_extra_filters {
                execution.wave1_fused_filters = true;
            }
            execution.late_mat_recorded = true;
            execution.wave1_fused_payload = true;
            self.stats.morsels_offered_fused_reads += 1;
            self.flush_telemetry();
            None
        } else {
            // Admit independent filters under the same policy even when an
            // opaque child requires a later payload stage. In that case the
            // initial decision already priced only the sibling filters.
            let filters_fit = || {
                let fits_wave = if staged {
                    decision.should_fuse()
                } else {
                    gate.evaluate_pipelined(
                        profile,
                        filter_extra_bytes,
                        execution.morsel.live_rows.len(),
                        row_sel_ppm,
                        headroom_bytes,
                        pipelined_morsels,
                    )
                    .should_fuse()
                };
                fits_wave
                    || gate.should_fuse_filter_reads(
                        step_sel_ppm,
                        true,
                        filter_extra_bytes,
                        usize::try_from(pipelined_morsels).unwrap_or(usize::MAX),
                        headroom_bytes,
                    )
            };
            let mut bridge = None;
            if has_extra_filters
                && ((staged && decision.should_fuse())
                    || (gate.mode == crate::kernel::LateMaterializationMode::Adaptive
                        && filters_fit()))
            {
                // A passive hint cannot seed a transfer. Keep the payload
                // deferred even if its bytes end up sharing a filter read.
                if !staged
                    && payload_end == reads.requests().len()
                    && gate.allows_payload_bridge(
                        profile,
                        row_sel_ppm,
                        total_extra_bytes,
                        pipelined_morsels,
                        headroom_bytes,
                    )
                {
                    bridge = Fusion::payload_bridge(&reads.requests()[..filter_end], payload);
                }
                reads.truncate(filter_end);
                // Read-ahead is independent of permission to chain synchronous
                // computation across the remaining predicates.
                execution.wave1_fused_filters = !staged;
            } else {
                reads.truncate(base_end);
            }
            if staged || step == 0 {
                execution.late_mat_recorded = true;
                self.stats.morsels_with_deferred_reads += 1;
            }
            bridge
        }
    }
}

pub(in crate::scan::worker) fn has_only_fixed_input_leaves(plan: &Plan) -> bool {
    match plan {
        Plan::Leaf(leaf) => leaf.has_fixed_inputs(),
        Plan::AsyncLeaf(_) | Plan::Empty { .. } => true,
        Plan::Zoned { data, .. } => has_only_fixed_input_leaves(data),
        Plan::Struct { fields, .. } => fields.dtype().as_struct_fields_opt().is_some_and(|sf| {
            (0..sf.nfields()).all(|i| {
                fields
                    .resident_field_plan(crate::plan::FieldOrdinal(i))
                    .is_some_and(|p| has_only_fixed_input_leaves(&p))
            })
        }),
        _ => false,
    }
}

pub(in crate::scan::worker) fn has_only_fixed_input_leaves_for_selection(
    plan: &Plan,
    selection: &crate::plan::ColumnSelection,
) -> bool {
    match plan {
        Plan::Leaf(leaf) => leaf.has_fixed_inputs(),
        Plan::AsyncLeaf(_) | Plan::Empty { .. } => true,
        Plan::Struct { fields, .. } => {
            if let Some(indices) = selection.indices() {
                indices.iter().all(|&ord| {
                    fields
                        .resident_field_plan(ord)
                        .is_some_and(|p| has_only_fixed_input_leaves(&p))
                })
            } else {
                has_only_fixed_input_leaves(plan)
            }
        }
        _ => false,
    }
}
