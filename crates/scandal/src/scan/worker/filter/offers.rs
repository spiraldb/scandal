//! Collect optional physical inputs once for both speculative fetches and
//! coalescing hints. Only the issuing worker admits them against live capacity.

use super::*;
use crate::scan::compute::SpeculativeListCandidate;

struct Fusion {
    row_sel_ppm: u64,
    step_sel_ppm: u64,
}

pub(in crate::scan::worker) struct Admission {
    execution: MorselExecution,
    resume: MorselResumePoint,
    reads: ReadDependencies,
    buffers: ReadBuffers,
    fusion: Option<Fusion>,
    hint_codes: bool,
    hint_payload: bool,
}

pub(in crate::scan::worker) struct Offers {
    staged: bool,
    filters: Vec<IoRequest>,
    codes: Vec<IoRequest>,
    payload: Vec<IoRequest>,
    lists: Vec<SpeculativeListCandidate>,
}

impl MorselResumePoint {
    fn filter_cursor(&self) -> (&[usize], usize, &RowSet) {
        match self {
            Self::Filter {
                order,
                step,
                active_rows,
                ..
            }
            | Self::DictValues {
                order,
                step,
                active_rows,
                ..
            }
            | Self::DictCodes {
                order,
                step,
                active_rows,
                ..
            } => (order, *step, active_rows),
            _ => unreachable!("expected filter continuation"),
        }
    }
}

impl Admission {
    fn collect(&self, snapshot: &ComputeSnapshot, speculate_lists: bool) -> Offers {
        let execution = &self.execution;
        let (order, step, active_rows) = self.resume.filter_cursor();
        let dict_codes = match &self.resume {
            MorselResumePoint::DictValues {
                codes_plan,
                ancestor_validities,
                ..
            } => Some((codes_plan, ancestor_validities)),
            _ => None,
        };
        let fuse = self.fusion.is_some();
        let hint_codes = self.hint_codes;
        let hint_payload = self.hint_payload;
        // A staged input keeps payload (including list previews) and dictionary
        // codes on their normal path. Independent filter reads can still overlap
        // this step, but only for rows on which each predicate remains unresolved.
        let plan = &execution.morsel.plan;
        let program = &snapshot.bindings.program;
        let decode_cols = &FieldDemand::payload(program, &execution.morsel);
        let decode_masks = masks_for_plan(plan, decode_cols);
        let mut staged = !fuse || ReadGoal::Collect.needs_stage(plan, &decode_masks);
        let mut extra_filter_raw = Vec::new();
        for &next_c in order[step + 1..].iter().take_while(|_| fuse) {
            let scope = snapshot
                .residuals(&execution.satisfaction_by_slot)
                .outstanding(next_c, active_rows);
            if scope.is_empty() {
                continue;
            }
            let masks = masks_for_plan(plan, &program.conjuncts[next_c].filter_cols);
            if ReadGoal::Decode.needs_stage(plan, &masks) {
                staged = true;
                continue;
            }
            ReadDependencies::collect_optional(&mut extra_filter_raw, |out| {
                execution.collect_reads_with_masks(program, plan, &scope, &masks, true, out)
            });
        }
        let mut codes = Vec::new();
        if (!staged || hint_codes)
            && let Some((codes_plan, ancestor_validities)) = dict_codes
        {
            let scope = snapshot
                .residuals(&execution.satisfaction_by_slot)
                .outstanding(order[step], active_rows);
            ReadDependencies::collect_optional(&mut codes, |out| {
                execution.collect_dictionary_codes(
                    program,
                    codes_plan,
                    ancestor_validities,
                    &scope,
                    out,
                )
            });
        }

        let mut extra_payload_raw = Vec::new();
        let mut list_cands = Vec::new();
        if (!staged || hint_payload) && !decode_cols.is_empty() {
            ReadDependencies::collect_optional(&mut extra_payload_raw, |out| {
                execution.collect_reads_with_masks(
                    program,
                    plan,
                    active_rows,
                    &decode_masks,
                    true,
                    out,
                )
            });
            if !staged && speculate_lists {
                ReadDependencies::collect_optional(&mut list_cands, |out| {
                    execution.collect_speculative_list_candidates(
                        program,
                        &execution.morsel.plan,
                        active_rows,
                        decode_cols,
                        out,
                    )
                });
            }
        }

        Offers {
            staged,
            filters: extra_filter_raw,
            payload: extra_payload_raw,
            lists: list_cands,
            codes,
        }
    }
}

impl ScanWorker {
    pub(super) fn submit_filter_io(
        &mut self,
        mut execution: MorselExecution,
        resume: MorselResumePoint,
        reads: ReadDependencies,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        let (order, step, active) = resume.filter_cursor();
        let idx = order[step];
        let dictionary = matches!(resume, MorselResumePoint::DictValues { .. });
        let fusion = self.price_fusion(&mut execution, order, step, active, dictionary, &reads);
        let observed = self
            .registration
            .bindings
            .ewma
            .selectivity_ppm(idx)
            .unwrap_or(0);
        let hint_codes = dictionary && observed > 0;
        let hint_payload =
            !matches!(resume, MorselResumePoint::DictCodes { .. }) && observed > 500_000;
        // Only a terminal, non-dictionary filter has no other offers.
        // Consult fixed inputs only. Selection-dependent planning, list
        // staging and all dictionary work still belong on compute.
        if step + 1 == order.len()
            && matches!(resume, MorselResumePoint::Filter { .. })
            && (fusion.is_some() || hint_payload)
        {
            let payload = FieldDemand::payload(self.planner.request.program(), &execution.morsel);
            let mut inputs = Vec::new();
            if payload.is_empty()
                || execution.resident_leaves(&payload, |leaf| {
                    if !leaf.has_fixed_inputs() {
                        return false;
                    }
                    leaf.collect_fetches(active, &mut inputs);
                    inputs.is_empty()
                })
            {
                return self.submit_io(execution, resume, reads, buffers);
            }
        }
        if fusion.is_none() && !hint_payload && !hint_codes {
            return self.submit_io(execution, resume, reads, buffers);
        }
        let snapshot = self.compute_snapshot();
        let speculate_lists = self.registration.scheduler.prefetch_headroom_bytes() != 0;
        let admission = Admission {
            execution,
            resume,
            buffers,
            reads,
            fusion,
            hint_payload,
            hint_codes,
        };
        if matches!(admission.execution.morsel.plan.as_ref(), Plan::Leaf(leaf) if leaf.has_fixed_inputs())
        {
            let offers = admission.collect(&snapshot, speculate_lists);
            return self.admit_filter(admission, offers);
        }
        self.poll_resident(admission.buffers.total_bytes(), move |io| {
            Box::pin(async move {
                let result = io
                    .compute(move |_| {
                        let offers = admission.collect(&snapshot, speculate_lists);
                        Ok(Box::new((admission, offers)))
                    })
                    .await?;
                Ok(Resident::FilterOffers(result))
            })
        })
    }

    pub(in crate::scan::worker) fn admit_filter(
        &mut self,
        admission: Admission,
        offers: Offers,
    ) -> VortexResult<()> {
        let Admission {
            mut execution,
            resume,
            mut reads,
            buffers,
            fusion,
            hint_payload,
            hint_codes,
        } = admission;
        let (_, step, active_rows) = resume.filter_cursor();
        if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
            execution.morsel.live_rows = active_rows.clone();
            return self.rerun_invalidated_dynamic_filter(execution, &buffers);
        }
        let mut hints = Vec::new();
        if hint_codes {
            hints.extend_from_slice(&offers.codes);
        }
        if hint_payload {
            hints.extend_from_slice(&offers.payload);
        }
        if let Some(fusion) = fusion
            && self.maybe_fuse_late_mat_reads(
                &mut execution,
                active_rows,
                step,
                &buffers,
                &mut reads,
                fusion,
                offers,
            )
        {
            self.flush_telemetry();
        }
        self.submit_with_hints(execution, resume, reads, buffers, hints)
    }

    /// Use [`crate::kernel::LateMatCostGate`] to overlap later filters and payload reads with
    /// the current filter. Only the original filter reads block this step.
    /// Later steps plan their own demand if speculative data is unavailable.
    fn price_fusion(
        &mut self,
        execution: &mut MorselExecution,
        order: &[usize],
        step: usize,
        active_rows: &RowSet,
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
        for &c_idx in order.get(step..).unwrap_or(&[]) {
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

    #[expect(clippy::too_many_arguments)]
    fn maybe_fuse_late_mat_reads(
        &mut self,
        execution: &mut MorselExecution,
        active_rows: &RowSet,
        step: usize,
        buffers: &ReadBuffers,
        reads: &mut ReadDependencies,
        fusion: Fusion,
        offers: Offers,
    ) -> bool {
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
            return false;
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
            active_rows.len(),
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
            true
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
                        active_rows.len(),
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
            if has_extra_filters
                && ((staged && decision.should_fuse())
                    || (gate.mode == crate::kernel::LateMaterializationMode::Adaptive
                        && filters_fit()))
            {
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
            false
        }
    }
}
