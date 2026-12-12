//! Apply a planned zone reduction and publish residual work in the required order.

use super::*;
impl Worker {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn finish_scout_indexed(
        &mut self,
        row_range: Range<u64>,
        data: Arc<Plan>,
        evidence: Arc<dyn EvidenceSource>,
        mut satisfaction: SatisfactionVec,
        mut retained_evidence: RegionContext,
        bounds: &ZoneBounds,
        resolved: EvidenceProgress,
    ) -> VortexResult<()> {
        if !self.output.is_reverse_rows()
            && self.planner.has_any_dynamic_conjunct()
            && evidence.zone_stat_cost() == EvidenceCost::InMemory
        {
            retained_evidence.evidence.push(RetainedEvidence {
                source: Arc::clone(&evidence),
                base_row_offset: row_range.start,
                evaluated_dyn_gens: self.current_dyn_gens(),
            });
        }
        let nzones = bounds.len();
        let total_rows = data.row_count();
        let decision = resolved.finish(
            bounds,
            &RowSet::from_range(0..total_rows),
            &mut satisfaction,
        );
        self.record_evidence(&decision, self.planner.request.blueprint.is_aggregate());
        if decision.rows.is_empty() {
            self.output.mark_pruned(row_range);
            return Ok(());
        }
        if let Some(reduction) =
            self.fold_region(&data, evidence.as_ref(), bounds, &decision, &satisfaction)?
        {
            if reduction.residual.is_empty() {
                if let Some(batch) = reduction.batch {
                    self.stage_folded_batch(row_range, None, batch)?;
                } else {
                    self.output.mark_pruned(row_range);
                }
                return Ok(());
            }
            if let Some(batch) = reduction.batch {
                self.push_ready_batch(batch);
            }
            return self.push_sliced_leases(
                row_range,
                &data,
                reduction.residual,
                &satisfaction,
                &retained_evidence,
            );
        }
        let RegionDecision {
            live: zone_live,
            rows: live_rs,
            ..
        } = decision;

        // Advisory best-first zone scheduling (`PriorityOrder`) for `OrderMode::Unordered`:
        // when `>= 2` surviving zones meet `min_zone_rows` and `eval_aggregate` resolves from
        // in-memory zone stats without extra I/O, push zones best-first onto `Frontier`.
        if self.output.order_buffer().is_none()
            && let Some(po) = self.priority_order.clone()
        {
            let surviving_zones: Vec<usize> = (0..nzones).filter(|&z| zone_live[z]).collect();
            let avg_zone_rows = total_rows / u64::try_from(nzones.max(1)).unwrap_or(1);
            if surviving_zones.len() >= 2 && avg_zone_rows >= po.min_zone_rows {
                let live_mask = ZoneMask {
                    live: zone_live.clone(),
                };
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);
                let bound = po.bound_request();
                let resident = evidence
                    .resident_zone_facts(bound.input.as_ref())
                    .ok()
                    .flatten()
                    .filter(|facts| facts.matches_bounds(bounds));
                let poll_res = if let Some(facts) = resident {
                    Poll::Ready(Ok(facts.partials(&bound, &live_mask)))
                } else if evidence.zone_stat_cost() == EvidenceCost::InMemory {
                    // A legacy source may only implement exact Min / Max.
                    let req = po.agg_request();
                    let mut fut = evidence.eval_aggregate(&req, &live_mask, &mut io_cx);
                    fut.as_mut().poll(&mut cx)
                } else {
                    Poll::Pending
                };
                if let Poll::Ready(Ok(vals)) = poll_res
                    && vals.len() == nzones
                    && surviving_zones
                        .iter()
                        .any(|&z| vals[z].as_ref().is_some_and(|s| !s.is_null()))
                {
                    let mut ordered_zones = surviving_zones;
                    ordered_zones.sort_by(|&a, &b| {
                        PriorityOrder::compare_scalars(
                            vals[a].as_ref(),
                            vals[b].as_ref(),
                            po.descending,
                        )
                    });
                    // `Frontier::push_lease` pushes to the front (LIFO), so push in reverse order
                    // so the best-scoring zone is claimed first.
                    for z in ordered_zones.into_iter().rev() {
                        if let Some(zr) = bounds.range(z) {
                            let z_live = live_rs.intersect(&RowSet::from_range(zr));
                            if !z_live.is_empty() {
                                self.push_sliced_leases(
                                    row_range.clone(),
                                    &data,
                                    z_live,
                                    &satisfaction,
                                    &retained_evidence,
                                )?;
                            }
                        }
                    }
                    return Ok(());
                }
            }
        }

        // Reverse-scan multi-zone `Plan::Indexed`: emit zones back-to-front with exact
        //    reversed `OrderBuffer` ranges while keeping `data` and `live_rs` in original coords.
        if self.output.is_reverse_rows() && bounds.len() > 1 {
            if matches!(data.as_ref(), Plan::Concat(_) | Plan::Sequence(_)) {
                self.push_sliced_leases(
                    row_range,
                    &data,
                    live_rs,
                    &satisfaction,
                    &retained_evidence,
                )?;
                return Ok(());
            }
            // A zone-only range gives row_idx and unnest page guards the wrong
            // origin because live rows still address the entire data plan.
            if !plan_has_multi_child_split(&data)
                && !self.planner.request.blueprint.is_unnest()
                && !self.emit_depends_on_global_row_idx()
            {
                for z in 0..bounds.len() {
                    if let Some(zr) = bounds.range(z) {
                        let rev_start = row_range
                            .start
                            .saturating_add(total_rows.saturating_sub(zr.end));
                        let rev_end = row_range
                            .start
                            .saturating_add(total_rows.saturating_sub(zr.start))
                            .min(row_range.end);
                        let rev_range = rev_start..rev_end;
                        let z_live = live_rs.intersect(&RowSet::from_range(zr));
                        if z_live.is_empty() {
                            if rev_range.start < rev_range.end {
                                self.output.mark_pruned(rev_range);
                            }
                        } else {
                            self.frontier.push_lease_with_satisfaction(
                                Lease::with_evidence(
                                    rev_range,
                                    z_live,
                                    Arc::clone(&data),
                                    retained_evidence.clone(),
                                ),
                                satisfaction.clone(),
                            );
                        }
                    }
                }
                return Ok(());
            }
        }

        // Push sliced `Lease`s whenever rows were narrowed OR any conjunct is partially satisfied!
        let has_partial_sat = satisfaction
            .iter()
            .any(|s| matches!(s, ConjunctSatisfaction::Partial(_)));
        if live_rs.len() < total_rows || has_partial_sat {
            self.push_sliced_leases(row_range, &data, live_rs, &satisfaction, &retained_evidence)?;
            return Ok(());
        }

        self.frontier.push_scout_with_context(
            Scout {
                row_range,
                plan: data,
            },
            satisfaction,
            retained_evidence,
        );
        Ok(())
    }
}

fn plan_has_multi_child_split(plan: &Plan) -> bool {
    match plan {
        Plan::Concat(children) => children.len() > 1,
        Plan::Sequence(seq) => seq.region_count() > 1,
        Plan::Lazy(_) => true,
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => plan_has_multi_child_split(data),
        _ => false,
    }
}
