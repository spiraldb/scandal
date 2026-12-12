//! Apply a planned zone reduction and publish residual work in the required order.

use super::*;
use crate::scan::group_by::{
    build_zone_folded_group_batch, finalize_zone_agg_partials, try_fold_constant_zone_group,
};
use crate::scan::planner::fold::ZoneFold;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};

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
        let RegionDecision {
            live: zone_live,
            rows: live_rs,
            indexed,
            satisfied,
            ..
        } = decision;
        if live_rs.is_empty() {
            self.output.mark_pruned(row_range);
            return Ok(());
        }

        match ZoneFold::choose(
            &self.planner.request.blueprint.emit,
            self.output.order_buffer().is_some(),
            || {
                data.preserves_physical_rows()
                    && evidence.zone_stat_cost() == EvidenceCost::InMemory
            },
            indexed,
            &zone_live,
            self.planner.residuals(&satisfaction),
            &satisfied,
        ) {
            ZoneFold::Skip => {}
            ZoneFold::AggregateFallback => {
                self.stats.zones_scanned_fallback +=
                    zone_live.iter().filter(|&&b| b).count() as u64;
                self.flush_telemetry();
            }
            ZoneFold::Aggregate(live_mask) => {
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);

                let bp = Arc::clone(&self.planner.request.blueprint);
                let reqs = bp.aggregates();
                let per_agg_partials: Vec<Option<Vec<Option<Scalar>>>> = {
                    let mut fut = evidence.eval_aggregates(reqs, &live_mask, &mut io_cx);
                    match fut.as_mut().poll(&mut cx) {
                        Poll::Ready(Ok(batches)) if batches.len() == reqs.len() => batches
                            .into_iter()
                            .map(|s| (s.len() == nzones).then_some(s))
                            .collect(),
                        Poll::Ready(Err(e)) => return Err(e),
                        _ => vec![None; reqs.len()],
                    }
                };

                let mut fallback_rows = Vec::new();
                for z in 0..nzones {
                    if !zone_live[z] {
                        continue;
                    }
                    let all_ok = live_mask.live[z]
                        && per_agg_partials.iter().all(|opt| {
                            opt.as_ref()
                                .and_then(|v| v.get(z))
                                .and_then(Option::as_ref)
                                .is_some()
                        });
                    if all_ok {
                        self.stats.zones_folded_zero_io += 1;
                        for (idx, opt) in per_agg_partials.iter().enumerate() {
                            if let Some(partial) =
                                opt.as_ref().and_then(|v| v.get(z)).and_then(Option::as_ref)
                            {
                                self.agg_state.fold_partial(idx, partial)?;
                            }
                        }
                    } else if let Some(r) = bounds.range(z) {
                        self.stats.zones_scanned_fallback += 1;
                        fallback_rows.push(r);
                    }
                }
                self.flush_telemetry();

                if fallback_rows.is_empty() {
                    self.output.mark_pruned(row_range);
                    return Ok(());
                }
                self.push_sliced_leases(
                    row_range,
                    &data,
                    RowSet::from_ranges(fallback_rows),
                    &satisfaction,
                    &retained_evidence,
                )?;
                return Ok(());
            }
            ZoneFold::Group {
                key_expr,
                aggs,
                live_mask,
            } => {
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);

                static MIN_FN: std::sync::LazyLock<vortex_array::aggregate_fn::AggregateFnRef> =
                    std::sync::LazyLock::new(|| Min.bind(NumericalAggregateOpts::default()));
                static MAX_FN: std::sync::LazyLock<vortex_array::aggregate_fn::AggregateFnRef> =
                    std::sync::LazyLock::new(|| Max.bind(NumericalAggregateOpts::default()));
                static COUNT_FN: std::sync::LazyLock<vortex_array::aggregate_fn::AggregateFnRef> =
                    std::sync::LazyLock::new(|| Count.bind(NumericalAggregateOpts::default()));
                let min_req = AggRequest::expr(key_expr.clone(), MIN_FN.clone());
                let max_req = AggRequest::expr(key_expr.clone(), MAX_FN.clone());
                let cnt_req = AggRequest::expr(key_expr.clone(), COUNT_FN.clone());

                let mut all_reqs = Vec::with_capacity(3 + aggs.len());
                all_reqs.push(min_req);
                all_reqs.push(max_req);
                all_reqs.push(cnt_req);
                all_reqs.extend(aggs.iter().cloned());

                let mut batched = {
                    let mut fut = evidence.eval_aggregates(&all_reqs, &live_mask, &mut io_cx);
                    match fut.as_mut().poll(&mut cx) {
                        Poll::Ready(Ok(batches)) if batches.len() == all_reqs.len() => batches
                            .into_iter()
                            .map(|s| (s.len() == nzones).then_some(s))
                            .collect::<Vec<_>>(),
                        Poll::Ready(Err(e)) => return Err(e),
                        _ => vec![None; all_reqs.len()],
                    }
                };
                let mut iter = batched.drain(..);
                let min_vals = iter.next().flatten();
                let max_vals = iter.next().flatten();
                let cnt_vals = iter.next().flatten();
                let per_agg_partials: Vec<Option<Vec<Option<Scalar>>>> = iter.collect();

                let mut folded_rows = Vec::new();
                let mut fallback_rows = Vec::new();
                for z in 0..nzones {
                    if !zone_live[z] {
                        continue;
                    }
                    let Some(zr) = bounds.range(z) else {
                        continue;
                    };
                    let zrows = zr.end.saturating_sub(zr.start);
                    let mut folded_this_zone = None;
                    if live_mask.live[z] && zrows > 0 {
                        let key_nc = cnt_vals
                            .as_ref()
                            .and_then(|v| v.get(z))
                            .and_then(Option::as_ref)
                            .and_then(Scalar::as_primitive_opt)
                            .and_then(|p| p.as_::<u64>())
                            .and_then(|c| zrows.checked_sub(c))
                            .or_else(|| (!key_expr.dtype().is_nullable()).then_some(0));
                        let key_min = min_vals
                            .as_ref()
                            .and_then(|v| v.get(z))
                            .and_then(Option::as_ref);
                        let key_max = max_vals
                            .as_ref()
                            .and_then(|v| v.get(z))
                            .and_then(Option::as_ref);
                        let zone_partials: Vec<Option<Scalar>> = per_agg_partials
                            .iter()
                            .map(|opt| opt.as_ref().and_then(|v| v.get(z)).cloned().flatten())
                            .collect();
                        if let Some(fin_aggs) = finalize_zone_agg_partials(aggs, &zone_partials)? {
                            folded_this_zone = try_fold_constant_zone_group(
                                zrows,
                                key_min,
                                key_max,
                                key_nc,
                                key_expr.dtype(),
                                &fin_aggs,
                            );
                        }
                    }
                    if let Some(row) = folded_this_zone {
                        folded_rows.push(row);
                    } else {
                        fallback_rows.push(zr);
                    }
                }

                if !folded_rows.is_empty()
                    && (self.output.order_buffer().is_none() || fallback_rows.is_empty())
                {
                    let batch =
                        build_zone_folded_group_batch(key_expr.dtype(), aggs, &folded_rows)?;
                    if fallback_rows.is_empty() {
                        self.stage_folded_batch(row_range, None, batch)?;
                        return Ok(());
                    }
                    self.push_ready_batch(batch);
                    self.push_sliced_leases(
                        row_range,
                        &data,
                        RowSet::from_ranges(fallback_rows),
                        &satisfaction,
                        &retained_evidence,
                    )?;
                    return Ok(());
                }
            }
        }

        // 4. Advisory best-first zone scheduling (`PriorityOrder`) for `OrderMode::Unordered`:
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

        // 5. Reverse-scan multi-zone `Plan::Indexed`: emit zones back-to-front with exact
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

        // 6. Push sliced `Lease`s whenever rows were narrowed OR any conjunct is partially satisfied!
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
        Plan::Sequence(seq) => seq.len() > 1,
        Plan::Lazy(_) => true,
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => plan_has_multi_child_split(data),
        _ => false,
    }
}
