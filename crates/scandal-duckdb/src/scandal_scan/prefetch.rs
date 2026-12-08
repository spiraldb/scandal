//! Read staging for remote scans: announce (or, when unfiltered, prefetch) the byte ranges a
//! scan will touch so the I/O scheduler can coalesce them into few round trips.

use std::sync::Arc;

use rustc_hash::FxHashSet;
use scandal::compile::{Blueprint, EvidenceEvaluator};
use scandal::io::{IoIntent, IoScheduler, IoScope, IoSession};
use scandal::plan::{EvidenceCost, Field, FieldMask, FieldMaskOps, IoCx, IoRequest, Plan, RowSet};
use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;

/// Stages every read of `plan`'s projected columns outside zones that in-memory evidence
/// falsifies. Reads are announced when `blueprint` filters and prefetched when it does not.
/// Returns the number of prefetches staged.
pub(crate) fn stage_plan_reads(
    plan: &Plan,
    blueprint: &Blueprint,
    scheduler: &Arc<IoScheduler>,
    session: &mut IoSession,
    scope: &IoScope,
) -> VortexResult<usize> {
    let cols = &blueprint.masks.total_cols;
    if cols.is_empty() {
        return Ok(0);
    }
    let unfiltered = blueprint.conjuncts.is_empty();
    let masks = cols.to_field_masks(plan.dtype());
    let mut reqs = Vec::new();
    let mut eval_session = scheduler.session(scope);
    let mut io_cx = IoCx::new(scheduler, &mut eval_session, Some(scope));
    let mut eval_ctx = EvidenceEvaluator::pruning_execution_ctx();
    collect_surviving_plan_targets(
        plan,
        &masks,
        blueprint,
        &mut io_cx,
        &mut eval_ctx,
        &mut reqs,
    )?;
    if reqs.is_empty() {
        return Ok(0);
    }
    let intent = if unfiltered {
        IoIntent::Prefetch
    } else {
        IoIntent::Announce
    };
    let mut seen = FxHashSet::default();
    let mut staged = 0usize;
    for req in reqs {
        if seen.insert(req.target) {
            let _ = session.submit(req.target, intent);
            staged += 1;
        }
    }
    scheduler.flush(session, Some(scope));
    Ok(if unfiltered { staged } else { 0 })
}

fn collect_surviving_plan_targets(
    plan: &Plan,
    masks: &[FieldMask],
    blueprint: &Blueprint,
    io_cx: &mut IoCx<'_>,
    eval_ctx: &mut ExecutionCtx,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let n = leaf.row_count();
            if n > 0 {
                leaf.reads(&RowSet::from_range(0..n), out);
            }
            Ok(())
        }
        Plan::List {
            offsets, elements, ..
        } => {
            collect_surviving_plan_targets(
                offsets,
                &[FieldMask::All],
                blueprint,
                io_cx,
                eval_ctx,
                out,
            )?;
            collect_surviving_plan_targets(
                elements,
                &[FieldMask::All],
                blueprint,
                io_cx,
                eval_ctx,
                out,
            )
        }
        Plan::Dict { codes, values, .. } => {
            collect_surviving_plan_targets(
                values,
                &[FieldMask::All],
                blueprint,
                io_cx,
                eval_ctx,
                out,
            )?;
            collect_surviving_plan_targets(
                codes,
                &[FieldMask::All],
                blueprint,
                io_cx,
                eval_ctx,
                out,
            )
        }
        Plan::Struct { fields, .. } => {
            if fields.dtype().is_nullable()
                && let Some(val_plan) = fields.validity()?
            {
                collect_surviving_plan_targets(
                    &val_plan,
                    &[FieldMask::All],
                    blueprint,
                    io_cx,
                    eval_ctx,
                    out,
                )?;
            }
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in fields.fields(masks)? {
                let sub_masks = sf_opt.and_then(|sf| sf.field_name(idx)).map_or_else(
                    || vec![FieldMask::All],
                    |fname| FieldMaskOps::step(masks, &Field::Name(fname.clone())),
                );
                collect_surviving_plan_targets(
                    &child, &sub_masks, blueprint, io_cx, eval_ctx, out,
                )?;
            }
            Ok(())
        }
        Plan::Concat { children, .. } => {
            for child in children {
                collect_surviving_plan_targets(child, masks, blueprint, io_cx, eval_ctx, out)?;
            }
            Ok(())
        }
        Plan::Indexed { data, evidence } => {
            if !blueprint.conjuncts.is_empty() && evidence.evidence_cost() == EvidenceCost::InMemory
            {
                let bounds = evidence.zone_bounds();
                if !bounds.is_empty() {
                    for conj in &blueprint.conjuncts {
                        if let Some(proof) = conj.falsify_proof.as_ref()
                            && let Some(Ok(falsified)) = EvidenceEvaluator::eval_proof_now(
                                proof,
                                evidence.as_ref(),
                                &bounds,
                                io_cx,
                                eval_ctx,
                            )
                            && falsified.all_true()
                        {
                            return Ok(());
                        }
                    }
                }
            }
            collect_surviving_plan_targets(data, masks, blueprint, io_cx, eval_ctx, out)
        }
        Plan::Deleted { data, .. } => {
            collect_surviving_plan_targets(data, masks, blueprint, io_cx, eval_ctx, out)
        }
        Plan::Sequence(_) | Plan::Nested(_) | Plan::Lazy(_) => Ok(()),
    }
}
