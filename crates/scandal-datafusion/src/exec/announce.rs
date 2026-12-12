//! Read announcements and morsel interleaving for already expanded files.

use std::sync::Arc;

use rustc_hash::FxHashSet;
use scandal::io::{IoIntent, IoRequest, IoScope};
use scandal::plan::{ColMask, Field, FieldMask, FieldMaskOps, Plan, RowSequence, RowSet};
use vortex_error::VortexResult;

pub(super) fn flatten_multi_file_morsels(
    file_plans: Vec<Arc<Plan>>,
    interleave_across_files: bool,
) -> Vec<Arc<Plan>> {
    let mut per_file: Vec<Vec<Arc<Plan>>> = Vec::with_capacity(file_plans.len());
    let mut total_morsels = 0usize;
    let mut max_morsels = 0usize;
    for fp in file_plans {
        let morsels = fp.pieces();
        total_morsels += morsels.len();
        max_morsels = max_morsels.max(morsels.len());
        per_file.push(morsels);
    }
    let mut out = Vec::with_capacity(total_morsels);
    if interleave_across_files {
        for m in 0..max_morsels {
            for morsels in &per_file {
                if let Some(child) = morsels.get(m) {
                    out.push(Arc::clone(child));
                }
            }
        }
    } else {
        for morsels in per_file {
            out.extend(morsels);
        }
    }
    out
}

pub(super) fn announce_generic_plan_reads(
    plan: &Arc<Plan>,
    cols: &ColMask,
    scope: &IoScope,
    prefetch: bool,
) -> VortexResult<usize> {
    let mut reqs = Vec::new();
    collect_generic_plan_targets(plan, cols, &mut reqs)?;
    if reqs.is_empty() {
        return Ok(0);
    }
    let mut session = scope.session();
    let mut seen = FxHashSet::default();
    for req in reqs {
        if seen.insert((req.target, req.placement())) {
            let _ = session.submit_placed(req.target, IoIntent::Announce, req.placement());
            if prefetch {
                let _ = session.submit_placed(req.target, IoIntent::Prefetch, req.placement());
            }
        }
    }
    scope.flush(&mut session);
    Ok(seen.len())
}

pub(super) fn collect_generic_plan_targets(
    plan: &Arc<Plan>,
    cols: &ColMask,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    let masks = cols.to_field_masks(plan.dtype());
    collect_generic_plan_targets_masks(plan, &masks, out)
}

pub(super) fn collect_generic_plan_targets_masks(
    plan: &Arc<Plan>,
    masks: &[FieldMask],
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    plan.for_each_piece(|piece, _| collect_piece_targets(piece, masks, out))
}

fn collect_piece_targets(
    plan: &Plan,
    masks: &[FieldMask],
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
        // The core schedules these after selecting the relevant positions.
        // Do not expand an entire child domain to issue optional announcements.
        Plan::RowSequence(RowSequence::OnDemand(_)) | Plan::List { .. } => Ok(()),
        Plan::Dict { codes, values, .. } => {
            collect_generic_plan_targets_masks(values, &[FieldMask::All], out)?;
            collect_generic_plan_targets_masks(codes, &[FieldMask::All], out)
        }
        Plan::Struct { fields, .. } => {
            if fields.dtype().is_nullable()
                && let Some(val_plan) = fields.validity()?
            {
                collect_generic_plan_targets_masks(&val_plan, &[FieldMask::All], out)?;
            }
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in fields.fields(masks)? {
                let sub_masks = sf_opt.and_then(|sf| sf.field_name(idx)).map_or_else(
                    || vec![FieldMask::All],
                    |fname| FieldMaskOps::step(masks, &Field::Name(fname.clone())),
                );
                collect_generic_plan_targets_masks(&child, &sub_masks, out)?;
            }
            Ok(())
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_generic_plan_targets_masks(data, masks, out)
        }
        // `for_each_piece` hands over no concatenation; the others read nothing up front.
        Plan::RowSequence(RowSequence::Stored(_))
        | Plan::Nested(_)
        | Plan::Lazy(_)
        | Plan::Empty { .. } => Ok(()),
    }
}
