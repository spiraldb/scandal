//! Physical list metadata for the direct UNNEST path.

use std::sync::Arc;

use smallvec::SmallVec;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::BoolArray;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::dtype::{DType, Field, FieldMask, FieldPath};
use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::compile::{CompiledConjunct, ScanProgram};
use crate::io::IoRequest;
use crate::plan::{ListMapping, Plan, ReadBuffers, RowSet, UnnestSpec};
use crate::scan::compute::{ComputeSnapshot, MorselExecution, ReadGoal, decode_plan_with_masks};

use super::{ParentListEntry, UnnestOffsetsPlan};

type ElemConjunctsSnapshot = (SmallVec<[u64; 4]>, Vec<CompiledConjunct>);

/// Resolved `Plan::List` target at `UnnestSpec::list_path` inside a morsel's root `Plan`.
#[derive(Clone, Debug)]
pub(crate) struct UnnestListTarget {
    list_row_count: u64,
    pub(crate) list_dtype: DType,
    mapping: ListMapping,
    pub(crate) elements: Arc<Plan>,
    validity: Option<Arc<Plan>>,
    /// Validity plans of any nullable enclosing `Plan::Struct`s traversed along `list_path`.
    ancestor_validities: Vec<(usize, Arc<Plan>)>,
    /// Generation-keyed cache for dynamic element conjunct snapshots across unnest pages.
    elem_conjuncts_snapshot: Option<Arc<ElemConjunctsSnapshot>>,
}

/// Attempts to resolve `list_path` inside `plan` to a direct [`Plan::List`] node (traversing
/// `Plan::Struct` hops and peeling `Plan::Zoned` wrappers).
///
/// Returns `Ok(None)` when `list_path` resolves to `Plan::Leaf`, `Plan::Concat`,
/// or `Plan::AsyncLeaf`, which cleanly take the array-level fallback path.
pub(crate) fn try_resolve_unnest_list_target(
    plan: &Arc<Plan>,
    list_path: &FieldPath,
) -> VortexResult<Option<UnnestListTarget>> {
    let mut ancestor_validities = Vec::new();
    let mut cur = Arc::clone(plan);
    for (depth, part) in list_path.parts().iter().enumerate() {
        let Field::Name(fname) = part else {
            return Ok(None);
        };
        cur = peel_wrappers(cur);
        let Plan::Struct { fields, .. } = cur.as_ref() else {
            return Ok(None);
        };
        if let Some(val_plan) = fields.validity()? {
            ancestor_validities.push((list_path.parts().len() - depth, val_plan));
        }
        let step_mask = [FieldMask::Exact(FieldPath::from_name(fname.clone()))];
        let mut resolved = fields.field_plans(&step_mask)?;
        if resolved.len() != 1 {
            return Ok(None);
        }
        cur = resolved.remove(0).1;
    }
    cur = peel_wrappers(cur);
    match cur.as_ref() {
        Plan::List {
            row_count,
            dtype,
            mapping,
            elements,
            validity,
        } => {
            // Asynchronous metadata belongs to the ordinary staged projection.
            // Element work can still suspend independently on each page.
            if mapping
                .columns()
                .chain(validity.iter())
                .chain(ancestor_validities.iter().map(|(_, plan)| plan))
                .any(|p| {
                    ReadGoal::Collect.needs_stage(p, &[FieldMask::All])
                        || plan_contains_restriction(p)
                })
                || plan_contains_restriction(elements)
            {
                return Ok(None);
            }
            Ok(Some(UnnestListTarget {
                list_row_count: *row_count,
                list_dtype: dtype.clone(),
                mapping: mapping.clone(),
                elements: Arc::clone(elements),
                validity: validity.clone(),
                ancestor_validities,
                elem_conjuncts_snapshot: None,
            }))
        }
        _ => Ok(None),
    }
}

fn peel_wrappers(mut plan: Arc<Plan>) -> Arc<Plan> {
    while let Plan::Zoned { data, .. } | Plan::Indexed { data, .. } = plan.as_ref() {
        plan = Arc::clone(data);
    }
    plan
}

fn plan_contains_restriction(plan: &Plan) -> bool {
    match plan {
        Plan::Selected { .. } | Plan::Deleted { .. } => true,
        Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => plan_contains_restriction(data),
        Plan::Dict { codes, values, .. } => {
            plan_contains_restriction(codes) || plan_contains_restriction(values)
        }
        Plan::Concat(crate::plan::PartitionSequence::Stored(children)) => {
            children.iter().any(|c| plan_contains_restriction(c))
        }
        Plan::List {
            mapping,
            elements,
            validity,
            ..
        } => {
            mapping
                .columns()
                .any(|column| plan_contains_restriction(column))
                || plan_contains_restriction(elements)
                || validity.as_deref().is_some_and(plan_contains_restriction)
        }
        _ => false,
    }
}

impl UnnestListTarget {
    /// Distance from the list, outermost first. Zero denotes the list itself.
    fn validities(&self) -> impl Iterator<Item = (usize, &Arc<Plan>)> {
        self.ancestor_validities
            .iter()
            .map(|(distance, plan)| (*distance, plan))
            .chain(self.validity.iter().map(|plan| (0, plan)))
    }

    /// Returns a cached snapshot of dynamic element conjuncts for `gens`, rebuilding only when
    /// a dynamic generation advances.
    pub(crate) fn cached_elem_conjuncts(
        &mut self,
        gens: &[u64],
        build: impl FnOnce() -> Vec<CompiledConjunct>,
    ) -> Vec<CompiledConjunct> {
        if let Some(cached) = &self.elem_conjuncts_snapshot
            && cached.0.as_slice() == gens
        {
            return cached.1.clone();
        }
        let built = build();
        self.elem_conjuncts_snapshot = Some(Arc::new((SmallVec::from_slice(gens), built.clone())));
        built
    }
}

/// Read only selected parents and the endpoints required by their physical mapping.
pub(crate) fn collect_unnest_offsets_reads(
    execution: &MorselExecution,
    program: &ScanProgram,
    target: &UnnestListTarget,
    parent_rows: &RowSet,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    let selection = target.mapping.select(parent_rows, target.list_row_count)?;
    if selection.parents.is_empty() {
        return Ok(());
    }
    execution.collect_reads_with_masks(
        program,
        target.mapping.offsets(),
        &selection.offsets,
        &[FieldMask::All],
        false,
        out,
    )?;
    for plan in target
        .mapping
        .sizes()
        .into_iter()
        .chain(target.validities().map(|(_, plan)| plan))
    {
        execution.collect_reads_with_masks(
            program,
            plan,
            &selection.parents,
            &[FieldMask::All],
            false,
            out,
        )?;
    }
    Ok(())
}

/// Resolve spans in parent order. Overlapping views remain separate entries even
/// when the same physical element will be read just once on a page.
pub(crate) fn resolve_unnest_offsets(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    target: &UnnestListTarget,
    spec: &UnnestSpec,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<UnnestOffsetsPlan> {
    let selection = target
        .mapping
        .select(&execution.morsel.live_rows, target.list_row_count)?;
    if selection.parents.is_empty() {
        return Ok(UnnestOffsetsPlan::default());
    }

    let mut decode = |plan: &Plan, rows: &RowSet, ctx: &mut ExecutionCtx| {
        decode_plan_with_masks(
            execution,
            snapshot,
            plan,
            rows,
            buffers,
            &[FieldMask::All],
            false,
            ctx,
        )
    };
    let offsets = decode(target.mapping.offsets(), &selection.offsets, exec_ctx)?;
    let sizes = target
        .mapping
        .sizes()
        .map(|sizes| decode(sizes, &selection.parents, exec_ctx))
        .transpose()?;
    let mut combined_valid: Option<BitBuffer> = None;
    let mut ancestors = Vec::new();
    for (distance, plan) in target.validities() {
        let bits = decode(plan, &selection.parents, exec_ctx)?
            .execute::<BoolArray>(exec_ctx)?
            .to_bit_buffer();
        vortex_ensure!(
            bits.len() as u64 == selection.parents.len(),
            "UNNEST validity does not cover selected parents"
        );
        if distance != 0 && spec.null_handling.preserves_nulls() {
            ancestors.push((distance, bits.clone()));
        }
        combined_valid = Some(match combined_valid {
            Some(prev) => &prev & &bits,
            None => bits,
        });
    }

    let count = usize::try_from(selection.parents.len())
        .map_err(|_| vortex_err!("UNNEST parent count exceeds usize"))?;
    let mut parent_ords = Vec::with_capacity(count);
    let mut entries = Vec::with_capacity(count);
    selection.for_each_span(
        &offsets,
        sizes.as_ref(),
        combined_valid.as_ref(),
        target
            .elements
            .require_exact_physical_rows("UNNEST element coordinates")?,
        exec_ctx,
        |parent, span| {
            parent_ords.push(parent);
            entries.push(ParentListEntry::new(span, spec, || {
                // Only the first null is observable. Descendants are masked by it.
                ancestors
                    .iter()
                    .find(|(_, bits)| !bits.value(entries.len()))
                    .map_or(0, |(distance, _)| *distance)
            }));
        },
    )?;

    // A dynamic predicate can discard a split parent. Never resume its
    // element boundary on a different parent.
    let mut plan = UnnestOffsetsPlan::from_entries(selection.parents, parent_ords, entries);
    if let Some(resume) = execution.unnest_resume
        && plan.parent_rows.contains(resume.parent)
    {
        plan.partial_span_offset = resume.partial_span_offset;
    }
    Ok(plan)
}
