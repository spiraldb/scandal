//! At the last idle point, let one cold filter page race an outstanding
//! probe. No decode, row selection or predicate discharge happens here.

#[cfg(test)]
mod tests;

use super::*;
use crate::io::IoScheduler;
use crate::plan::{BoundFieldExt, FieldMaskExt, ReadPreview};
use crate::scan::scheduling::EvidenceCostInputs;
use crate::scan::{EvidenceAction, EvidencePolicy};
use vortex_array::scalar_fn::builtin::get_item::GetItem;

/// Root predicates select physical columns. A bound field path already
/// selects its data, but the preview excludes enclosing validity streams.
pub(super) enum FilterInput<'a> {
    Root(&'a BoundExpression, &'a ColumnSelection),
    Field { data: &'a Plan, can_race: bool },
}

impl ScanWorker {
    // Match the bound input by name and type, not by request ordinal. A bare
    // root, nested access or references to multiple physical fields make
    // the price of one column misleading.
    pub(super) fn preview_field(expr: &BoundExpression, dtype: &DType) -> Option<FieldOrdinal> {
        fn visit(
            expr: &BoundExpression,
            dtype: &DType,
            field: &mut Option<FieldOrdinal>,
        ) -> Option<()> {
            if expr.is_root() {
                return None;
            }
            if expr.as_opt::<GetItem>().is_some() {
                let id = expr.physical_field(dtype)?;
                return (*field.get_or_insert(id) == id).then_some(());
            }
            for child in expr.children() {
                visit(child, dtype, field)?;
            }
            Some(())
        }
        let mut field = None;
        visit(expr, dtype, &mut field)?;
        field
    }

    #[cfg(test)]
    pub(super) fn evidence_cost_inputs(
        &self,
        plan: &Plan,
        subtree_context: &SubtreeContext,
        live: &RowSet,
        input: FilterInput<'_>,
    ) -> EvidenceCostInputs {
        self.price_preview(InputPreview::collect(plan, live, input), subtree_context)
    }
}

/// A snapshot of physical alternatives. No scheduler state or commitments
/// travel with the job that discovers these targets.
#[derive(Default)]
pub(super) struct InputPreview {
    requests: Vec<IoRequest>,
    estimated_bytes: u64,
    object: Option<crate::io::ObjectId>,
    can_overlap: bool,
    nullable: bool,
    field: bool,
}

impl InputPreview {
    pub(super) fn collect(plan: &Plan, live: &RowSet, input: FilterInput<'_>) -> Self {
        let mut requests = Vec::new();
        let mut can_overlap = true;
        let (mut data, columns) = match input {
            FilterInput::Root(_, columns) => (plan, columns),
            FilterInput::Field { data, can_race } => {
                can_overlap &= can_race;
                (data, &ColumnSelection::all())
            }
        };
        // Deletes can only narrow the physical selection. Price the
        // underlying reads as an upper bound, but wait for visibility
        // before issuing any of them speculatively.
        while let Plan::Visibility { data: child, .. } = data {
            can_overlap = false;
            data = child;
        }
        match data {
            Plan::Leaf(leaf) => {
                let masks = masks_for_plan(data, columns);
                if MorselExecution::collect_leaf_reads_masked(
                    leaf.as_ref(),
                    live,
                    &masks,
                    &mut requests,
                )
                .is_err()
                    || requests.is_empty()
                {
                    return Self::default();
                }
            }
            Plan::Struct { .. } | Plan::Lazy(_) => {
                let FilterInput::Root(predicate, _) = input else {
                    return Self::default();
                };
                let Some(field) = ScanWorker::preview_field(predicate, data.dtype()) else {
                    return Self::default();
                };
                let preview = match data {
                    Plan::Struct { fields, row_count } => {
                        let child = fields.resident_field_plan(field);
                        if let Some(Plan::Leaf(leaf)) = child.as_deref()
                            && leaf.row_count() == *row_count
                        {
                            let mut reads = Vec::new();
                            MorselExecution::collect_leaf_reads_masked(
                                leaf.as_ref(),
                                live,
                                &[FieldMask::All],
                                &mut reads,
                            )
                            .ok()
                            .map(|()| ReadPreview::Exact(reads))
                        } else {
                            fields.preview_reads(field, *row_count, live)
                        }
                    }
                    Plan::Lazy(node) => node
                        .row_domain()
                        .exact_rows()
                        .and_then(|rows| node.preview_reads(field, rows, live)),
                    _ => None,
                };
                // Unknown targets retain the existing size heuristic. A known
                // empty set, in contrast, leaves nothing for a probe to save.
                if let Some(preview) = preview {
                    requests = match preview {
                        ReadPreview::Exact(reads) => reads,
                        ReadPreview::Estimate(reads) => {
                            can_overlap = false;
                            reads
                        }
                    };
                    if requests.is_empty() {
                        return Self::default();
                    }
                }
            }
            Plan::Dict { codes, values, .. } => {
                can_overlap = false;
                let masks = masks_for_plan(data, columns);
                // Price a resident dictionary pair, but leave ordering to the
                // dictionary path. An entirely cached pair saves no I/O.
                if let (Plan::Leaf(codes), Plan::Leaf(values)) = (codes.as_ref(), values.as_ref())
                    && (MorselExecution::collect_leaf_reads_masked(
                        codes.as_ref(),
                        live,
                        &masks,
                        &mut requests,
                    )
                    .is_err()
                        || MorselExecution::collect_leaf_reads_masked(
                            values.as_ref(),
                            &RowSet::from_range(0..values.row_count()),
                            &masks,
                            &mut requests,
                        )
                        .is_err()
                        || requests.is_empty())
                {
                    return Self::default();
                }
            }
            _ => {}
        }
        let field = matches!(input, FilterInput::Field { .. });
        let mut preview = Self {
            can_overlap,
            nullable: matches!(data, Plan::Struct { .. } | Plan::Lazy(_))
                && data.dtype().is_nullable(),
            field,
            ..Self::default()
        };
        if requests.is_empty() {
            preview.estimated_bytes = live
                .len()
                .saturating_mul(ScanWorker::leaf_row_elem_bytes(data, columns));
            if field
                && let Plan::Struct { fields, .. } = plan
                && let Some(ids) = fields.object_ids()
                && let [id] = ids.as_slice()
            {
                preview.object = Some(*id);
            }
        } else {
            let mut seen = FxHashSet::default();
            requests.retain(|r| {
                matches!(r.intent, IoIntent::Fetch(_)) && seen.insert((r.target, r.placement()))
            });
            preview.requests = requests;
        }
        preview
    }
}

impl EvidenceAction {
    /// A splitter can avoid payload reads but cannot race them against a proof.
    pub(crate) fn for_split(
        policy: EvidencePolicy,
        cost: Option<EvidenceCost>,
        data: &Plan,
        conjunct: &CompiledConjunct,
        live: impl FnOnce() -> RowSet,
        scheduler: &IoScheduler,
    ) -> Self {
        Self::choose(cost, || {
            let preview = if policy == EvidencePolicy::Adaptive {
                InputPreview::collect(
                    data,
                    &live(),
                    FilterInput::Root(&conjunct.eval, &conjunct.filter_cols),
                )
            } else {
                InputPreview::default()
            };
            preview.price(policy, scheduler, false)
        })
    }
}

impl InputPreview {
    fn price(
        self,
        policy: EvidencePolicy,
        scheduler: &IoScheduler,
        allow_race: bool,
    ) -> EvidenceCostInputs {
        let mut cost_inputs = EvidenceCostInputs {
            policy,
            cold_bytes: 0,
            profile: ObjectLatencyProfile::in_memory(),
            independent_work: false,
            overlap: None,
            probe_headroom_bytes: None,
            complete_input: false,
        };
        if policy != EvidencePolicy::Adaptive {
            return cost_inputs;
        }
        cost_inputs.cold_bytes = self.estimated_bytes;
        let mut profile = self.object.and_then(|id| scheduler.latency_profile(id));
        let can_overlap = self.can_overlap && allow_race;
        for request in &self.requests {
            if scheduler.read_commitment_hint(*request) {
                continue;
            }
            let bytes = request.target.read.len();
            cost_inputs.cold_bytes = cost_inputs.cold_bytes.saturating_add(bytes as u64);
            let Some(backend) = scheduler.latency_profile(request.target.object) else {
                continue;
            };
            profile.get_or_insert(backend);
            if can_overlap
                && cost_inputs
                    .overlap
                    .is_none_or(|page| bytes < page.target.read.len())
                && request.placement().is_host()
                && backend.is_high_latency()
                && bytes > 0
            {
                cost_inputs.overlap = Some(*request);
                profile = Some(backend);
            }
        }
        // Count all distinct fetches, including already committed or
        // device-bound ones. An arbitrary first page cannot settle a filter.
        cost_inputs.complete_input =
            cost_inputs.overlap.is_some() && self.requests.len() == 1 && !self.nullable;
        if self.field && !cost_inputs.complete_input {
            cost_inputs.overlap = None;
        }
        cost_inputs.profile = profile.unwrap_or_else(ObjectLatencyProfile::in_memory);
        if cost_inputs.profile.is_high_latency() {
            cost_inputs.independent_work = scheduler.has_io_overlap();
        }
        cost_inputs
    }
}

impl ScanWorker {
    pub(super) fn price_preview(
        &self,
        preview: InputPreview,
        subtree_context: &SubtreeContext,
    ) -> EvidenceCostInputs {
        let mut cost_inputs = preview.price(
            self.registration.options.evidence_policy,
            &self.registration.scheduler,
            subtree_context.resources.speculative.is_none(),
        );
        if cost_inputs.overlap.is_some() {
            cost_inputs.price_race(
                &self.registration.scheduler,
                Some(self.registration.peers()),
            );
        }
        if cost_inputs.profile.is_high_latency() {
            cost_inputs.independent_work |= self.registration.deque.summary().ready_count > 0;
        }
        cost_inputs
    }

    pub(super) fn leaf_row_elem_bytes(data: &Plan, filter_cols: &ColumnSelection) -> u64 {
        match data {
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Visibility { data, .. } => Self::leaf_row_elem_bytes(data, filter_cols),
            Plan::Dict { codes, .. } => Self::dtype_elem_bytes(codes.dtype()),
            _ => match data.dtype() {
                DType::Struct(sf, _) => {
                    let masks = filter_cols.to_field_masks(data.dtype());
                    let indices = masks.resolve_struct_indices(data.dtype());
                    indices
                        .into_iter()
                        .filter_map(|idx| sf.field_by_index(idx))
                        .map(|dt| Self::dtype_elem_bytes(&dt))
                        .sum::<u64>()
                        .max(1)
                }
                dt => Self::dtype_elem_bytes(dt),
            },
        }
    }

    pub(super) fn dtype_elem_bytes(dt: &DType) -> u64 {
        match dt {
            DType::Bool(_) => 1,
            DType::Primitive(pt, _) => u64::try_from(pt.byte_width()).unwrap_or(8),
            DType::Utf8(_) | DType::Binary(_) => 16,
            DType::Decimal(d, _) => {
                if d.precision() <= 18 {
                    8
                } else {
                    16
                }
            }
            DType::FixedSizeBinary(sz, _) => u64::from(*sz),
            DType::FixedSizeList(elem, sz, _) => {
                Self::dtype_elem_bytes(elem).saturating_mul(u64::from(*sz))
            }
            DType::Extension(ext) => Self::dtype_elem_bytes(ext.storage_dtype()),
            _ => 8,
        }
    }
}
