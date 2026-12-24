use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_array::dtype::FieldPath;
use vortex_error::VortexResult;

use crate::cache::CacheKey;
use crate::compile::ScanProgram;
use crate::io::{IoRequest, scheduler::ReadAheadLease};
use crate::plan::{
    ColumnSelection, Field, FieldMask, FieldMaskExt, FieldOrdinal, LeafNode, Plan, ReadBuffers,
    RowSet,
};
use crate::scan::frontier::{DiscoveryGuard, Morsel, SatisfactionBySlot};
use crate::scan::unnest::UnnestResume;

use super::fields::ProjectedFields;
use super::lists::ListMetadata;
use super::preview::preview_elements;
use super::{DecodeCache, DecodeInputCollector, PendingAsyncLeaf, PlanPath, PlanStep};
use super::{dtype_contains_list, masks_for_plan, step_list_element_masks};

/// Speculative Wave-1 element prefetch candidate for one unresolved [`Plan::List`] node.
pub(crate) struct SpeculativeListCandidate {
    pub(crate) live_rows_len: u64,
    pub(crate) list_row_count: u64,
    pub(crate) single_segment_elements: bool,
    pub(crate) reqs: Vec<IoRequest>,
}

/// Metadata retained on a [`MorselExecution`] after a Tier-2 (`ScanResult` / `AggregatePartial`)
/// lookup miss so terminal morsel decode can enqueue an out-of-band cache write without blocking.
#[derive(Copy, Clone, Debug)]
pub(crate) struct ResultCacheCandidate {
    pub(crate) key: CacheKey,
    pub(crate) has_version_token: bool,
    pub(crate) object_rtt_ns: u64,
    pub(crate) rows_scanned: u64,
    pub(crate) storage_bytes_read: u64,
}

/// Self-contained per-morsel state so a [`crate::operator::scan::ScanWorker`] can advance multiple morsels
/// concurrently and move an individual morsel cleanly into a `Send` [`super::ComputeWork`].
#[derive(Debug)]
pub(crate) struct MorselExecution {
    pub(crate) morsel: Morsel,
    /// Keep peers available through suspended filters while this terminal
    /// owner can still publish independent projection spans.
    pub(in crate::scan) projection_guard: Option<DiscoveryGuard>,
    /// The live set only shrinks. A smaller exact scope cannot train first-place cost.
    pub(crate) incoming_rows: u64,
    pub(crate) aggregate_inputs: Option<Box<super::AggregateInputs>>,
    pub(crate) satisfaction_by_slot: SatisfactionBySlot,
    pub(crate) decode_cache: DecodeCache,
    pub(crate) offered_evidence: FxHashMap<usize, Option<u64>>,
    pub(crate) unnest_resume: Option<UnnestResume>,
    /// Tracks whether this morsel has already been credited in `morsels_offered_fused_reads` or
    /// `morsels_with_deferred_reads` once it reached row-level filter I/O scheduling.
    pub(crate) late_mat_recorded: bool,
    prefetch: Option<ReadAheadLease>,
    announcements: Option<ReadAheadLease>,
    pub(crate) wave1_fused_filters: bool,
    pub(crate) wave1_fused_payload: bool,
    /// Optional Tier-2 result cache write metadata established at `start_morsel` on a cache miss.
    pub(crate) pending_result_cache: Option<ResultCacheCandidate>,
    /// Static conjunct ordinals already probed against Tier-1 (`PredicateBitmap`) on this morsel.
    pub(crate) kv_probed_conjuncts: SmallVec<[usize; 4]>,
    /// Cumulative physical/logical storage read bytes submitted on this morsel.
    pub(crate) storage_bytes_read: u64,
}

impl MorselExecution {
    #[must_use]
    pub(crate) fn new(morsel: Morsel, satisfaction_by_slot: SatisfactionBySlot) -> Self {
        Self {
            projection_guard: None,
            incoming_rows: morsel.live_rows.len(),
            morsel,
            satisfaction_by_slot,
            decode_cache: DecodeCache::default(),
            offered_evidence: FxHashMap::default(),
            unnest_resume: None,
            late_mat_recorded: false,
            prefetch: None,
            announcements: None,
            wave1_fused_filters: false,
            wave1_fused_payload: false,
            pending_result_cache: None,
            aggregate_inputs: None,
            kv_probed_conjuncts: SmallVec::new(),
            storage_bytes_read: 0,
        }
    }

    /// A later filter may announce coalescing candidates while an earlier
    /// wave is still fetching inputs for downstream filters. Replacing the
    /// prefetch lease then would cancel those reads before demand joins them.
    /// Keep at most one active wave and the latest set of passive hints.
    pub(crate) fn retain_read_ahead(&mut self, ahead: ReadAheadLease) {
        if ahead.has_prefetch() {
            self.prefetch = Some(ahead);
            self.announcements = None;
        } else {
            self.announcements = Some(ahead);
        }
    }

    #[inline]
    pub(crate) fn record_storage_bytes_read(&mut self, add_bytes: u64) {
        self.storage_bytes_read = self.storage_bytes_read.saturating_add(add_bytes);
        if let Some(meta) = &mut self.pending_result_cache {
            meta.storage_bytes_read = meta.storage_bytes_read.saturating_add(add_bytes);
        }
    }

    /// A page owns its decode cache, including column and format entries.
    /// Published arrays keep their own references across page retirement.
    pub(crate) fn finish_unnest_page(&mut self) {
        self.decode_cache = DecodeCache::default();
    }

    pub(crate) fn collect_reads(
        &self,
        program: &ScanProgram,
        plan: &Plan,
        rows: &RowSet,
        out: &mut impl DecodeInputCollector,
    ) -> VortexResult<()> {
        self.collect_reads_with_masks(program, plan, rows, &[FieldMask::All], false, out)
    }

    /// Advisory Wave-1 prefetch hint helper used before a morsel exists; ignores
    /// `ReadDiscovery::Revisit` because hints never gate decode readiness.
    pub(crate) fn collect_leaf_reads_masked(
        leaf: &dyn LeafNode,
        rows: &RowSet,
        masks: &[FieldMask],
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        if !rows.is_empty() && !masks.is_empty() {
            let _ = leaf.collect_fetches(rows, out)?;
        }
        Ok(())
    }

    pub(crate) fn collect_reads_masked(
        &self,
        program: &ScanProgram,
        plan: &Plan,
        rows: &RowSet,
        cols: &ColumnSelection,
        out: &mut impl DecodeInputCollector,
    ) -> VortexResult<()> {
        let masks = masks_for_plan(plan, cols);
        self.collect_reads_with_masks(program, plan, rows, &masks, true, out)
    }

    pub(crate) fn collect_reads_with_masks(
        &self,
        program: &ScanProgram,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        is_root: bool,
        out: &mut impl DecodeInputCollector,
    ) -> VortexResult<()> {
        let root_path = FieldPath::root();
        let plan_path = if is_root {
            PlanPath::root()
        } else {
            PlanPath::sub_root()
        };
        self.collect_reads_at_plan_path(
            program,
            plan,
            rows,
            masks,
            &plan_path,
            is_root.then_some(&root_path),
            out,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn collect_reads_at_plan_path(
        &self,
        program: &ScanProgram,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        plan_path: &PlanPath,
        cur_path: Option<&FieldPath>,
        out: &mut impl DecodeInputCollector,
    ) -> VortexResult<()> {
        self.decode_cache
            .collect_inputs(Some(program), plan, rows, masks, plan_path, cur_path, out)
    }

    /// Collects speculative Wave-1 element read candidates for unresolved [`Plan::List`] nodes
    /// reached under `cols` (recursing through nested `List<Struct<List<...>>>` subtrees).
    pub(crate) fn collect_speculative_list_candidates(
        &self,
        program: &ScanProgram,
        plan: &Plan,
        rows: &RowSet,
        cols: &ColumnSelection,
        out: &mut Vec<SpeculativeListCandidate>,
    ) -> VortexResult<()> {
        let masks = masks_for_plan(plan, cols);
        if masks.is_empty() || rows.is_empty() || !dtype_contains_list(plan.dtype()) {
            return Ok(());
        }
        self.collect_speculative_list_candidates_at_path(
            program,
            plan,
            rows,
            &masks,
            &PlanPath::root(),
            true,
            out,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn collect_speculative_list_candidates_at_path(
        &self,
        program: &ScanProgram,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        plan_path: &PlanPath,
        is_root: bool,
        out: &mut Vec<SpeculativeListCandidate>,
    ) -> VortexResult<()> {
        if masks.is_empty() || rows.is_empty() || !dtype_contains_list(plan.dtype()) {
            return Ok(());
        }
        match plan {
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Visibility { data, .. } => self.collect_speculative_list_candidates_at_path(
                program, data, rows, masks, plan_path, is_root, out,
            ),
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in fields.field_plans(masks)? {
                    let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                        Some(name) => masks.step(&Field::Name(name.clone())),
                        None => vec![FieldMask::All],
                    };
                    if is_root && child_masks.iter().any(FieldMask::matches_all) {
                        let slot = program.slot_for_field_ordinal(FieldOrdinal(idx));
                        if self.decode_cache.col_cache.has(slot, rows) {
                            continue;
                        }
                    }
                    let next_path = plan_path.push(PlanStep::Field(idx));
                    self.collect_speculative_list_candidates_at_path(
                        program,
                        &child,
                        rows,
                        &child_masks,
                        &next_path,
                        false,
                        out,
                    )?;
                }
                Ok(())
            }
            Plan::Concat(seq) => {
                for part in seq.selected(rows) {
                    let part = part?;
                    let child = part.partition_plan(None)?;
                    self.collect_speculative_list_candidates_at_path(
                        program,
                        &child,
                        &part.local_rows,
                        masks,
                        &plan_path.push(PlanStep::Child(part.index)),
                        is_root,
                        out,
                    )?;
                }
                Ok(())
            }
            Plan::List {
                row_count,
                elements,
                ..
            } => {
                let elem_masks = step_list_element_masks(masks);
                let elem_path = plan_path.push(PlanStep::ListElements);
                if let Some(resolved) = self.decode_cache.get_resolved_list(plan_path, rows) {
                    if !resolved.elem_rows.is_empty() {
                        self.collect_speculative_list_candidates_at_path(
                            program,
                            elements,
                            &resolved.elem_rows,
                            &elem_masks,
                            &elem_path,
                            false,
                            out,
                        )?;
                    }
                    return Ok(());
                }
                if let Some(count) = elements.row_domain().exact_rows()
                    && let Some((single_segment_elements, elem_reqs)) =
                        preview_elements(elements, &RowSet::from_range(0..count), &elem_masks)
                {
                    out.push(SpeculativeListCandidate {
                        live_rows_len: rows.len(),
                        list_row_count: *row_count,
                        single_segment_elements,
                        reqs: elem_reqs,
                    });
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn collect_uncached_async_leaves(
        &self,
        program: &ScanProgram,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        is_root: bool,
        out: &mut Vec<PendingAsyncLeaf>,
    ) -> VortexResult<()> {
        let plan_path = if is_root {
            PlanPath::root()
        } else {
            PlanPath::sub_root()
        };
        self.decode_cache.collect_inputs(
            Some(program),
            plan,
            rows,
            masks,
            &plan_path,
            is_root.then_some(&FieldPath::root()),
            out,
        )
    }

    /// Returns `true` if `plan` contains at least one unresolved [`Plan::List`] node whose
    /// `offsets` (+ optional `validity`) bytes are already present in `buffers` (ready for CPU
    /// offset resolution without issuing additional I/O).
    pub(crate) fn has_ready_unresolved_lists(
        &self,
        program: &ScanProgram,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        is_root: bool,
        buffers: &ReadBuffers,
    ) -> VortexResult<bool> {
        let plan_path = if is_root {
            PlanPath::root()
        } else {
            PlanPath::sub_root()
        };
        self.has_ready_unresolved_lists_at_plan_path(
            program, plan, rows, masks, &plan_path, is_root, buffers,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn has_ready_unresolved_lists_at_plan_path(
        &self,
        program: &ScanProgram,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        plan_path: &PlanPath,
        is_root: bool,
        buffers: &ReadBuffers,
    ) -> VortexResult<bool> {
        if masks.is_empty() || rows.is_empty() || !dtype_contains_list(plan.dtype()) {
            return Ok(false);
        }
        match plan {
            Plan::Leaf(_) | Plan::AsyncLeaf(_) | Plan::Lazy(_) | Plan::Empty { .. } => Ok(false),
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Visibility { data, .. } => self.has_ready_unresolved_lists_at_plan_path(
                program, data, rows, masks, plan_path, is_root, buffers,
            ),
            Plan::Struct { fields, row_count } => {
                let root = FieldPath::root();
                let projection = ProjectedFields::resolve(
                    fields.as_ref(),
                    *row_count,
                    masks,
                    is_root.then_some(&root),
                    Some(program),
                )?;
                for (idx, child) in &projection.singles {
                    let field = projection.field(*idx)?;
                    if field
                        .slot
                        .is_some_and(|slot| self.decode_cache.col_cache.has(slot, rows))
                    {
                        continue;
                    }
                    let next_plan_path = plan_path.push(field.step());
                    if self.has_ready_unresolved_lists_at_plan_path(
                        program,
                        child,
                        rows,
                        &field.masks,
                        &next_plan_path,
                        false,
                        buffers,
                    )? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Plan::Concat(seq) => {
                for part in seq.selected(rows) {
                    let part = part?;
                    let child = part.partition_plan(None)?;
                    if self.has_ready_unresolved_lists_at_plan_path(
                        program,
                        &child,
                        &part.local_rows,
                        masks,
                        &plan_path.push(PlanStep::Child(part.index)),
                        is_root,
                        buffers,
                    )? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Plan::Dict { codes, values, .. } => {
                let codes_path = plan_path.push(PlanStep::DictCodes);
                if self.has_ready_unresolved_lists_at_plan_path(
                    program,
                    codes,
                    rows,
                    &[FieldMask::All],
                    &codes_path,
                    false,
                    buffers,
                )? {
                    return Ok(true);
                }
                let val_rows = values.dictionary_value_rows()?;
                let values_path = plan_path.push(PlanStep::DictValues);
                self.has_ready_unresolved_lists_at_plan_path(
                    program,
                    values,
                    &val_rows,
                    masks,
                    &values_path,
                    false,
                    buffers,
                )
            }
            Plan::List {
                row_count,
                mapping,
                elements,
                validity,
                ..
            } => {
                if let Some(existing) = self.decode_cache.get_resolved_list(plan_path, rows) {
                    if existing.elem_rows.is_empty() {
                        return Ok(false);
                    }
                    let elem_masks = step_list_element_masks(masks);
                    let elem_path = plan_path.push(PlanStep::ListElements);
                    return self.has_ready_unresolved_lists_at_plan_path(
                        program,
                        elements,
                        &existing.elem_rows,
                        &elem_masks,
                        &elem_path,
                        false,
                        buffers,
                    );
                }
                let selected = mapping.select(rows, *row_count)?;
                ListMetadata::new(mapping, &selected, validity.as_deref()).ready(
                    &self.decode_cache,
                    Some(program),
                    plan_path,
                    buffers,
                )
            }
        }
    }
}
