use std::sync::Arc;

use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::{SmallVec, smallvec};
use vortex_array::ArrayRef;
use vortex_array::dtype::FieldPath;
use vortex_array::validity::Validity;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::cache::CacheKey;
use crate::compile::Blueprint;
use crate::io::IoRequest;
use crate::morsel::ColumnCache;
use crate::plan::{
    ColMask, Field, FieldId, FieldMask, FieldMaskOps, LeafNode, NestedNode, PinnedArcKey, Plan,
    ReadBuffers, RowSet, ShareId,
};
use crate::scan::frontier::{Lease, SatisfactionVec};
use crate::scan::unnest::UnnestResume;
use crate::sync::SpanGuard;

use super::{dtype_contains_list, masks_for_plan, slice_and_shift_rows, step_list_element_masks};

/// Speculative Wave-1 element prefetch candidate for one unresolved [`Plan::List`] node.
pub(crate) struct SpeculativeListCandidate {
    pub(crate) live_rows_len: u64,
    pub(crate) list_row_count: u64,
    pub(crate) single_segment_elements: bool,
    pub(crate) reqs: Vec<IoRequest>,
}

/// Wave-1 resolved state for one [`Plan::List`] node within a lease: holds the exact
/// element rows to fetch in Wave 2 alongside pre-rebased/compacted offsets and validity so Wave 2
/// coalesces all list elements into one `ReadBatch` and final decode just calls `ListArray::try_new`.
#[derive(Clone, Debug)]
pub(crate) struct ResolvedListOffsets {
    pub(crate) elem_rows: RowSet,
    pub(crate) offsets: ArrayRef,
    pub(crate) validity: Validity,
}

/// Structural step down a [`Plan`] tree within a single [`Lease`], allowing [`LeaseState`]
/// caches (`list_resolved`, `nested_cache`) to hit deterministically even when a synthesizing
/// [`crate::plan::FieldTable`] or [`crate::plan::PlanSequence`] returns fresh `Arc<Plan>` nodes
/// on every `.fields()` / `.materialize()` call.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum PlanStep {
    Root,
    SubRoot,
    Field(u32),
    StructValidity,
    Child(u32),
    DictCodes,
    DictValues,
    ListOffsets,
    ListValidity,
    ListElements,
}

/// Compact inline-allocated structural path identifying a sub-plan node inside a [`Lease`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct PlanPath(SmallVec<[PlanStep; 4]>);

impl PlanPath {
    #[inline]
    #[must_use]
    pub(crate) fn root() -> Self {
        Self(smallvec![PlanStep::Root])
    }

    #[inline]
    #[must_use]
    pub(crate) fn sub_root() -> Self {
        Self(smallvec![PlanStep::SubRoot])
    }

    #[inline]
    #[must_use]
    pub(crate) fn root_field(idx: usize) -> Self {
        Self(smallvec![
            PlanStep::Root,
            PlanStep::Field(u32::try_from(idx).unwrap_or(u32::MAX)),
        ])
    }

    #[inline]
    #[must_use]
    pub(crate) fn root_validity() -> Self {
        Self(smallvec![PlanStep::Root, PlanStep::StructValidity])
    }

    #[inline]
    #[must_use]
    pub(crate) fn push(&self, step: PlanStep) -> Self {
        let mut next = self.0.clone();
        next.push(step);
        Self(next)
    }
}

/// Pinned identity key for dictionary values [`Plan`] / [`LeafNode`] instances in
/// [`SharedDictFilterCache`], preventing ABA pointer reuse without raw `usize` addresses.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum DictValuesKey {
    Leaf(PinnedArcKey<dyn LeafNode>),
    Plan(PinnedArcKey<Plan>),
}

impl DictValuesKey {
    #[must_use]
    pub(crate) fn from_values_plan(values: &Arc<Plan>) -> Self {
        match values.as_ref() {
            Plan::Leaf(leaf) => Self::Leaf(PinnedArcKey::new(Arc::clone(leaf))),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => Self::from_values_plan(data),
            _ => Self::Plan(PinnedArcKey::new(Arc::clone(values))),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CachedDictFilter {
    pub(crate) values_arr: ArrayRef,
    pub(crate) val_mask: Mask,
    pub(crate) dyn_gen: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct CachedDictFilterEntry {
    pub(crate) dyn_gen: u64,
    pub(crate) cached: CachedDictFilter,
}

pub(crate) const DICT_FILTER_CACHE_SHARDS: usize = 64;
pub(crate) const MAX_DICT_FILTER_CACHE_ENTRIES_PER_SHARD: usize = 64;
#[cfg(test)]
pub(crate) const MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES: usize =
    DICT_FILTER_CACHE_SHARDS * MAX_DICT_FILTER_CACHE_ENTRIES_PER_SHARD;

#[repr(align(64))]
#[derive(Debug, Default)]
struct DictFilterShard {
    map: RwLock<FxHashMap<(ShareId, DictValuesKey, usize), CachedDictFilterEntry>>,
}

/// 64-way cache-line-padded sharded cache of dictionary-values filter evaluations
/// (`(ShareId, DictValuesKey, c_idx)` -> `(values_arr, val_mask, val_bools)`), avoiding
/// duplicate `Like(OnPair)` / `Like(FSST)` work and cross-core `.write()` eviction thrashing
/// across concurrent worker threads scanning the same file.
#[derive(Debug)]
pub(crate) struct ShardedDictFilterCache {
    shards: Box<[DictFilterShard; DICT_FILTER_CACHE_SHARDS]>,
}

impl Default for ShardedDictFilterCache {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardedDictFilterCache {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self {
            shards: Box::new(std::array::from_fn(|_| DictFilterShard::default())),
        }
    }

    #[inline]
    fn shard_for(key: &(ShareId, DictValuesKey, usize)) -> usize {
        use std::hash::{Hash, Hasher};
        let mut h = rustc_hash::FxHasher::default();
        key.hash(&mut h);
        (h.finish() as usize) & (DICT_FILTER_CACHE_SHARDS - 1)
    }

    pub(crate) fn get(
        &self,
        key: &(ShareId, DictValuesKey, usize),
        cur_gen: u64,
    ) -> Option<CachedDictFilter> {
        let shard = &self.shards[Self::shard_for(key)];
        let guard = shard.map.read();
        let entry = guard.get(key)?;
        (entry.dyn_gen == cur_gen).then(|| entry.cached.clone())
    }

    pub(crate) fn insert(
        &self,
        key: (ShareId, DictValuesKey, usize),
        dyn_gen: u64,
        cached: CachedDictFilter,
    ) {
        let shard = &self.shards[Self::shard_for(&key)];
        let mut guard = shard.map.write();
        if !guard.contains_key(&key)
            && guard.len() >= MAX_DICT_FILTER_CACHE_ENTRIES_PER_SHARD
            && let Some(evict_key) = guard.keys().next().cloned()
        {
            guard.remove(&evict_key);
        }
        guard.insert(key, CachedDictFilterEntry { dyn_gen, cached });
    }

    pub(crate) fn clear(&self) {
        for shard in self.shards.iter() {
            shard.map.write().clear();
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.shards.iter().map(|s| s.map.read().len()).sum()
    }
}

pub(crate) type SharedDictFilterCache = Arc<ShardedDictFilterCache>;

pub(crate) type NestedCacheKey = (PlanPath, RowSet, Vec<FieldMask>);
pub(crate) type PendingNestedNode = (
    PlanPath,
    RowSet,
    Vec<FieldMask>,
    PinnedArcKey<dyn NestedNode>,
);

/// Metadata retained on a [`LeaseState`] after a Tier-2 (`ScanResult` / `AggregatePartial`)
/// lookup miss so terminal lease decode can enqueue an out-of-band cache write without blocking.
#[derive(Copy, Clone, Debug)]
pub(crate) struct PendingResultCacheMeta {
    pub(crate) key: CacheKey,
    pub(crate) has_version_token: bool,
    pub(crate) object_rtt_ns: u64,
    pub(crate) rows_scanned: u64,
    pub(crate) storage_bytes_read: u64,
}

/// Self-contained per-lease state so a [`crate::scan::Worker`] can advance multiple leases
/// concurrently and move an individual lease cleanly into a `Send` [`super::ComputeWork`].
#[derive(Debug)]
pub(crate) struct LeaseState {
    pub(crate) lease: Lease,
    pub(crate) satisfaction: SatisfactionVec,
    pub(crate) span_guard: Option<SpanGuard<ArrayRef>>,
    pub(crate) col_cache: ColumnCache,
    pub(crate) nested_cache: Vec<(NestedCacheKey, ArrayRef)>,
    pub(crate) list_resolved: FxHashMap<PlanPath, Vec<(RowSet, ResolvedListOffsets)>>,
    pub(crate) evaluated_col_evidence: FxHashSet<(usize, FieldPath, u64)>,
    pub(crate) unnest_resume: Option<UnnestResume>,
    pub(crate) pending_unnest_subpages: Vec<ArrayRef>,
    /// Tracks whether this lease has already been credited in `fused_single_rtt_morsels` or
    /// `late_mat_morsels` once it reached row-level filter I/O scheduling.
    pub(crate) late_mat_recorded: bool,
    pub(crate) wave1_fused_filters: bool,
    pub(crate) wave1_fused_payload: bool,
    /// Optional Tier-2 result cache write metadata established at `start_lease` on a cache miss.
    pub(crate) pending_result_cache: Option<PendingResultCacheMeta>,
    /// Static conjunct ordinals already probed against Tier-1 (`PredicateBitmap`) on this lease.
    pub(crate) kv_probed_conjuncts: SmallVec<[usize; 4]>,
    /// Cumulative physical/logical storage read bytes submitted on this lease.
    pub(crate) storage_bytes_read: u64,
}

impl LeaseState {
    #[must_use]
    pub(crate) fn new(lease: Lease, satisfaction: SatisfactionVec) -> Self {
        Self {
            lease,
            satisfaction,
            span_guard: None,
            col_cache: ColumnCache::new(),
            nested_cache: Vec::new(),
            list_resolved: FxHashMap::default(),
            evaluated_col_evidence: FxHashSet::default(),
            unnest_resume: None,
            pending_unnest_subpages: Vec::new(),
            late_mat_recorded: false,
            wave1_fused_filters: false,
            wave1_fused_payload: false,
            pending_result_cache: None,
            kv_probed_conjuncts: SmallVec::new(),
            storage_bytes_read: 0,
        }
    }

    #[inline]
    pub(crate) fn record_storage_bytes_read(&mut self, add_bytes: u64) {
        self.storage_bytes_read = self.storage_bytes_read.saturating_add(add_bytes);
        if let Some(meta) = &mut self.pending_result_cache {
            meta.storage_bytes_read = meta.storage_bytes_read.saturating_add(add_bytes);
        }
    }

    #[inline]
    pub(crate) fn get_resolved_list(
        &self,
        plan_path: &PlanPath,
        rows: &RowSet,
    ) -> Option<&ResolvedListOffsets> {
        self.list_resolved
            .get(plan_path)
            .and_then(|entries| entries.iter().find(|(r, _)| r == rows).map(|(_, v)| v))
    }

    #[inline]
    pub(crate) fn insert_resolved_list(
        &mut self,
        plan_path: PlanPath,
        rows: RowSet,
        resolved: ResolvedListOffsets,
    ) {
        let entries = self.list_resolved.entry(plan_path).or_default();
        if let Some((_, existing)) = entries.iter_mut().find(|(r, _)| r == &rows) {
            *existing = resolved;
        } else {
            entries.push((rows, resolved));
        }
    }

    pub(crate) fn collect_reads(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        self.collect_reads_with_masks(blueprint, plan, rows, &[FieldMask::All], false, out)
    }

    /// The same mask gate applies before a lease exists and during execution.
    pub(crate) fn collect_leaf_reads_masked(
        leaf: &dyn LeafNode,
        rows: &RowSet,
        masks: &[FieldMask],
        out: &mut Vec<IoRequest>,
    ) {
        if !rows.is_empty() && !masks.is_empty() {
            leaf.reads(rows, out);
        }
    }

    pub(crate) fn collect_reads_masked(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        cols: &ColMask,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        let masks = masks_for_plan(plan, cols);
        self.collect_reads_with_masks(blueprint, plan, rows, &masks, true, out)
    }

    pub(crate) fn collect_reads_with_masks(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        is_root: bool,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        let root_path = FieldPath::root();
        let plan_path = if is_root {
            PlanPath::root()
        } else {
            PlanPath::sub_root()
        };
        self.collect_reads_at_plan_path(
            blueprint,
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
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        plan_path: &PlanPath,
        cur_path: Option<&FieldPath>,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        let is_root = cur_path.is_some_and(FieldPath::is_root);
        match plan {
            Plan::Leaf(leaf) => {
                let cached = is_root
                    && self
                        .col_cache
                        .get(blueprint.slot_for_field_id(FieldId(0)), rows)
                        .is_some();
                if !cached {
                    Self::collect_leaf_reads_masked(leaf.as_ref(), rows, masks, out);
                }
                Ok(())
            }
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                let groups = fields.field_groups(masks)?;
                let mut grouped_indices = Vec::new();
                for (g_idx, group) in groups.iter().enumerate() {
                    grouped_indices.extend_from_slice(&group.field_indices);
                    let all_cached = !group.field_indices.is_empty()
                        && group.field_indices.iter().all(|&idx| {
                            let name_opt = sf_opt.and_then(|sf| sf.field_name(idx));
                            let child_masks = match name_opt {
                                Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                                None => vec![FieldMask::All],
                            };
                            let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                            let cached_slot = if is_root {
                                Some(blueprint.slot_for_field_id(FieldId(idx)))
                            } else {
                                match (cur_path, name_opt) {
                                    (Some(p), Some(name)) => blueprint
                                        .slot_for_path(&p.clone().push(Field::Name(name.clone()))),
                                    _ => None,
                                }
                            };
                            is_full_child
                                && cached_slot
                                    .is_some_and(|s| self.col_cache.get(s, rows).is_some())
                        });
                    if !all_cached {
                        let group_plan_path = plan_path.push(PlanStep::Field(
                            u32::MAX - u32::try_from(g_idx).unwrap_or(0),
                        ));
                        self.collect_reads_at_plan_path(
                            blueprint,
                            &group.plan,
                            rows,
                            &[FieldMask::All],
                            &group_plan_path,
                            None,
                            out,
                        )?;
                    }
                }
                let all_grouped = !grouped_indices.is_empty()
                    && FieldMaskOps::resolve_struct_indices(fields.dtype(), masks)
                        .into_iter()
                        .all(|idx| grouped_indices.contains(&idx));
                if !all_grouped {
                    for (idx, child) in fields.fields(masks)? {
                        if grouped_indices.contains(&idx) {
                            continue;
                        }
                        let name_opt = sf_opt.and_then(|sf| sf.field_name(idx));
                        let child_masks = match name_opt {
                            Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                            None => vec![FieldMask::All],
                        };
                        let child_path = match (cur_path, name_opt) {
                            (Some(p), Some(name)) => {
                                Some(p.clone().push(Field::Name(name.clone())))
                            }
                            _ => None,
                        };
                        let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                        let cached_slot = if is_root {
                            Some(blueprint.slot_for_field_id(FieldId(idx)))
                        } else {
                            child_path
                                .as_ref()
                                .and_then(|cp| blueprint.slot_for_path(cp))
                        };
                        if !(is_full_child
                            && cached_slot.is_some_and(|s| self.col_cache.has(s, rows)))
                        {
                            let next_plan_path = plan_path
                                .push(PlanStep::Field(u32::try_from(idx).unwrap_or(u32::MAX)));
                            self.collect_reads_at_plan_path(
                                blueprint,
                                &child,
                                rows,
                                &child_masks,
                                &next_plan_path,
                                child_path.as_ref(),
                                out,
                            )?;
                        }
                    }
                }
                if let Some(val_plan) = fields.validity()? {
                    let val_plan_path = plan_path.push(PlanStep::StructValidity);
                    self.collect_reads_at_plan_path(
                        blueprint,
                        &val_plan,
                        rows,
                        &[FieldMask::All],
                        &val_plan_path,
                        None,
                        out,
                    )?;
                }
                Ok(())
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => self
                .collect_reads_at_plan_path(blueprint, data, rows, masks, plan_path, cur_path, out),
            Plan::Sequence(seq) => {
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                    if !shifted.is_empty() {
                        let child = seq.materialize(i, None)?;
                        let child_plan_path =
                            plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                        self.collect_reads_at_plan_path(
                            blueprint,
                            &child,
                            &shifted,
                            masks,
                            &child_plan_path,
                            cur_path,
                            out,
                        )?;
                    }
                }
                Ok(())
            }
            Plan::Concat { children, .. } => {
                if children.len() == 1 {
                    let child_plan_path = plan_path.push(PlanStep::Child(0));
                    return self.collect_reads_at_plan_path(
                        blueprint,
                        &children[0],
                        rows,
                        masks,
                        &child_plan_path,
                        cur_path,
                        out,
                    );
                }
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let mut offset = 0_u64;
                for (i, child) in children.iter().enumerate() {
                    let child_len = child.row_count();
                    let end = offset.saturating_add(child_len);
                    if end <= bounds.start {
                        offset = end;
                        continue;
                    }
                    if offset >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, offset, end);
                    if !shifted.is_empty() {
                        let child_plan_path =
                            plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                        self.collect_reads_at_plan_path(
                            blueprint,
                            child,
                            &shifted,
                            masks,
                            &child_plan_path,
                            cur_path,
                            out,
                        )?;
                    }
                    offset = end;
                }
                Ok(())
            }
            Plan::Dict { codes, values, .. } => {
                if masks.is_empty() {
                    return Ok(());
                }
                let codes_path = plan_path.push(PlanStep::DictCodes);
                self.collect_reads_at_plan_path(
                    blueprint,
                    codes,
                    rows,
                    &[FieldMask::All],
                    &codes_path,
                    None,
                    out,
                )?;
                let val_rows = RowSet::from_range(0..values.row_count());
                let values_path = plan_path.push(PlanStep::DictValues);
                self.collect_reads_at_plan_path(
                    blueprint,
                    values,
                    &val_rows,
                    masks,
                    &values_path,
                    None,
                    out,
                )
            }
            Plan::List {
                row_count,
                offsets,
                elements,
                validity,
                ..
            } => {
                if masks.is_empty() || rows.is_empty() {
                    return Ok(());
                }
                if let Some(resolved) = self.get_resolved_list(plan_path, rows) {
                    if !resolved.elem_rows.is_empty() {
                        let elem_rows = resolved.elem_rows.clone();
                        let elem_masks = step_list_element_masks(masks);
                        let elem_path = plan_path.push(PlanStep::ListElements);
                        return self.collect_reads_at_plan_path(
                            blueprint,
                            elements,
                            &elem_rows,
                            &elem_masks,
                            &elem_path,
                            None,
                            out,
                        );
                    }
                    return Ok(());
                }
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let lo = bounds.start.min(*row_count);
                let hi = bounds.end.min(*row_count);
                if lo >= hi {
                    return Ok(());
                }
                let offsets_rows = RowSet::from_range(lo..(hi + 1));
                let offsets_path = plan_path.push(PlanStep::ListOffsets);
                self.collect_reads_at_plan_path(
                    blueprint,
                    offsets,
                    &offsets_rows,
                    &[FieldMask::All],
                    &offsets_path,
                    None,
                    out,
                )?;
                if let Some(val_plan) = validity {
                    let val_rows = RowSet::from_range(lo..hi);
                    let val_path = plan_path.push(PlanStep::ListValidity);
                    self.collect_reads_at_plan_path(
                        blueprint,
                        val_plan,
                        &val_rows,
                        &[FieldMask::All],
                        &val_path,
                        None,
                        out,
                    )?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Collects speculative Wave-1 element read candidates for unresolved [`Plan::List`] nodes
    /// reached under `cols` (recursing through nested `List<Struct<List<...>>>` subtrees).
    pub(crate) fn collect_speculative_list_candidates(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        cols: &ColMask,
        out: &mut Vec<SpeculativeListCandidate>,
    ) -> VortexResult<()> {
        let masks = masks_for_plan(plan, cols);
        if masks.is_empty() || rows.is_empty() || !dtype_contains_list(plan.dtype()) {
            return Ok(());
        }
        self.collect_speculative_list_candidates_at_path(
            blueprint,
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
        blueprint: &Blueprint,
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
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => self
                .collect_speculative_list_candidates_at_path(
                    blueprint, data, rows, masks, plan_path, is_root, out,
                ),
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in fields.fields(masks)? {
                    let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                        Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                        None => vec![FieldMask::All],
                    };
                    if is_root && child_masks.iter().any(FieldMask::matches_all) {
                        let slot = blueprint.slot_for_field_id(FieldId(idx));
                        if self.col_cache.has(slot, rows) {
                            continue;
                        }
                    }
                    let next_path =
                        plan_path.push(PlanStep::Field(u32::try_from(idx).unwrap_or(u32::MAX)));
                    self.collect_speculative_list_candidates_at_path(
                        blueprint,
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
            Plan::Concat { children, .. } => {
                if children.len() == 1 {
                    let child_path = plan_path.push(PlanStep::Child(0));
                    return self.collect_speculative_list_candidates_at_path(
                        blueprint,
                        &children[0],
                        rows,
                        masks,
                        &child_path,
                        is_root,
                        out,
                    );
                }
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let mut offset = 0_u64;
                for (i, child) in children.iter().enumerate() {
                    let child_len = child.row_count();
                    let end = offset.saturating_add(child_len);
                    if end <= bounds.start {
                        offset = end;
                        continue;
                    }
                    if offset >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, offset, end);
                    if !shifted.is_empty() {
                        let child_path =
                            plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                        self.collect_speculative_list_candidates_at_path(
                            blueprint,
                            child,
                            &shifted,
                            masks,
                            &child_path,
                            is_root,
                            out,
                        )?;
                    }
                    offset = end;
                }
                Ok(())
            }
            Plan::Sequence(seq) => {
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                    if !shifted.is_empty() {
                        let child = seq.materialize(i, None)?;
                        let child_path =
                            plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                        self.collect_speculative_list_candidates_at_path(
                            blueprint,
                            &child,
                            &shifted,
                            masks,
                            &child_path,
                            is_root,
                            out,
                        )?;
                    }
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
                if let Some(resolved) = self.get_resolved_list(plan_path, rows) {
                    if !resolved.elem_rows.is_empty() {
                        self.collect_speculative_list_candidates_at_path(
                            blueprint,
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
                let elem_total = elements.row_count();
                if elem_total == 0 {
                    return Ok(());
                }
                let all_elem_rows = RowSet::from_range(0..elem_total);
                let mut elem_reqs = Vec::new();
                collect_all_nested_leaf_reads(
                    elements,
                    &all_elem_rows,
                    &elem_masks,
                    &mut elem_reqs,
                )?;
                if !elem_reqs.is_empty() {
                    let single_segment_elements =
                        is_single_segment_plan(elements, &all_elem_rows, &elem_masks);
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

    pub(crate) fn collect_uncached_nested_nodes(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        is_root: bool,
        out: &mut Vec<PendingNestedNode>,
    ) -> VortexResult<()> {
        let plan_path = if is_root {
            PlanPath::root()
        } else {
            PlanPath::sub_root()
        };
        self.collect_uncached_nested_at_plan_path(
            blueprint, plan, rows, masks, &plan_path, is_root, out,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn collect_uncached_nested_at_plan_path(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        plan_path: &PlanPath,
        is_root: bool,
        out: &mut Vec<PendingNestedNode>,
    ) -> VortexResult<()> {
        match plan {
            Plan::Leaf(_) | Plan::Empty { .. } => Ok(()),
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in fields.fields(masks)? {
                    let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                        Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                        None => vec![FieldMask::All],
                    };
                    let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                    let slot = blueprint.slot_for_field_id(FieldId(idx));
                    if !(is_root && is_full_child && self.col_cache.has(slot, rows)) {
                        let next_plan_path =
                            plan_path.push(PlanStep::Field(u32::try_from(idx).unwrap_or(u32::MAX)));
                        self.collect_uncached_nested_at_plan_path(
                            blueprint,
                            &child,
                            rows,
                            &child_masks,
                            &next_plan_path,
                            false,
                            out,
                        )?;
                    }
                }
                if let Some(val_plan) = fields.validity()? {
                    let val_plan_path = plan_path.push(PlanStep::StructValidity);
                    self.collect_uncached_nested_at_plan_path(
                        blueprint,
                        &val_plan,
                        rows,
                        &[FieldMask::All],
                        &val_plan_path,
                        false,
                        out,
                    )?;
                }
                Ok(())
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => self
                .collect_uncached_nested_at_plan_path(
                    blueprint, data, rows, masks, plan_path, is_root, out,
                ),
            Plan::Sequence(seq) => {
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                    if !shifted.is_empty() {
                        let child = seq.materialize(i, None)?;
                        let child_plan_path =
                            plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                        self.collect_uncached_nested_at_plan_path(
                            blueprint,
                            &child,
                            &shifted,
                            masks,
                            &child_plan_path,
                            is_root,
                            out,
                        )?;
                    }
                }
                Ok(())
            }
            Plan::Concat { children, .. } => {
                if children.len() == 1 {
                    let child_plan_path = plan_path.push(PlanStep::Child(0));
                    return self.collect_uncached_nested_at_plan_path(
                        blueprint,
                        &children[0],
                        rows,
                        masks,
                        &child_plan_path,
                        is_root,
                        out,
                    );
                }
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let mut offset = 0_u64;
                for (i, child) in children.iter().enumerate() {
                    let child_len = child.row_count();
                    let end = offset.saturating_add(child_len);
                    if end <= bounds.start {
                        offset = end;
                        continue;
                    }
                    if offset >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, offset, end);
                    if !shifted.is_empty() {
                        let child_plan_path =
                            plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                        self.collect_uncached_nested_at_plan_path(
                            blueprint,
                            child,
                            &shifted,
                            masks,
                            &child_plan_path,
                            is_root,
                            out,
                        )?;
                    }
                    offset = end;
                }
                Ok(())
            }
            Plan::Dict { codes, values, .. } => {
                if masks.is_empty() {
                    return Ok(());
                }
                let codes_path = plan_path.push(PlanStep::DictCodes);
                self.collect_uncached_nested_at_plan_path(
                    blueprint,
                    codes,
                    rows,
                    &[FieldMask::All],
                    &codes_path,
                    false,
                    out,
                )?;
                let val_rows = RowSet::from_range(0..values.row_count());
                let values_path = plan_path.push(PlanStep::DictValues);
                self.collect_uncached_nested_at_plan_path(
                    blueprint,
                    values,
                    &val_rows,
                    masks,
                    &values_path,
                    false,
                    out,
                )
            }
            Plan::List { elements, .. } => {
                if masks.is_empty() || rows.is_empty() {
                    return Ok(());
                }
                if let Some(resolved) = self.get_resolved_list(plan_path, rows)
                    && !resolved.elem_rows.is_empty()
                {
                    let elem_rows = resolved.elem_rows.clone();
                    let elem_masks = step_list_element_masks(masks);
                    let elem_path = plan_path.push(PlanStep::ListElements);
                    return self.collect_uncached_nested_at_plan_path(
                        blueprint,
                        elements,
                        &elem_rows,
                        &elem_masks,
                        &elem_path,
                        false,
                        out,
                    );
                }
                Ok(())
            }
            Plan::Nested(nested) => {
                let already_cached = self
                    .nested_cache
                    .iter()
                    .any(|((p, r, m), _)| p == plan_path && r == rows && m.as_slice() == masks);
                if !already_cached {
                    out.push((
                        plan_path.clone(),
                        rows.clone(),
                        masks.to_vec(),
                        PinnedArcKey::new(Arc::clone(nested)),
                    ));
                }
                Ok(())
            }
            Plan::Lazy(_) => Ok(()),
        }
    }

    /// Returns `true` if `plan` contains at least one unresolved [`Plan::List`] node whose
    /// `offsets` (+ optional `validity`) bytes are already present in `bufs` (ready for CPU
    /// offset resolution without issuing additional I/O).
    pub(crate) fn has_ready_unresolved_lists(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        is_root: bool,
        bufs: &ReadBuffers,
    ) -> VortexResult<bool> {
        let plan_path = if is_root {
            PlanPath::root()
        } else {
            PlanPath::sub_root()
        };
        self.has_ready_unresolved_lists_at_plan_path(
            blueprint, plan, rows, masks, &plan_path, is_root, bufs,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn has_ready_unresolved_lists_at_plan_path(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        plan_path: &PlanPath,
        is_root: bool,
        bufs: &ReadBuffers,
    ) -> VortexResult<bool> {
        if masks.is_empty() || rows.is_empty() || !dtype_contains_list(plan.dtype()) {
            return Ok(false);
        }
        match plan {
            Plan::Leaf(_) | Plan::Nested(_) | Plan::Lazy(_) | Plan::Empty { .. } => Ok(false),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => self
                .has_ready_unresolved_lists_at_plan_path(
                    blueprint, data, rows, masks, plan_path, is_root, bufs,
                ),
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in fields.fields(masks)? {
                    let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                        Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                        None => vec![FieldMask::All],
                    };
                    let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                    if is_root && is_full_child {
                        let slot = blueprint.slot_for_field_id(FieldId(idx));
                        if self.col_cache.has(slot, rows) {
                            continue;
                        }
                    }
                    let next_plan_path =
                        plan_path.push(PlanStep::Field(u32::try_from(idx).unwrap_or(u32::MAX)));
                    if self.has_ready_unresolved_lists_at_plan_path(
                        blueprint,
                        &child,
                        rows,
                        &child_masks,
                        &next_plan_path,
                        false,
                        bufs,
                    )? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Plan::Sequence(seq) => {
                let Some(bounds) = rows.bounds() else {
                    return Ok(false);
                };
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                    if !shifted.is_empty() {
                        let child = seq.materialize(i, None)?;
                        let child_plan_path =
                            plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                        if self.has_ready_unresolved_lists_at_plan_path(
                            blueprint,
                            &child,
                            &shifted,
                            masks,
                            &child_plan_path,
                            is_root,
                            bufs,
                        )? {
                            return Ok(true);
                        }
                    }
                }
                Ok(false)
            }
            Plan::Concat { children, .. } => {
                if children.len() == 1 {
                    let child_plan_path = plan_path.push(PlanStep::Child(0));
                    return self.has_ready_unresolved_lists_at_plan_path(
                        blueprint,
                        &children[0],
                        rows,
                        masks,
                        &child_plan_path,
                        is_root,
                        bufs,
                    );
                }
                let Some(bounds) = rows.bounds() else {
                    return Ok(false);
                };
                let mut offset = 0_u64;
                for (i, child) in children.iter().enumerate() {
                    let child_len = child.row_count();
                    let end = offset.saturating_add(child_len);
                    if end <= bounds.start {
                        offset = end;
                        continue;
                    }
                    if offset >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, offset, end);
                    if !shifted.is_empty() {
                        let child_plan_path =
                            plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                        if self.has_ready_unresolved_lists_at_plan_path(
                            blueprint,
                            child,
                            &shifted,
                            masks,
                            &child_plan_path,
                            is_root,
                            bufs,
                        )? {
                            return Ok(true);
                        }
                    }
                    offset = end;
                }
                Ok(false)
            }
            Plan::Dict { codes, values, .. } => {
                let codes_path = plan_path.push(PlanStep::DictCodes);
                if self.has_ready_unresolved_lists_at_plan_path(
                    blueprint,
                    codes,
                    rows,
                    &[FieldMask::All],
                    &codes_path,
                    false,
                    bufs,
                )? {
                    return Ok(true);
                }
                let val_rows = RowSet::from_range(0..values.row_count());
                let values_path = plan_path.push(PlanStep::DictValues);
                self.has_ready_unresolved_lists_at_plan_path(
                    blueprint,
                    values,
                    &val_rows,
                    masks,
                    &values_path,
                    false,
                    bufs,
                )
            }
            Plan::List {
                row_count,
                offsets,
                elements,
                validity,
                ..
            } => {
                let Some(bounds) = rows.bounds() else {
                    return Ok(false);
                };
                let lo = bounds.start.min(*row_count);
                let hi = bounds.end.min(*row_count);
                if lo >= hi {
                    return Ok(false);
                }
                if let Some(existing) = self.get_resolved_list(plan_path, rows) {
                    if existing.elem_rows.is_empty() {
                        return Ok(false);
                    }
                    let elem_masks = step_list_element_masks(masks);
                    let elem_path = plan_path.push(PlanStep::ListElements);
                    return self.has_ready_unresolved_lists_at_plan_path(
                        blueprint,
                        elements,
                        &existing.elem_rows,
                        &elem_masks,
                        &elem_path,
                        false,
                        bufs,
                    );
                }
                let offsets_rows = RowSet::from_range(lo..(hi + 1));
                let mut offset_reqs = Vec::new();
                let offsets_path = plan_path.push(PlanStep::ListOffsets);
                self.collect_reads_at_plan_path(
                    blueprint,
                    offsets,
                    &offsets_rows,
                    &[FieldMask::All],
                    &offsets_path,
                    None,
                    &mut offset_reqs,
                )?;
                if let Some(val_plan) = validity {
                    let val_rows = RowSet::from_range(lo..hi);
                    let val_path = plan_path.push(PlanStep::ListValidity);
                    self.collect_reads_at_plan_path(
                        blueprint,
                        val_plan,
                        &val_rows,
                        &[FieldMask::All],
                        &val_path,
                        None,
                        &mut offset_reqs,
                    )?;
                }
                Ok(offset_reqs.iter().all(|r| bufs.get_request(r).is_some()))
            }
        }
    }
}

/// Recursively collects every physical leaf [`IoRequest`] required by `plan` over `rows` & `masks`,
/// stepping through nested `Plan::Struct`, `Plan::Dict`, `Plan::Concat`, `Plan::Sequence`, and
/// inner `Plan::List` (`offsets` + `validity` + `elements`) so doubly-nested lists can collapse
/// into a single S3 RTT when approved by [`crate::kernel::LateMatCostGate`].
fn collect_all_nested_leaf_reads(
    plan: &Plan,
    rows: &RowSet,
    masks: &[FieldMask],
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    if masks.is_empty() || rows.is_empty() {
        return Ok(());
    }
    match plan {
        Plan::Empty { .. } => Ok(()),
        Plan::Leaf(leaf) => {
            leaf.reads(rows, out);
            Ok(())
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_all_nested_leaf_reads(data, rows, masks, out)
        }
        Plan::Dict { codes, values, .. } => {
            collect_all_nested_leaf_reads(codes, rows, &[FieldMask::All], out)?;
            let val_rows = RowSet::from_range(0..values.row_count());
            collect_all_nested_leaf_reads(values, &val_rows, masks, out)
        }
        Plan::Struct { fields, .. } => {
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in fields.fields(masks)? {
                let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                    Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                    None => vec![FieldMask::All],
                };
                collect_all_nested_leaf_reads(&child, rows, &child_masks, out)?;
            }
            if fields.dtype().is_nullable()
                && let Some(val_plan) = fields.validity()?
            {
                collect_all_nested_leaf_reads(&val_plan, rows, &[FieldMask::All], out)?;
            }
            Ok(())
        }
        Plan::Concat { children, .. } => {
            let Some(bounds) = rows.bounds() else {
                return Ok(());
            };
            let mut offset = 0_u64;
            for child in children {
                let child_len = child.row_count();
                let end = offset.saturating_add(child_len);
                if end <= bounds.start {
                    offset = end;
                    continue;
                }
                if offset >= bounds.end {
                    break;
                }
                let shifted = slice_and_shift_rows(rows, &bounds, offset, end);
                if !shifted.is_empty() {
                    collect_all_nested_leaf_reads(child, &shifted, masks, out)?;
                }
                offset = end;
            }
            Ok(())
        }
        Plan::Sequence(seq) => {
            let Some(bounds) = rows.bounds() else {
                return Ok(());
            };
            let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
            for i in start_idx..seq.len() {
                let cr = seq.child_row_range(i);
                if cr.start >= bounds.end {
                    break;
                }
                let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                if !shifted.is_empty() {
                    let child = seq.materialize(i, None)?;
                    collect_all_nested_leaf_reads(&child, &shifted, masks, out)?;
                }
            }
            Ok(())
        }
        Plan::List {
            row_count,
            offsets,
            elements,
            validity,
            ..
        } => {
            let Some(bounds) = rows.bounds() else {
                return Ok(());
            };
            let lo = bounds.start.min(*row_count);
            let hi = bounds.end.min(*row_count);
            if lo < hi {
                let off_rows = RowSet::from_range(lo..(hi + 1));
                collect_all_nested_leaf_reads(offsets, &off_rows, &[FieldMask::All], out)?;
                if let Some(val_plan) = validity {
                    let val_rows = RowSet::from_range(lo..hi);
                    collect_all_nested_leaf_reads(val_plan, &val_rows, &[FieldMask::All], out)?;
                }
            }
            let elem_total = elements.row_count();
            if elem_total > 0 {
                let elem_masks = step_list_element_masks(masks);
                let all_elem_rows = RowSet::from_range(0..elem_total);
                collect_all_nested_leaf_reads(elements, &all_elem_rows, &elem_masks, out)?;
            }
            Ok(())
        }
        Plan::Nested(_) | Plan::Lazy(_) => Ok(()),
    }
}

/// Returns `true` when every leaf column in `plan` over `rows` & `masks` emits at most 1 physical
/// read segment (not split across multi-page leaves or multi-chunk `Plan::Concat`/`Plan::Sequence`),
/// meaning any non-empty parent selection must read the entire element segment (`0` wasted bytes).
fn is_single_segment_plan(plan: &Plan, rows: &RowSet, masks: &[FieldMask]) -> bool {
    match plan {
        Plan::Empty { .. } => true,
        Plan::Leaf(leaf) => {
            let mut probe = Vec::new();
            leaf.reads(rows, &mut probe);
            probe.len() <= 1
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            is_single_segment_plan(data, rows, masks)
        }
        Plan::Concat { children, .. } => {
            children.len() <= 1
                && children
                    .first()
                    .is_none_or(|c| is_single_segment_plan(c, rows, masks))
        }
        Plan::Sequence(seq) => {
            seq.is_empty()
                || (seq.len() == 1
                    && seq
                        .materialize(0, None)
                        .is_ok_and(|c| is_single_segment_plan(&c, rows, masks)))
        }
        Plan::Dict { codes, values, .. } => {
            let val_rows = RowSet::from_range(0..values.row_count());
            is_single_segment_plan(codes, rows, &[FieldMask::All])
                && is_single_segment_plan(values, &val_rows, masks)
        }
        Plan::Struct { fields, .. } => {
            let sf_opt = fields.dtype().as_struct_fields_opt();
            fields.fields(masks).is_ok_and(|cols| {
                cols.into_iter().all(|(idx, child)| {
                    let sub = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                        Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                        None => vec![FieldMask::All],
                    };
                    is_single_segment_plan(&child, rows, &sub)
                })
            })
        }
        Plan::List {
            row_count,
            offsets,
            elements,
            ..
        } => {
            let off_rows = RowSet::from_range(0..row_count.saturating_add(1));
            let elem_rows = RowSet::from_range(0..elements.row_count());
            let elem_masks = step_list_element_masks(masks);
            is_single_segment_plan(offsets, &off_rows, &[FieldMask::All])
                && is_single_segment_plan(elements, &elem_rows, &elem_masks)
        }
        Plan::Nested(_) | Plan::Lazy(_) => false,
    }
}
