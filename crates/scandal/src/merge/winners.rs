//! A merge recipe and the physical rows that supply its inputs.

use crate::kernel::row_set::RowSetRepr;
use std::sync::Arc;

use vortex_array::arrays::BoolArray;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::combine::{MergeBatchAssembler, MergeRecipe};
use super::compute::KeyStats;
use super::key::{ExtractedKeys, MergeKey, NullableKey};
use super::page::PagePrefix;
use super::plan_io::MergePlanIo;
use super::projection::MergeProjection;
use super::slice_merger::{SliceMergeOutcome, SliceMerger};
use super::state::PayloadCombineMode;
use crate::kernel::{DuplicateKeyPolicy, KeyMergeResult, LoserTree, SortOrder};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{IoRequest, Plan, ReadBuffers, RowSet};

#[derive(Debug)]
pub(super) struct MergeSelection {
    recipe: MergeRecipe,
    // Recipe stream IDs are stable even when a source contributed no rows.
    sources: Vec<Option<WinningRows>>,
}

/// Rows address this page's bound plan. Keys and parent validity are dense,
/// in precisely the order in which the payload decoder will return those rows.
#[derive(Debug)]
struct WinningRows {
    plan: Arc<Plan>,
    rows: RowSet,
    keys: Vec<Vec<ArrayRef>>,
    validity: Option<BoolArray>,
}

impl MergeSelection {
    pub fn select<K: MergeKey>(
        prefixes: Vec<Option<PagePrefix<K>>>,
        duplicate_key_policy: DuplicateKeyPolicy,
        order: SortOrder,
        stats: &mut KeyStats,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let outcome = Self::merge(&prefixes, duplicate_key_policy, order);
        stats.superseded_rows += outcome.superseded_rows;
        stats.combined_groups += outcome.combined_groups;
        let mut sources = Vec::with_capacity(prefixes.len());
        for ((prefix, count), indices) in prefixes
            .into_iter()
            .zip(outcome.winning_counts)
            .zip(outcome.winning_local_indices)
        {
            sources.push(match prefix {
                None => None,
                Some(_) if count == 0 => {
                    stats.skipped_payload_runs += 1;
                    None
                }
                Some(prefix) => Some(WinningRows::select(prefix, count, indices, ctx)?),
            });
        }
        Ok(Self {
            recipe: outcome.recipe,
            sources,
        })
    }

    fn merge<K: MergeKey>(
        prefixes: &[Option<PagePrefix<K>>],
        duplicate_key_policy: DuplicateKeyPolicy,
        order: SortOrder,
    ) -> SliceMergeOutcome {
        let keys = || prefixes.iter().map(|p| p.as_ref().map(|p| &p.keys));
        if keys().all(|k| matches!(k, None | Some(ExtractedKeys::NonNullPrim(_)))) {
            let slices: Vec<_> = keys()
                .map(|key| match key {
                    Some(ExtractedKeys::NonNullPrim(array)) => {
                        K::borrow_prim_slice(array).unwrap_or_default()
                    }
                    _ => &[][..],
                })
                .collect();
            return SliceMerger::merge_slices(&slices, duplicate_key_policy, order);
        }
        // Only Combine inspects parent validity while resolving ties.
        let validity: Vec<_> = if duplicate_key_policy == DuplicateKeyPolicy::Combine {
            prefixes
                .iter()
                .map(|p| p.as_ref().and_then(|p| p.validity.clone()))
                .collect()
        } else {
            Vec::new()
        };
        if keys().all(|k| matches!(k, None | Some(ExtractedKeys::RowEncoded(_)))) {
            let tables: Vec<_> = keys()
                .map(|key| match key {
                    Some(ExtractedKeys::RowEncoded(table)) => Some(table),
                    _ => None,
                })
                .collect();
            return SliceMerger::merge_row_tables(&tables, duplicate_key_policy, &validity);
        }
        Self::merge_nullable(prefixes, duplicate_key_policy, order, &validity)
    }

    fn merge_nullable<K: MergeKey>(
        prefixes: &[Option<PagePrefix<K>>],
        duplicate_key_policy: DuplicateKeyPolicy,
        order: SortOrder,
        validity: &[Option<BoolArray>],
    ) -> SliceMergeOutcome {
        let k = prefixes.len();
        let mut total = 0;
        let mut winning_local_indices = Vec::with_capacity(k);
        for prefix in prefixes {
            let len = prefix.as_ref().map_or(0, |p| p.rows.len());
            let len = usize::try_from(len).unwrap_or(0);
            total += len;
            winning_local_indices.push(if duplicate_key_policy == DuplicateKeyPolicy::KeepAll {
                Vec::new()
            } else {
                Vec::with_capacity(len)
            });
        }
        let mut outcome = SliceMergeOutcome {
            recipe: MergeRecipe::with_capacity(total / 4 + 16),
            winning_counts: vec![0; k],
            winning_local_indices,
            superseded_rows: 0,
            combined_groups: 0,
        };

        // Wrap only the current head of a primitive page when one of its peers
        // has nulls. Outer None is exhaustion, inner None is a live null key.
        let head = |stream: usize, row: usize| match &prefixes[stream].as_ref()?.keys {
            ExtractedKeys::Nullable(values) => values.get(row).cloned().map(NullableKey),
            ExtractedKeys::NonNullPrim(array) => K::borrow_prim_slice(array)?
                .get(row)
                .cloned()
                .map(|value| NullableKey(Some(value))),
            ExtractedKeys::RowEncoded(_) => unreachable!("mixed merge key representations"),
        };
        let initial = (0..k).map(|s| head(s, 0)).collect();
        let compare = |a: &NullableKey<K>, b: &NullableKey<K>| a.cmp_with_order(b, order);
        let mut tree = LoserTree::new(initial, duplicate_key_policy, compare);
        let mut consumed = vec![0; k];
        let mut entries = Vec::with_capacity(k);
        loop {
            let step = tree.next_step(
                |s| {
                    consumed[s] += 1;
                    head(s, consumed[s])
                },
                compare,
            );
            match step {
                KeyMergeResult::Single { stream_idx, .. } => {
                    outcome.winning_counts[stream_idx] += 1;
                    outcome.recipe.push_span(stream_idx, 1);
                }
                KeyMergeResult::LastWrite {
                    stream_idx,
                    superseded_count,
                    ..
                } => {
                    outcome.superseded_rows += superseded_count as u64;
                    outcome.winning_counts[stream_idx] += 1;
                    outcome.winning_local_indices[stream_idx]
                        .push((consumed[stream_idx] - 1) as u64);
                    outcome.recipe.push_span(stream_idx, 1);
                }
                KeyMergeResult::Combined { streams, .. } => {
                    outcome.combined_groups += u64::from(streams.len() > 1);
                    outcome.recipe.push_group(
                        streams.into_iter().map(|s| (s, consumed[s] - 1)),
                        validity,
                        &mut outcome.winning_counts,
                        &mut outcome.winning_local_indices,
                        &mut entries,
                    );
                }
                KeyMergeResult::Done => return outcome,
            }
        }
    }

    pub fn reads(&self, projection: &MergeProjection) -> VortexResult<Vec<IoRequest>> {
        let mut requests = Vec::new();
        if !projection.payload_mask.is_empty() {
            for source in self.sources.iter().flatten() {
                MergePlanIo::collect_plan_reads(
                    &source.plan,
                    &source.rows,
                    &projection.payload_mask,
                    false,
                    &mut requests,
                )?;
            }
        }
        Ok(requests)
    }

    pub fn assemble(
        self,
        projection: &MergeProjection,
        mode: PayloadCombineMode,
        buffers: &ReadBuffers,
        slots: &CanonicalSlots,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let mut columns = Vec::with_capacity(self.sources.len());
        let mut validity = Vec::with_capacity(self.sources.len());
        for source in self.sources {
            let mut output = vec![Vec::new(); projection.dtypes.len()];
            if let Some(mut source) = source {
                for &(slot, position) in &projection.projected_keys {
                    output[position] = std::mem::take(&mut source.keys[slot]);
                }
                if !projection.payload.is_empty() {
                    let mut payload = vec![Vec::new(); projection.payload.len()];
                    MergePlanIo::decode_projected_col_chunks(
                        &source.plan,
                        &source.rows,
                        &projection.payload,
                        &projection.payload_mask,
                        buffers,
                        slots,
                        &mut ColumnCache::new(),
                        &mut payload,
                    )?;
                    for (slot, chunks) in payload.into_iter().enumerate() {
                        projection.validate_payload(slot, &chunks, source.rows.len())?;
                        output[projection.payload_positions[slot]] = chunks;
                    }
                }
                validity.push(source.validity);
            } else {
                validity.push(None);
            }
            columns.push(output);
        }
        MergeBatchAssembler::assemble_from_chunks(
            projection.names.as_ref(),
            &projection.dtypes,
            &projection.key_positions,
            &columns,
            &validity,
            projection.struct_nullable,
            &self.recipe,
            mode,
            ctx,
        )
    }
}

impl WinningRows {
    fn select<K>(
        prefix: PagePrefix<K>,
        count: usize,
        indices: Vec<u64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let mut source = Self {
            plan: prefix.plan,
            rows: prefix.rows,
            keys: prefix.chunks,
            validity: prefix.validity,
        };
        let len = source.rows.len();
        if count as u64 == len {
            return Ok(source);
        }

        // Only the payload uses physical coordinates. Keys and validity have
        // already been compacted by the page's delete/visibility selection.
        let physical: Vec<u64> = match source.rows.repr() {
            RowSetRepr::Range(range) => indices.iter().map(|&i| range.start + i).collect(),
            RowSetRepr::Indices(rows) => indices
                .iter()
                .filter_map(|&i| rows.get(usize::try_from(i).ok()?).copied())
                .collect(),
            _ => {
                let mut wanted = indices.iter().copied().peekable();
                source
                    .rows
                    .to_runs_vec()
                    .into_iter()
                    .flatten()
                    .enumerate()
                    .filter_map(|(i, row)| wanted.next_if_eq(&(i as u64)).map(|_| row))
                    .collect()
            }
        };
        vortex_ensure!(
            physical.len() == count,
            "merge winner outside its source page"
        );
        source.rows = RowSet::from_indices(physical)?;
        let local = RowSet::from_indices(indices)?;
        if let Some(validity) = source.validity.take() {
            let mask = local
                .slice_to_mask(0..len)
                .ok_or_else(|| vortex_err!("missing merge winner mask"))?;
            source.validity = Some(validity.filter(mask)?.execute::<BoolArray>(ctx)?);
        }
        for column in &mut source.keys {
            let mut offset = 0;
            for chunk in std::mem::take(column) {
                let end = offset + chunk.len() as u64;
                if let Some(mask) = local.slice_to_mask(offset..end)
                    && !mask.all_false()
                {
                    column.push(if mask.all_true() {
                        chunk
                    } else {
                        chunk.filter(mask)?
                    });
                }
                offset = end;
            }
        }
        Ok(source)
    }
}
