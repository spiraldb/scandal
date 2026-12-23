//! Gallop, match, complement and order completed sorted probe inputs.
use std::ops::Range;
use std::sync::Arc;
use vortex_array::arrays::{ChunkedArray, PrimitiveArray};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;

use crate::kernel::{
    CompositeKeySpec, CompressedProbe, KeyRun, ProbeKey, RowKeyTable, SortOrder, SortedNullSpan,
    ZoneGallop,
};
use crate::morsel::CanonicalSlots;
use crate::plan::{ColumnSelection, FieldOrdinal, KeySlice, Plan, RowSet};
use crate::probe::projection::{
    ProbeOutput, ProjectionBatch, ProjectionId, ReadyProjection, logical_keys,
};
use crate::probe::sorted::wave_keys::WaveKeys;

use super::{ChunkProbeTask, MatchMode, MatchedChunk, SortedFileState, SortedPayloadProjection};

#[derive(Debug)]
pub(super) struct SortedRuns<K> {
    pub(super) files: Vec<SortedFileState<K>>,
    pub(super) exclude_emitted_upto: Vec<usize>,
    pub(super) exclude_matched: Vec<Vec<RowSet>>,
}

impl<K> Default for SortedRuns<K> {
    fn default() -> Self {
        Self {
            files: Vec::new(),
            exclude_emitted_upto: Vec::new(),
            exclude_matched: Vec::new(),
        }
    }
}

impl<K: ProbeKey> SortedRuns<K> {
    pub(super) fn candidates(
        &mut self,
        wave_runs: &[KeyRun<K>],
        keys: &SortedKeys,
    ) -> VortexResult<(Vec<ChunkProbeTask>, ProjectionBatch)> {
        let key_col = keys.key_col;
        let mask = keys.mask();
        let mut wave = ProjectionBatch::default();
        let mut encoding = WaveKeys::new(wave_runs);
        let mut tasks = Vec::new();
        for (file_idx, file_state) in self.files.iter_mut().enumerate() {
            let candidate_chunks = file_state.probe_wave(wave_runs);
            for (chunk_idx, key_indices) in candidate_chunks {
                let chunk = &file_state.chunks()[chunk_idx];
                let chunk_plan = &chunk.plan;
                let field;
                let dtype = if keys.composite_spec.is_none() {
                    field = key_col.dtype_in(chunk_plan.dtype())?;
                    &field
                } else {
                    chunk_plan.dtype()
                };
                let (key_bytes, key_count) = encoding.encode(key_indices, dtype)?;
                if key_count == 0 {
                    continue;
                }
                let projection_id = if keys.composite_spec.is_some()
                    && file_state.has_cached_composite_keys(chunk_idx)
                {
                    None
                } else {
                    let rows = RowSet::from_range(0..chunk.row_count());
                    Some(wave.bind_keys(chunk_plan, rows, &mask)?)
                };
                tasks.push(ChunkProbeTask {
                    projection_id,
                    file_idx,
                    chunk_idx,
                    key_bytes,
                    key_count,
                });
            }
        }
        Ok((tasks, wave))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn evaluate_key_tasks(
        &mut self,
        tasks: Vec<ChunkProbeTask>,
        mut wave: ReadyProjection,
        keys: SortedKeys,
        output: &ProbeOutput,
        mode: MatchMode,
        ordered: bool,
        stream_done: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<(Vec<SortedPayloadProjection>, ProjectionBatch)> {
        let mut matches = Vec::new();
        for task in tasks {
            let key_slice = KeySlice {
                data: &task.key_bytes,
                len: task.key_count,
            };
            let mut matched = if let Some(spec) = &keys.composite_spec {
                let probe_bytes = key_slice.decode_bytes()?;
                if let Some((table, eligible)) =
                    self.files[task.file_idx].cached_composite_keys(task.chunk_idx)
                {
                    probe_encoded_table(table, eligible, &probe_bytes)
                } else {
                    let pid = task
                        .projection_id
                        .ok_or_else(|| vortex_err!("missing composite key projection"))?;
                    let chunk_plan = &self.files[task.file_idx].chunks()[task.chunk_idx].plan;
                    let batch = wave.decode(pid, &keys.canonical_slots, ctx)?;
                    let columns = keys.key_columns(batch, chunk_plan, ctx)?;
                    let (table, eligible) = spec.encode_probe_columns(&columns, ctx)?;
                    let result = probe_encoded_table(&table, &eligible, &probe_bytes);
                    self.files[task.file_idx].cache_composite_keys(task.chunk_idx, table, eligible);
                    result
                }
            } else {
                let pid = task
                    .projection_id
                    .ok_or_else(|| vortex_err!("missing sorted key projection"))?;
                let chunk_plan = &self.files[task.file_idx].chunks()[task.chunk_idx].plan;
                keys.probe_chunk_plan(chunk_plan, &key_slice, &mut wave, pid, ctx)?
            };
            let chunk = &self.files[task.file_idx].chunks()[task.chunk_idx];
            if mode == MatchMode::Include {
                if let Some(rows) = &chunk.candidates {
                    matched = matched.intersect(rows);
                }
                if !chunk.preloaded_deleted.is_empty() {
                    matched = matched.difference(&chunk.preloaded_deleted);
                }
            }
            if matched.is_empty() {
                continue;
            }
            self.files[task.file_idx].record_matches(task.chunk_idx, &matched);
            match mode {
                MatchMode::Include => matches.push(MatchedChunk {
                    file_idx: task.file_idx,
                    chunk_idx: task.chunk_idx,
                    matched,
                }),
                MatchMode::Exclude => {
                    let cur = &mut self.exclude_matched[task.file_idx][task.chunk_idx];
                    *cur = cur.union(&matched);
                }
            }
        }
        // Ordered complements from overlapping runs share a single frontier at EOF.
        if mode == MatchMode::Exclude && (stream_done || !ordered || self.files.len() <= 1) {
            for file_idx in 0..self.files.len() {
                let num_zones = self.files[file_idx].num_zones();
                let seal_end = if stream_done {
                    num_zones
                } else {
                    self.files[file_idx].cursor().zone_idx.min(num_zones)
                };
                let start = self.exclude_emitted_upto[file_idx];
                if seal_end <= start {
                    continue;
                }
                for chunk_idx in start..seal_end {
                    let chunk = &self.files[file_idx].chunks()[chunk_idx];
                    let preloaded_del = &chunk.preloaded_deleted;
                    let chunk_rows = chunk.row_count();
                    let excluded = std::mem::take(&mut self.exclude_matched[file_idx][chunk_idx]);
                    let candidates = chunk
                        .candidates
                        .clone()
                        .unwrap_or_else(|| RowSet::from_range(0..chunk_rows));
                    let mut surviving = candidates.difference(&excluded);
                    if !preloaded_del.is_empty() {
                        surviving = surviving.difference(preloaded_del);
                    }
                    if surviving.is_empty() {
                        continue;
                    }
                    matches.push(MatchedChunk {
                        file_idx,
                        chunk_idx,
                        matched: surviving,
                    });
                }
                self.exclude_emitted_upto[file_idx] = seal_end;
            }
        }
        // Ordering consumes whole keys even when the projection names only a
        // nested child of a key. Share physical reads, never partial values.
        let order_keys = ordered
            && matches
                .first()
                .is_some_and(|first| matches.iter().any(|m| m.file_idx != first.file_idx));
        let key_mask = order_keys.then(|| keys.mask());
        let mut payload = ProjectionBatch::default();
        let mut projections = Vec::with_capacity(matches.len());
        for m in matches {
            let plan = &self.files[m.file_idx].chunks()[m.chunk_idx].plan;
            let separate = key_mask
                .as_ref()
                .filter(|mask| !output.covers_keys(plan, mask))
                .map(|mask| (mask, m.matched.clone()));
            let projection_id = payload.bind_output(plan, m.matched, output)?;
            let order_key = if let Some((mask, rows)) = separate {
                Some(payload.bind_keys(plan, rows, mask)?)
            } else {
                order_keys.then_some(projection_id)
            };
            projections.push(SortedPayloadProjection {
                projection_id,
                order_key,
            });
        }
        payload.reuse(wave.into_buffers());
        Ok((projections, payload))
    }
}

pub(super) struct SortedKeys {
    pub(super) key_col: FieldOrdinal,
    pub(super) composite_spec: Option<CompositeKeySpec>,
    pub(super) order: SortOrder,
    pub(super) canonical_slots: Arc<CanonicalSlots>,
}

impl SortedKeys {
    fn mask(&self) -> ColumnSelection {
        self.composite_spec.as_ref().map_or_else(
            || ColumnSelection::from_indices(vec![self.key_col]),
            CompositeKeySpec::column_selection,
        )
    }

    pub(super) fn materialize_matches<K: ProbeKey>(
        &self,
        matches: Vec<SortedPayloadProjection>,
        mut wave: ReadyProjection,
        output: &ProbeOutput,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let mut keys = Vec::with_capacity(matches.len());
        let mut batches = Vec::with_capacity(matches.len());
        for m in matches {
            let payload = wave.decode(m.projection_id, &self.canonical_slots, ctx)?;
            let key_batch = match m.order_key {
                Some(key) if key != m.projection_id => {
                    wave.decode(key, &self.canonical_slots, ctx)?
                }
                _ => payload.clone(),
            };
            keys.push(self.key_columns(key_batch, wave.plan(m.projection_id), ctx)?);
            batches.push(payload);
        }

        let indices = crate::kernel::ordered_rows::merge_positions::<K>(
            &keys,
            self.composite_spec.as_ref(),
            self.order,
            ctx,
        )?;
        let sorted = ChunkedArray::try_new(batches, output.dtype.clone())?
            .into_array()
            .take(PrimitiveArray::from_iter(indices).into_array())?
            .execute::<Canonical>(ctx)?
            .into_array();
        Ok(sorted)
    }

    fn key_columns(
        &self,
        batch: ArrayRef,
        plan: &Plan,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<ArrayRef>> {
        match &self.composite_spec {
            Some(spec) => logical_keys(batch, plan, spec.columns().iter().map(|k| k.field), ctx),
            None => logical_keys(batch, plan, [self.key_col], ctx),
        }
    }

    fn probe_values(
        &self,
        values: ArrayRef,
        keys: &KeySlice<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let nulls = SortedNullSpan {
            row_count: values.len(),
            null_count: values
                .validity()?
                .execute_mask(values.len(), ctx)?
                .false_count(),
        };
        let array = values.execute::<Canonical>(ctx)?;
        CompressedProbe::probe_array(&array, nulls, keys, self.order, ctx)
    }

    fn probe_chunk_plan(
        &self,
        plan: &Plan,
        keys: &KeySlice<'_>,
        wave: &mut ReadyProjection,
        projection_id: ProjectionId,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowSet> {
        if self.composite_spec.is_none()
            && let Some(search) = wave.search(projection_id, self.key_col)?
            && let Some(result) = search.probe(keys, &self.order)?
        {
            return Ok(result);
        }
        let batch = wave.decode(projection_id, &self.canonical_slots, ctx)?;
        let mut columns = self.key_columns(batch, plan, ctx)?;
        let values = columns
            .pop()
            .ok_or_else(|| vortex_err!("missing sorted key"))?;
        self.probe_values(values, keys, ctx)
    }
}

fn probe_encoded_table(table: &RowKeyTable, eligible: &Mask, probe_bytes: &[&[u8]]) -> RowSet {
    let n = table.len();
    let mut runs: Vec<Range<u64>> = Vec::with_capacity(probe_bytes.len());
    let mut cursor = 0usize;

    for &target_key in probe_bytes {
        if cursor >= n {
            break;
        }
        let lo =
            ZoneGallop::partition_point_from(cursor, n, |idx| table.bytes_at(idx) < target_key);
        cursor = lo;
        if lo < n && table.bytes_at(lo) == target_key {
            let hi =
                ZoneGallop::partition_point_from(lo, n, |idx| table.bytes_at(idx) == target_key);
            // Equal encodings share null and NaN status in every key column.
            if eligible.value(lo) {
                runs.push(lo as u64..hi as u64);
            }
            cursor = hi;
        }
    }
    RowSet::from_ranges(runs)
}
