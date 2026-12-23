//! Synchronous point-lookup matching, zone pruning, and projection polling for [`RandomProbe`].
use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;

use crate::kernel::SortOrder;
use crate::plan::{ColumnSelection, FieldOrdinal, RowSet};
use crate::probe::projection::{ProbeOutput, ProjectionBatch, ProjectionPoll};

use super::key_match::WaveIndex;
use super::prereqs::{Answer, PrereqOutcome, Prerequisites};
use super::{
    ChunkRequest, CompositeKey, FileEntry, KeyChunkTask, Payload, RandomProbe, RandomProbePhase,
    RandomProbeProgress,
};

#[derive(Default)]
pub(super) struct KeyCandidates {
    pub(super) tasks: Vec<KeyChunkTask>,
    pub(super) wave: ProjectionBatch,
    pub(super) zones_touched: u64,
    pub(super) zones_pruned: u64,
}

impl RandomProbe {
    pub(super) fn poll_wave(
        &mut self,
        wave: &mut ProjectionBatch,
        ctx: &mut ExecutionCtx,
        on_io: &mut impl FnMut(),
    ) -> VortexResult<Option<RandomProbeProgress>> {
        loop {
            let mut submitted = 0;
            let result = wave.poll(
                &self.cache,
                &self.io_scope,
                &mut self.io_session,
                &mut submitted,
            );
            self.stats.io_targets_fetched += submitted as u64;
            match result? {
                ProjectionPoll::Ready => return Ok(None),
                ProjectionPoll::Format(job) => {
                    on_io();
                    job.run(ctx).deliver();
                }
                ProjectionPoll::Blocked(waiter) => {
                    return Ok(Some(RandomProbeProgress::Blocked(waiter)));
                }
                ProjectionPoll::Lists(lists) => {
                    on_io();
                    let resolved = lists.resolve(ctx)?;
                    wave.resume_lists(resolved)?;
                }
            }
        }
    }

    pub(super) fn prepare(
        &mut self,
        mut cursor: Prerequisites,
        answer: Option<Answer>,
    ) -> VortexResult<()> {
        match cursor.advance(&mut self.files, answer, &self.output)? {
            PrereqOutcome::Request(request) => {
                self.phase = RandomProbePhase::Resolving {
                    cursor,
                    task: request.start(&self.io_scope),
                };
            }
            PrereqOutcome::Rows(wave_len, payload) => {
                self.stats.zones_touched += payload.chunks.len() as u64;
                self.phase = RandomProbePhase::FetchingPayload { wave_len, payload };
            }
            PrereqOutcome::Keys(wave_len, candidates) => {
                self.stats.zones_touched += candidates.zones_touched;
                self.stats.zones_pruned += candidates.zones_pruned;
                self.phase = RandomProbePhase::FetchingKeyColumns {
                    wave_len,
                    tasks: candidates.tasks,
                    wave: candidates.wave,
                };
            }
        }
        Ok(())
    }

    pub(super) fn match_rows(
        files: &[FileEntry],
        requests: &[ChunkRequest],
        columns: &ProbeOutput,
    ) -> VortexResult<Payload> {
        let mut payload = Payload::default();
        for group in requests.chunk_by(ChunkRequest::same_chunk) {
            let fi = group[0].file_idx;
            let ci = group[0].chunk_idx;
            let chunk = &files[fi].chunks[ci];
            let deleted = &chunk.resolved_deleted;
            let mut unique_rows = Vec::with_capacity(group.len());
            let mut mappings = Vec::with_capacity(group.len());
            for request in group {
                let row = request.local_row;
                if deleted.as_ref().is_some_and(|rows| rows.contains(row)) {
                    continue;
                }
                if unique_rows.last().copied() != Some(row) {
                    unique_rows.push(row);
                }
                mappings.push((row, request.request_idx));
            }
            if mappings.is_empty() {
                continue;
            }
            payload.push(
                &chunk.plan,
                RowSet::from_indices(unique_rows)?,
                mappings,
                columns,
            )?;
        }
        Ok(payload)
    }

    pub(super) fn prune_keys(
        files: &[FileEntry],
        columns: &[FieldOrdinal],
        primary_sort: Option<SortOrder>,
        keys: &Arc<[CompositeKey]>,
    ) -> VortexResult<KeyCandidates> {
        let mut result = KeyCandidates::default();
        let index = Arc::new(WaveIndex::new(keys, primary_sort));
        let mask = ColumnSelection::from_indices(columns.to_vec());
        for file in files {
            for ci in file.physical_order() {
                let chunk = &file.chunks[ci];
                let chunk_rows = chunk
                    .local_range
                    .end
                    .saturating_sub(chunk.local_range.start);
                if chunk_rows == 0 {
                    continue;
                }

                let (cands, cand_rows, pruned_z, touched_z) =
                    index.prune(chunk, chunk_rows, columns);
                result.zones_pruned += pruned_z;
                result.zones_touched += touched_z;

                if cands.is_empty() || cand_rows.is_empty() {
                    continue;
                }

                let cand_rows = match &chunk.candidates {
                    Some(rows) => cand_rows.intersect(rows),
                    None => cand_rows,
                };
                let live_cand_rows = match &chunk.resolved_deleted {
                    Some(del) => cand_rows.difference(del),
                    None => cand_rows,
                };
                if live_cand_rows.is_empty() {
                    continue;
                }

                let projection_id = result.wave.bind_keys(&chunk.plan, live_cand_rows, &mask)?;
                result.tasks.push(KeyChunkTask {
                    projection_id,
                    wave: Arc::clone(&index),
                    candidates: cands,
                });
            }
        }
        Ok(result)
    }
}
