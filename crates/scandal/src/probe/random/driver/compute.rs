//! Pure point lookup stages exchange owned selections with the driver.
//! The physical file index has no pending reads or execution resources.
use super::key_match::{KeyType, WaveIndex};
use super::prereqs::{Answer, Prerequisites, Request};
use super::{
    ChunkRequest, CompositeKey, FileEntry, KeyChunkTask, Payload, RandomProbe, RandomProbeBatch,
    RandomProbePhase, RandomProbeProgress,
};
use crate::plan::{ColumnSelection, FieldOrdinal, RowSet};
use crate::probe::projection::{ListResolution, ProjectionBatch, ProjectionPoll};
use std::mem;
use std::sync::Arc;
use vortex_error::{VortexError, VortexResult, vortex_bail};

#[derive(Default)]
pub(super) struct KeyCandidates {
    tasks: Vec<KeyChunkTask>,
    wave: ProjectionBatch,
    zones_touched: u64,
    zones_pruned: u64,
}

pub(super) enum RandomOutput {
    InvalidWave(Vec<FileEntry>, VortexError),
    Resolved(
        Vec<FileEntry>,
        Option<Vec<KeyType>>,
        VortexResult<Prerequisites>,
    ),
    Request(Vec<FileEntry>, Prerequisites, Request),
    Continue(Vec<FileEntry>, Prerequisites),
    Rows(Vec<FileEntry>, usize, Payload),
    Keys(Vec<FileEntry>, usize, KeyCandidates),
    Format(crate::plan::FormatReply),
    Lists(ListResolution),
    Matches(usize, Payload),
    Batch(RandomProbeBatch),
}

impl RandomProbe {
    pub(super) fn poll_wave(
        &mut self,
        wave: &mut ProjectionBatch,
    ) -> VortexResult<Option<RandomProbeProgress>> {
        let mut submitted = 0;
        let result = wave.poll(
            &self.cache,
            &self.io_scope,
            &mut self.io_session,
            &mut submitted,
        );
        self.stats.io_targets_fetched += submitted as u64;
        Ok(match result? {
            ProjectionPoll::Ready => None,
            ProjectionPoll::Format(job) => Some(RandomProbeProgress::Compute(
                self.compute
                    .issue(move |ctx| Ok(RandomOutput::Format(job.run(ctx)))),
            )),
            ProjectionPoll::Blocked(waiter) => Some(RandomProbeProgress::Blocked(waiter)),
            ProjectionPoll::Lists(lists) => {
                let slots = Arc::clone(&self.canonical_slots);
                Some(RandomProbeProgress::Compute(self.compute.issue(
                    move |ctx| lists.resolve(&slots, ctx).map(RandomOutput::Lists),
                )))
            }
        })
    }

    pub(super) fn resume(&mut self, output: RandomOutput) -> VortexResult<()> {
        if let RandomProbePhase::OpenFailed(error) = &self.phase {
            return Err(error.clone());
        }
        self.phase = match output {
            RandomOutput::Format(reply) => {
                reply.deliver();
                return Ok(());
            }
            RandomOutput::Lists(lists) => {
                let wave = match &mut self.phase {
                    RandomProbePhase::FetchingKeyColumns { wave, .. }
                    | RandomProbePhase::FetchingPayload {
                        payload: Payload { wave, .. },
                        ..
                    } => wave,
                    _ => vortex_bail!("missing point probe projection"),
                };
                return wave.resume_lists(lists);
            }
            RandomOutput::InvalidWave(files, error) => {
                // The input was rejected before discovery mutated the index.
                self.files = files;
                RandomProbePhase::InvalidWave(error)
            }
            RandomOutput::Resolved(files, types, cursor) => {
                self.key_types = types;
                self.files = files;
                // Discovery may have populated only a prefix of a file index.
                // Never retry through that partial state after a layout error.
                RandomProbePhase::Preparing(cursor?)
            }
            RandomOutput::Request(files, cursor, request) => {
                self.files = files;
                RandomProbePhase::Resolving {
                    cursor,
                    task: request.start(&self.io_scope),
                }
            }
            RandomOutput::Continue(files, cursor) => {
                self.files = files;
                RandomProbePhase::Preparing(cursor)
            }
            RandomOutput::Rows(files, wave_len, payload) => {
                self.files = files;
                self.stats.zones_touched += payload.chunks.len() as u64;
                RandomProbePhase::FetchingPayload { wave_len, payload }
            }
            RandomOutput::Keys(files, wave_len, candidates) => {
                self.files = files;
                self.stats.zones_touched += candidates.zones_touched;
                self.stats.zones_pruned += candidates.zones_pruned;
                RandomProbePhase::FetchingKeyColumns {
                    wave_len,
                    tasks: candidates.tasks,
                    wave: candidates.wave,
                }
            }
            RandomOutput::Matches(wave_len, payload) => {
                RandomProbePhase::FetchingPayload { wave_len, payload }
            }
            RandomOutput::Batch(batch) => {
                let found = batch.found.true_count() as u64;
                self.stats.waves_completed += 1;
                self.stats.requests_probed += batch.wave_len as u64;
                self.stats.requests_found += found;
                self.stats.requests_missing += batch.wave_len as u64 - found;
                self.stats.rows_emitted += batch.batch.len() as u64;
                RandomProbePhase::Batch(batch)
            }
        };
        Ok(())
    }

    pub(super) fn prepare(
        &mut self,
        cursor: Prerequisites,
        answer: Option<Answer>,
    ) -> RandomProbeProgress {
        let files = mem::take(&mut self.files);
        self.phase = RandomProbePhase::Computing;
        let columns = Arc::clone(&self.proj_cols);
        RandomProbeProgress::Compute(
            self.compute
                .issue(move |_| cursor.advance(files, answer, &columns)),
        )
    }

    pub(super) fn match_rows(
        files: &[FileEntry],
        requests: &[ChunkRequest],
        columns: &ColumnSelection,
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
        keys: &Arc<[CompositeKey]>,
    ) -> VortexResult<KeyCandidates> {
        let mut result = KeyCandidates::default();
        let index = WaveIndex::new(keys);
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

                let projection_id = result.wave.bind(&chunk.plan, live_cand_rows, &mask)?;
                result.tasks.push(KeyChunkTask {
                    projection_id,
                    keys: Arc::clone(keys),
                    candidates: cands,
                });
            }
        }
        Ok(result)
    }
}
