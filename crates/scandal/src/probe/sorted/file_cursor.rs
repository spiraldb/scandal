//! Persistent `FileCursor` and per-file `ZoneGallop` state for [`super::SortedProbe`] (`R9`).

use std::ops::Range;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use crate::kernel::key_span::Endpoint;
use crate::kernel::{KeyRun, ProbeKey, RowKeyTable, SortOrder, ZoneGallop, ZoneKeySpan};
use crate::plan::{Plan, RowSet, RowSpan};

/// Physical position within a sorted run.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct FileCursor {
    pub zone_idx: usize,
    /// Advisory row position in file coordinates, before filtering or deletion.
    pub seek_row_hint: u64,
}

impl FileCursor {
    /// Creates a new `FileCursor` at zone 0.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            zone_idx: 0,
            seek_row_hint: 0,
        }
    }
}

/// One addressable sorted chunk/zone within a `Plan`, paired with optional `[min..=max]` bounds
/// and any preloaded `Plan::Deleted` mask restricted to local `0..(file_row_range.end - file_row_range.start)`.
#[derive(Clone, Debug)]
pub(crate) struct SortedChunkPlan<K> {
    pub file_row_range: Range<u64>,
    pub plan: Arc<Plan>,
    pub span: Option<ZoneKeySpan<K>>,
    pub preloaded_deleted: RowSet,
    /// Request candidates in chunk coordinates, before stored deletes.
    pub candidates: Option<RowSet>,
}

impl<K> SortedChunkPlan<K> {
    pub(super) fn row_count(&self) -> u64 {
        self.file_row_range.end - self.file_row_range.start
    }
}

/// Persistent per-run state combining `ZoneGallop`, `FileCursor`, and chunk plans (`R9`).
#[derive(Debug)]
pub struct SortedFileState<K> {
    chunks: Vec<SortedChunkPlan<K>>,
    order: SortOrder,
    null_prefix: Option<K>,
    gallop: ZoneGallop,
    cursor: FileCursor,
    total_rows: u64,
    probed_zone_flags: Vec<bool>,
    /// Cached per-chunk `(RowKeyTable, eligible Mask)` for composite-key sorted probes,
    /// built once on first wave touch and dropped monotonically in `seal_to`.
    cached_composite_keys: Vec<Option<(RowKeyTable, Mask)>>,
    probed: usize,
    skipped: usize,
}

impl<K: ProbeKey> SortedFileState<K> {
    /// Decomposes `plan` into sorted chunk plans, attaching optional `(file_row_range, ZoneKeySpan<K>)`s.
    pub(crate) fn from_plan(
        plan: &Arc<Plan>,
        zone_spans: Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>,
        order: SortOrder,
        null_prefix: Option<K>,
    ) -> VortexResult<Self> {
        let file = plan
            .row_domain()
            .exact_row_span()
            .ok_or_else(|| vortex_err!("sorted probes require exact physical row counts"))?;
        let mut chunks = Vec::new();
        flatten_sorted_chunks(plan, file, None, None, &mut chunks)?;

        let n = chunks.len();
        let mut file_state = Self {
            chunks,
            order,
            null_prefix,
            gallop: ZoneGallop::new(),
            cursor: FileCursor::new(),
            total_rows: file.row_count(),
            probed_zone_flags: vec![false; n],
            cached_composite_keys: vec![None; n],
            probed: 0,
            skipped: 0,
        };
        if let Some(spans) = zone_spans {
            file_state.install_zone_spans(&spans);
        }
        Ok(file_state)
    }

    /// Replaces the zone spans on this sorted file once asynchronously loaded via `IoScheduler`.
    pub(super) fn install_zone_spans(&mut self, spans: &[(Range<u64>, ZoneKeySpan<K>)]) {
        let order = self.order;
        if !ZoneKeySpan::valid_ranges(spans, self.total_rows, order, true) {
            return;
        }
        // Physical chunks and evidence zones are both sorted partitions,
        // but their cuts need not agree. Walk each one only once.
        let mut remaining = spans;
        for chunk in &mut self.chunks {
            chunk.span = None;
            while let Some((range, _)) = remaining.first()
                && range.end <= chunk.file_row_range.start
            {
                remaining = &remaining[1..];
            }
            let Some((first, bound)) = remaining.first() else {
                continue;
            };
            if first.start > chunk.file_row_range.start {
                continue;
            }
            let mut covered = first.end;
            let mut span = bound.clone();
            for (range, next) in &remaining[1..] {
                if covered >= chunk.file_row_range.end || range.start != covered {
                    break;
                }
                span.extend(next, order);
                covered = range.end;
            }
            if covered < chunk.file_row_range.end {
                continue;
            }
            if let Some(null) = &self.null_prefix
                && matches!(
                    span,
                    ZoneKeySpan::NullOnly
                        | ZoneKeySpan::Bounded {
                            has_nulls: true,
                            ..
                        }
                )
            {
                span.extend(
                    &ZoneKeySpan::Bounded {
                        min: null.clone(),
                        max: null.clone(),
                        has_nulls: false,
                    },
                    order,
                );
            }
            chunk.span = Some(span);
        }
    }

    /// Returns the addressable chunks of this sorted file.
    #[must_use]
    pub(crate) fn chunks(&self) -> &[SortedChunkPlan<K>] {
        &self.chunks
    }

    /// Returns the current persistent `FileCursor`.
    #[must_use]
    pub const fn cursor(&self) -> FileCursor {
        self.cursor
    }

    /// Returns the number of zones in this sorted file.
    #[must_use]
    pub fn num_zones(&self) -> usize {
        self.chunks.len()
    }

    /// Returns `(zones_probed, zones_skipped)` across all steps so far (and at stream completion).
    #[must_use]
    pub fn zone_counts(&self, stream_done: bool) -> (usize, usize) {
        let skipped = if stream_done {
            self.num_zones() - self.probed
        } else {
            self.skipped
        };
        (self.probed, skipped)
    }

    // Only the newly sealed interval can contribute additional skips.
    // Sampling a cursor while its next job is in flight must stay cheap.
    fn seal_to(&mut self, end: usize) {
        self.skipped += self.probed_zone_flags[self.cursor.zone_idx..end]
            .iter()
            .filter(|&&probed| !probed)
            .count();
        for slot in &mut self.cached_composite_keys[self.cursor.zone_idx..end] {
            *slot = None;
        }
        self.cursor.zone_idx = end;
    }

    pub(super) fn has_cached_composite_keys(&self, chunk_idx: usize) -> bool {
        self.cached_composite_keys
            .get(chunk_idx)
            .is_some_and(Option::is_some)
    }

    pub(super) fn cached_composite_keys(&self, chunk_idx: usize) -> Option<&(RowKeyTable, Mask)> {
        self.cached_composite_keys
            .get(chunk_idx)
            .and_then(Option::as_ref)
    }

    pub(super) fn cache_composite_keys(
        &mut self,
        chunk_idx: usize,
        table: RowKeyTable,
        eligible: Mask,
    ) {
        if chunk_idx >= self.cursor.zone_idx
            && let Some(slot) = self.cached_composite_keys.get_mut(chunk_idx)
        {
            *slot = Some((table, eligible));
        }
    }

    /// Minimum key of the next unscanned zone (if bounded), enabling build-side index seek!
    #[must_use]
    pub fn next_unscanned_min_key(&self) -> Option<&K> {
        let z = self.chunks.get(self.cursor.zone_idx)?;
        match z.span.as_ref()?.lower(self.order) {
            Endpoint::Key(min) => Some(min),
            Endpoint::First | Endpoint::Last => None,
        }
    }

    /// Future keys are strictly beyond this match. Counts alone cannot
    /// locate that cut in the presence of sparse rows or several chunks.
    pub(super) fn record_matches(&mut self, chunk_idx: usize, rows: &RowSet) {
        if let Some(matched) = rows.bounds() {
            let chunk = &self.chunks[chunk_idx].file_row_range;
            let end = chunk.start + matched.end;
            self.cursor.seek_row_hint = self.cursor.seek_row_hint.max(end);
            // KeyRunEncoder holds back a split run. All later waves
            // therefore start strictly after this key, even at a batch cut.
            let next = chunk_idx + usize::from(end == chunk.end);
            if next > self.gallop.cursor() {
                self.gallop = ZoneGallop::with_cursor(next);
                self.seal_to(next);
            }
        }
    }

    /// Key ranges for each candidate chunk, in physical order.
    pub(super) fn probe_wave(&mut self, wave: &[KeyRun<K>]) -> Vec<(usize, Range<usize>)> {
        let per_chunk = self.gallop.probe_wave(
            self.chunks.len(),
            |i| self.chunks[i].span.as_ref(),
            wave,
            self.order,
        );
        for (idx, _) in &per_chunk {
            if !std::mem::replace(&mut self.probed_zone_flags[*idx], true) {
                self.probed += 1;
            }
        }
        self.seal_to(self.gallop.cursor());
        let zone_start = self
            .chunks
            .get(self.cursor.zone_idx)
            .map_or(self.total_rows, |c| c.file_row_range.start);
        self.cursor.seek_row_hint = self.cursor.seek_row_hint.max(zone_start);
        per_chunk
    }
}

/// `file_span` stays in file coordinates even when a partition is pruned.
/// `visible` is local to this node and absent on the no-deletes fast path.
fn flatten_sorted_chunks<K>(
    plan: &Arc<Plan>,
    file_span: RowSpan,
    visible: Option<RowSet>,
    candidates: Option<RowSet>,
    out: &mut Vec<SortedChunkPlan<K>>,
) -> VortexResult<()> {
    match plan.as_ref() {
        Plan::Empty { .. } => {}
        Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => {
            flatten_sorted_chunks(data, file_span, visible, candidates, out)?;
        }
        Plan::Visibility {
            data,
            visibility: crate::plan::RowVisibility::Preloaded(restriction),
        } => {
            let count = restriction.validate(data)?;
            let current = candidates.unwrap_or_else(|| RowSet::from_range(0..count));
            let candidates = restriction.apply(&current);
            if !candidates.is_empty() {
                flatten_sorted_chunks(data, file_span, visible, Some(candidates), out)?;
            }
        }
        Plan::Visibility {
            data,
            visibility: crate::plan::RowVisibility::Deferred(deletes),
        } => {
            let current = visible.unwrap_or_else(|| RowSet::from_range(0..file_span.row_count()));
            let Some(surviving) = deletes.preloaded().visible(&current) else {
                vortex_bail!("sorted probes require preloaded deletes")
            };
            flatten_sorted_chunks(data, file_span, Some(surviving), candidates, out)?;
        }
        Plan::Concat(seq) => {
            let all = RowSet::from_range(0..file_span.row_count());
            for part in seq.selected(candidates.as_ref().unwrap_or(&all)) {
                let part = part?;
                let span = part.parent_row_span;
                let child = part.partition_plan(None)?;
                if child.is_proven_empty() {
                    continue;
                }
                let child_file_span =
                    RowSpan::new(file_span.range_to_parent(span.parent_row_range()));
                let child_visible = visible.as_ref().map(|rows| span.selection_to_local(rows));
                let local = candidates.as_ref().map(|_| part.local_rows);
                flatten_sorted_chunks(&child, child_file_span, child_visible, local, out)?;
            }
        }
        _ if file_span.row_count() > 0 => {
            let preloaded_deleted = visible.map_or_else(RowSet::empty, |rows| {
                RowSet::from_range(0..file_span.row_count()).difference(&rows)
            });
            out.push(SortedChunkPlan {
                file_row_range: file_span.parent_row_range(),
                plan: Arc::clone(plan),
                span: None,
                preloaded_deleted,
                candidates,
            });
        }
        _ => {}
    }
    Ok(())
}
