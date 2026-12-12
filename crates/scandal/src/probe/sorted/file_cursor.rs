//! Persistent `FileCursor` and per-file `ZoneGallop` state for [`super::SortedProbe`] (`R9`).

use std::ops::Range;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::kernel::{KeyRun, NullsOrder, ProbeKey, SortOrder, ZoneGallop, ZoneKeySpan};
use crate::plan::{Plan, PreloadedDeletes, RowSet, RowSpan};

/// Persistent cursor tracking the current zone index and global `seek_hint` across `SortedProbe` steps.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct FileCursor {
    pub zone_idx: usize,
    pub seek_hint: u64,
}

impl FileCursor {
    /// Creates a new `FileCursor` at zone 0.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            zone_idx: 0,
            seek_hint: 0,
        }
    }
}

/// One addressable sorted chunk/zone within a `Plan`, paired with optional `[min..=max]` bounds
/// and any preloaded `Plan::Deleted` mask restricted to local `0..(row_range.end - row_range.start)`.
#[derive(Clone, Debug)]
pub struct SortedChunkPlan<K> {
    pub row_range: Range<u64>,
    pub plan: Arc<Plan>,
    pub span: Option<ZoneKeySpan<K>>,
    pub preloaded_deleted: RowSet,
}

/// Persistent per-run state combining `ZoneGallop`, `FileCursor`, and chunk plans (`R9`).
#[derive(Debug)]
pub struct SortedFileState<K> {
    chunks: Vec<SortedChunkPlan<K>>,
    dense_spans: Option<Vec<ZoneKeySpan<K>>>,
    gallop: ZoneGallop,
    cursor: FileCursor,
    total_rows: u64,
    probed_zone_flags: Vec<bool>,
}

impl<K: ProbeKey> SortedFileState<K> {
    /// Decomposes `plan` into sorted chunk plans, attaching optional `(row_range, ZoneKeySpan<K>)`s.
    pub fn from_plan(
        plan: &Arc<Plan>,
        zone_spans: Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>,
        order: SortOrder,
    ) -> VortexResult<Self> {
        let file = plan
            .row_domain()
            .span()
            .ok_or_else(|| vortex_err!("sorted probes require exact physical row counts"))?;
        let mut chunks = Vec::new();
        flatten_sorted_chunks(plan, file, None, &mut chunks)?;

        if let Some(spans) = zone_spans {
            attach_spans_to_chunks(&mut chunks, &spans, order);
        }

        let dense_spans: Option<Vec<ZoneKeySpan<K>>> =
            chunks.iter().map(|c| c.span.clone()).collect();
        let n = chunks.len();
        Ok(Self {
            chunks,
            dense_spans,
            gallop: ZoneGallop::new(),
            cursor: FileCursor::new(),
            total_rows: file.row_count(),
            probed_zone_flags: vec![false; n],
        })
    }

    /// Replaces the zone spans on this sorted file once asynchronously loaded via `IoScheduler`.
    pub fn install_zone_spans(&mut self, spans: &[(Range<u64>, ZoneKeySpan<K>)], order: SortOrder) {
        attach_spans_to_chunks(&mut self.chunks, spans, order);
        self.dense_spans = self.chunks.iter().map(|c| c.span.clone()).collect();
    }

    /// Returns `true` when every chunk in this run carries a resolved [`ZoneKeySpan`].
    #[must_use]
    pub const fn has_dense_spans(&self) -> bool {
        self.dense_spans.is_some()
    }

    /// Returns the addressable chunks of this sorted file.
    #[must_use]
    pub fn chunks(&self) -> &[SortedChunkPlan<K>] {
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
        let probed = self.probed_zone_flags.iter().filter(|&&b| b).count();
        let reached = if stream_done {
            self.chunks.len()
        } else {
            self.cursor.zone_idx.min(self.chunks.len())
        };
        let skipped = reached.saturating_sub(
            self.probed_zone_flags[..reached]
                .iter()
                .filter(|&&b| b)
                .count(),
        );
        (probed, skipped)
    }

    /// Minimum key of the next unscanned zone (if bounded), enabling build-side index seek!
    #[must_use]
    pub fn next_unscanned_min_key(&self) -> Option<&K> {
        let z = self.chunks.get(self.cursor.zone_idx)?;
        match &z.span {
            Some(ZoneKeySpan::Bounded { min, .. }) => Some(min),
            _ => None,
        }
    }

    /// Advances `seek_hint` explicitly by `delta_rows` when probing an unzoned single-leaf plan.
    pub fn advance_leaf_hint(&mut self, delta_rows: u64) {
        self.cursor.seek_hint = self
            .cursor
            .seek_hint
            .saturating_add(delta_rows)
            .min(self.total_rows);
    }

    /// Probes `wave` against zone bounds via persistent `ZoneGallop`, returning `(chunk_idx, key_indices)`
    /// pairs in ascending `chunk_idx` order. Never resets `ZoneGallop` across key batches!
    pub fn probe_wave(&mut self, wave: &[KeyRun<K>], order: SortOrder) -> Vec<(usize, Vec<usize>)> {
        self.probe_wave_with_cmp(wave, order, |a, b| a.cmp_order(b, order))
    }

    /// Probes `wave` against zone bounds using a custom comparator `cmp(zone_bound, probe_key)`
    /// (supporting leading-prefix composite `RowKey` zone bounds!).
    pub fn probe_wave_with_cmp<F>(
        &mut self,
        wave: &[KeyRun<K>],
        order: SortOrder,
        mut cmp: F,
    ) -> Vec<(usize, Vec<usize>)>
    where
        F: FnMut(&K, &K) -> std::cmp::Ordering,
    {
        if self.chunks.is_empty() || wave.is_empty() {
            return Vec::new();
        }

        let Some(spans) = &self.dense_spans else {
            // No zone-map bounds installed: every chunk may contain keys in `wave`.
            let all_k: Vec<usize> = (0..wave.len()).collect();
            self.probed_zone_flags.fill(true);
            return (0..self.chunks.len())
                .map(|c_idx| (c_idx, all_k.clone()))
                .collect();
        };

        let nulls_first = matches!(order.nulls, NullsOrder::First);
        let mut per_chunk: Vec<(usize, Vec<usize>)> = Vec::new();

        for (k_idx, run) in wave.iter().enumerate() {
            let z_range = self
                .gallop
                .probe_key(spans, &run.key, nulls_first, |a, b| cmp(a, b));
            for z_idx in z_range {
                self.probed_zone_flags[z_idx] = true;
                if let Some((last_z, keys_vec)) = per_chunk.last_mut()
                    && *last_z == z_idx
                {
                    keys_vec.push(k_idx);
                } else if let Ok(pos) = per_chunk.binary_search_by_key(&z_idx, |(z, _)| *z) {
                    per_chunk[pos].1.push(k_idx);
                } else {
                    let ins = per_chunk.partition_point(|(z, _)| *z < z_idx);
                    per_chunk.insert(ins, (z_idx, vec![k_idx]));
                }
            }
        }

        self.cursor.zone_idx = self.gallop.cursor();
        self.cursor.seek_hint = self
            .chunks
            .get(self.cursor.zone_idx)
            .map_or(self.total_rows, |c| c.row_range.start);
        per_chunk
    }
}

/// `file_span` stays in file coordinates even when a partition is pruned.
/// `visible` is local to this node and absent on the no-deletes fast path.
fn flatten_sorted_chunks<K>(
    plan: &Arc<Plan>,
    file_span: RowSpan,
    visible: Option<RowSet>,
    out: &mut Vec<SortedChunkPlan<K>>,
) -> VortexResult<()> {
    match plan.as_ref() {
        Plan::Empty { .. } => {}
        Plan::Indexed { data, .. } => {
            flatten_sorted_chunks(data, file_span, visible, out)?;
        }
        Plan::Deleted { data, deletes } => {
            let surviving = match deletes.preloaded() {
                PreloadedDeletes::Excluded(mask) => visible
                    .unwrap_or_else(|| RowSet::from_range(0..file_span.row_count()))
                    .difference(mask),
                PreloadedDeletes::Included(keep) => {
                    visible.map_or_else(|| keep.clone(), |rows| rows.intersect(keep))
                }
                PreloadedDeletes::Lazy => {
                    vortex_bail!("sorted probes require preloaded deletes")
                }
            };
            flatten_sorted_chunks(data, file_span, Some(surviving), out)?;
        }
        Plan::RowSequence(seq) => {
            for i in 0..seq.region_count() {
                let span = seq.partition_span(i)?;
                let child = seq.materialize(i, None)?;
                if child.is_proven_empty() {
                    continue;
                }
                let child_file_span = RowSpan::new(file_span.to_parent(span.rows()));
                let child_visible = visible.as_ref().map(|rows| span.local_selection(rows));
                flatten_sorted_chunks(&child, child_file_span, child_visible, out)?;
            }
        }
        _ if file_span.row_count() > 0 => {
            let preloaded_deleted = visible.map_or_else(RowSet::empty, |rows| {
                RowSet::from_range(0..file_span.row_count()).difference(&rows)
            });
            out.push(SortedChunkPlan {
                row_range: file_span.rows(),
                plan: Arc::clone(plan),
                span: None,
                preloaded_deleted,
            });
        }
        _ => {}
    }
    Ok(())
}

fn attach_spans_to_chunks<K: ProbeKey>(
    chunks: &mut [SortedChunkPlan<K>],
    spans: &[(Range<u64>, ZoneKeySpan<K>)],
    order: SortOrder,
) {
    for chunk in chunks {
        chunk.span = None;
        let start_idx = spans.partition_point(|(r, _)| r.end <= chunk.row_range.start);
        let mut merged: Option<ZoneKeySpan<K>> = None;
        let mut covered_all = chunk.row_range.start < chunk.row_range.end;
        let mut expected_pos = chunk.row_range.start;

        for (r, sp) in &spans[start_idx..] {
            if r.start >= chunk.row_range.end {
                break;
            }
            if r.start > expected_pos {
                covered_all = false;
                break;
            }
            expected_pos = expected_pos.max(r.end);
            merged = Some(match (merged, sp) {
                (None, s) => s.clone(),
                (Some(ZoneKeySpan::NullOnly), ZoneKeySpan::NullOnly) => ZoneKeySpan::NullOnly,
                (Some(ZoneKeySpan::NullOnly), ZoneKeySpan::Bounded { min, max, .. }) => {
                    ZoneKeySpan::Bounded {
                        min: min.clone(),
                        max: max.clone(),
                        has_nulls: true,
                    }
                }
                (Some(ZoneKeySpan::Bounded { min, max, .. }), ZoneKeySpan::NullOnly) => {
                    ZoneKeySpan::Bounded {
                        min,
                        max,
                        has_nulls: true,
                    }
                }
                (
                    Some(ZoneKeySpan::Bounded {
                        min: min_a,
                        max: max_a,
                        has_nulls: n_a,
                    }),
                    ZoneKeySpan::Bounded {
                        min: min_b,
                        max: max_b,
                        has_nulls: n_b,
                    },
                ) => {
                    let min = if min_b.cmp_order(&min_a, order).is_lt() {
                        min_b.clone()
                    } else {
                        min_a
                    };
                    let max = if max_b.cmp_order(&max_a, order).is_gt() {
                        max_b.clone()
                    } else {
                        max_a
                    };
                    ZoneKeySpan::Bounded {
                        min,
                        max,
                        has_nulls: n_a || *n_b,
                    }
                }
            });
        }
        if covered_all && expected_pos >= chunk.row_range.end {
            chunk.span = merged;
        }
    }
}
