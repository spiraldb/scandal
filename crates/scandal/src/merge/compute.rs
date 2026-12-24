//! Synchronous CPU work on one admitted merge window.

use vortex_array::arrays::ChunkedArray;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use super::key::{ExtractedKeys, MergeKey};
use super::overlap::Overlap;
use super::page::KeyPage;
use super::plan_io::{MergeListCache, MergePlanIo};
use super::projection::MergeProjection;
use super::state::MergeStats;
use super::winners::MergeSelection;
use crate::kernel::{CompositeKeySpec, DuplicateKeyPolicy, SortOrder};
use crate::plan::ordered::OrderedWindow;
use crate::plan::{IoRequest, ReadBuffers};

/// Only counts attributable to this key window cross the merge boundary.
#[derive(Debug, Default)]
pub(super) struct KeyStats {
    pub pages: usize,
    pub buffered_rows: usize,
    pub superseded_rows: u64,
    pub combined_groups: u64,
    pub skipped_payload_runs: usize,
}

impl MergeStats {
    pub(super) fn record_keys(&mut self, window: KeyStats) {
        self.key_pages += window.pages;
        self.peak_buffered_rows = self.peak_buffered_rows.max(window.buffered_rows);
        self.superseded_rows += window.superseded_rows;
        self.combined_groups += window.combined_groups;
        self.skipped_payload_runs += window.skipped_payload_runs;
    }
}

pub(super) enum KeyResolution<K> {
    MoreReads {
        overlap: Overlap<K>,
        windows: Vec<Option<OrderedWindow>>,
        lists: MergeListCache,
        carried: ReadBuffers,
        requests: Vec<IoRequest>,
    },
    Done {
        overlap: Option<Overlap<K>>,
        payload: Option<(MergeSelection, MergeListCache, Vec<IoRequest>)>,
        stats: KeyStats,
    },
}

#[expect(clippy::too_many_arguments)]
pub(super) fn resolve_key_window<K: MergeKey>(
    mut overlap: Overlap<K>,
    mut windows: Vec<Option<OrderedWindow>>,
    mut lists: MergeListCache,
    carried: ReadBuffers,
    new_buffers: ReadBuffers,
    projection: &MergeProjection,
    composite_spec: Option<&CompositeKeySpec>,
    order: SortOrder,
    policy: DuplicateKeyPolicy,
    ctx: &mut ExecutionCtx,
) -> VortexResult<KeyResolution<K>> {
    let mut buffers = if carried.is_empty() {
        new_buffers
    } else {
        carried.merged(new_buffers)
    };
    while lists.has_unresolved() {
        let before = buffers.len();
        let mut resolved_any = false;
        if lists.has_unresolved_lists() {
            for (source, window) in windows.iter().enumerate() {
                if let Some(window) = window {
                    resolved_any |= MergePlanIo::resolve_plan_lists(
                        &window.plan,
                        &window.rows,
                        &projection.key_mask,
                        source,
                        &mut lists,
                        &buffers,
                        ctx,
                    )?;
                }
            }
        }
        lists.clear_unresolved();
        let mut next_reqs = Vec::new();
        for (source, window) in windows.iter().enumerate() {
            if let Some(window) = window {
                MergePlanIo::collect_plan_reads_with_lists(
                    &window.plan,
                    &window.rows,
                    &projection.key_mask,
                    window.plan.dtype().is_nullable(),
                    source,
                    &mut lists,
                    &buffers,
                    &mut next_reqs,
                )?;
            }
        }
        let missing = buffers
            .prepare_reads_in_place(next_reqs)
            .required()
            .to_vec();
        if !missing.is_empty() {
            return Ok(KeyResolution::MoreReads {
                overlap,
                windows,
                lists,
                carried: buffers,
                requests: missing,
            });
        }
        if !resolved_any && buffers.len() == before && lists.has_unresolved() {
            vortex_error::vortex_bail!("merge key list resolution made no progress");
        }
    }
    let mut stats = KeyStats::default();
    for (source, window) in std::mem::take(&mut windows).into_iter().enumerate() {
        if let Some(window) = window {
            let page = decode_key_page(
                source,
                window,
                projection,
                composite_spec,
                order,
                &mut lists,
                &buffers,
                ctx,
            )?;
            stats.pages += 1;
            overlap.install(source, page);
        }
    }
    stats.buffered_rows = overlap.buffered_rows();
    let payload = if overlap.needs_refill() || overlap.exhausted() {
        None
    } else {
        let prefixes = overlap.take_prefix(policy, order, ctx)?;
        let selection = MergeSelection::select(prefixes, policy, order, &mut stats, ctx)?;
        let mut payload_lists = MergeListCache::default();
        let reads = selection.reads(projection, &mut payload_lists, &ReadBuffers::empty())?;
        Some((selection, payload_lists, reads))
    };
    Ok(KeyResolution::Done {
        overlap: (!overlap.exhausted()).then_some(overlap),
        payload,
        stats,
    })
}

#[expect(clippy::too_many_arguments)]
fn decode_key_page<K: MergeKey>(
    source: usize,
    window: OrderedWindow,
    projection: &MergeProjection,
    composite_spec: Option<&CompositeKeySpec>,
    order: SortOrder,
    lists: &mut MergeListCache,
    buffers: &ReadBuffers,
    ctx: &mut ExecutionCtx,
) -> VortexResult<KeyPage<K>> {
    let run_plan = window.plan;
    let rows = &window.rows;
    let key_fids = &projection.keys;
    let mut col_slots: Vec<Vec<ArrayRef>> = (0..key_fids.len()).map(|_| Vec::new()).collect();
    let include_validity =
        run_plan.dtype().is_nullable() && run_plan.dtype().as_struct_fields_opt().is_some();
    let validity = MergePlanIo::decode_projected_col_chunks(
        &run_plan,
        rows,
        key_fids,
        &projection.key_mask,
        include_validity,
        source,
        lists,
        buffers,
        ctx,
        &mut col_slots,
    )?;
    projection.validate_keys(&col_slots, rows.len())?;
    // Compare logical fields, but retain the original physical children
    // for assembly under the winning struct validity.
    let comparison = MergePlanIo::comparison_keys(&col_slots, validity.as_ref())?;
    let keys = if let Some(spec) = composite_spec {
        let mut encode_cols = Vec::with_capacity(spec.len());
        for &slot_idx in &projection.encoding_slots {
            let chunks = &comparison[slot_idx];
            let arr = if chunks.len() == 1 {
                chunks[0].clone()
            } else {
                let dt = chunks[0].dtype().clone();
                ChunkedArray::try_new(chunks.clone(), dt)?
                    .into_array()
                    .execute::<Canonical>(ctx)?
                    .into_array()
            };
            encode_cols.push(arr);
        }
        let table = spec.encode_columns(&encode_cols, ctx)?;
        ExtractedKeys::RowEncoded(table)
    } else {
        let chunks = &comparison[0];
        K::extract_keys_ordered_from_chunks(chunks, order, ctx)?
    };

    KeyPage::new(run_plan, window.rows, col_slots, validity, keys)
}
