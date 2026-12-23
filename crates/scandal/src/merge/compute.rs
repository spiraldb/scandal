//! CPU work on one admitted merge window. The unread suffixes move with
//! the key job so no cursor can advance until its selection is returned.

use std::sync::Arc;

use vortex_array::arrays::ChunkedArray;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use super::key::{ExtractedKeys, MergeKey};
use super::overlap::Overlap;
use super::page::KeyPage;
use super::plan_io::{MergeListCache, MergePlanIo};
use super::projection::MergeProjection;
use super::state::MergeStats;
use super::window::{Window, WindowPlanner};
use super::winners::MergeSelection;
use crate::kernel::{CompositeKeySpec, DuplicateKeyPolicy, SortOrder};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::ordered::OrderedWindow;
use crate::plan::{IoRequest, ReadBuffers};

/// Only counts attributable to this key window cross the compute boundary.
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

#[derive(Debug)]
pub(super) enum MergeOutput<K> {
    Window {
        planner: Box<WindowPlanner<K>>,
        window: Window<K>,
        metadata: bool,
    },
    MoreKeyReads {
        overlap: Overlap<K>,
        windows: Vec<Option<OrderedWindow>>,
        lists: MergeListCache,
        carried: ReadBuffers,
        requests: Vec<IoRequest>,
    },
    Keys {
        overlap: Option<Overlap<K>>,
        payload: Option<(MergeSelection, MergeListCache, Vec<IoRequest>)>,
        stats: KeyStats,
    },
    MorePayloadReads {
        selection: MergeSelection,
        lists: MergeListCache,
        carried: ReadBuffers,
        requests: Vec<IoRequest>,
    },
    Batch(ArrayRef),
}

pub(super) struct KeyInputs<K> {
    pub overlap: Overlap<K>,
    pub windows: Vec<Option<OrderedWindow>>,
    pub lists: MergeListCache,
    pub carried: ReadBuffers,
    pub buffers: ReadBuffers,
    pub projection: Arc<MergeProjection>,
    pub canonical_slots: Arc<CanonicalSlots>,
    pub composite_spec: Option<CompositeKeySpec>,
    pub order: SortOrder,
    pub policy: DuplicateKeyPolicy,
}

impl<K: MergeKey> KeyInputs<K> {
    pub fn resolve(mut self, ctx: &mut ExecutionCtx) -> VortexResult<MergeOutput<K>> {
        if !self.carried.is_empty() {
            self.buffers = std::mem::take(&mut self.carried).merged(self.buffers);
        }
        while self.lists.has_unresolved() {
            for (source, window) in self.windows.iter().enumerate() {
                if let Some(window) = window {
                    let mut cache = ColumnCache::new();
                    MergePlanIo::resolve_plan_lists(
                        &window.plan,
                        &window.rows,
                        &self.projection.key_mask,
                        source,
                        &mut self.lists,
                        &self.buffers,
                        &self.canonical_slots,
                        &mut cache,
                        ctx,
                    )?;
                }
            }
            self.lists.clear_unresolved();
            let mut next_reqs = Vec::new();
            for (source, window) in self.windows.iter().enumerate() {
                if let Some(window) = window {
                    MergePlanIo::collect_plan_reads_with_lists(
                        &window.plan,
                        &window.rows,
                        &self.projection.key_mask,
                        window.plan.dtype().is_nullable(),
                        source,
                        &mut self.lists,
                        &mut next_reqs,
                    )?;
                }
            }
            let missing = self
                .buffers
                .prepare_reads_in_place(next_reqs)
                .required()
                .to_vec();
            if !missing.is_empty() {
                return Ok(MergeOutput::MoreKeyReads {
                    overlap: self.overlap,
                    windows: self.windows,
                    lists: self.lists,
                    carried: self.buffers,
                    requests: missing,
                });
            }
        }
        let mut stats = KeyStats::default();
        for (source, window) in std::mem::take(&mut self.windows).into_iter().enumerate() {
            if let Some(window) = window {
                let page = self.decode_page(source, window, ctx)?;
                stats.pages += 1;
                self.overlap.install(source, page);
            }
        }
        let mut active = self.overlap;
        stats.buffered_rows = active.buffered_rows();
        let payload = if active.needs_refill() || active.exhausted() {
            None
        } else {
            let prefixes = active.take_prefix(self.policy, self.order, ctx)?;
            let selection =
                MergeSelection::select(prefixes, self.policy, self.order, &mut stats, ctx)?;
            let mut payload_lists = MergeListCache::default();
            let reads = selection.reads(&self.projection, &mut payload_lists)?;
            Some((selection, payload_lists, reads))
        };
        Ok(MergeOutput::Keys {
            overlap: (!active.exhausted()).then_some(active),
            payload,
            stats,
        })
    }

    fn decode_page(
        &self,
        source: usize,
        window: OrderedWindow,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<KeyPage<K>> {
        let run_plan = window.plan;
        let rows = &window.rows;
        let key_fids = &self.projection.keys;
        let num_key_slots = key_fids.len();
        let mut validity = None;
        let mut cache = ColumnCache::new();
        let mut col_slots: Vec<Vec<ArrayRef>> = (0..num_key_slots).map(|_| Vec::new()).collect();
        MergePlanIo::decode_projected_col_chunks(
            &run_plan,
            rows,
            key_fids,
            &self.projection.key_mask,
            source,
            &self.lists,
            &self.buffers,
            &self.canonical_slots,
            &mut cache,
            ctx,
            &mut col_slots,
        )?;
        self.projection.validate_keys(&col_slots, rows.len())?;
        // Compare logical fields, but retain the original physical children
        // for assembly under the winning struct validity.
        if run_plan.dtype().is_nullable() && run_plan.dtype().as_struct_fields_opt().is_some() {
            validity = MergePlanIo::decode_struct_validity(
                &run_plan,
                rows,
                &self.buffers,
                &self.canonical_slots,
                &mut cache,
                ctx,
            )?;
        }
        let comparison = MergePlanIo::comparison_keys(&col_slots, validity.as_ref())?;
        let keys = if let Some(spec) = &self.composite_spec {
            let mut encode_cols = Vec::with_capacity(spec.len());
            for &slot_idx in &self.projection.encoding_slots {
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
            K::extract_keys_ordered_from_chunks(chunks, self.order, ctx)?
        };

        KeyPage::new(run_plan, window.rows, col_slots, validity, keys)
    }
}
