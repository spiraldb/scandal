//! Map surviving parents to physical element spans and back to ordered runs.
//! B carries any retained parent data across pages. Decoded batches use ().
use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BitBufferMut, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::compile::CompiledUnnest;
use crate::plan::{RowSet, UnnestSpec};

/// Per-surviving-parent list classification before element filtering.
#[derive(Clone, Debug)]
pub(crate) enum ParentListEntry {
    Drop,
    /// Distance to the first null ancestor, or zero for a null/empty list.
    SynthNull(usize),
    Span(Range<u64>),
}

impl ParentListEntry {
    pub(crate) fn new(
        span: Option<Range<u64>>,
        spec: &UnnestSpec,
        null_distance: impl FnOnce() -> usize,
    ) -> Self {
        match span {
            Some(span) if !span.is_empty() => Self::Span(span),
            Some(_) if spec.null_handling.expands_empty() => Self::SynthNull(0),
            None if spec.null_handling.preserves_nulls() => Self::SynthNull(null_distance()),
            _ => Self::Drop,
        }
    }
}

/// Resolved Wave-U1 offset/validity layout for surviving parent rows.
///
/// Supports bounded cursor pagination (`consumed_entries < entries.len()`) so high-fanout lists
/// (e.g. `1 -> 10,000,000` elements) process Wave-U2/U3 in `O(chunking.max_rows())` sub-pages
/// rather than materializing the entire morsel's unnested Cartesian output at once (`P1-1`).
#[derive(Clone, Debug, Default)]
pub(crate) struct UnnestOffsetsPlan<B> {
    pub(crate) parent_rows: RowSet,
    parent_ordinals: Arc<[u64]>,
    entries: Vec<ParentListEntry>,
    pub(crate) raw_elem_rows: RowSet,
    is_monotonic_disjoint: bool,
    pub(crate) has_any_synth_null: bool,
    /// Complete entries consumed from the traversal end of the parent list.
    consumed_entries: usize,
    /// Remaining span boundary (inclusive start forward, exclusive end in reverse).
    pub(crate) partial_span_offset: Option<u64>,
    /// Traversal direction recorded when paging out entries.
    reverse: bool,
    /// Parent-side `B` retained across unnest pages (consumed element buffers dropped).
    retained_parent_buffers: B,
}

/// First unconsumed physical parent and, for a split list, its element boundary.
/// Keep this independent of the speculative cursor advanced by take_next_page.
#[derive(Clone, Copy, Debug)]
pub(crate) struct UnnestResume {
    pub(crate) parent: u64,
    pub(crate) partial_span_offset: Option<u64>,
}

impl UnnestResume {
    pub(crate) fn remaining(self, rows: &RowSet, reverse: bool) -> RowSet {
        let range = if reverse {
            0..self.parent + 1
        } else {
            self.parent..u64::MAX
        };
        rows.intersect(&RowSet::from_range(range))
    }
}

impl<B: Default> UnnestOffsetsPlan<B> {
    pub(crate) fn resume_point(&self, reverse: bool) -> UnnestResume {
        UnnestResume {
            parent: self.parent_ordinals[self.next_index(reverse)],
            partial_span_offset: self.partial_span_offset,
        }
    }

    /// Returns `true` when all parent entries (and any split span slices) have been paged out.
    #[inline]
    pub(crate) fn is_exhausted(&self) -> bool {
        self.consumed_entries >= self.entries.len()
    }

    fn next_index(&self, reverse: bool) -> usize {
        if reverse {
            self.entries.len() - 1 - self.consumed_entries
        } else {
            self.consumed_entries
        }
    }

    /// Consume a bounded page in traversal order. Decoding always requires
    /// ascending parent ordinals. Each view retains its own element order.
    pub(crate) fn take_next_page(&mut self, max_rows: usize, reverse: bool) -> Option<Self> {
        if self.is_exhausted() {
            return None;
        }
        self.reverse = reverse;
        let budget = u64::try_from(max_rows.max(1)).unwrap_or(u64::MAX);
        if self.consumed_entries == 0 && self.partial_span_offset.is_none() {
            let synth_bound = if self.has_any_synth_null {
                u64::try_from(self.entries.len()).unwrap_or(u64::MAX)
            } else {
                0
            };
            let upper_bound = self.raw_elem_rows.len().saturating_add(synth_bound);
            if upper_bound <= budget && self.is_monotonic_disjoint {
                let mut page = std::mem::take(self);
                page.retained_parent_buffers = B::default();
                page.consumed_entries = page.entries.len();
                page.partial_span_offset = None;
                return Some(page);
            }
        }

        let mut page_ords = Vec::new();
        let mut page_entries = Vec::new();
        let mut remaining = budget;
        while remaining > 0 && !self.is_exhausted() {
            let idx = self.next_index(reverse);
            let entry = match &self.entries[idx] {
                ParentListEntry::Drop => ParentListEntry::Drop,
                ParentListEntry::SynthNull(distance) => {
                    remaining -= 1;
                    ParentListEntry::SynthNull(*distance)
                }
                ParentListEntry::Span(span) => {
                    let (slice, partial) = if reverse {
                        let end = self.partial_span_offset.unwrap_or(span.end);
                        let start = end.saturating_sub(remaining).max(span.start);
                        (start..end, (start > span.start).then_some(start))
                    } else {
                        let start = self.partial_span_offset.unwrap_or(span.start);
                        let end = start.saturating_add(remaining).min(span.end);
                        (start..end, (end < span.end).then_some(end))
                    };
                    remaining -= slice.end - slice.start;
                    self.partial_span_offset = partial;
                    ParentListEntry::Span(slice)
                }
            };
            page_ords.push(self.parent_ordinals[idx]);
            page_entries.push(entry);
            if self.partial_span_offset.is_none() {
                self.consumed_entries += 1;
            }
        }
        if reverse {
            page_ords.reverse();
            page_entries.reverse();
        }

        let mut page_parent_runs = Vec::new();
        for &parent in &page_ords {
            push_coalesced_row(&mut page_parent_runs, parent);
        }
        let mut page = Self::from_entries(
            RowSet::from_ranges(page_parent_runs),
            page_ords,
            page_entries,
        );
        page.consumed_entries = page.entries.len();
        Some(page)
    }

    /// Preserve the logical span sequence separately from its physical union.
    /// Recheck ordering on each page so a locally contiguous page avoids gathering.
    pub(crate) fn from_entries(
        parent_rows: RowSet,
        parent_ordinals: Vec<u64>,
        entries: Vec<ParentListEntry>,
    ) -> Self {
        let mut raw_runs: Vec<Range<u64>> = Vec::new();
        let mut is_monotonic_disjoint = true;
        let mut has_any_synth_null = false;
        for entry in &entries {
            match entry {
                ParentListEntry::Drop => {}
                ParentListEntry::SynthNull(_) => has_any_synth_null = true,
                ParentListEntry::Span(span) => {
                    if let Some(last) = raw_runs.last_mut() {
                        if last.end == span.start {
                            last.end = span.end;
                            continue;
                        }
                        is_monotonic_disjoint &= last.end < span.start;
                    }
                    raw_runs.push(span.clone());
                }
            }
        }
        Self {
            parent_rows,
            parent_ordinals: parent_ordinals.into(),
            entries,
            raw_elem_rows: RowSet::from_ranges(raw_runs),
            is_monotonic_disjoint,
            has_any_synth_null,
            consumed_entries: 0,
            partial_span_offset: None,
            reverse: false,
            retained_parent_buffers: B::default(),
        }
    }

    /// Physical parent rows still unconsumed across all remaining pages.
    pub(crate) fn remaining_parent_rows(&self) -> RowSet {
        let remaining = if self.reverse {
            let end = self.entries.len().saturating_sub(self.consumed_entries);
            &self.parent_ordinals[..end]
        } else {
            let start = self.consumed_entries.min(self.parent_ordinals.len());
            &self.parent_ordinals[start..]
        };
        let mut runs = Vec::new();
        for &parent in remaining {
            push_coalesced_row(&mut runs, parent);
        }
        RowSet::from_ranges(runs)
    }

    pub(crate) fn set_retained_parent_buffers(&mut self, buffers: B) {
        self.retained_parent_buffers = buffers;
    }

    pub(crate) fn take_retained_parent_buffers(&mut self) -> B {
        std::mem::take(&mut self.retained_parent_buffers)
    }
}

/// Resolved Wave-U2 surviving parent & element row mapping ready for Wave-U3 projection decode.
#[derive(Clone, Debug)]
pub(crate) struct UnnestFinalPlan<B> {
    pub(crate) orig_parent_rows: RowSet,
    pub(crate) surviving_parent_rows: RowSet,
    pub(crate) final_elem_rows: RowSet,
    pub(crate) ends_arr: ArrayRef,
    /// (Distance from list, surviving parent run) for null enclosing structs.
    pub(super) ancestor_nulls: Vec<(usize, usize)>,
    pub(crate) total_unnested_rows: usize,
    /// Present when synthesized NULL rows or non-monotonic element spans require `take` on the
    /// `K`-element decoded array (`None` means `final_elem_rows` already matches `0..N` 1-to-1!).
    pub(crate) elem_gather_indices: Option<ArrayRef>,
    /// Filtered element array decoded during Wave-U2 `element_filter` evaluation, reused in Wave-U3
    /// so filter columns (e.g. `l_discount` in TPC-H Q6) are never decoded twice.
    pub(crate) cached_filtered_elem: Option<ArrayRef>,
    /// Remaining unconsumed pages of the parent [`UnnestOffsetsPlan`] when `chunking.max_rows()`
    /// paginated a high-fanout morsel (`None` when this is the sole or final page).
    pub(crate) remaining_offsets: Option<Box<UnnestOffsetsPlan<B>>>,
}

/// Reordered or overlapping views gather survivors by their rank in the
/// deduplicated physical page, preserving each logical occurrence.
pub(crate) fn build_unnest_final_plan<B>(
    offsets_plan: &UnnestOffsetsPlan<B>,
    final_elem_rows: RowSet,
    cached_filtered_elem: Option<ArrayRef>,
    keep_synth_nulls: bool,
    cu: &CompiledUnnest,
) -> VortexResult<Option<UnnestFinalPlan<B>>> {
    let parent_ordinals = &offsets_plan.parent_ordinals;
    if parent_ordinals.len() != offsets_plan.entries.len() {
        vortex_bail!(
            "Internal error: unnest parent_ordinals len {} != entries len {}",
            parent_ordinals.len(),
            offsets_plan.entries.len()
        );
    }

    let effective_synth_null = offsets_plan.has_any_synth_null && keep_synth_nulls;
    let need_gather = !cu.masks.elem_project_masks.is_empty()
        && !final_elem_rows.is_empty()
        && (!offsets_plan.is_monotonic_disjoint || effective_synth_null);

    let mut surv_parent_runs: Vec<Range<u64>> = Vec::new();
    let mut ends_u64: Vec<u64> = Vec::with_capacity(parent_ordinals.len());
    let mut cum_rows: u64 = 0;

    let mut gather_indices: BufferMut<u64> = BufferMut::empty();
    let mut gather_valid: BitBufferMut = BitBufferMut::empty();

    let mut ancestor_nulls = Vec::new();
    // Pruning and filtering only remove physical rows. With the whole union
    // intact, each parent already supplies its exact output count.
    let ranks = (need_gather || final_elem_rows.len() != offsets_plan.raw_elem_rows.len())
        .then(|| final_elem_rows.ranks());
    for (&parent, entry) in parent_ordinals.iter().zip(&offsets_plan.entries) {
        let count = match entry {
            ParentListEntry::Drop => continue,
            ParentListEntry::SynthNull(distance) => {
                if !keep_synth_nulls {
                    continue;
                }
                if *distance != 0 {
                    ancestor_nulls.push((*distance, ends_u64.len()));
                }
                if need_gather {
                    gather_indices.push(0);
                    gather_valid.append(false);
                }
                1
            }
            ParentListEntry::Span(span) => {
                if let Some(ranks) = &ranks {
                    let start = ranks.before(span.start);
                    let end = ranks.before(span.end);
                    if need_gather {
                        gather_indices.extend(start..end);
                        if effective_synth_null {
                            gather_valid.append_n(true, (end - start) as usize);
                        }
                    }
                    end - start
                } else {
                    span.end - span.start
                }
            }
        };
        if count != 0 {
            push_coalesced_row(&mut surv_parent_runs, parent);
            cum_rows = cum_rows
                .checked_add(count)
                .ok_or_else(|| vortex_err!("UNNEST row count overflow"))?;
            ends_u64.push(cum_rows);
        }
    }

    if cum_rows == 0 {
        return Ok(None);
    }
    let total_unnested_rows = usize::try_from(cum_rows)
        .map_err(|_| vortex_err!("unnested row count {cum_rows} exceeds usize"))?;
    let ends_arr = build_ends_array(&ends_u64, cum_rows);
    let elem_gather_indices = if need_gather {
        let validity = if effective_synth_null {
            Validity::from(gather_valid.freeze())
        } else {
            Validity::NonNullable
        };
        Some(PrimitiveArray::new(gather_indices.freeze(), validity).into_array())
    } else {
        None
    };

    Ok(Some(UnnestFinalPlan {
        orig_parent_rows: offsets_plan.parent_rows.clone(),
        surviving_parent_rows: RowSet::from_ranges(surv_parent_runs),
        final_elem_rows,
        ends_arr,
        ancestor_nulls,
        total_unnested_rows,
        elem_gather_indices,
        cached_filtered_elem,
        remaining_offsets: None,
    }))
}

#[inline]
fn push_coalesced_row(runs: &mut Vec<Range<u64>>, row: u64) {
    if let Some(last) = runs.last_mut()
        && last.end == row
    {
        last.end = row + 1;
    } else {
        runs.push(row..(row + 1));
    }
}

pub(super) fn build_ends_array(ends_u64: &[u64], last_end: u64) -> ArrayRef {
    if last_end <= u64::try_from(i32::MAX).unwrap_or(u64::MAX) {
        let mut buf = BufferMut::<u32>::with_capacity(ends_u64.len());
        buf.extend(ends_u64.iter().map(|&e| e as u32));
        PrimitiveArray::new(buf.freeze(), Validity::NonNullable).into_array()
    } else {
        let mut buf = BufferMut::<u64>::with_capacity(ends_u64.len());
        buf.extend_from_slice(ends_u64);
        PrimitiveArray::new(buf.freeze(), Validity::NonNullable).into_array()
    }
}
