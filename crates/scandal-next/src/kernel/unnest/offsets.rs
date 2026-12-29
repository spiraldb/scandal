//! Map surviving parents to physical element spans and back to ordered runs.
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

#[derive(Clone, Debug, Default)]
pub(crate) struct UnnestOffsetsPlan {
    parent_ordinals: Arc<[u64]>,
    entries: Vec<ParentListEntry>,
    pub(crate) raw_elem_rows: RowSet,
    is_monotonic_disjoint: bool,
    pub(crate) has_any_synth_null: bool,
}
impl UnnestOffsetsPlan {
    pub(crate) fn from_entries(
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
            parent_ordinals: parent_ordinals.into(),
            entries,
            raw_elem_rows: RowSet::from_ranges(raw_runs),
            is_monotonic_disjoint,
            has_any_synth_null,
        }
    }

}
#[derive(Clone, Debug)]
pub(crate) struct UnnestFinalPlan {
    pub(crate) surviving_parent_rows: RowSet,
    pub(crate) ends_arr: ArrayRef,
    /// (Distance from list, surviving parent run) for null enclosing structs.
    pub(super) ancestor_nulls: Vec<(usize, usize)>,
    pub(crate) total_unnested_rows: usize,
    /// Present when synthesized NULL rows or non-monotonic element spans require `take` on the
    /// `K`-element decoded array (`None` means `final_elem_rows` already matches `0..N` 1-to-1!).
    pub(crate) elem_gather_indices: Option<ArrayRef>,
}

/// Reordered or overlapping views gather survivors by their rank in the
/// deduplicated physical page, preserving each logical occurrence.
pub(crate) fn build_unnest_final_plan(
    offsets_plan: &UnnestOffsetsPlan,
    final_elem_rows: RowSet,
    keep_synth_nulls: bool,
    cu: &CompiledUnnest,
) -> VortexResult<Option<UnnestFinalPlan>> {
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
        surviving_parent_rows: RowSet::from_ranges(surv_parent_runs),
        ends_arr,
        ancestor_nulls,
        total_unnested_rows,
        elem_gather_indices,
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
