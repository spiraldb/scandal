//! Natural chunk boundary detection and morsel window sub-splitting for Vortex `StructLayout`s.

use std::iter;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::list::List;

use scandal::format::{SplitFields, SubtreeDemand};
use scandal::plan::{FieldMask, FieldOrdinal};

use crate::registry::VortexSharedState;
use scandal::kernel::morsel::{ChunkSplits, Expansion};

/// Returns sorted natural row boundaries `[0, w0.end, ..., full_rows]` for `layout` using the
/// same column inspection logic as [`crate::StructLowerer`], enabling host splitters (e.g. DataFusion
/// `VortexOpener`) to align byte-range partitions to exact chunk boundaries without creating a
/// V1 `LayoutReader`.
pub fn natural_chunk_boundaries(
    layout: &LayoutRef,
    split_cols: Option<&[FieldOrdinal]>,
    shared_state: &VortexSharedState,
) -> VortexResult<Arc<[u64]>> {
    natural_chunk_boundaries_with_masks(layout, split_cols, None, shared_state)
}

/// Returns sorted natural row boundaries `[0, w0.end, ..., full_rows]` for `layout`, narrowing
/// nested `Struct` and `List::elements` inspection to `field_masks` when provided.
pub fn natural_chunk_boundaries_with_masks(
    layout: &LayoutRef,
    split_cols: Option<&[FieldOrdinal]>,
    field_masks: Option<&[FieldMask]>,
    shared_state: &VortexSharedState,
) -> VortexResult<Arc<[u64]>> {
    SplitDemand::from(field_masks).boundaries(layout, split_cols, shared_state)
}

/// The same field masks can refer to the list itself or just its length.
/// Cache the sizing decision along with the masks.
#[derive(Default)]
pub(crate) struct SplitDemand<'a> {
    pub masks: Option<&'a [FieldMask]>,
    pub lengths: Vec<FieldOrdinal>,
}

impl<'a> From<Option<&'a [FieldMask]>> for SplitDemand<'a> {
    fn from(masks: Option<&'a [FieldMask]>) -> Self {
        Self {
            masks,
            lengths: Vec::new(),
        }
    }
}

impl<'a> SplitDemand<'a> {
    pub fn new(demand: Option<&'a SubtreeDemand>, dtype: &DType) -> Self {
        let Some(demand) = demand else {
            return Self::default();
        };
        Self {
            masks: Some(demand.field_masks()),
            lengths: demand.length_only_fields(dtype),
        }
    }

    pub fn windows(
        &self,
        layout: &LayoutRef,
        split_cols: Option<&[FieldOrdinal]>,
        target: Option<u64>,
        shared_state: &VortexSharedState,
    ) -> VortexResult<Arc<[Range<u64>]>> {
        shared_state.get_or_try_morsel_windows(layout, split_cols, self, target, || {
            compute_split_windows(layout, target, split_cols, self, shared_state)
        })
    }

    pub fn boundaries(
        &self,
        layout: &LayoutRef,
        split_cols: Option<&[FieldOrdinal]>,
        shared_state: &VortexSharedState,
    ) -> VortexResult<Arc<[u64]>> {
        let windows = self.windows(layout, split_cols, None, shared_state)?;
        let mut bounds = Vec::with_capacity(windows.len() + 1);
        bounds.push(0);
        for w in windows.iter() {
            if w.end > *bounds.last().unwrap_or(&0) {
                bounds.push(w.end);
            }
        }
        Ok(Arc::from(bounds))
    }
}

pub(crate) fn compute_split_windows(
    layout: &LayoutRef,
    target_morsel_rows: Option<u64>,
    split_cols: Option<&[FieldOrdinal]>,
    demand: &SplitDemand<'_>,
    shared_state: &VortexSharedState,
) -> VortexResult<Vec<Range<u64>>> {
    let full_rows = layout.row_count();
    if full_rows == 0 || target_morsel_rows == Some(0) {
        return Ok(iter::once(0..full_rows).collect());
    }
    let num_fields = layout.nslots().saturating_sub(1);
    let mut expansion = Expansion::default();
    let mut child_splits = Vec::new();
    if layout.dtype().is_nullable()
        && let Some(validity_layout) = shared_state.get_or_try_slot(layout, 0)?
    {
        child_splits.push(collect_layout_splits_at(
            &validity_layout,
            0,
            full_rows,
            &[FieldMask::All],
            &mut expansion,
            shared_state,
        )?);
    }
    let fields = SplitFields::new(layout.dtype(), demand.masks.unwrap_or_default());
    for idx in fields.root(num_fields, split_cols) {
        if let Some(field_layout) = shared_state.get_or_try_slot(layout, idx + 1)? {
            // Flat lists answer length from their offsets. Synthetic cuts for
            // element expansion only force an otherwise unnecessary cache copy.
            if demand.lengths.contains(&FieldOrdinal(idx))
                && target_morsel_rows.is_none()
                && matches!(field_layout.dtype(), DType::List(..))
                && is_single_flat(&field_layout, Some(shared_state))?
            {
                // The end still participates in deciding which sibling cuts
                // are shared by all columns and which can be merged.
                child_splits.push(ChunkSplits {
                    boundaries: vec![full_rows],
                    soft: Vec::new(),
                });
                continue;
            }
            let sub_masks = fields.field(idx);
            child_splits.push(collect_layout_splits_at(
                &field_layout,
                0,
                full_rows,
                &sub_masks,
                &mut expansion,
                shared_state,
            )?);
        }
    }

    let combined = ChunkSplits::combine(child_splits, 0, full_rows);
    Ok(combined.windows(
        full_rows,
        expansion,
        target_morsel_rows,
        shared_state.max_morsel_rows(),
        shared_state.expected_workers(),
    ))
}

fn slot_cached(
    layout: &LayoutRef,
    idx: usize,
    shared_state: Option<&VortexSharedState>,
) -> VortexResult<Option<LayoutRef>> {
    match shared_state {
        Some(state) => state.get_or_try_slot(layout, idx),
        None => layout.slot(idx),
    }
}

#[cfg(feature = "merge")]
pub(crate) fn unwrap_aux_wrappers(layout: &LayoutRef) -> VortexResult<LayoutRef> {
    unwrap_aux_wrappers_cached(layout, None)
}

pub(crate) fn unwrap_aux_wrappers_cached(
    layout: &LayoutRef,
    shared_state: Option<&VortexSharedState>,
) -> VortexResult<LayoutRef> {
    let id = layout.encoding_id();
    if (id == crate::layout_ids::zoned()
        || id == crate::layout_ids::stats()
        || id == crate::layout_ids::indexed())
        && let Some(data) = slot_cached(layout, 0, shared_state)?
    {
        return unwrap_aux_wrappers_cached(&data, shared_state);
    }
    Ok(Arc::clone(layout))
}

pub(crate) fn is_single_flat(
    layout: &LayoutRef,
    shared_state: Option<&VortexSharedState>,
) -> VortexResult<bool> {
    let data = unwrap_aux_wrappers_cached(layout, shared_state)?;
    if let Some(chunks) = data.as_opt::<Chunked>()
        && chunks.nchildren() == 1
        && let Some(child) = slot_cached(&data, 0, shared_state)?
    {
        return is_single_flat(&child, shared_state);
    }
    Ok(data.encoding_id() == crate::layout_ids::flat())
}

fn layout_may_have_interior_splits(
    layout: &LayoutRef,
    shared_state: &VortexSharedState,
) -> VortexResult<bool> {
    let id = layout.encoding_id();
    if id == crate::layout_ids::flat() {
        return Ok(false);
    }
    if id == crate::layout_ids::chunked()
        || id == crate::layout_ids::struct_()
        || layout.is::<List>()
    {
        return Ok(true);
    }
    if id == crate::layout_ids::dict() {
        return match shared_state.get_or_try_slot(layout, 1)? {
            Some(codes) => layout_may_have_interior_splits(&codes, shared_state),
            None => Ok(false),
        };
    }
    if id == crate::layout_ids::zoned()
        || id == crate::layout_ids::stats()
        || id == crate::layout_ids::indexed()
    {
        return match shared_state.get_or_try_slot(layout, 0)? {
            Some(data) => layout_may_have_interior_splits(&data, shared_state),
            None => Ok(false),
        };
    }
    Ok(false)
}

fn collect_layout_splits_at(
    layout: &LayoutRef,
    base_offset: u64,
    outer_rows: u64,
    field_masks: &[FieldMask],
    expansion: &mut Expansion,
    shared_state: &VortexSharedState,
) -> VortexResult<ChunkSplits> {
    let span_end = base_offset
        .saturating_add(layout.row_count())
        .min(outer_rows);
    if span_end <= base_offset {
        return Ok(ChunkSplits::default());
    }
    let id = layout.encoding_id();
    if id == crate::layout_ids::zoned()
        || id == crate::layout_ids::stats()
        || id == crate::layout_ids::indexed()
    {
        return match shared_state.get_or_try_slot(layout, 0)? {
            Some(data) => collect_layout_splits_at(
                &data,
                base_offset,
                outer_rows,
                field_masks,
                expansion,
                shared_state,
            ),
            None => Ok(ChunkSplits {
                boundaries: vec![span_end],
                soft: Vec::new(),
            }),
        };
    }
    if id == crate::layout_ids::dict() {
        return match shared_state.get_or_try_slot(layout, 1)? {
            Some(codes) => collect_layout_splits_at(
                &codes,
                base_offset,
                outer_rows,
                &[FieldMask::All],
                expansion,
                shared_state,
            ),
            None => Ok(ChunkSplits {
                boundaries: vec![span_end],
                soft: Vec::new(),
            }),
        };
    }
    if id == crate::layout_ids::struct_() {
        let mut children = Vec::new();
        if layout.dtype().is_nullable()
            && let Some(val_layout) = shared_state.get_or_try_slot(layout, 0)?
        {
            children.push(collect_layout_splits_at(
                &val_layout,
                base_offset,
                outer_rows,
                &[FieldMask::All],
                expansion,
                shared_state,
            )?);
        }
        let fields = SplitFields::new(layout.dtype(), field_masks);
        for idx in fields.nested(layout.nslots().saturating_sub(1)) {
            if let Some(field_layout) = shared_state.get_or_try_slot(layout, idx + 1)? {
                children.push(collect_layout_splits_at(
                    &field_layout,
                    base_offset,
                    outer_rows,
                    &fields.field(idx),
                    expansion,
                    shared_state,
                )?);
            }
        }
        return Ok(ChunkSplits::combine(children, base_offset, span_end));
    }
    if let Some(chunked) = layout.as_opt::<Chunked>() {
        let nchildren = chunked.nchildren();
        let needs_child_walk = if nchildren > 0
            && let Some(first) = shared_state.get_or_try_slot(layout, 0)?
        {
            layout_may_have_interior_splits(&first, shared_state)?
        } else {
            false
        };
        let sizes = (0..nchildren).map(|idx| chunked.child_row_count(idx));
        if !needs_child_walk {
            if matches!(layout.dtype(), DType::List(..)) {
                expansion.opaque_list(nchildren);
            }
            return Ok(ChunkSplits::flat_chunks(base_offset..span_end, sizes));
        }
        return ChunkSplits::try_chunks(base_offset..span_end, sizes, |idx, span| {
            if let Some(child) = shared_state.get_or_try_slot(layout, idx)? {
                return collect_layout_splits_at(
                    &child,
                    span.start,
                    span.end,
                    field_masks,
                    expansion,
                    shared_state,
                );
            }
            Ok(ChunkSplits::default())
        });
    }
    if layout.is::<List>() {
        let elements = shared_state.get_or_try_slot(layout, 0)?;
        let offsets = match shared_state.get_or_try_slot(layout, 1)? {
            Some(offsets) => collect_layout_splits_at(
                &offsets,
                0,
                offsets.row_count(),
                &[FieldMask::All],
                &mut Expansion::default(),
                shared_state,
            )?,
            None => ChunkSplits::default(),
        };
        return expansion.try_list_splits(
            base_offset..span_end,
            layout.row_count(),
            elements.as_ref().map_or(0, |elements| elements.row_count()),
            offsets,
            || {
                let Some(elements) = elements else {
                    return Ok(ChunkSplits::default());
                };
                let fields = SplitFields::new(layout.dtype(), field_masks);
                collect_layout_splits_at(
                    &elements,
                    0,
                    elements.row_count(),
                    &fields.elements(),
                    &mut Expansion::default(),
                    shared_state,
                )
            },
        );
    }
    if matches!(layout.dtype(), DType::List(..)) {
        expansion.opaque_list(1);
    }
    Ok(ChunkSplits {
        boundaries: vec![span_end],
        soft: Vec::new(),
    })
}
