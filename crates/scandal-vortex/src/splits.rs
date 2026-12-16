//! Natural chunk boundary detection and morsel window sub-splitting for Vortex `StructLayout`s.

use std::iter;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::list::List;

use scandal::format::SubtreeDemand;
use scandal::plan::{Field, FieldMask, FieldMaskOps, FieldOrdinal};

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

fn step_top_field_masks(
    root_dtype: &DType,
    field_idx: usize,
    field_masks: Option<&[FieldMask]>,
) -> Vec<FieldMask> {
    let Some(masks) = field_masks.filter(|m| !m.is_empty()) else {
        return vec![FieldMask::All];
    };
    if masks.iter().any(FieldMask::matches_all) {
        return vec![FieldMask::All];
    }
    if let DType::Struct(sf, _) = root_dtype
        && let Some(name) = sf.field_name(field_idx)
    {
        let stepped = FieldMaskOps::step(masks, &Field::Name(name.clone()));
        if !stepped.is_empty() {
            return stepped;
        }
    }
    vec![FieldMask::All]
}

fn resolve_top_split_fields(
    root_dtype: &DType,
    num_fields: usize,
    split_cols: Option<&[FieldOrdinal]>,
    field_masks: Option<&[FieldMask]>,
) -> Vec<usize> {
    if let Some(cols) = split_cols.filter(|c| !c.is_empty()) {
        return cols
            .iter()
            .take(ChunkSplits::PROJECTED_FIELDS)
            .map(|c| c.0)
            .filter(|&idx| idx < num_fields)
            .collect();
    }
    if let Some(masks) =
        field_masks.filter(|m| !m.is_empty() && !m.iter().any(FieldMask::matches_all))
    {
        let indices = FieldMaskOps::resolve_struct_indices(root_dtype, masks);
        if !indices.is_empty() {
            return indices
                .into_iter()
                .take(ChunkSplits::PROJECTED_FIELDS)
                .filter(|&idx| idx < num_fields)
                .collect();
        }
    }
    (0..num_fields.min(ChunkSplits::ALL_FIELDS)).collect()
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
        )?);
    }
    let field_masks = demand.masks;
    let top_fields = resolve_top_split_fields(layout.dtype(), num_fields, split_cols, field_masks);
    for idx in top_fields {
        if let Some(field_layout) = shared_state.get_or_try_slot(layout, idx + 1)? {
            // Flat lists answer length from their offsets. Synthetic cuts for
            // element expansion only force an otherwise unnecessary cache copy.
            if demand.lengths.contains(&FieldOrdinal(idx))
                && target_morsel_rows.is_none()
                && matches!(field_layout.dtype(), DType::List(..))
                && is_single_flat(&field_layout)?
            {
                // The end still participates in deciding which sibling cuts
                // are shared by all columns and which can be merged.
                child_splits.push(ChunkSplits {
                    boundaries: vec![full_rows],
                    soft: Vec::new(),
                });
                continue;
            }
            let sub_masks = step_top_field_masks(layout.dtype(), idx, field_masks);
            child_splits.push(collect_layout_splits_at(
                &field_layout,
                0,
                full_rows,
                &sub_masks,
                &mut expansion,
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

pub(crate) fn unwrap_aux_wrappers(layout: &LayoutRef) -> VortexResult<LayoutRef> {
    let id = layout.encoding_id();
    if (id == crate::layout_ids::zoned()
        || id == crate::layout_ids::stats()
        || id == crate::layout_ids::indexed())
        && let Some(data) = layout.slot(0)?
    {
        return unwrap_aux_wrappers(&data);
    }
    Ok(Arc::clone(layout))
}

fn is_single_flat(layout: &LayoutRef) -> VortexResult<bool> {
    let data = unwrap_aux_wrappers(layout)?;
    if let Some(chunks) = data.as_opt::<Chunked>()
        && chunks.nchildren() == 1
        && let Some(child) = data.slot(0)?
    {
        return is_single_flat(&child);
    }
    Ok(data.encoding_id() == crate::layout_ids::flat())
}

fn layout_may_have_interior_splits(layout: &LayoutRef) -> VortexResult<bool> {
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
        return match layout.slot(1)? {
            Some(codes) => layout_may_have_interior_splits(&codes),
            None => Ok(false),
        };
    }
    if id == crate::layout_ids::zoned()
        || id == crate::layout_ids::stats()
        || id == crate::layout_ids::indexed()
    {
        return match layout.slot(0)? {
            Some(data) => layout_may_have_interior_splits(&data),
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
        return match layout.slot(0)? {
            Some(data) => {
                collect_layout_splits_at(&data, base_offset, outer_rows, field_masks, expansion)
            }
            None => Ok(ChunkSplits {
                boundaries: vec![span_end],
                soft: Vec::new(),
            }),
        };
    }
    if id == crate::layout_ids::dict() {
        return match layout.slot(1)? {
            Some(codes) => collect_layout_splits_at(
                &codes,
                base_offset,
                outer_rows,
                &[FieldMask::All],
                expansion,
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
            && let Some(val_layout) = layout.slot(0)?
        {
            children.push(collect_layout_splits_at(
                &val_layout,
                base_offset,
                outer_rows,
                &[FieldMask::All],
                expansion,
            )?);
        }
        if field_masks.is_empty() || field_masks.iter().any(FieldMask::matches_all) {
            let nfields = layout
                .nslots()
                .saturating_sub(1)
                .min(ChunkSplits::PROJECTED_FIELDS);
            for idx in 0..nfields {
                if let Some(field_layout) = layout.slot(idx + 1)? {
                    children.push(collect_layout_splits_at(
                        &field_layout,
                        base_offset,
                        outer_rows,
                        &[FieldMask::All],
                        expansion,
                    )?);
                }
            }
        } else {
            let indices = FieldMaskOps::resolve_struct_indices(layout.dtype(), field_masks);
            let sf_opt = match layout.dtype() {
                DType::Struct(sf, _) => Some(sf),
                _ => None,
            };
            for idx in indices.into_iter().take(ChunkSplits::PROJECTED_FIELDS) {
                let sub_masks = sf_opt
                    .and_then(|sf| sf.field_name(idx))
                    .map(|name| FieldMaskOps::step(field_masks, &Field::Name(name.clone())))
                    .filter(|m| !m.is_empty())
                    .unwrap_or_else(|| vec![FieldMask::All]);
                if idx + 1 < layout.nslots()
                    && let Some(field_layout) = layout.slot(idx + 1)?
                {
                    children.push(collect_layout_splits_at(
                        &field_layout,
                        base_offset,
                        outer_rows,
                        &sub_masks,
                        expansion,
                    )?);
                }
            }
        }
        return Ok(ChunkSplits::combine(children, base_offset, span_end));
    }
    if let Some(chunked) = layout.as_opt::<Chunked>() {
        let nchildren = chunked.nchildren();
        let needs_child_walk = if nchildren > 0
            && let Some(first) = layout.slot(0)?
        {
            layout_may_have_interior_splits(&first)?
        } else {
            false
        };
        if !needs_child_walk && matches!(layout.dtype(), DType::List(..)) {
            expansion.opaque_list(nchildren);
        }
        let mut boundaries = Vec::with_capacity(nchildren.max(1));
        let mut soft = Vec::new();
        let mut acc = base_offset;
        for c_idx in 0..nchildren {
            let c_rows = chunked.child_row_count(c_idx);
            if needs_child_walk && let Some(child) = layout.slot(c_idx)? {
                let sub =
                    collect_layout_splits_at(&child, acc, outer_rows, field_masks, expansion)?;
                boundaries.extend(sub.boundaries);
                soft.extend(sub.soft);
            }
            acc = acc.saturating_add(c_rows);
            let pos = acc.min(outer_rows);
            if pos > base_offset {
                boundaries.push(pos);
            }
        }
        if boundaries.last().copied() != Some(span_end) {
            boundaries.push(span_end);
        }
        boundaries.sort_unstable();
        boundaries.dedup();
        soft.retain(|&p| p > base_offset && p < span_end);
        soft.sort_unstable();
        soft.dedup();
        return Ok(ChunkSplits { boundaries, soft });
    }
    if layout.is::<List>() {
        let elems_opt = layout.slot(0)?;
        let list_rows = layout.row_count().max(1);
        let fanout = expansion.list(
            list_rows,
            elems_opt.as_ref().map_or(0, |elems| elems.row_count()),
        );
        let mut boundaries = Vec::new();
        let mut soft = Vec::new();
        let mut hard_offsets = Vec::new();
        if let Some(offsets) = layout.slot(1)? {
            let off_splits = collect_layout_splits_at(
                &offsets,
                0,
                offsets.row_count(),
                &[FieldMask::All],
                &mut Expansion::default(),
            )?;
            for end in off_splits.boundaries {
                let mapped = base_offset
                    .saturating_add(end.min(list_rows))
                    .min(outer_rows);
                if mapped > base_offset {
                    boundaries.push(mapped);
                    if off_splits.soft.binary_search(&end).is_ok() && mapped < span_end {
                        soft.push(mapped);
                    } else {
                        hard_offsets.push(mapped);
                    }
                }
            }
            hard_offsets.sort_unstable();
            hard_offsets.dedup();
        }
        // When this list is in `ListRegime::Small` (fanout <= 8, e.g. `tpch-nested` 1:1
        // `List<Struct<...>>`), align outer chunk boundaries to the referenced `elements` columns'
        // natural chunk boundaries (ignoring unreferenced element fields like `l_comment`) so
        // workers never straddle element chunks or fragment into tiny sub-chunks.
        if let Some(elems) = elems_opt
            && Expansion::map_elements(list_rows, elems.row_count())
        {
            let elem_masks =
                if field_masks.is_empty() || field_masks.iter().any(FieldMask::matches_all) {
                    vec![FieldMask::All]
                } else {
                    let stepped = FieldMaskOps::step(field_masks, &Field::ElementType);
                    if stepped.is_empty() {
                        vec![FieldMask::All]
                    } else {
                        stepped
                    }
                };
            let elem_splits = collect_layout_splits_at(
                &elems,
                0,
                elems.row_count(),
                &elem_masks,
                &mut Expansion::default(),
            )?;
            for e in elem_splits.boundaries {
                let mapped = base_offset
                    .saturating_add((e / fanout).min(list_rows))
                    .min(outer_rows);
                if mapped > base_offset {
                    boundaries.push(mapped);
                    if mapped < span_end && hard_offsets.binary_search(&mapped).is_err() {
                        soft.push(mapped);
                    }
                }
            }
        }
        boundaries.push(span_end);
        boundaries.sort_unstable();
        boundaries.dedup();
        soft.retain(|&p| {
            p > base_offset && p < span_end && hard_offsets.binary_search(&p).is_err()
        });
        soft.sort_unstable();
        soft.dedup();
        return Ok(ChunkSplits { boundaries, soft });
    }
    if matches!(layout.dtype(), DType::List(..)) {
        expansion.opaque_list(1);
    }
    Ok(ChunkSplits {
        boundaries: vec![span_end],
        soft: Vec::new(),
    })
}
