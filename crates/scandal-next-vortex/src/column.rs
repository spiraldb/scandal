//! The layout tree of a column as a plan.

use std::sync::Arc;

use scandal_next::plan::{Children, Codec, ColumnPlan as Plan, Evidence};
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::dict::Dict;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::indexed::Indexed;
use vortex_layout::layouts::list::{
    ELEMENTS_CHILD_INDEX, List, OFFSETS_CHILD_INDEX, VALIDITY_CHILD_INDEX,
};
use vortex_layout::layouts::struct_::{Struct, StructLayout};
use vortex_layout::layouts::zoned::{LegacyStats, Zoned};

use crate::file::File;
use crate::flat::{self, Blocks};
use crate::stats;

/// What holds for all layouts below a node.
#[derive(Clone)]
pub(crate) struct Column {
    file: Arc<File>,
    dtype: DType,
}

/// The child that a layout always has.
pub(crate) fn child(layout: &LayoutRef, slot: usize) -> VortexResult<LayoutRef> {
    layout
        .slot(slot)?
        .ok_or_else(|| vortex_err!("a {} layout without child {slot}", layout.encoding_id()))
}

impl Column {
    pub fn new(file: &Arc<File>, layout: &LayoutRef) -> Self {
        Self {
            file: Arc::clone(file),
            dtype: layout.dtype().clone(),
        }
    }

    /// Estimate the file domain only if every chunk has a dictionary.
    /// Entries can be unused or repeated in other chunks. With required
    /// codes, a known null occupies at least one dictionary entry.
    pub fn dictionary_entries(root: &LayoutRef, field: usize, has_nulls: bool) -> Option<u64> {
        fn count(layout: &LayoutRef, field: Option<usize>, null_entry: &mut bool) -> Option<u64> {
            let slot = |i| layout.slot(i).ok().flatten();
            if layout.is::<Zoned>() || layout.is::<LegacyStats>() || layout.is::<Indexed>() {
                return count(&slot(0)?, field, null_entry);
            }
            if layout.is::<Chunked>() {
                return (0..layout.nchildren()).try_fold(0_u64, |sum, i| {
                    sum.checked_add(count(&slot(i)?, field, null_entry)?)
                });
            }
            if let Some(index) = field {
                layout.as_opt::<Struct>()?;
                return count(&slot(StructLayout::field_slot(index))?, None, null_entry);
            }
            let dict = layout.as_opt::<Dict>()?;
            if *null_entry && slot(1)?.dtype().is_nullable() {
                *null_entry = false;
            }
            Some(dict.child_row_count(0))
        }

        let mut null_entry = has_nulls;
        let entries = count(root, Some(field), &mut null_entry)?;
        entries.checked_sub(u64::from(null_entry))
    }

    /// Of a layout that holds the values.
    pub fn plan(&self, layout: &LayoutRef) -> VortexResult<Plan> {
        if layout.is::<Zoned>() {
            let plan = self.plan(&child(layout, 0)?)?;
            let Some(zones) = stats::zones(&self.file, layout)? else {
                return Ok(plan);
            };
            return Ok(plan.with_evidence(Evidence::zones(zones)));
        }
        if layout.is::<Struct>() {
            return Self::structure(&self.file, layout);
        }
        if layout.is::<Flat>() {
            return self.leaf(&self.codec(layout, false), 0, layout);
        }
        if layout.is::<Chunked>() {
            return self.chunks(layout);
        }
        if layout.is::<LegacyStats>() || layout.is::<Indexed>() {
            return self.plan(&child(layout, 0)?);
        }
        // The view layout has independent starts and lengths, unlike
        // vortex.list's shared boundaries. It is supplied by a layout plugin.
        let views = layout.encoding_id().as_str() == "vortex.listview";
        if layout.is::<Dict>() || layout.is::<List>() || views {
            let part = |slot| {
                let node = child(layout, slot)?;
                Self::new(&self.file, &node).plan(&node).map(Arc::new)
            };
            if layout.is::<Dict>() {
                return Plan::dict(part(1)?, part(0)?).map_err(|e| e.with_context("vortex.dict"));
            }
            let list = Plan::list(
                self.dtype.as_nonnullable(),
                part(OFFSETS_CHILD_INDEX)?,
                part(ELEMENTS_CHILD_INDEX)?,
                views.then(|| part(2)).transpose()?,
            )?;
            if list.rows() != layout.row_count() {
                vortex_bail!("wrong number of offsets in {}", layout.encoding_id());
            }
            return if self.dtype.is_nullable() {
                let slot = if views { 3 } else { VALIDITY_CHILD_INDEX };
                Plan::nullable(Arc::new(list), part(slot)?)
            } else {
                Ok(list)
            };
        }
        vortex_bail!("a {} layout is not supported here", layout.encoding_id())
    }

    /// Of a struct layout. A field that is not supported fails when it is read.
    pub fn structure<const R: bool>(
        file: &Arc<File>,
        layout: &LayoutRef,
    ) -> VortexResult<scandal_next::plan::Plan<R>> {
        let part = |file: &Arc<File>, layout: LayoutRef| Self::new(file, &layout).plan(&layout);
        let validity = layout
            .slot(0)?
            .map(|validity| part(file, validity))
            .transpose()?;
        let dtype = layout.dtype().clone();
        let names = dtype.as_struct_fields().names().clone();
        let (file, columns) = (Arc::clone(file), Arc::clone(layout));
        let fields = Children::new(move |field| {
            let plan = child(&columns, StructLayout::field_slot(field))
                .and_then(|layout| part(&file, layout));
            plan.map(Arc::new)
                .map_err(|e| e.with_context(format!("Vortex column {}", names[field])))
        });
        let validity = validity.map(Arc::new).or_else(|| {
            dtype
                .is_nullable()
                .then(|| scandal_next::fields::all_valid(layout.row_count()))
        });
        scandal_next::plan::Plan::structure(layout.row_count(), dtype, fields, validity)
    }

    fn ends(layout: &LayoutRef) -> Arc<[u64]> {
        let mut rows = 0;
        let typed = layout.as_::<Chunked>();
        (0..typed.nchildren())
            .map(|i| {
                rows += typed.child_row_count(i);
                rows
            })
            .collect()
    }

    /// Above the fields, chunks concatenate tables and wrappers have no column proof.
    pub fn table(file: &Arc<File>, layout: &LayoutRef) -> VortexResult<scandal_next::plan::Plan> {
        if layout.is::<Struct>() {
            return Self::structure(file, layout);
        }
        if layout.is::<Flat>() && layout.dtype().is_struct() {
            return flat::structure(file, layout);
        }
        if layout.is::<Indexed>() || layout.is::<LegacyStats>() || layout.is::<Zoned>() {
            return Self::table(file, &child(layout, 0)?);
        }
        if layout.is::<Chunked>() && layout.dtype().is_struct() {
            // Only table boundaries are needed to prove density. Columns remain lazy.
            let chunks = (0..layout.as_::<Chunked>().nchildren())
                .map(|i| Self::table(file, &child(layout, i)?).map(Arc::new))
                .collect::<VortexResult<_>>()?;
            return scandal_next::plan::Plan::concat(layout.dtype().clone(), chunks);
        }
        vortex_bail!(
            "expected a Vortex table, got {} ({})",
            layout.encoding_id(),
            layout.dtype()
        )
    }

    fn chunks(&self, layout: &LayoutRef) -> VortexResult<Plan> {
        let (column, codec, chunks) = (self.clone(), self.codec(layout, true), Arc::clone(layout));
        let children = move |i| {
            let chunk = child(&chunks, i)?;
            if chunk.is::<Flat>() {
                return column.leaf(&codec, i, &chunk).map(Arc::new);
            }
            column.plan(&chunk).map(Arc::new)
        };
        Plan::lazy(self.dtype.clone(), Self::ends(layout), children)
    }

    /// Of a flat layout, or of all flat chunks of a layout.
    fn codec(&self, layout: &LayoutRef, chunked: bool) -> Arc<Blocks> {
        Arc::new(Blocks {
            file: Arc::clone(&self.file),
            layout: Arc::clone(layout),
            dtype: self.dtype.clone(),
            chunked,
        })
    }

    fn leaf(&self, codec: &Arc<Blocks>, part: usize, layout: &LayoutRef) -> VortexResult<Plan> {
        if self.dtype.is_struct() {
            return flat::structure(&self.file, layout);
        }
        let span = self.file.segment(layout.as_::<Flat>().segment_id())?;
        Ok(Plan::leaf(
            layout.row_count(),
            codec.leaf(u32::try_from(part)?, span),
        ))
    }
}
