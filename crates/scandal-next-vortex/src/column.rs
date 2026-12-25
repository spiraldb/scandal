//! The layout tree of a column as a plan.

use std::sync::Arc;

use scandal_next::plan::{Cell, Children, Codec, Evidence, Leaf, Need, Plan};
use smallvec::smallvec;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::dict::Dict;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::struct_::{Struct, StructLayout};
use vortex_layout::layouts::zoned::{LegacyStats, Zoned};

use crate::file::{File, Segment};
use crate::flat::{Blocks, array};
use crate::stats;

/// What holds for all layouts below a node.
#[derive(Clone)]
pub(crate) struct Column {
    file: Arc<File>,
    /// Of the values, also below a dictionary.
    dtype: DType,
    /// The layouts hold codes of these values.
    dictionary: Option<Cell<ArrayRef>>,
}

/// The child that a layout always has.
pub(crate) fn child(layout: &LayoutRef, slot: usize) -> VortexResult<LayoutRef> {
    layout.slot(slot)?.ok_or_else(|| vortex_err!("a {} layout without child {slot}", layout.encoding_id()))
}

impl Column {
    pub fn new(file: &Arc<File>, layout: &LayoutRef) -> Self {
        Self { file: Arc::clone(file), dtype: layout.dtype().clone(), dictionary: None }
    }

    /// Of a layout that holds the values.
    pub fn plan(&self, layout: &LayoutRef) -> VortexResult<Plan> {
        if layout.is::<Zoned>() {
            let plan = self.plan(&child(layout, 0)?)?;
            let Some(zones) = stats::zones(&self.file, layout)? else { return Ok(plan) };
            return Ok(plan.with_evidence(Evidence::Zones(Arc::new(move |path| path.is_empty().then(|| zones.clone())))));
        }
        if layout.is::<Dict>() {
            let values = array(&self.file, &child(layout, 0)?, |values, _| Ok(values))?;
            let column = Self { dictionary: Some(values.clone()), ..self.clone() };
            let plan = column.codes(&child(layout, 1)?)?.holding(&values);
            return Ok(plan.with_evidence(Evidence::Values(Arc::new(move |path| path.is_empty().then(|| values.clone())))));
        }
        if layout.is::<Struct>() {
            return Self::structure(&self.file, layout);
        }
        self.stored(layout, Self::plan)
    }

    /// Of a layout that holds codes. What it says about them says nothing about the values.
    fn codes(&self, layout: &LayoutRef) -> VortexResult<Plan> {
        if layout.is::<Zoned>() { self.codes(&child(layout, 0)?) } else { self.stored(layout, Self::codes) }
    }

    /// `below` is for layouts inside of this one, which hold the same.
    fn stored(&self, layout: &LayoutRef, below: fn(&Self, &LayoutRef) -> VortexResult<Plan>) -> VortexResult<Plan> {
        if layout.is::<Flat>() {
            return self.leaf(&self.codec(layout, false), 0, layout);
        }
        if layout.is::<Chunked>() {
            return Ok(self.chunks(layout, below));
        }
        if layout.is::<LegacyStats>() {
            return below(self, &child(layout, 0)?);
        }
        vortex_bail!("a {} layout is not supported here", layout.encoding_id())
    }

    /// Of a struct layout. A field that is not supported fails when it is read.
    pub fn structure(file: &Arc<File>, layout: &LayoutRef) -> VortexResult<Plan> {
        let part = |file: &Arc<File>, layout: LayoutRef| Self::new(file, &layout).plan(&layout);
        let validity = layout.slot(0)?.map(|validity| part(file, validity)).transpose()?;
        let dtype = layout.dtype().clone();
        let names = dtype.as_struct_fields().names().clone();
        let (file, columns) = (Arc::clone(file), Arc::clone(layout));
        let fields = Children::new(move |field| {
            let plan = child(&columns, StructLayout::field_slot(field)).and_then(|layout| part(&file, layout));
            plan.map(Arc::new).map_err(|e| e.with_context(format!("Vortex column {}", names[field])))
        });
        Ok(Plan::structure(layout.row_count(), dtype, fields, validity.map(Arc::new), None))
    }

    fn chunks(&self, layout: &LayoutRef, below: fn(&Self, &LayoutRef) -> VortexResult<Plan>) -> Plan {
        let mut rows = 0;
        let typed = layout.as_::<Chunked>();
        let row_ends: Vec<_> = (0..typed.nchildren()).map(|i| { rows += typed.child_row_count(i); rows }).collect();
        let (column, codec, chunks) = (self.clone(), self.codec(layout, true), Arc::clone(layout));
        let children = Children::new(move |i| {
            let chunk = child(&chunks, i)?;
            if chunk.is::<Flat>() {
                return column.leaf(&codec, i, &chunk).map(Arc::new);
            }
            below(&column, &chunk).map(Arc::new)
        });
        Plan::concat(self.dtype.clone(), row_ends.into(), children)
    }

    /// Of a flat layout, or of all flat chunks of a layout.
    fn codec(&self, layout: &LayoutRef, chunked: bool) -> Arc<dyn Codec> {
        let coded = self.dictionary.is_some();
        Arc::new(Blocks { file: Arc::clone(&self.file), layout: Arc::clone(layout), dtype: self.dtype.clone(), chunked, coded })
    }

    fn leaf(&self, codec: &Arc<dyn Codec>, part: usize, layout: &LayoutRef) -> VortexResult<Plan> {
        if self.dtype.is_struct() {
            vortex_bail!("a struct in a flat layout is not supported");
        }
        let mut inputs = smallvec![];
        if let Segment::Away(bytes) = self.file.segment(layout.as_::<Flat>().segment_id())? {
            inputs.push(bytes);
        }
        inputs.extend(self.dictionary.as_ref().map(|values| Need::Value(values.erase())));
        let leaf = Leaf { part: u32::try_from(part)?, inputs, likely: smallvec![], codec: Arc::clone(codec) };
        Ok(Plan::leaf(layout.row_count(), self.dtype.clone(), leaf))
    }
}
