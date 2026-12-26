//! One level of lists over plain values, as their offsets and their elements.
//!
//! The levels of a page say where each list begins and which lists are null, and they are
//! decoded without the values. So the plan of a window is packed: its cell decodes the levels
//! and gives the lists with offsets and validity that are already there, and elements that are
//! decoded only when somebody asks for them. The bytes are the same for both, a cell that the
//! window holds.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_schema::{DataType, FieldRef};
use bytes::Bytes;
use parquet::column::page::Page;
use scandal::kernel::RowSet;
use scandal_next::plan::{Buffer, Cell, ColumnPlan as Plan, Span, Step};
use scandal_parquet::pages::SparseChunkReader;
use scandal_parquet::shredded_pack::{import_arrow_to_vortex, nested_pages};
use vortex_array::IntoArray;
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{Pack, Window, descend};
use crate::levels::{Carry, Layer, Node, Path};

/// The bytes of a window: its pages and what they share, by where they are in the file.
type Slices = Vec<(Range<u64>, Bytes)>;

impl Pack {
    /// The field of an element and its type, if the column is lists of values that are neither
    /// lists nor structs and its levels are those of one list.
    pub(super) fn element(&self) -> Option<(&FieldRef, &DType)> {
        let (DataType::List(child), DType::List(element, _), [leaf]) = (self.field.data_type(), &self.dtype, self.leaves.as_slice()) else { return None };
        let column = self.footer.metadata.row_group(self.group).column(*leaf).column_descr();
        let defined = i16::from(self.field.is_nullable()) + 1 + i16::from(child.is_nullable());
        (!child.data_type().is_nested() && column.max_rep_level() == 1 && column.max_def_level() == defined).then_some((child, element))
    }
}

impl Window {
    /// The lists of the window as a packed plan.
    pub(super) fn apart(self, inputs: Vec<Buffer<Cell<Bytes>>>, ranges: Vec<Range<u64>>) -> Plan {
        let (rows, dtype) = (self.rows.end - self.rows.start, self.pack.dtype.clone());
        let bytes: Cell<Slices> = Cell::read(inputs, move |inputs| {
            let slices: Slices = ranges.iter().cloned().zip(inputs.map(|input| match input {
                Buffer::Read(bytes) => bytes.clone().into_bytes(),
                Buffer::Shared(bytes) => Bytes::clone(&bytes),
            })).collect();
            let weight = slices.iter().map(|(_, bytes)| bytes.len()).sum();
            Ok(Step::Ready(slices, weight))
        });
        let (window, shared) = (Arc::new(self), bytes.clone());
        let lists = Cell::read(bytes.clone(), move |slices| {
            let levels = window.levels(&slices)?;
            let weight = levels.offsets.len() * size_of::<u64>() + levels.valid.len();
            Ok(Step::Ready(Arc::new(window.lists(levels, shared.clone())?), weight))
        });
        Plan::packed(rows, dtype, lists).holding(&bytes)
    }

    /// Where each list begins and which are null, from the levels of every page.
    fn levels(&self, slices: &Slices) -> VortexResult<Layer> {
        let (pack, rows) = (&self.pack, self.rows.end - self.rows.start);
        let Some((child, _)) = pack.element() else { return Err(vortex_err!("no lists of plain values")) };
        let path = Path::new(&[Node::List(pack.field.is_nullable()), Node::Leaf(child.is_nullable())]).map_err(|e| vortex_err!("{e}"))?;
        let reader = Arc::new(SparseChunkReader::from_slices(pack.footer.len, slices)?);
        let mut chunks = nested_pages(reader, pack.footer.metadata.clone(), pack.group, pack.leaves[0], self.indexes.first(), self.rows.clone())
            .map_err(|e| vortex_err!("{e}"))?;
        let mut pages = chunks.next().transpose().map_err(|e| vortex_err!("{e}"))?.ok_or_else(|| vortex_err!("no pages of a nested Parquet column"))?;
        // Rows count from the first of the window, which begins a list.
        let (keep, mut carry, mut lists) = (RowSet::from_range(0..rows), Carry::default(), None::<Layer>);
        while let Some(page) = pages.get_next_page().map_err(|e| vortex_err!("{e}"))? {
            if matches!(page, Page::DictionaryPage { .. }) { continue }
            let piece = path.decode(&page, carry, &keep).map_err(|e| vortex_err!("Parquet levels: {e}"))?;
            carry = piece.carry;
            let layer = piece.layers.into_iter().next().ok_or_else(|| vortex_err!("levels without a list"))?;
            match &mut lists {
                Some(lists) => lists.append(layer),
                None => lists = Some(layer),
            }
        }
        let lists = lists.unwrap_or(Layer { valid: vec![], offsets: vec![0] });
        vortex_ensure!(carry.next_row() == rows && lists.valid.len() as u64 == rows && lists.offsets.len() as u64 == rows + 1,
            "nested Parquet pages disagree with parent rows {:?}", self.rows);
        Ok(lists)
    }

    /// The lists as a plan: offsets and validity as they were decoded, and the elements as a
    /// leaf over the same bytes.
    fn lists(self: &Arc<Self>, levels: Layer, bytes: Cell<Slices>) -> VortexResult<Plan> {
        let (pack, rows) = (&self.pack, self.rows.end - self.rows.start);
        let Some((_, element)) = pack.element() else { return Err(vortex_err!("no lists of plain values")) };
        let count = levels.offsets.last().copied().unwrap_or(0);
        let offsets = PrimitiveArray::from_iter(levels.offsets).into_array();
        let offsets = Plan::array(rows + 1, DType::Primitive(PType::U64, Nullability::NonNullable), Vec::<Span>::new(), move |_| Ok(offsets.clone()));
        let window = Arc::clone(self);
        let elements = Plan::array(count, element.clone(), bytes, move |slices| window.elements(&slices, count));
        let lists = Plan::list(pack.dtype.as_nonnullable(), Arc::new(offsets), Arc::new(elements), None)?;
        if !pack.dtype.is_nullable() { return Ok(lists) }
        let valid = BoolArray::from_iter(levels.valid).into_array();
        let valid = Plan::array(rows, DType::Bool(Nullability::NonNullable), Vec::<Span>::new(), move |_| Ok(valid.clone()));
        Plan::nullable(Arc::new(lists), Arc::new(valid))
    }

    /// The elements of every list of the window, decoded with the values.
    fn elements(&self, slices: &Slices, count: u64) -> VortexResult<vortex_array::ArrayRef> {
        let Some((child, element)) = self.pack.element() else { return Err(vortex_err!("no lists of plain values")) };
        let batch = self.decode(slices.iter().cloned())?;
        let lists = descend(&batch, self.pack.depth).as_list_opt::<i32>().ok_or_else(|| vortex_err!("Parquet lists were decoded as {}", batch.schema()))?;
        let values = lists.values();
        // A window is decoded from its first list on, so the values are those of its lists.
        vortex_ensure!(lists.value_offsets().first() == Some(&0) && values.len() as u64 == count, "the values of Parquet lists are not the {count} that their levels count");
        import_arrow_to_vortex(Arc::clone(values), child, element, &self.pack.footer.session)
    }
}
