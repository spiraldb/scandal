//! Flat layouts: serialised arrays, one segment each.

mod cuts;

use std::sync::Arc;
use vortex_error::VortexExpect;

use scandal::plan::{
    Bound, Cell, Children, Codec, ColumnPlan, Cuts, Opening, Plan, Run, Span, Step,
};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ChunkedArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::memory::MemorySessionExt;
use vortex_array::serde::SerializedArray;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::{BufferAllocatorRef, ByteBuffer, ByteBufferMut};
use vortex_error::VortexResult;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;
use vortex_session::VortexSession;

use crate::column::child;
use crate::file::File;

/// The array of a flat layout, still encoded.
fn parse(
    file: &File,
    layout: &LayoutRef,
    bytes: ByteBuffer,
) -> VortexResult<(ArrayRef, SerializedArray)> {
    let flat = layout.as_::<Flat>();
    // A coalesced read can start before this segment. Align the segment
    // here so deserialization can borrow every constituent buffer.
    let bytes = if !bytes.is_aligned(crate::ALIGNMENT)
        && !file
            .session
            .allocator()
            .ptr_eq(BufferAllocatorRef::static_ref())
    {
        ByteBufferMut::copy_from_aligned_in(bytes, crate::ALIGNMENT, file.session.allocator())
            .freeze()
    } else {
        bytes
    };
    let bytes = BufferHandle::new_host(bytes);
    let parts = match flat.array_tree() {
        Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), bytes)?,
        None => SerializedArray::try_from(bytes)?,
    };
    let array = parts.decode(
        layout.dtype(),
        usize::try_from(layout.row_count())?,
        flat.array_ctx(),
        &file.session,
    )?;
    Ok((array, parts))
}

/// Fields and validity share the serialized segment even when a predicate
/// and its projection ask for them at different times.
pub(crate) fn structure<const R: bool>(
    file: &Arc<File>,
    layout: &LayoutRef,
) -> VortexResult<Plan<R>> {
    let span = file.segment(layout.as_::<Flat>().segment_id())?;
    let (file, block) = (Arc::clone(file), Arc::clone(layout));
    let session = file.session.clone();
    let data = Cell::read(span, move |bytes| {
        let (array, _) = parse(&file, &block, bytes.clone())?;
        Ok(Step::Ready(
            array.execute::<StructArray>(&mut file.ctx())?,
            bytes.len(),
        ))
    });
    fields(layout.row_count(), layout.dtype().clone(), data, session)
}

fn fields<const R: bool>(
    rows: u64,
    dtype: DType,
    data: Cell<StructArray>,
    session: VortexSession,
) -> VortexResult<Plan<R>> {
    let validity = dtype.is_nullable().then(|| {
        Arc::new(ColumnPlan::array(
            rows,
            DType::Bool(Nullability::NonNullable),
            data.clone(),
            |a| Ok(a.struct_validity().to_array(a.len())),
        ))
    });
    let types = dtype.as_struct_fields().clone();
    let parent = data.clone();
    let children = Children::new(move |i| {
        let ty = types
            .field_by_index(i)
            .vortex_expect("declared struct field");
        let child = if ty.is_struct() {
            let ctx = session.clone();
            let nested = Cell::read(parent.clone(), move |a| {
                let array = a
                    .unmasked_field(i)
                    .clone()
                    .execute::<StructArray>(&mut ExecutionCtx::new(ctx.clone()))?;
                Ok(Step::Ready(array, 0))
            });
            fields(rows, ty, nested, session.clone())?
        } else {
            ColumnPlan::array(rows, ty, parent.clone(), move |a| {
                Ok(a.unmasked_field(i).clone())
            })
        };
        Ok(Arc::new(child))
    });
    Ok(Plan::structure(rows, dtype, children, validity)?.holding(&data))
}

// Only flat statistics and their concatenation can become a zone
// table here. Other layouts still have a perfectly usable data child.
fn flats(layout: &LayoutRef, out: &mut Vec<LayoutRef>) -> VortexResult<bool> {
    if layout.is::<Flat>() {
        out.push(Arc::clone(layout));
    } else if layout.is::<Chunked>() {
        for i in 0..layout.nslots() {
            if !flats(&child(layout, i)?, out)? {
                return Ok(false);
            }
        }
    } else {
        return Ok(false);
    }
    Ok(true)
}

/// Statistics from all rows of a layout.
pub(crate) fn array<T: Send + Sync + 'static>(
    file: &Arc<File>,
    layout: &LayoutRef,
    make: impl Fn(ArrayRef, &mut ExecutionCtx) -> VortexResult<T> + Send + Sync + 'static,
) -> VortexResult<Option<Cell<T>>> {
    let mut blocks = vec![];
    if !flats(layout, &mut blocks)? {
        return Ok(None);
    }
    let needs = blocks
        .iter()
        .map(|block| {
            let span = file.segment(block.as_::<Flat>().segment_id())?;
            Ok(
                Cell::read(span, |bytes| Ok(Step::Ready(bytes.clone(), bytes.len())))
                    .keyed_range::<Flat>(span, 0),
            )
        })
        .collect::<VortexResult<Vec<_>>>()?;
    let (file, dtype) = (Arc::clone(file), layout.dtype().clone());
    Ok(Some(Cell::read(needs, move |inputs| {
        let mut arrays = blocks
            .iter()
            .zip(inputs)
            .map(|(block, bytes)| {
                parse(&file, block, bytes.as_ref().clone()).map(|(array, _)| array)
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let array = match arrays.len() {
            1 => arrays.swap_remove(0),
            _ => ChunkedArray::try_new(arrays, dtype.clone())?.into_array(),
        };
        // Keep dictionary encodings so predicates can search compressed values.
        let mut ctx = file.ctx();
        let weight = usize::try_from(array.nbytes()).vortex_expect("buffer fits the address space");
        Ok(Step::Ready(make(array, &mut ctx)?, weight))
    })))
}

/// Decodes the flat chunks of `layout`, or `layout` itself if it is flat.
pub(crate) struct Blocks {
    pub file: Arc<File>,
    pub layout: LayoutRef,
    pub dtype: DType,
    pub chunked: bool,
}

impl Codec for Blocks {
    type Inputs = Span;
    type Opened = (ArrayRef, Cuts);

    fn cuts(&self, part: u32, opened: Option<&Self::Opened>) -> Cuts {
        if let Some((_, cuts)) = opened {
            return *cuts;
        }
        let layout = if self.chunked {
            let Ok(block) = child(&self.layout, part as usize) else {
                return Cuts::Whole;
            };
            block
        } else {
            Arc::clone(&self.layout)
        };
        let flat = layout.as_::<Flat>();
        let Some(bytes) = flat.array_tree() else {
            return Cuts::Whole;
        };
        let Ok(tree) = SerializedArray::from_array_tree(bytes.clone()) else {
            return Cuts::Whole;
        };
        cuts::tree(&tree, flat.array_ctx())
    }

    fn dtype(&self) -> DType {
        self.dtype.clone()
    }

    fn open(&self, part: u32, data: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let block = if self.chunked {
            child(&self.layout, part as usize)?
        } else {
            Arc::clone(&self.layout)
        };
        let weight = data.len();
        let (array, tree) = parse(&self.file, &block, data.clone())?;
        let cuts = cuts::tree(&tree, block.as_::<Flat>().array_ctx());
        Ok(Step::Ready((array, cuts), weight))
    }

    fn decode(&self, run: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut arrays = vec![];
        for piece in run.iter() {
            let mut array = piece.opened.0.clone();
            if piece.rows != (0..array.len() as u64) {
                array = array
                    .slice(usize::try_from(piece.rows.start)?..usize::try_from(piece.rows.end)?)?;
            }
            if !piece.mask.all_true() {
                array = array.filter(piece.mask)?;
            }
            arrays.push(array);
        }
        let array = match &arrays[..] {
            [] => return Ok(Canonical::empty(&self.dtype).into_array()),
            [_] => arrays.swap_remove(0),
            [first, ..] => {
                let dtype = first.dtype().clone();
                ChunkedArray::try_new(arrays, dtype)?.into_array()
            }
        };
        Ok(array)
    }
}
