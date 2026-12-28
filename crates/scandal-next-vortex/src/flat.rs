//! Flat layouts: serialised arrays, one segment each.

mod cuts;

use std::sync::Arc;
use vortex_error::VortexExpect;

use scandal_next::plan::{Bound, Cell, Codec, Cuts, Opening, Run, Span, Step};
use vortex_array::arrays::ChunkedArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::serde::SerializedArray;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;

use crate::column::child;
use crate::file::File;

/// The array of a flat layout, still encoded.
fn parse(
    file: &File,
    layout: &LayoutRef,
    bytes: ByteBuffer,
) -> VortexResult<(ArrayRef, SerializedArray)> {
    let (flat, bytes) = (layout.as_::<Flat>(), BufferHandle::new_host(bytes));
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

fn flats(layout: &LayoutRef, out: &mut Vec<LayoutRef>) -> VortexResult<()> {
    if layout.is::<Flat>() {
        out.push(Arc::clone(layout));
    } else if layout.is::<Chunked>() {
        (0..layout.nslots()).try_for_each(|chunk| flats(&child(layout, chunk)?, out))?;
    } else {
        vortex_bail!(
            "a {} layout for statistics is not supported",
            layout.encoding_id()
        );
    }
    Ok(())
}

/// Statistics from all rows of a layout.
pub(crate) fn array<T: Send + Sync + 'static>(
    file: &Arc<File>,
    layout: &LayoutRef,
    make: impl Fn(ArrayRef, &mut ExecutionCtx) -> VortexResult<T> + Send + Sync + 'static,
) -> VortexResult<Cell<T>> {
    let mut blocks = vec![];
    flats(layout, &mut blocks)?;
    let needs = blocks
        .iter()
        .map(|block| {
            let span = file.segment(block.as_::<Flat>().segment_id())?;
            Ok(Cell::read(span, |bytes| {
                Ok(Step::Ready(
                    ByteBuffer::copy_from(bytes.as_slice()),
                    bytes.len(),
                ))
            })
            .keyed_range::<Flat>(span, 0))
        })
        .collect::<VortexResult<Vec<_>>>()?;
    let (file, dtype) = (Arc::clone(file), layout.dtype().clone());
    Ok(Cell::read(needs, move |inputs| {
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
    }))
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
