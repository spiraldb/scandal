//! Flat layouts: serialised arrays, one segment each.

use std::sync::Arc;

use scandal_next::plan::{Bound, Cell, Codec, Opening, Run, Span, Step};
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
fn parse(file: &File, layout: &LayoutRef, bytes: ByteBuffer) -> VortexResult<ArrayRef> {
    let (flat, bytes) = (layout.as_::<Flat>(), BufferHandle::new_host(bytes));
    let parts = match flat.array_tree() {
        Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), bytes)?,
        None => SerializedArray::try_from(bytes)?,
    };
    parts.decode(layout.dtype(), usize::try_from(layout.row_count())?, flat.array_ctx(), &file.session)
}

fn flats(layout: &LayoutRef, out: &mut Vec<LayoutRef>) -> VortexResult<()> {
    if layout.is::<Flat>() {
        out.push(Arc::clone(layout));
    } else if layout.is::<Chunked>() {
        (0..layout.nslots()).try_for_each(|chunk| flats(&child(layout, chunk)?, out))?;
    } else {
        vortex_bail!("a {} layout for statistics is not supported", layout.encoding_id());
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
    let needs = blocks.iter().map(|block| file.segment(block.as_::<Flat>().segment_id())).collect::<VortexResult<Vec<_>>>()?;
    let (file, dtype) = (Arc::clone(file), layout.dtype().clone());
    Ok(Cell::read(needs, move |inputs| {
        let mut arrays = blocks.iter().zip(inputs).map(|(block, bytes)| parse(&file, block, bytes.clone())).collect::<VortexResult<Vec<_>>>()?;
        let array = match arrays.len() {
            1 => arrays.swap_remove(0),
            _ => ChunkedArray::try_new(arrays, dtype.clone())?.into_array(),
        };
        // Whoever uses it may use it often, and what is kept should not hold on to a larger read.
        let mut ctx = file.ctx();
        let array = array.execute::<Canonical>(&mut ctx)?.into_array();
        let weight = array.nbytes() as usize;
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
    type Opened = ArrayRef;
    fn dtype(&self) -> DType { self.dtype.clone() }

    fn open(&self, part: u32, data: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let block = if self.chunked { child(&self.layout, part as usize)? } else { Arc::clone(&self.layout) };
        let weight = data.len();
        let array = parse(&self.file, &block, data.clone())?;
        Ok(Step::Ready(array, weight))
    }

    fn decode(&self, run: Run<'_, ArrayRef>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut arrays = vec![];
        for piece in run.iter() {
            let mut array = piece.opened.clone();
            if piece.rows != (0..array.len() as u64) {
                array = array.slice(piece.rows.start as usize..piece.rows.end as usize)?;
            }
            if !piece.mask.all_true() {
                array = array.filter(piece.mask.clone())?;
            }
            arrays.push(array);
        }
        let array = match &arrays[..] {
            [] => return Ok(Canonical::empty(&self.dtype).into_array()),
            [_] => arrays.swap_remove(0),
            [first, ..] => { let dtype = first.dtype().clone(); ChunkedArray::try_new(arrays, dtype)?.into_array() }
        };
        Ok(array)
    }
}
