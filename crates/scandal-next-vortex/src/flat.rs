//! Flat layouts: serialised arrays, one segment each.

use std::sync::Arc;

use scandal_next::plan::{Cell, Codec, Inputs, Opened, Piece, Step};
use vortex_array::arrays::{ChunkedArray, DictArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::serde::SerializedArray;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexExpect, VortexResult, vortex_bail};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;

use crate::column::child;
use crate::file::{File, Segment};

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
        vortex_bail!("a {} layout for dictionary values or statistics is not supported", layout.encoding_id());
    }
    Ok(())
}

/// A shared value made from all rows of a layout, such as a dictionary or statistics.
pub(crate) fn array<T: Send + Sync + 'static>(
    file: &Arc<File>,
    layout: &LayoutRef,
    make: impl Fn(ArrayRef, &mut ExecutionCtx) -> VortexResult<T> + Send + Sync + 'static,
) -> VortexResult<Cell<T>> {
    let (mut blocks, mut needs) = (vec![], vec![]);
    flats(layout, &mut blocks)?;
    for block in &blocks {
        if let Segment::Away(need) = file.segment(block.as_::<Flat>().segment_id())? {
            needs.push(need);
        }
    }
    let (file, dtype) = (Arc::clone(file), layout.dtype().clone());
    Ok(Cell::new(needs, move |inputs| {
        let (mut arrays, mut next) = (vec![], 0);
        for block in &blocks {
            let bytes = match file.segment(block.as_::<Flat>().segment_id())? {
                Segment::Here(bytes) => bytes,
                Segment::Away(_) => { next += 1; inputs.bytes(next - 1).clone() }
            };
            arrays.push(parse(&file, block, bytes)?);
        }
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
    /// Of the values, not of the codes.
    pub dtype: DType,
    pub chunked: bool,
    /// The last input is a dictionary.
    pub coded: bool,
}

/// An encoded array, and the values if it holds codes. The encodings give access to any row, so
/// nothing is decompressed until a batch says which rows it wants.
struct Block { array: ArrayRef, values: Option<Arc<ArrayRef>> }

impl Codec for Blocks {
    fn open(&self, part: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let block = if self.chunked { child(&self.layout, part as usize)? } else { Arc::clone(&self.layout) };
        let bytes = match self.file.segment(block.as_::<Flat>().segment_id())? {
            Segment::Here(bytes) => bytes,
            Segment::Away(_) => inputs.bytes(0).clone(),
        };
        let weight = bytes.len();
        let array = parse(&self.file, &block, bytes)?;
        let values = self.coded.then(|| inputs.value::<ArrayRef>(inputs.len() - 1));
        Ok(Step::Ready(Arc::new(Block { array, values }), weight))
    }

    fn decode(&self, run: &[Piece], ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let (mut arrays, mut values) = (vec![], None);
        for piece in run {
            let block = piece.opened.downcast_ref::<Block>().vortex_expect("opened by this codec");
            values = values.or(block.values.as_deref());
            let mut array = block.array.clone();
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
        let Some(values) = values else { return Ok(array) };
        // Filters are cheaper on the dictionary than on rows, unless there are fewer rows.
        if values.len() <= array.len() {
            let codes = array.execute::<Canonical>(ctx)?.into_array();
            return Ok(DictArray::try_new(codes, values.clone())?.into_array());
        }
        Ok(values.take(array)?.execute::<Canonical>(ctx)?.into_array())
    }
}
