//! Segments with long strings, which are in blocks of their own.
//!
//! The catalog lists the blocks of all long strings of a segment. Which row needs which is only in the
//! segment itself, so the segment is read first and describes one leaf per block.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal_duckdb_format::codec::string::OverflowStart;
use scandal_next::plan::{Bound, Cell, Children, Codec, Need, Opening, Plan, Run as Pieces, Step};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::column::{Blocks, Column, Payloads, Segment};

/// The leaves of one segment.
struct LongStrings {
    column: Arc<Column>,
    part: usize,
    /// The segment itself and its validity.
    blocks: Payloads,
    /// The blocks of long strings. Neighbouring leaves use the same ones.
    cells: FxHashMap<i64, Cell<ByteBuffer>>,
    runs: Vec<Run>,
}

/// Rows whose long strings start in the same block.
struct Run {
    /// First row in the segment.
    start: u64,
    strings: Vec<OverflowStart>,
}

/// `inputs` are the segment and its validity.
pub(crate) fn refine(column: &Arc<Column>, part: usize, inputs: Blocks) -> Cell<Arc<Plan>> {
    let column = Arc::clone(column);
    Cell::read(inputs, move |inputs| {
        let segment = &column.segments.data[part];
        let (blocks, mut weight) = column.payloads(part, inputs)?;
        let runs = runs(OverflowStart::of_segment(segment, &blocks.map)?);
        let mut cells = FxHashMap::default();
        for &id in &segment.overflow_blocks {
            cells.insert(id, column.table.blocks.shared_block(id)?);
        }
        let ends = runs.iter().skip(1).map(|run| run.start).chain([segment.tuple_count]);
        let row_ends: Arc<[u64]> = ends.collect();
        weight += runs.len() * size_of::<Plan>() + segment.overflow_blocks.len() * size_of::<Need>();
        let dtype = column.dtype().clone();
        let codec = Arc::new(LongStrings { column: Arc::clone(&column), part, blocks, cells, runs });
        let leaves: VortexResult<Vec<_>> = (0..row_ends.len()).map(|at| codec.leaf(at, &row_ends)).collect();
        Ok(Step::Ready(Arc::new(Plan::concat(dtype, row_ends, Children::resident(leaves?))), weight))
    })
}

/// The last string of a block goes on in the next one, so it is apart from the others.
fn runs(strings: Vec<OverflowStart>) -> Vec<Run> {
    let mut runs = vec![Run { start: 0, strings: vec![] }];
    for (i, &string) in strings.iter().enumerate() {
        let continues = strings.get(i + 1).is_none_or(|next| next.block != string.block);
        let run = runs.last_mut().filter(|run| run.strings.is_empty() || run.strings[0].block == string.block && !continues);
        match run {
            Some(run) => run.strings.push(string),
            None => runs.push(Run { start: string.row, strings: vec![string] }),
        }
    }
    runs
}

impl LongStrings {
    fn need(&self, id: i64) -> VortexResult<Cell<ByteBuffer>> {
        let cell = self.cells.get(&id).ok_or_else(|| vortex_err!("DuckDB block {id} is not one of its segment"))?;
        Ok(cell.clone())
    }

    fn leaf(self: &Arc<Self>, at: usize, row_ends: &[u64]) -> VortexResult<Arc<Plan>> {
        let run = &self.runs[at];
        let first = run.strings.first().map(|string| self.need(string.block)).transpose()?;
        let leaf = Codec::leaf(self, at as u32, first.into_iter().collect());
        Ok(Arc::new(Plan::leaf(row_ends[at] - run.start, self.column.dtype().clone(), leaf)))
    }
}

impl Codec for LongStrings {
    type Inputs = Vec<Cell<ByteBuffer>>;
    type Opened = Segment;
    fn dtype(&self) -> DType { self.column.dtype().clone() }

    fn open(&self, part: u32, inputs: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let run = &self.runs[part as usize];
        // Only blocks that the segment lists. The others in memory are not for long strings.
        let mut blocks = Payloads::default();
        let mut next = run.strings.first().map(|string| string.block);
        // Blocks came in the order in which the strings need them.
        for block in inputs {
            if let Some(id) = next {
                blocks.insert(id, block);
            }
            next = None;
            for string in &run.strings {
                next = next.or(string.missing_block(&blocks.map)?);
            }
        }
        if let Some(id) = next {
            return Ok(Step::More(vec![self.need(id)?]));
        }
        blocks.extend(&self.blocks);
        let start = self.column.segments.data[self.part].row_start + run.start;
        Ok(Step::Ready(Segment { part: self.part, start, blocks, values: None }, size_of::<Segment>()))
    }

    fn decode(&self, run: Pieces<'_, Segment>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        self.column.decode(run, ctx)
    }
}
