//! One column of a row group: a leaf per data segment, and decoding.
//!
//! A segment with long strings is not a leaf but describes finer ones, see [`crate::overflow`].

use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal::kernel::RowSet;
use scandal_duckdb_format::codec::string::{SegmentDictCache, StringDecoder};
use scandal_duckdb_format::{
    BlockPayloadMap, DuckDbColumnDecoder, DuckDbColumnDef, DuckDbColumnSegments, DuckDbCompression, DuckDbSegmentDesc,
};
use scandal_next::plan::{Bound, Buffer, Cell, Codec, Opening, ColumnPlan as Plan, Run, Step};
use smallvec::{SmallVec, smallvec};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use crate::overflow;
use crate::table::Table;

pub(crate) type Blocks = Vec<Buffer<Cell<ByteBuffer>>>;

pub(crate) struct Column {
    pub table: Arc<Table>,
    column: usize,
    pub segments: DuckDbColumnSegments,
}

/// An opened leaf: rows of one data segment, with their validity.
pub(crate) struct Segment {
    pub part: usize,
    /// First row of the leaf in the row group.
    pub start: u64,
    pub blocks: Payloads,
    /// Entries of the dictionary, if there is one.
    pub values: Option<ArrayRef>,
}

/// The blocks that an opened leaf needs. Some of them are values that it was given.
#[derive(Clone, Default)]
pub(crate) struct Payloads { pub map: BlockPayloadMap, values: Vec<Arc<ByteBuffer>> }

impl Payloads {
    pub fn insert(&mut self, id: i64, block: Arc<ByteBuffer>) {
        self.map.insert(id, block.as_ref().clone());
        self.values.push(block);
    }
    pub fn extend(&mut self, other: &Self) {
        self.map.extend(&other.map);
        self.values.extend_from_slice(&other.values);
    }
}

/// The segments with rows in common with `with`.
pub(crate) fn overlapping<'a>(
    segments: &'a [DuckDbSegmentDesc],
    with: &'a DuckDbSegmentDesc,
) -> impl Iterator<Item = &'a DuckDbSegmentDesc> {
    let end = with.row_start + with.tuple_count;
    segments.iter().filter(move |other| other.row_start < end && with.row_start < other.row_start + other.tuple_count)
}

/// Whether the values are in a block rather than in the statistics.
fn is_stored(segment: &DuckDbSegmentDesc) -> bool {
    !matches!(segment.compression, DuckDbCompression::Constant | DuckDbCompression::Empty)
}

impl Column {
    pub fn plan(table: &Arc<Table>, column: usize, segments: &DuckDbColumnSegments) -> VortexResult<Arc<Plan>> {
        let mut segments = segments.clone();
        for validity in &mut segments.validity {
            // Then no bits are needed, whatever the validity of the rows that are decoded together.
            if !validity.stats.has_null {
                validity.compression = DuckDbCompression::Empty;
            } else if !validity.stats.has_no_null {
                validity.compression = DuckDbCompression::Constant;
                validity.stats.min_val = None;
            }
        }
        let column = Arc::new(Self { table: Arc::clone(table), column, segments });
        let parts = || (0..column.segments.data.len()).filter(|&part| column.segments.data[part].tuple_count > 0);
        let mut users = FxHashMap::<i64, usize>::default();
        for id in parts().flat_map(|part| column.blocks(part)) {
            *users.entry(id).or_default() += 1;
        }
        let mut shared = FxHashMap::default();
        for (&id, _) in users.iter().filter(|&(_, &users)| users > 1) {
            shared.insert(id, table.blocks.shared_block(id)?);
        }
        let mut leaves = vec![];
        for part in parts() {
            let need = |id| shared.get(&id).map_or_else(|| table.blocks.block(id), |cell: &Cell<_>| Ok(Buffer::Shared(cell.clone())));
            let inputs: Blocks = column.blocks(part).into_iter().map(need).collect::<VortexResult<_>>()?;
            let segment = &column.segments.data[part];
            leaves.push(Arc::new(if segment.overflow_blocks.is_empty() {
                let leaf = column.leaf(part as u32, inputs);
                match segment.compression {
                    DuckDbCompression::Dictionary | DuckDbCompression::DictFsst
                        if matches!(column.dtype(), DType::Utf8(_) | DType::Binary(_)) =>
                    {
                        Plan::dictionary(segment.tuple_count, leaf)
                    }
                    _ => Plan::leaf(segment.tuple_count, leaf),
                }
            } else {
                Plan::unopened(segment.tuple_count, column.dtype().clone(), overflow::refine(&column, part, inputs))
            }));
        }
        if leaves.len() == 1 {
            return Ok(leaves.remove(0));
        }
        let plan = Plan::concat(column.dtype().clone(), leaves)?;
        Ok(Arc::new(shared.values().fold(plan, Plan::holding)))
    }

    fn def(&self) -> &DuckDbColumnDef {
        &self.table.meta.columns[self.column]
    }

    pub fn dtype(&self) -> &DType {
        &self.def().vortex_dtype
    }

    /// The blocks that a data segment and its validity need, each once. Those of long strings are not
    /// among them.
    fn blocks(&self, part: usize) -> SmallVec<[i64; 2]> {
        let mut blocks = smallvec![];
        let segment = &self.segments.data[part];
        if is_stored(segment) {
            blocks.push(segment.block.block_id);
        }
        if self.def().nullable {
            let validity = overlapping(&self.segments.validity, segment).filter(|validity| is_stored(validity));
            blocks.extend(validity.map(|validity| validity.block.block_id));
        }
        blocks.sort_unstable();
        blocks.dedup();
        blocks
    }

    /// The payloads of `blocks(part)`, and the size of those that are nobody else's.
    pub fn payloads(&self, part: usize, inputs: Bound<'_, Blocks>) -> VortexResult<(Payloads, usize)> {
        let (mut blocks, mut weight) = (Payloads::default(), 0);
        for (id, input) in self.blocks(part).into_iter().zip(inputs) {
            match input {
                Buffer::Read(raw) => {
                    let block = self.table.check(id, raw)?;
                    weight += block.len();
                    blocks.map.insert(id, block);
                }
                Buffer::Shared(block) => blocks.insert(id, block),
            }
        }
        Ok((blocks, weight))
    }
}

impl Codec for Column {
    type Inputs = Blocks;
    type Opened = Segment;
    fn dtype(&self) -> DType { Column::dtype(self).clone() }

    fn open(&self, part: u32, inputs: Bound<'_, Blocks>) -> VortexResult<Opening<Self>> {
        let part = part as usize;
        let (blocks, mut weight) = self.payloads(part, inputs)?;
        let values = StringDecoder::segment_values(self.def(), &self.segments.data[part], &blocks.map)?;
        weight += values.as_ref().map_or(0, |values| values.nbytes() as usize);
        Ok(Step::Ready(Segment { part, start: self.segments.data[part].row_start, blocks, values }, weight))
    }

    fn decode(&self, run: Run<'_, Segment>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut rows = RowSet::empty();
        let mut blocks = BlockPayloadMap::default();
        let mut values = vec![None; self.segments.data.len()];
        for piece in run.iter().filter(|piece| !piece.mask.all_false()) {
            let segment = piece.opened;
            rows = rows.union(&RowSet::from_mask(segment.start + piece.rows.start, piece.mask.clone())?);
            blocks.extend(&segment.blocks.map);
            values[segment.part] = segment.values.clone();
        }
        let values = SegmentDictCache::from_values(values);
        DuckDbColumnDecoder::decode_column_with_dict_cache(self.def(), &self.segments, &blocks, &rows, Some(&values))
    }
}
