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
use scandal_next::plan::{Children, Codec, Inputs, Leaf, Need, Opened, Piece, Plan, Step};
use smallvec::{SmallVec, smallvec};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexExpect, VortexResult};

use crate::overflow;
use crate::table::Table;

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
    pub blocks: BlockPayloadMap,
    /// Entries of the dictionary, if there is one.
    pub values: Option<ArrayRef>,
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
            shared.insert(id, Need::Value(table.blocks.shared_block(id)?.erase()));
        }
        let (mut row_ends, mut leaves) = (vec![], vec![]);
        for part in parts() {
            let need = |id| shared.get(&id).map_or_else(|| table.blocks.block(id), |need| Ok(need.clone()));
            let inputs: SmallVec<[Need; 2]> = column.blocks(part).into_iter().map(need).collect::<VortexResult<_>>()?;
            let segment = &column.segments.data[part];
            row_ends.push(segment.row_start + segment.tuple_count);
            leaves.push(Arc::new(if segment.overflow_blocks.is_empty() {
                let codec = Arc::clone(&column) as Arc<dyn Codec>;
                let leaf = Leaf { part: part as u32, inputs, likely: smallvec![], codec };
                Plan::leaf(segment.tuple_count, column.dtype().clone(), leaf)
            } else {
                Plan::unopened(segment.tuple_count, column.dtype().clone(), overflow::refine(&column, part, inputs))
            }));
        }
        if leaves.len() == 1 {
            return Ok(leaves.remove(0));
        }
        Ok(Arc::new(Plan::concat(column.dtype().clone(), row_ends.into(), Children::resident(leaves))))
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

    /// The payloads of `blocks(part)`, and their size.
    pub fn payloads(&self, part: usize, inputs: &Inputs) -> VortexResult<(BlockPayloadMap, usize)> {
        let ids = self.blocks(part);
        let mut blocks = BlockPayloadMap::with_capacity(ids.len());
        let mut weight = 0;
        for (i, &id) in ids.iter().enumerate() {
            let block = self.table.payload(id, inputs, i)?;
            weight += block.len();
            blocks.insert(id, block);
        }
        Ok((blocks, weight))
    }
}

impl Codec for Column {
    fn open(&self, part: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let part = part as usize;
        let (blocks, mut weight) = self.payloads(part, inputs)?;
        let values = StringDecoder::segment_values(self.def(), &self.segments.data[part], &blocks)?;
        weight += values.as_ref().map_or(0, |values| values.nbytes() as usize);
        Ok(Step::Ready(Arc::new(Segment { part, start: self.segments.data[part].row_start, blocks, values }), weight))
    }

    fn decode(&self, run: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut rows = RowSet::empty();
        let mut blocks = BlockPayloadMap::default();
        let mut values = vec![None; self.segments.data.len()];
        for piece in run.iter().filter(|piece| !piece.mask.all_false()) {
            let segment = piece.opened.downcast_ref::<Segment>().vortex_expect("opened by this codec");
            rows = rows.union(&RowSet::from_mask(segment.start + piece.rows.start, piece.mask.clone())?);
            blocks.extend(&segment.blocks);
            values[segment.part] = segment.values.clone();
        }
        let values = SegmentDictCache::from_values(values);
        DuckDbColumnDecoder::decode_column_with_dict_cache(self.def(), &self.segments, &blocks, &rows, Some(&values))
    }
}
