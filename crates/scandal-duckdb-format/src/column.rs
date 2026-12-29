//! One column of a row group: a leaf per data segment, and decoding.
//!
//! A segment with long strings is not a leaf but describes finer ones, see [`crate::overflow`].

use std::collections::BTreeMap;
use std::sync::Arc;
use vortex_error::VortexExpect;

use crate::codec::string::StringDecoder;
use crate::codec::validity::ValidityDecoder;
use crate::{
    BlockPayloadMap, DuckDbColumnDecoder, DuckDbColumnDef, DuckDbColumnSegments, DuckDbCompression,
    DuckDbSegmentDesc, DuckDbType,
};
use scandal::kernel::RowSet;
use scandal::plan::{Bound, Cell, Codec, ColumnPlan as Plan, Opening, Run, Step};
use smallvec::{SmallVec, smallvec};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::memory::MemorySessionExt;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use crate::overflow;
use crate::table::Table;
use crate::validity::Half;
use crate::zstd;

pub(crate) type Blocks = Vec<Cell<ByteBuffer>>;

pub(crate) struct Column {
    pub table: Arc<Table>,
    column: usize,
    pub segments: DuckDbColumnSegments,
}

/// An opened leaf: rows of one data segment, with their validity.
pub(crate) struct Segment {
    /// First row of the leaf in the row group.
    pub start: u64,
    pub blocks: Payloads,
}

/// The blocks that an opened leaf needs. Some of them are values that it was given.
#[derive(Clone)]
pub(crate) struct Payloads {
    pub map: BlockPayloadMap,
    values: Vec<Arc<ByteBuffer>>,
}

impl Payloads {
    pub fn new(column: &Column) -> Self {
        Self {
            map: BlockPayloadMap::new(column.table.session.allocator()),
            values: vec![],
        }
    }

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
    segments.iter().filter(move |other| {
        other.row_start < end && with.row_start < other.row_start + other.tuple_count
    })
}

/// Whether the values are in a block rather than in the statistics.
fn is_stored(segment: &DuckDbSegmentDesc) -> bool {
    !matches!(
        segment.compression,
        DuckDbCompression::Constant | DuckDbCompression::Empty
    )
}

impl Column {
    pub fn plan(
        table: &Arc<Table>,
        column: usize,
        segments: &DuckDbColumnSegments,
    ) -> VortexResult<Plan> {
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
        let column = Arc::new(Self {
            table: Arc::clone(table),
            column,
            segments,
        });
        let parts = || {
            (0..column.segments.data.len())
                .filter(|&part| column.segments.data[part].tuple_count > 0)
        };
        // Strings mark nulls in their own segments too, so their validity stays in the leaf.
        let fixed = !matches!(
            column.def().duckdb_type,
            DuckDbType::Varchar | DuckDbType::Blob | DuckDbType::Uuid | DuckDbType::UHugeInt
        );
        let halves = (column.def().nullable && fixed)
            .then(|| [false, true].map(|valid| Arc::new(Half::new(&column, valid))));
        let mut blocks = BTreeMap::<i64, (Cell<ByteBuffer>, bool)>::default();
        let mut leaves = vec![];
        for part in parts() {
            let mut inputs = vec![];
            for id in column.blocks(part) {
                let block = match blocks.get_mut(&id) {
                    Some((cell, shared)) => {
                        *shared = true;
                        cell.clone()
                    }
                    None => {
                        let cell = table.blocks.shared_block(id)?;
                        blocks.insert(id, (cell.clone(), false));
                        cell
                    }
                };
                inputs.push(block);
            }
            let segment = &column.segments.data[part];
            let rows = segment.tuple_count;
            let dtype = column.dtype().clone();
            let plan = if segment.compression == DuckDbCompression::Uncompressed
                && !segment.overflow_blocks.is_empty()
            {
                Plan::unopened(rows, dtype, overflow::refine(&column, part, inputs))
            } else if segment.compression == DuckDbCompression::Zstd
                && matches!(dtype, DType::Utf8(_) | DType::Binary(_))
            {
                Plan::unopened(rows, dtype, zstd::refine(&column, part, inputs))
            } else if matches!(
                segment.compression,
                DuckDbCompression::Dictionary | DuckDbCompression::DictFsst
            ) && matches!(dtype, DType::Utf8(_) | DType::Binary(_))
            {
                let col = Arc::clone(&column);
                let contents = Cell::read(inputs, move |inputs| {
                    let blocks = col.payloads(part, inputs);
                    let seg = &col.segments.data[part];
                    let range = RowSet::from_range(seg.row_start..seg.row_start + rows);
                    let values = StringDecoder::segment_values(col.def(), seg, &blocks.map)?;
                    let weight = values.as_ref().map_or(0, |a| {
                        usize::try_from(a.nbytes()).vortex_expect("buffer fits the address space")
                    });
                    let owner = Arc::clone(&col);
                    let blocks = Cell::ready(blocks);
                    let plan = if let Some(values) = values {
                        let keys = Plan::array(
                            rows,
                            DType::Primitive(PType::U32, Nullability::NonNullable),
                            blocks,
                            move |b| {
                                let s = &owner.segments;
                                let valid = ValidityDecoder::decode_column_validity(
                                    &s.validity,
                                    &s.data,
                                    &b.map,
                                    &range,
                                    owner.def().nullable,
                                )?;
                                Ok(StringDecoder::segment_codes(
                                    &s.data[part],
                                    &b.map,
                                    &RowSet::from_range(0..rows),
                                    &valid,
                                )?
                                .into_array())
                            },
                        );
                        Plan::dict(Arc::new(keys), Plan::resident(values))?
                    } else {
                        Plan::array(rows, col.dtype().clone(), blocks, move |b| {
                            DuckDbColumnDecoder::decode_column(
                                owner.def(),
                                &owner.segments,
                                &b.map,
                                &range,
                            )
                        })
                    };
                    Ok(Step::Ready(Arc::new(plan), weight))
                });
                Plan::packed(rows, dtype, contents)
            } else {
                match &halves {
                    Some(halves) => column.apart(halves, part, &inputs, rows)?,
                    None => Plan::leaf(rows, column.leaf(u32::try_from(part)?, inputs)),
                }
            };
            leaves.push(plan);
        }
        if leaves.len() == 1 {
            return Ok(leaves.remove(0));
        }
        let plan = Plan::concat(
            column.dtype().clone(),
            leaves.into_iter().map(Arc::new).collect(),
        )?;
        Ok(blocks
            .values()
            .filter(|(_, shared)| *shared)
            .fold(plan, |p, (cell, _)| p.holding(cell)))
    }

    pub(crate) fn def(&self) -> &DuckDbColumnDef {
        &self.table.meta.columns[self.column]
    }

    pub fn dtype(&self) -> &DType {
        &self.def().vortex_dtype
    }

    /// The blocks that a data segment and its validity need, each once. Those of long strings are not
    /// among them.
    pub(crate) fn blocks(&self, part: usize) -> SmallVec<[i64; 2]> {
        let mut blocks = self.half(part, false);
        blocks.extend(self.half(part, true));
        blocks.sort_unstable();
        blocks.dedup();
        blocks
    }

    /// The blocks of the values of a data segment, or of its validity, each once.
    pub(crate) fn half(&self, part: usize, valid: bool) -> SmallVec<[i64; 2]> {
        let mut blocks = smallvec![];
        let segment = &self.segments.data[part];
        if !valid && is_stored(segment) {
            blocks.push(segment.block.block_id);
        }
        if valid && self.def().nullable {
            let validity = overlapping(&self.segments.validity, segment)
                .filter(|validity| is_stored(validity));
            blocks.extend(validity.map(|validity| validity.block.block_id));
        }
        blocks.sort_unstable();
        blocks.dedup();
        blocks
    }

    /// The rows of the row group that a run selects, and the blocks of its segments.
    pub(crate) fn selected(
        run: Run<'_, Segment>,
        ctx: &ExecutionCtx,
    ) -> VortexResult<(RowSet, BlockPayloadMap)> {
        let mut rows = RowSet::empty();
        let mut blocks = BlockPayloadMap::new(ctx.allocator().clone());
        for piece in run.iter().filter(|piece| !piece.mask.all_false()) {
            let segment = piece.opened;
            rows = rows.union(&RowSet::from_mask(
                segment.start + piece.rows.start,
                piece.mask.clone(),
            )?);
            blocks.extend(&segment.blocks.map);
        }
        Ok((rows, blocks))
    }

    pub fn payloads(&self, part: usize, inputs: Bound<'_, Blocks>) -> Payloads {
        let mut blocks = Payloads::new(self);
        for (id, block) in self.blocks(part).into_iter().zip(inputs) {
            blocks.insert(id, block);
        }
        blocks
    }
}

impl Codec for Column {
    type Inputs = Blocks;
    type Opened = Segment;
    fn dtype(&self) -> DType {
        Column::dtype(self).clone()
    }

    fn open(&self, part: u32, inputs: Bound<'_, Blocks>) -> VortexResult<Opening<Self>> {
        let part = part as usize;
        let blocks = self.payloads(part, inputs);
        Ok(Step::Ready(
            Segment {
                start: self.segments.data[part].row_start,
                blocks,
            },
            size_of::<Segment>(),
        ))
    }

    fn decode(&self, run: Run<'_, Segment>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let (rows, blocks) = Self::selected(run, ctx)?;
        DuckDbColumnDecoder::decode_column(self.def(), &self.segments, &blocks, &rows)
    }
}
