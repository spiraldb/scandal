//! ZSTD-compressed string segments.
//!
//! Each segment stores per-vector metadata (page ids, page offsets, uncompressed and compressed
//! sizes) followed by per-row string lengths (`u32`). Each vector of up to 2048 rows has one
//! ZSTD-compressed frame that may span chained blocks, each ending in the `i64` id of the next.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal_duckdb_format::codec::validity::ValidityDecoder;
use scandal_next::plan::{
    Bound, Cell, Codec, ColumnPlan as Plan, Need, Opening, Run as Pieces, Step,
};
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::column::{Blocks, Column, Payloads, Segment};

const VECTOR_SIZE: usize = 2048;
const NEXT_BLOCK_PTR_LEN: usize = size_of::<i64>();

struct ZstdStrings {
    column: Arc<Column>,
    part: usize,
    /// The segment itself and its validity.
    blocks: Payloads,
    /// The overflow blocks of this segment.
    cells: FxHashMap<i64, Cell<ByteBuffer>>,
    vectors: Vec<ZstdVector>,
    string_lengths: Arc<[u32]>,
}

#[derive(Clone, Copy)]
struct ZstdVector {
    /// First row in the segment.
    start: u64,
    rows: u64,
    page_id: i64,
    page_offset: usize,
    uncompressed_size: usize,
    compressed_size: usize,
}

/// `inputs` are the segment and its validity.
pub(crate) fn refine(column: &Arc<Column>, part: usize, inputs: Blocks) -> Cell<Arc<Plan>> {
    let column = Arc::clone(column);
    Cell::read(inputs, move |inputs| {
        let segment = &column.segments.data[part];
        let blocks = column.payloads(part, inputs);
        let seg_bytes = blocks.map.segment_slice(segment)?;
        let (vectors, string_lengths) = parse_metadata(
            seg_bytes,
            usize::try_from(segment.tuple_count)?,
            segment
                .overflow_blocks
                .first()
                .copied()
                .unwrap_or(segment.block.block_id),
        )?;

        let mut cells = FxHashMap::default();
        for &id in &segment.overflow_blocks {
            cells.insert(id, column.table.blocks.shared_block(id)?);
        }

        let weight = vectors.len() * size_of::<Plan>()
            + segment.overflow_blocks.len() * size_of::<Need>()
            + string_lengths.len() * size_of::<u32>();
        let dtype = column.dtype().clone();
        let codec = Arc::new(ZstdStrings {
            column: Arc::clone(&column),
            part,
            blocks,
            cells,
            vectors,
            string_lengths: Arc::from(string_lengths),
        });

        let leaves: VortexResult<Vec<_>> =
            (0..codec.vectors.len()).map(|at| codec.leaf(at)).collect();
        let mut plan = Plan::concat(dtype, leaves?)?;
        for &id in &segment.overflow_blocks {
            plan = plan.holding(&codec.cells[&id]);
        }
        Ok(Step::Ready(Arc::new(plan), weight))
    })
}

fn read_u64_le(bytes: &[u8], offset: &mut usize) -> VortexResult<u64> {
    let end = offset
        .checked_add(8)
        .ok_or_else(|| vortex_err!("ZSTD metadata offset overflow"))?;
    let slice = bytes
        .get(*offset..end)
        .ok_or_else(|| vortex_err!("ZSTD metadata truncated at {offset}"))?;
    *offset = end;
    Ok(u64::from_le_bytes(
        slice.try_into().map_err(|_| vortex_err!("slice len"))?,
    ))
}

fn read_i64_le(bytes: &[u8], offset: &mut usize) -> VortexResult<i64> {
    let end = offset
        .checked_add(8)
        .ok_or_else(|| vortex_err!("ZSTD metadata offset overflow"))?;
    let slice = bytes
        .get(*offset..end)
        .ok_or_else(|| vortex_err!("ZSTD metadata truncated at {offset}"))?;
    *offset = end;
    Ok(i64::from_le_bytes(
        slice.try_into().map_err(|_| vortex_err!("slice len"))?,
    ))
}

fn read_u32_le(bytes: &[u8], offset: &mut usize) -> VortexResult<u32> {
    let end = offset
        .checked_add(4)
        .ok_or_else(|| vortex_err!("ZSTD metadata offset overflow"))?;
    let slice = bytes
        .get(*offset..end)
        .ok_or_else(|| vortex_err!("ZSTD metadata truncated at {offset}"))?;
    *offset = end;
    Ok(u32::from_le_bytes(
        slice.try_into().map_err(|_| vortex_err!("slice len"))?,
    ))
}

fn parse_metadata(
    seg_bytes: &[u8],
    tuple_count: usize,
    seg_block_id: i64,
) -> VortexResult<(Vec<ZstdVector>, Vec<u32>)> {
    let num_vectors = tuple_count.div_ceil(VECTOR_SIZE);
    let mut off = 0usize;

    let mut page_ids = Vec::with_capacity(num_vectors);
    for _ in 0..num_vectors {
        page_ids.push(read_i64_le(seg_bytes, &mut off)?);
    }

    let mut page_offsets = Vec::with_capacity(num_vectors);
    for &pid in &page_ids {
        if pid == -1 {
            page_offsets.push(0);
        } else {
            let po = usize::try_from(read_u64_le(seg_bytes, &mut off)?)
                .map_err(|_| vortex_err!("ZSTD page offset overflow"))?;
            page_offsets.push(po);
        }
    }

    let mut uncompressed_sizes = Vec::with_capacity(num_vectors);
    for _ in 0..num_vectors {
        let us = usize::try_from(read_u64_le(seg_bytes, &mut off)?)
            .map_err(|_| vortex_err!("ZSTD uncompressed size overflow"))?;
        uncompressed_sizes.push(us);
    }

    let mut compressed_sizes = Vec::with_capacity(num_vectors);
    for _ in 0..num_vectors {
        let cs = usize::try_from(read_u64_le(seg_bytes, &mut off)?)
            .map_err(|_| vortex_err!("ZSTD compressed size overflow"))?;
        compressed_sizes.push(cs);
    }

    let mut string_lengths = Vec::with_capacity(tuple_count);
    let avail_in_seg = (seg_bytes.len().saturating_sub(off)) / 4;
    let take_in_seg = tuple_count.min(avail_in_seg);
    for _ in 0..take_in_seg {
        string_lengths.push(read_u32_le(seg_bytes, &mut off)?);
    }

    let mut vectors = Vec::with_capacity(num_vectors);
    for v in 0..num_vectors {
        let start = (v * VECTOR_SIZE) as u64;
        let rows = ((tuple_count - v * VECTOR_SIZE).min(VECTOR_SIZE)) as u64;
        let page_id = if page_ids[v] == -1 {
            seg_block_id
        } else {
            page_ids[v]
        };
        vectors.push(ZstdVector {
            start,
            rows,
            page_id,
            page_offset: page_offsets[v],
            uncompressed_size: uncompressed_sizes[v],
            compressed_size: compressed_sizes[v],
        });
    }

    Ok((vectors, string_lengths))
}

impl ZstdStrings {
    fn need(&self, id: i64) -> VortexResult<Cell<ByteBuffer>> {
        let cell = self
            .cells
            .get(&id)
            .ok_or_else(|| vortex_err!("DuckDB block {id} is not one of its segment"))?;
        Ok(cell.clone())
    }

    fn leaf(self: &Arc<Self>, at: usize) -> VortexResult<Arc<Plan>> {
        let vec = self.vectors[at];
        self.contents(at, vec.rows, Payloads::default())
    }

    fn missing_block(&self, vec: &ZstdVector, blocks: &Payloads) -> VortexResult<Option<i64>> {
        if vec.compressed_size == 0 {
            return Ok(None);
        }
        let mut cur_id = vec.page_id;
        let mut cur_off = vec.page_offset;
        let mut remaining = vec.compressed_size;
        while remaining > 0 {
            if !blocks.map.contains(cur_id) && !self.blocks.map.contains(cur_id) {
                return Ok(Some(cur_id));
            }
            let payload = blocks
                .map
                .block_payload(cur_id)
                .or_else(|_| self.blocks.map.block_payload(cur_id))?;
            if payload.len() <= NEXT_BLOCK_PTR_LEN {
                vortex_bail!("DuckDB ZSTD block {cur_id} too small: {}", payload.len());
            }
            let usable = payload.len() - NEXT_BLOCK_PTR_LEN;
            if cur_off > usable {
                vortex_bail!(
                    "DuckDB ZSTD offset {cur_off} exceeds usable block {cur_id} length {usable}"
                );
            }
            let avail = usable - cur_off;
            if remaining <= avail {
                return Ok(None);
            }
            remaining -= avail;
            cur_off = 0;
            let next_bytes: [u8; 8] = payload[usable..payload.len()]
                .try_into()
                .map_err(|_| vortex_err!("next block ptr"))?;
            cur_id = i64::from_le_bytes(next_bytes);
        }
        Ok(None)
    }

    fn gather_compressed(&self, vec: &ZstdVector, blocks: &Payloads) -> VortexResult<Vec<u8>> {
        if vec.compressed_size == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(vec.compressed_size);
        let mut cur_id = vec.page_id;
        let mut cur_off = vec.page_offset;
        let mut remaining = vec.compressed_size;
        while remaining > 0 {
            let payload = blocks.map.block_payload(cur_id)?;
            let usable = payload
                .len()
                .checked_sub(NEXT_BLOCK_PTR_LEN)
                .ok_or_else(|| vortex_err!("DuckDB ZSTD block {cur_id} too small"))?;
            if cur_off > usable {
                vortex_bail!(
                    "DuckDB ZSTD offset {cur_off} exceeds usable block {cur_id} length {usable}"
                );
            }
            let take = remaining.min(usable - cur_off);
            out.extend_from_slice(&payload[cur_off..cur_off + take]);
            remaining -= take;
            if remaining > 0 {
                cur_off = 0;
                let next_bytes: [u8; 8] = payload[usable..payload.len()]
                    .try_into()
                    .map_err(|_| vortex_err!("next block ptr"))?;
                cur_id = i64::from_le_bytes(next_bytes);
            }
        }
        Ok(out)
    }

    fn contents(
        self: &Arc<Self>,
        at: usize,
        rows: u64,
        mut blocks: Payloads,
    ) -> VortexResult<Arc<Plan>> {
        let vec = self.vectors[at];
        if let Some(id) = self.missing_block(&vec, &blocks)? {
            let owner = Arc::clone(self);
            let contents = Cell::read(
                (Cell::ready(blocks), self.need(id)?),
                move |(prefix, block)| {
                    let mut blocks = prefix.as_ref().clone();
                    blocks.insert(id, block);
                    Ok(Step::Ready(
                        owner.contents(at, rows, blocks)?,
                        size_of::<Plan>(),
                    ))
                },
            );
            return Ok(Arc::new(Plan::unopened(rows, self.dtype(), contents)));
        }
        blocks.extend(&self.blocks);
        let start = self.column.segments.data[self.part].row_start + vec.start;
        let leaf = Codec::leaf(
            self,
            u32::try_from(at)?,
            Cell::ready(Segment { start, blocks }),
        );
        Ok(Arc::new(Plan::leaf(rows, leaf)))
    }
}

impl Codec for ZstdStrings {
    type Inputs = Cell<Segment>;
    type Opened = Segment;

    fn dtype(&self) -> DType {
        self.column.dtype().clone()
    }

    fn open(&self, _: u32, segment: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready(
            Segment {
                start: segment.start,
                blocks: segment.blocks.clone(),
            },
            size_of::<Segment>(),
        ))
    }

    fn decode(&self, run: Pieces<'_, Segment>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let (rows, blocks) = Column::selected(run)?;
        let seg_desc = &self.column.segments.data[self.part];
        let valid = ValidityDecoder::decode_column_validity(
            &self.column.segments.validity,
            &self.column.segments.data,
            &blocks,
            &rows,
            self.column.def().nullable,
        )?;

        let row_count = usize::try_from(rows.len())?;
        #[allow(deprecated)]
        let mut builder = VarBinViewBuilder::with_capacity(self.dtype(), row_count);
        let seg_row_start = seg_desc.row_start;

        // Decode each vector that intersects `rows`.
        let mut row_pos = 0usize;
        let mut decompressed_cache: FxHashMap<usize, Vec<u8>> = FxHashMap::default();
        let mut vector_row_offsets: FxHashMap<usize, Vec<usize>> = FxHashMap::default();

        for range in rows.to_runs_vec() {
            for row in range {
                let is_valid = valid.is_valid(row_pos);
                row_pos += 1;
                if !is_valid {
                    builder.append_null();
                    continue;
                }
                let local_row = usize::try_from(row - seg_row_start)
                    .map_err(|_| vortex_err!("row before segment start"))?;
                let vec_idx = local_row / VECTOR_SIZE;
                let in_vec = local_row % VECTOR_SIZE;
                let vec = self
                    .vectors
                    .get(vec_idx)
                    .ok_or_else(|| vortex_err!("ZSTD vector index {vec_idx} out of bounds"))?;

                if let std::collections::hash_map::Entry::Vacant(e) =
                    decompressed_cache.entry(vec_idx)
                {
                    let mut payloads = Payloads::default();
                    payloads.map = blocks.clone();
                    let compressed = self.gather_compressed(vec, &payloads)?;
                    let decompressed = if vec.compressed_size == 0 {
                        Vec::new()
                    } else {
                        zstd::bulk::decompress(&compressed, vec.uncompressed_size)
                            .map_err(|e| vortex_err!("ZSTD decompress failed: {e}"))?
                    };
                    if decompressed.len() != vec.uncompressed_size {
                        vortex_bail!(
                            "ZSTD decompressed size {} != expected {}",
                            decompressed.len(),
                            vec.uncompressed_size
                        );
                    }
                    let vec_start = vec_idx * VECTOR_SIZE;
                    let vec_len = usize::try_from(vec.rows)?;
                    let mut offsets = Vec::with_capacity(vec_len + 1);
                    let mut acc = 0usize;
                    offsets.push(0);
                    for &len in &self.string_lengths[vec_start..vec_start + vec_len] {
                        acc = acc
                            .checked_add(len as usize)
                            .ok_or_else(|| vortex_err!("ZSTD string length overflow"))?;
                        offsets.push(acc);
                    }
                    if acc > decompressed.len() {
                        vortex_bail!(
                            "ZSTD string lengths sum {acc} exceeds decompressed size {}",
                            decompressed.len()
                        );
                    }
                    e.insert(decompressed);
                    vector_row_offsets.insert(vec_idx, offsets);
                }

                let data = &decompressed_cache[&vec_idx];
                let offsets = &vector_row_offsets[&vec_idx];
                let s = &data[offsets[in_vec]..offsets[in_vec + 1]];
                builder.append_value(s);
            }
        }

        Ok(builder.finish())
    }
}
