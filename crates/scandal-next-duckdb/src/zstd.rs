//! String and blob segments compressed with DuckDB's ZSTD method.
//!
//! Each segment begins with a page table for vectors of at most 2048 rows: starting block (`-1` for
//! the segment's own block), byte offset, uncompressed string total, and compressed frame size.
//! Each vector's `u32` string lengths and single ZSTD frame may continue across overflow blocks,
//! each ending with the `i64` block id of the next.

use std::io::Read;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use scandal::kernel::RowSet;
use scandal_duckdb_format::codec::validity::{DecodedValidity, ValidityDecoder};
use scandal_duckdb_format::{BlockPayloadMap, DuckDbCompression, DuckDbSegmentDesc};
use scandal_next::plan::{Bound, Cell, Codec, ColumnPlan as Plan, Cuts, Need, Opening, Run, Step};
use vortex_array::arrays::ChunkedArray;
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BufferAllocatorRef, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::column::{Blocks, Column, Payloads};

const ZSTD_VECTOR_SIZE: u64 = 2048;
const MAX_CHAIN_HOPS: usize = 65_536;

#[derive(Clone, Copy)]
struct VectorMeta {
    start_row: u64,
    rows: usize,
    page_id: i64,
    page_offset: u32,
    uncompressed_size: usize,
    compressed_size: usize,
}

impl VectorMeta {
    fn stream_start(&self, seg: &DuckDbSegmentDesc) -> VortexResult<(i64, usize, usize)> {
        let total = self
            .rows
            .checked_mul(size_of::<u32>())
            .and_then(|len| len.checked_add(self.compressed_size))
            .ok_or_else(|| vortex_err!("DuckDB ZSTD vector stream length overflow"))?;
        if self.page_id == -1 {
            let offset = (seg.block.offset as usize)
                .checked_add(self.page_offset as usize)
                .ok_or_else(|| vortex_err!("DuckDB ZSTD segment vector offset overflow"))?;
            Ok((seg.block.block_id, offset, total))
        } else {
            vortex_ensure!(
                self.page_id >= 0,
                "Invalid DuckDB ZSTD vector page_id {}",
                self.page_id
            );
            Ok((self.page_id, self.page_offset as usize, total))
        }
    }

    /// Walks the block chain of this vector. If `out` is `None`, returns `Some(id)` at the first
    /// block absent from `blocks`. Otherwise appends the full vector stream into `out`.
    fn walk_chain(
        &self,
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        allowed: &FxHashSet<i64>,
        mut out: Option<&mut Vec<u8>>,
    ) -> VortexResult<Option<i64>> {
        let (mut block, mut pos, mut remaining) = self.stream_start(seg)?;
        if self.page_id != -1 {
            vortex_ensure!(
                allowed.contains(&block),
                "DuckDB block {block} is not one of its segment"
            );
        }
        if let Some(buf) = out.as_deref_mut() {
            buf.clear();
            buf.try_reserve_exact(remaining)
                .map_err(|e| vortex_err!("DuckDB ZSTD stream buffer allocation failed: {e}"))?;
        }
        if remaining == 0 {
            if out.is_none() && !blocks.contains(block) {
                return Ok(Some(block));
            }
            let _ = blocks.block_payload(block)?;
            return Ok(None);
        }
        for _ in 0..=MAX_CHAIN_HOPS {
            if out.is_none() && !blocks.contains(block) {
                return Ok(Some(block));
            }
            let payload = blocks.block_payload(block)?;
            let space = payload
                .len()
                .checked_sub(size_of::<i64>())
                .ok_or_else(|| vortex_err!("DuckDB ZSTD block payload too small"))?;
            vortex_ensure!(
                pos < space,
                "DuckDB ZSTD vector offset {pos} out of bounds for block space {space}"
            );
            let take = remaining.min(space - pos);
            if let Some(buf) = out.as_deref_mut() {
                buf.extend_from_slice(&payload[pos..pos + take]);
            }
            remaining -= take;
            if remaining == 0 {
                return Ok(None);
            }
            pos = 0;
            block = read_le::<8, i64>(payload, space, i64::from_le_bytes)?;
            vortex_ensure!(
                allowed.contains(&block),
                "DuckDB block {block} is not one of its segment"
            );
        }
        vortex_bail!("DuckDB ZSTD block chain cycle")
    }
}

struct ZstdSegment {
    column: Arc<Column>,
    part: usize,
    base_blocks: Payloads,
    cells: FxHashMap<i64, Cell<ByteBuffer>>,
    allowed: FxHashSet<i64>,
    vectors: Vec<VectorMeta>,
}

struct OpenedVector {
    index: usize,
    offsets: Vec<usize>,
    raw: Vec<u8>,
    valid: DecodedValidity,
}

/// `inputs` are the segment's primary block and its overlapping validity blocks.
pub(crate) fn refine(column: &Arc<Column>, part: usize, inputs: Blocks) -> Cell<Arc<Plan>> {
    let column = Arc::clone(column);
    Cell::read(inputs, move |inputs| {
        let segment = &column.segments.data[part];
        vortex_ensure!(
            segment.compression == DuckDbCompression::Zstd,
            "Expected DuckDB ZSTD segment, found {:?}",
            segment.compression
        );
        let base_blocks = column.payloads(part, inputs);
        let vectors = parse_segment_header(segment, &base_blocks.map)?;
        let mut cells = FxHashMap::default();
        let mut allowed = FxHashSet::default();
        for &id in &segment.overflow_blocks {
            cells.insert(id, column.table.blocks.shared_block(id)?);
            allowed.insert(id);
        }
        let weight =
            vectors.len() * size_of::<Plan>() + segment.overflow_blocks.len() * size_of::<Need>();
        let dtype = column.dtype().clone();
        let codec = Arc::new(ZstdSegment {
            column: Arc::clone(&column),
            part,
            base_blocks,
            cells,
            allowed,
            vectors,
        });
        let mut leaves: Vec<Arc<Plan>> = (0..codec.vectors.len())
            .map(|at| codec.vector_plan(at, Payloads::default()))
            .collect::<VortexResult<_>>()?;
        let mut plan = if leaves.len() == 1 {
            match Arc::try_unwrap(leaves.remove(0)) {
                Ok(plan) => plan,
                Err(arc) => Plan::concat(dtype, vec![arc])?,
            }
        } else {
            Plan::concat(dtype, leaves)?
        };
        for &id in &segment.overflow_blocks {
            plan = plan.holding(&codec.cells[&id]);
        }
        Ok(Step::Ready(Arc::new(plan), weight))
    })
}

fn parse_segment_header(
    seg: &DuckDbSegmentDesc,
    blocks: &BlockPayloadMap,
) -> VortexResult<Vec<VectorMeta>> {
    vortex_ensure!(seg.tuple_count > 0, "Empty DuckDB ZSTD segment");
    let count = usize::try_from(seg.tuple_count.div_ceil(ZSTD_VECTOR_SIZE))
        .map_err(|_| vortex_err!("DuckDB ZSTD vector count overflow"))?;
    let bytes = blocks.segment_slice(seg)?;

    let span = |width: usize| {
        count
            .checked_mul(width)
            .ok_or_else(|| vortex_err!("DuckDB ZSTD header overflow"))
    };
    let next = |off: usize, width: usize, align: usize| {
        off.checked_add(span(width)?)
            .ok_or_else(|| vortex_err!("DuckDB ZSTD header overflow"))
            .and_then(|end| align_up(end, align))
    };

    let offs_off = next(0, size_of::<i64>(), size_of::<u32>())?;
    let uncomp_off = next(offs_off, size_of::<u32>(), size_of::<u64>())?;
    let comp_off = next(uncomp_off, size_of::<u64>(), size_of::<u64>())?;
    let header_end = comp_off
        .checked_add(span(size_of::<u64>())?)
        .ok_or_else(|| vortex_err!("DuckDB ZSTD header overflow"))?;
    vortex_ensure!(
        header_end <= bytes.len(),
        "Truncated DuckDB ZSTD segment header (needed {header_end}, got {})",
        bytes.len()
    );

    let mut vectors = Vec::with_capacity(count);
    for idx in 0..count {
        let start_row = (idx as u64) * ZSTD_VECTOR_SIZE;
        let rows = usize::try_from((seg.tuple_count - start_row).min(ZSTD_VECTOR_SIZE))?;
        let page_id = read_le::<8, i64>(bytes, idx * 8, i64::from_le_bytes)?;
        let page_offset = read_le::<4, u32>(bytes, offs_off + idx * 4, u32::from_le_bytes)?;
        let uncompressed_size = usize::try_from(read_le::<8, u64>(
            bytes,
            uncomp_off + idx * 8,
            u64::from_le_bytes,
        )?)?;
        let compressed_size = usize::try_from(read_le::<8, u64>(
            bytes,
            comp_off + idx * 8,
            u64::from_le_bytes,
        )?)?;
        vortex_ensure!(
            if page_id == -1 {
                (page_offset as usize) >= header_end
            } else {
                page_id >= 0
            },
            "Invalid DuckDB ZSTD vector {idx} start ({page_id}, {page_offset})"
        );
        vectors.push(VectorMeta {
            start_row,
            rows,
            page_id,
            page_offset,
            uncompressed_size,
            compressed_size,
        });
    }
    Ok(vectors)
}

impl ZstdSegment {
    fn need(&self, id: i64) -> VortexResult<Cell<ByteBuffer>> {
        self.cells
            .get(&id)
            .cloned()
            .ok_or_else(|| vortex_err!("DuckDB block {id} is not one of its segment"))
    }

    fn vector_plan(self: &Arc<Self>, at: usize, extra: Payloads) -> VortexResult<Arc<Plan>> {
        let vec_meta = &self.vectors[at];
        let rows = vec_meta.rows as u64;
        let seg = &self.column.segments.data[self.part];
        let mut combined = self.base_blocks.map.clone();
        combined.extend(&extra.map);
        if let Some(id) = vec_meta.walk_chain(seg, &combined, &self.allowed, None)? {
            let need = self.need(id)?;
            let owner = Arc::clone(self);
            let contents = Cell::read((Cell::ready(extra), need), move |(prefix, block)| {
                let mut next = prefix.as_ref().clone();
                next.insert(id, block);
                Ok(Step::Ready(owner.vector_plan(at, next)?, size_of::<Plan>()))
            });
            return Ok(Arc::new(Plan::unopened(rows, self.dtype(), contents)));
        }
        let mut blocks = extra;
        blocks.extend(&self.base_blocks);
        let leaf = Codec::leaf(self, u32::try_from(at)?, Cell::ready(blocks));
        Ok(Arc::new(Plan::leaf(rows, leaf)))
    }
}

impl Codec for ZstdSegment {
    type Inputs = Cell<Payloads>;
    type Opened = OpenedVector;

    fn dtype(&self) -> DType {
        self.column.dtype().clone()
    }

    fn cuts(&self, _: u32, _: Option<&Self::Opened>) -> Cuts {
        Cuts::Anywhere
    }

    fn open(&self, part: u32, blocks: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let index = part as usize;
        let vec_meta = self
            .vectors
            .get(index)
            .ok_or_else(|| vortex_err!("DuckDB ZSTD vector {index} out of bounds"))?;
        let seg = &self.column.segments.data[self.part];

        let mut stream = Vec::new();
        let _ = vec_meta.walk_chain(seg, &blocks.map, &self.allowed, Some(&mut stream))?;

        let len_bytes = vec_meta.rows * size_of::<u32>();
        vortex_ensure!(
            stream.len() == len_bytes + vec_meta.compressed_size,
            "Truncated DuckDB ZSTD vector stream"
        );

        let mut offsets = Vec::with_capacity(vec_meta.rows + 1);
        offsets.push(0usize);
        let mut total = 0usize;
        for row in 0..vec_meta.rows {
            let slen = read_le::<4, u32>(&stream, row * 4, u32::from_le_bytes)? as usize;
            total = total
                .checked_add(slen)
                .ok_or_else(|| vortex_err!("DuckDB ZSTD cumulative string length overflow"))?;
            offsets.push(total);
        }
        vortex_ensure!(
            total == vec_meta.uncompressed_size,
            "DuckDB ZSTD vector {index} string lengths sum to {total}, expected {}",
            vec_meta.uncompressed_size
        );

        let raw = decompress_frame(&stream[len_bytes..], vec_meta.uncompressed_size)?;
        let rg_start = seg
            .row_start
            .checked_add(vec_meta.start_row)
            .ok_or_else(|| vortex_err!("DuckDB ZSTD row start overflow"))?;
        let rg_end = rg_start
            .checked_add(vec_meta.rows as u64)
            .ok_or_else(|| vortex_err!("DuckDB ZSTD row end overflow"))?;
        let valid = ValidityDecoder::decode_column_validity(
            &self.column.segments.validity,
            &self.column.segments.data,
            &blocks.map,
            &RowSet::from_range(rg_start..rg_end),
            self.column.def().nullable,
        )?;

        let weight = size_of::<OpenedVector>() + offsets.len() * size_of::<usize>() + raw.len();
        Ok(Step::Ready(
            OpenedVector {
                index,
                offsets,
                raw,
                valid,
            },
            weight,
        ))
    }

    fn decode(&self, run: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let dtype = self.dtype();
        let check_utf8 = dtype.is_utf8();
        let mut chunks = Vec::with_capacity(run.iter().len());
        for piece in run.iter() {
            let selected = piece.mask.true_count();
            let mut builder = VarBinViewBuilder::with_capacity_in(
                dtype.clone(),
                selected,
                BufferAllocatorRef::statically_allocated(),
            );
            if selected > 0 {
                let opened = piece.opened;
                let vec_rows = self.vectors[opened.index].rows;
                let (start, end) = (
                    usize::try_from(piece.rows.start)?,
                    usize::try_from(piece.rows.end)?,
                );
                vortex_ensure!(
                    start <= end && end <= vec_rows && piece.mask.len() == end - start,
                    "DuckDB ZSTD piece range {}..{} invalid for vector of {} rows",
                    piece.rows.start,
                    piece.rows.end,
                    vec_rows
                );
                for (i, row) in (start..end).enumerate() {
                    if !piece.mask.value(i) {
                        continue;
                    }
                    if !opened.valid.is_valid(row) {
                        builder.append_null();
                        continue;
                    }
                    let bytes = opened
                        .raw
                        .get(opened.offsets[row]..opened.offsets[row + 1])
                        .ok_or_else(|| vortex_err!("DuckDB ZSTD string slice out of bounds"))?;
                    if check_utf8 && std::str::from_utf8(bytes).is_err() {
                        vortex_bail!("Invalid UTF-8 in DuckDB ZSTD string at row {row}");
                    }
                    builder.append_value(bytes);
                }
            }
            chunks.push(builder.finish());
        }
        if chunks.is_empty() {
            return Ok(VarBinViewBuilder::with_capacity_in(
                dtype,
                0,
                BufferAllocatorRef::statically_allocated(),
            )
            .finish());
        }
        if chunks.len() == 1 {
            return Ok(chunks.remove(0));
        }
        Ok(ChunkedArray::try_new(chunks, dtype)?.into_array())
    }
}

fn decompress_frame(frame: &[u8], uncompressed_size: usize) -> VortexResult<Vec<u8>> {
    if frame.is_empty() {
        vortex_ensure!(
            uncompressed_size == 0,
            "Empty DuckDB ZSTD frame with non-zero uncompressed size {uncompressed_size}"
        );
        return Ok(Vec::new());
    }
    let mut decoder = zstd::stream::read::Decoder::with_buffer(frame)
        .map_err(|e| vortex_err!("Failed to initialize DuckDB ZSTD decoder: {e}"))?;
    let mut out = Vec::new();
    out.try_reserve_exact(uncompressed_size).map_err(|e| {
        vortex_err!("DuckDB ZSTD allocation failed ({uncompressed_size} bytes): {e}")
    })?;
    let limit = u64::try_from(uncompressed_size)?.saturating_add(1);
    decoder
        .by_ref()
        .take(limit)
        .read_to_end(&mut out)
        .map_err(|e| vortex_err!("Corrupt DuckDB ZSTD frame: {e}"))?;
    vortex_ensure!(
        out.len() == uncompressed_size,
        "DuckDB ZSTD frame decompressed to {} bytes, expected {uncompressed_size}",
        out.len()
    );
    decoder
        .finish_frame()
        .map_err(|e| vortex_err!("Corrupt DuckDB ZSTD frame epilogue: {e}"))?;
    vortex_ensure!(
        decoder.into_inner().is_empty(),
        "Trailing bytes after DuckDB ZSTD frame"
    );
    Ok(out)
}

#[inline]
fn align_up(offset: usize, align: usize) -> VortexResult<usize> {
    let mask = align - 1;
    offset
        .checked_add(mask)
        .map(|v| v & !mask)
        .ok_or_else(|| vortex_err!("DuckDB ZSTD alignment overflow"))
}

#[inline]
fn read_le<const N: usize, T>(
    buf: &[u8],
    offset: usize,
    from: fn([u8; N]) -> T,
) -> VortexResult<T> {
    let slice = buf
        .get(offset..offset + N)
        .ok_or_else(|| vortex_err!("Truncated DuckDB ZSTD integer at {offset}"))?;
    let mut arr = [0u8; N];
    arr.copy_from_slice(slice);
    Ok(from(arr))
}
