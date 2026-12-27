//! Unified DuckDB segment & column decoders (`BlockPayloadMap` + `DuckDbColumnDecoder`).

pub mod alp;
pub mod bitpack;
pub mod primitive;
pub mod string;
pub mod validity;

use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use scandal::kernel::RowSet;

use self::primitive::PrimitiveDecoder;
use self::string::{SegmentDictCache, StringDecoder};
use self::validity::ValidityDecoder;
use crate::catalog::{DuckDbColumnDef, DuckDbColumnSegments, DuckDbSegmentDesc};
use crate::types::DuckDbType;

/// Zero-copy checksum-verified map of physical DuckDB data block payloads (`block_id -> 262,136B ByteBuffer`).
#[derive(Clone, Debug, Default)]
pub struct BlockPayloadMap {
    blocks: FxHashMap<i64, ByteBuffer>,
}

impl BlockPayloadMap {
    /// Creates an empty `BlockPayloadMap` with `capacity`.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            blocks: FxHashMap::with_capacity_and_hasher(capacity, Default::default()),
        }
    }

    /// Inserts a zero-copy checksum-verified block payload (`header_size` already stripped).
    pub fn insert(&mut self, block_id: i64, payload: ByteBuffer) {
        self.blocks.insert(block_id, payload);
    }

    /// Adds the blocks of `other`, sharing their bytes.
    pub fn extend(&mut self, other: &Self) {
        let blocks = other.blocks.iter();
        self.blocks
            .extend(blocks.map(|(&id, block)| (id, block.clone())));
    }

    /// Returns `true` iff `block_id` is already present.
    #[inline]
    #[must_use]
    pub fn contains(&self, block_id: i64) -> bool {
        self.blocks.contains_key(&block_id)
    }

    /// Borrows the full payload slice (`262,136` B) for `block_id`.
    pub fn block_payload(&self, block_id: i64) -> VortexResult<&[u8]> {
        self.blocks
            .get(&block_id)
            .map(ByteBuffer::as_slice)
            .ok_or_else(|| vortex_err!("Missing DuckDB data block {block_id} in ReadBuffers"))
    }

    /// Borrows the bounded byte slice for `seg` (`payload[offset..offset + byte_size]` or `payload[offset..]`).
    pub fn segment_slice(&self, seg: &DuckDbSegmentDesc) -> VortexResult<&[u8]> {
        let payload = self.block_payload(seg.block.block_id)?;
        let start = seg.block.offset as usize;
        vortex_ensure!(
            start <= payload.len(),
            "DuckDB segment offset {start} exceeds block payload length {}",
            payload.len()
        );
        if let Some(sz) = seg.byte_size {
            let end = start
                .checked_add(sz as usize)
                .ok_or_else(|| vortex_err!("Segment byte_size overflow"))?;
            vortex_ensure!(
                end <= payload.len(),
                "DuckDB segment end {end} exceeds block payload length {}",
                payload.len()
            );
            Ok(&payload[start..end])
        } else {
            Ok(&payload[start..])
        }
    }

    /// Returns a zero-copy [`ByteBuffer`] slice for `seg` (`payload[offset..offset + byte_size]` or `payload[offset..]`).
    pub fn segment_buffer(&self, seg: &DuckDbSegmentDesc) -> VortexResult<ByteBuffer> {
        let payload = self.blocks.get(&seg.block.block_id).ok_or_else(|| {
            vortex_err!(
                "Missing DuckDB data block {} in ReadBuffers",
                seg.block.block_id
            )
        })?;
        let start = seg.block.offset as usize;
        vortex_ensure!(
            start <= payload.len(),
            "DuckDB segment offset {start} exceeds block payload length {}",
            payload.len()
        );
        if let Some(sz) = seg.byte_size {
            let end = start
                .checked_add(sz as usize)
                .ok_or_else(|| vortex_err!("Segment byte_size overflow"))?;
            vortex_ensure!(
                end <= payload.len(),
                "DuckDB segment end {end} exceeds block payload length {}",
                payload.len()
            );
            Ok(payload.slice(start..end))
        } else {
            Ok(payload.slice(start..payload.len()))
        }
    }
}

/// Top-level column decoder dispatching fixed-width vs variable-width DuckDB segments into Vortex [`ArrayRef`].
pub struct DuckDbColumnDecoder;

impl DuckDbColumnDecoder {
    /// Decodes row-group-local `rows` for `col` across `segments` using `blocks`.
    pub fn decode_column(
        col: &DuckDbColumnDef,
        segments: &DuckDbColumnSegments,
        blocks: &BlockPayloadMap,
        rows: &RowSet,
    ) -> VortexResult<ArrayRef> {
        Self::decode_column_with_dict_cache(col, segments, blocks, rows, None)
    }

    /// Decodes row-group-local `rows` for `col`, reusing decoded `Dictionary`/`DictFsst` value
    /// arrays from `dict_cache` when provided.
    pub fn decode_column_with_dict_cache(
        col: &DuckDbColumnDef,
        segments: &DuckDbColumnSegments,
        blocks: &BlockPayloadMap,
        rows: &RowSet,
        dict_cache: Option<&SegmentDictCache>,
    ) -> VortexResult<ArrayRef> {
        let validity = ValidityDecoder::decode_column_validity(
            &segments.validity,
            &segments.data,
            blocks,
            rows,
            col.nullable,
        )?;
        match col.duckdb_type {
            DuckDbType::Varchar | DuckDbType::Blob | DuckDbType::Uuid | DuckDbType::UHugeInt => {
                StringDecoder::decode_varbin_column_cached(
                    col,
                    &segments.data,
                    blocks,
                    rows,
                    &validity,
                    dict_cache,
                )
            }
            _ => {
                PrimitiveDecoder::decode_fixed_column(col, &segments.data, blocks, rows, &validity)
            }
        }
    }
}
