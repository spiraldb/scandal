//! Sans-IO `MetaBlockPointer` sub-block stream and DuckDB TLV `BinaryDeserializer`.

use std::sync::Arc;

use bytes::Bytes;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::header::{DuckDbFileHeader, INVALID_BLOCK_ID, INVALID_INDEX, METADATA_BLOCK_COUNT};

/// Field tag (`0xFFFF`) terminating every serialized DuckDB TLV object.
pub const MESSAGE_TERMINATOR_FIELD_ID: u16 = 0xFFFF;

/// Maximum sub-block hops permitted in a single `MetaReader` chain (prevents corrupt cycle loops).
const MAX_META_CHAIN_HOPS: usize = 1_048_576;

/// Pointer to a metadata stream position inside a `MetadataManager` 64-subblock container.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct MetaBlockPointer {
    pub block_pointer: u64,
    pub offset: u32,
}

impl MetaBlockPointer {
    /// Constructs a `MetaBlockPointer` from `(block_pointer, offset)`.
    #[inline]
    #[must_use]
    pub const fn new(block_pointer: u64, offset: u32) -> Self {
        Self {
            block_pointer,
            offset,
        }
    }

    /// Returns `true` iff `block_pointer` points to a valid on-disk metadata sub-block.
    #[inline]
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        self.block_pointer != INVALID_INDEX
            && (self.block_pointer & 0x00FF_FFFF_FFFF_FFFF) != 0x00FF_FFFF_FFFF_FFFF
    }

    /// Extracts the physical `block_id` (`bits 0..56`).
    #[inline]
    #[must_use]
    pub fn block_id(&self) -> i64 {
        let raw = self.block_pointer & 0x00FF_FFFF_FFFF_FFFF;
        if raw == 0x00FF_FFFF_FFFF_FFFF {
            INVALID_BLOCK_ID
        } else {
            i64::try_from(raw).unwrap_or(INVALID_BLOCK_ID)
        }
    }

    /// Extracts the sub-block index (`0..64`, `bits 56..64`).
    #[inline]
    #[must_use]
    pub const fn sub_block_index(&self) -> usize {
        ((self.block_pointer >> 56) & 0xFF) as usize
    }
}

/// Physical `(block_id, offset)` pointer for column data segments (`BlockPointer` in DuckDB).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct DataBlockPointer {
    pub block_id: i64,
    pub offset: u32,
}

impl Default for DataBlockPointer {
    fn default() -> Self {
        Self {
            block_id: INVALID_BLOCK_ID,
            offset: 0,
        }
    }
}

impl DataBlockPointer {
    /// Returns `true` iff `block_id >= 0`.
    #[inline]
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        self.block_id >= 0
    }
}

#[derive(Clone, Debug, Default)]
enum Retention {
    #[default]
    Reusable,
    Image(Bytes),
    Execution,
    // Deferred reads can populate a shared descriptor cache, but their
    // backing bytes die with this one evidence or expansion operation.
    Operation(Arc<MetadataBlockStore>),
}

/// Pre-fetched or lazily-populated, checksum-verified map of DuckDB metadata blocks (`block_id -> 262,136B payload`).
#[derive(Clone, Debug, Default)]
pub struct MetadataBlockStore {
    header: Option<DuckDbFileHeader>,
    sub_block_size: usize,
    blocks: Arc<RwLock<FxHashMap<i64, Bytes>>>,
    retention: Retention,
}

impl MetadataBlockStore {
    /// Creates a new `MetadataBlockStore` with `sub_block_size` (`4,088` B for default `256 KiB` blocks).
    #[must_use]
    pub fn new(sub_block_size: usize) -> Self {
        Self {
            header: None,
            sub_block_size,
            blocks: Arc::new(RwLock::new(FxHashMap::default())),
            retention: Retention::Reusable,
        }
    }

    /// Creates a `MetadataBlockStore` configured from `header` (`metadata_sub_block_size()`).
    #[must_use]
    pub fn with_header(header: DuckDbFileHeader) -> Self {
        let sub_block_size = header.active_db.metadata_sub_block_size();
        Self {
            header: Some(header),
            ..Self::new(sub_block_size)
        }
    }

    /// Returns the attached `DuckDbFileHeader` if present.
    #[inline]
    #[must_use]
    pub const fn header(&self) -> Option<&DuckDbFileHeader> {
        self.header.as_ref()
    }

    pub(crate) fn execution(header: DuckDbFileHeader) -> Self {
        Self {
            retention: Retention::Execution,
            ..Self::with_header(header)
        }
    }

    pub(crate) fn retain_image(&mut self, bytes: Bytes) {
        self.retention = Retention::Image(bytes);
    }

    pub(crate) fn image(&self) -> Option<&Bytes> {
        match &self.retention {
            Retention::Image(bytes) => Some(bytes),
            Retention::Operation(base) => base.image(),
            _ => None,
        }
    }

    pub(crate) fn reusable(&self) -> bool {
        matches!(self.retention, Retention::Reusable | Retention::Image(_))
    }

    pub(crate) fn operation(self: &Arc<Self>) -> Self {
        debug_assert!(!matches!(self.retention, Retention::Operation(_)));
        Self {
            retention: Retention::Operation(Arc::clone(self)),
            header: self.header.clone(),
            ..Self::new(self.sub_block_size)
        }
    }

    /// Returns true if the block is already resident.
    #[must_use]
    pub fn contains(&self, id: i64) -> bool {
        self.blocks.read().contains_key(&id)
            || matches!(&self.retention, Retention::Operation(base) if base.contains(id))
    }

    /// Publish an immutable verified payload. Release racing owners outside the lock.
    pub fn insert(&self, block_id: i64, payload: Bytes) {
        let mut blocks = self.blocks.write();
        if let std::collections::hash_map::Entry::Vacant(entry) = blocks.entry(block_id) {
            entry.insert(payload);
        }
    }

    /// Returns the number of loaded metadata blocks.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        self.blocks.read().len()
    }

    /// Returns `true` if no metadata blocks are loaded.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.blocks.read().is_empty()
    }

    /// Looks up a single zero-copy metadata sub-block slice (`sub_block_size` bytes).
    pub fn sub_block(&self, ptr: MetaBlockPointer) -> Result<Bytes, MetaReadError> {
        if !ptr.is_valid() {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "Invalid MetaBlockPointer {ptr:?}"
            )));
        }
        let idx = ptr.sub_block_index();
        if idx >= METADATA_BLOCK_COUNT {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "Metadata sub-block index {idx} >= {METADATA_BLOCK_COUNT}"
            )));
        }
        let bid = ptr.block_id();
        let guard = self.blocks.read();
        let Some(block_bytes) = guard.get(&bid) else {
            drop(guard);
            return match &self.retention {
                Retention::Operation(base) => base.sub_block(ptr),
                Retention::Image(bytes) => {
                    let header = self
                        .header()
                        .ok_or_else(|| vortex_err!("missing image header"))?;
                    crate::metadata::Block::new(header, bid)?.load(self, bytes)?;
                    self.sub_block(ptr)
                }
                _ => Err(MetaReadError::NeedBlock(bid)),
            };
        };
        let start = idx * self.sub_block_size;
        let end = start + self.sub_block_size;
        if end > block_bytes.len() {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "Metadata block {bid} payload ({}) shorter than sub-block end {end}",
                block_bytes.len()
            )));
        }
        Ok(block_bytes.slice(start..end))
    }

    /// Check at most one container's worth of links without parsing descriptors.
    /// A stream may span several sub-blocks of an already resident block.
    pub(crate) fn is_resident_chain(&self, mut ptr: MetaBlockPointer) -> bool {
        // A whole image never incurs metadata I/O. Verification belongs to
        // the consumer of the descriptor, not cost estimation.
        if self.image().is_some() {
            return true;
        }
        for _ in 0..METADATA_BLOCK_COUNT {
            let Ok(sub) = self.sub_block(ptr) else {
                return false;
            };
            let Some(header) = sub.first_chunk::<8>() else {
                return false;
            };
            ptr = MetaBlockPointer::new(u64::from_le_bytes(*header), 0);
            if !ptr.is_valid() {
                return true;
            }
        }
        false
    }

    /// Follows the `next_block` (`u64` LE at byte `0..8` of each sub-block) linked list starting at
    /// `start` and appends any unloaded `block_id`s to `missing`.
    pub fn collect_chain_missing(
        &self,
        start: MetaBlockPointer,
        missing: &mut Vec<i64>,
    ) -> VortexResult<()> {
        if !start.is_valid() {
            return Ok(());
        }
        let mut cur = start;
        let mut hops = 0usize;
        while cur.is_valid() {
            hops += 1;
            vortex_ensure!(
                hops <= MAX_META_CHAIN_HOPS,
                "Metadata sub-block chain exceeded {MAX_META_CHAIN_HOPS} hops (cycle detected)"
            );
            match self.sub_block(cur) {
                Ok(sub) => {
                    let mut arr = [0u8; 8];
                    arr.copy_from_slice(&sub[..8]);
                    let next_raw = u64::from_le_bytes(arr);
                    if next_raw == INVALID_INDEX {
                        break;
                    }
                    cur = MetaBlockPointer::new(next_raw, 0);
                }
                Err(MetaReadError::NeedBlock(bid)) => {
                    if !missing.contains(&bid) {
                        missing.push(bid);
                    }
                    break;
                }
                Err(MetaReadError::Corrupt(err)) => return Err(err),
            }
        }
        Ok(())
    }
}

/// Sans-IO error returned by [`MetaReader`] / [`BinaryDeserializer`] when an unloaded metadata block
/// is encountered (allowing the caller to batch-fetch missing blocks via `IoScheduler`).
#[derive(Debug)]
pub enum MetaReadError {
    NeedBlock(i64),
    Corrupt(vortex_error::VortexError),
}

impl From<vortex_error::VortexError> for MetaReadError {
    fn from(err: vortex_error::VortexError) -> Self {
        Self::Corrupt(err)
    }
}

pub type MetaResult<T> = Result<T, MetaReadError>;

/// Sequential reader over a linked chain of `4,088`-byte metadata sub-blocks (`MetadataReader` in DuckDB).
pub struct MetaReader<'a> {
    store: &'a MetadataBlockStore,
    active_ptr: MetaBlockPointer,
    next_ptr: MetaBlockPointer,
    has_next_block: bool,
    next_offset: usize,
    cur_sub: Bytes,
    offset: usize,
    hops: usize,
}

/// Resume only at a completed field boundary on the same immutable store.
#[derive(Clone, Copy)]
pub(crate) struct Bookmark {
    pointer: MetaBlockPointer,
    hops: usize,
}

impl<'a> MetaReader<'a> {
    /// Opens a `MetaReader` positioned at `pointer`.
    #[must_use]
    pub fn new(store: &'a MetadataBlockStore, pointer: MetaBlockPointer) -> Self {
        Self {
            store,
            active_ptr: pointer,
            next_ptr: pointer,
            has_next_block: pointer.is_valid(),
            next_offset: pointer.offset as usize,
            cur_sub: Bytes::new(),
            offset: 0,
            hops: 0,
        }
    }

    pub(crate) fn bookmark(&self) -> MetaResult<Bookmark> {
        Ok(Bookmark {
            pointer: self.current_pointer()?,
            hops: self.hops,
        })
    }

    pub(crate) fn resume(store: &'a MetadataBlockStore, bookmark: Bookmark) -> MetaResult<Self> {
        let mut reader = Self::new(store, bookmark.pointer);
        // Reopening the current sub-block counts it once again.
        reader.hops = bookmark.hops.saturating_sub(1);
        reader.advance_block()?;
        Ok(reader)
    }

    /// Returns the `MetaBlockPointer` at the current stream position (`MetadataReader::GetMetaBlockPointer`).
    pub fn current_pointer(&self) -> MetaResult<MetaBlockPointer> {
        if self.cur_sub.is_empty() {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "MetaReader::current_pointer called before reading any block"
            )));
        }
        let off = u32::try_from(self.offset)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("Meta offset overflow: {e}")))?;
        Ok(MetaBlockPointer::new(self.active_ptr.block_pointer, off))
    }

    fn advance_block(&mut self) -> MetaResult<()> {
        if !self.has_next_block {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "Unexpected EOF in DuckDB MetadataReader"
            )));
        }
        self.hops += 1;
        if self.hops > MAX_META_CHAIN_HOPS {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "DuckDB MetadataReader exceeded {MAX_META_CHAIN_HOPS} sub-block hops"
            )));
        }
        let cur_ptr = self.next_ptr;
        let sub = self.store.sub_block(cur_ptr)?;
        self.active_ptr = MetaBlockPointer::new(cur_ptr.block_pointer, 0);

        let mut arr = [0u8; 8];
        arr.copy_from_slice(&sub[..8]);
        let next_raw = u64::from_le_bytes(arr);
        if next_raw == INVALID_INDEX {
            self.has_next_block = false;
        } else {
            self.next_ptr = MetaBlockPointer::new(next_raw, 0);
        }

        let start_off = self.next_offset.max(8);
        if start_off > sub.len() {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "MetaBlockPointer offset {start_off} exceeds sub-block size {}",
                sub.len()
            )));
        }
        self.cur_sub = sub;
        self.offset = start_off;
        self.next_offset = 8;
        Ok(())
    }

    /// Reads exact `dst.len()` bytes across sub-block boundaries.
    pub fn read_exact(&mut self, mut dst: &mut [u8]) -> MetaResult<()> {
        while !dst.is_empty() {
            if self.offset >= self.cur_sub.len() {
                self.advance_block()?;
            }
            let avail = self.cur_sub.len() - self.offset;
            let take = avail.min(dst.len());
            dst[..take].copy_from_slice(&self.cur_sub[self.offset..self.offset + take]);
            self.offset += take;
            dst = &mut dst[take..];
        }
        Ok(())
    }

    /// Skips `len` bytes across sub-block boundaries without allocating.
    pub fn skip_bytes(&mut self, mut len: usize) -> MetaResult<()> {
        while len > 0 {
            if self.offset >= self.cur_sub.len() {
                self.advance_block()?;
            }
            let avail = self.cur_sub.len() - self.offset;
            let take = avail.min(len);
            self.offset += take;
            len -= take;
        }
        Ok(())
    }

    /// Reads a single raw byte (`u8`).
    #[inline]
    pub fn read_u8_raw(&mut self) -> MetaResult<u8> {
        let mut b = [0u8; 1];
        self.read_exact(&mut b)?;
        Ok(b[0])
    }

    /// Reads a raw little-endian `u16` (used for TLV field IDs and raw masks).
    #[inline]
    pub fn read_u16_raw_le(&mut self) -> MetaResult<u16> {
        let mut b = [0u8; 2];
        self.read_exact(&mut b)?;
        Ok(u16::from_le_bytes(b))
    }

    /// Reads a raw little-endian `u32`.
    #[inline]
    pub fn read_u32_raw_le(&mut self) -> MetaResult<u32> {
        let mut b = [0u8; 4];
        self.read_exact(&mut b)?;
        Ok(u32::from_le_bytes(b))
    }

    /// Reads a raw little-endian `u64` (`WriteStream::Write<uint64_t>` in DuckDB).
    #[inline]
    pub fn read_u64_raw_le(&mut self) -> MetaResult<u64> {
        let mut b = [0u8; 8];
        self.read_exact(&mut b)?;
        Ok(u64::from_le_bytes(b))
    }

    /// Reads a raw little-endian `i64` (`WriteStream::Write<block_id_t>` in DuckDB).
    #[inline]
    pub fn read_i64_raw_le(&mut self) -> MetaResult<i64> {
        let mut b = [0u8; 8];
        self.read_exact(&mut b)?;
        Ok(i64::from_le_bytes(b))
    }

    /// Reads an IEEE-754 little-endian `f32`.
    #[inline]
    pub fn read_f32_le(&mut self) -> MetaResult<f32> {
        let mut b = [0u8; 4];
        self.read_exact(&mut b)?;
        Ok(f32::from_le_bytes(b))
    }

    /// Reads an IEEE-754 little-endian `f64`.
    #[inline]
    pub fn read_f64_le(&mut self) -> MetaResult<f64> {
        let mut b = [0u8; 8];
        self.read_exact(&mut b)?;
        Ok(f64::from_le_bytes(b))
    }
}

/// DuckDB TLV binary deserializer (`src/common/serializer/binary_deserializer.cpp` + `encoding_util.hpp`).
pub struct BinaryDeserializer<'r, 's> {
    reader: &'r mut MetaReader<'s>,
    peeked_field: Option<u16>,
}

impl<'r, 's> BinaryDeserializer<'r, 's> {
    /// Wraps a `MetaReader` in a `BinaryDeserializer`.
    #[must_use]
    pub const fn new(reader: &'r mut MetaReader<'s>) -> Self {
        Self {
            reader,
            peeked_field: None,
        }
    }

    pub(crate) fn bookmark(&self) -> MetaResult<Bookmark> {
        debug_assert!(self.peeked_field.is_none());
        self.reader.bookmark()
    }

    /// Peeks the next `u16` field tag without consuming it.
    pub fn peek_field(&mut self) -> MetaResult<u16> {
        if let Some(fid) = self.peeked_field {
            return Ok(fid);
        }
        let fid = self.reader.read_u16_raw_le()?;
        self.peeked_field = Some(fid);
        Ok(fid)
    }

    /// Consumes and returns the next `u16` field tag.
    pub fn next_field(&mut self) -> MetaResult<u16> {
        if let Some(fid) = self.peeked_field.take() {
            return Ok(fid);
        }
        self.reader.read_u16_raw_le()
    }

    /// Consumes `MESSAGE_TERMINATOR_FIELD_ID` (`0xFFFF`) at the end of an object.
    pub fn end_object(&mut self) -> MetaResult<()> {
        let fid = self.next_field()?;
        if fid != MESSAGE_TERMINATOR_FIELD_ID {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "Expected DuckDB object terminator 0xFFFF, found field_id {fid}"
            )));
        }
        Ok(())
    }

    /// Expects and consumes a mandatory `expected_field_id`.
    pub fn expect_field(&mut self, expected_field_id: u16, name: &'static str) -> MetaResult<()> {
        let fid = self.next_field()?;
        if fid != expected_field_id {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "Expected DuckDB field {expected_field_id} ({name}), got {fid}"
            )));
        }
        Ok(())
    }

    /// Consumes `field_id` if present next in the object, returning `true`.
    pub fn try_consume_field(&mut self, field_id: u16) -> MetaResult<bool> {
        if self.peek_field()? == field_id {
            self.peeked_field = None;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Reads a 1-byte boolean (`ReadBool`).
    #[inline]
    pub fn read_bool(&mut self) -> MetaResult<bool> {
        Ok(self.reader.read_u8_raw()? != 0)
    }

    /// Reads an unsigned LEB128 varint up to `max_bits` (`8`, `16`, `32`, `64`).
    pub fn read_varint_u64(&mut self, max_bits: u32) -> MetaResult<u64> {
        let mut result = 0u64;
        let mut shift = 0u32;
        loop {
            let byte = self.reader.read_u8_raw()?;
            if shift >= max_bits {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unsigned LEB128 overflow (max_bits={max_bits})"
                )));
            }
            result |= u64::from(byte & 0x7F) << shift;
            shift += 7;
            if (byte & 0x80) == 0 {
                return Ok(result);
            }
        }
    }

    /// Reads a signed two's-complement LEB128 integer (`EncodingUtil::DecodeSignedLEB128<T>`).
    pub fn read_varint_i64(&mut self, max_bits: u32) -> MetaResult<i64> {
        let mut result = 0u64;
        let mut shift = 0u32;
        let last_byte: u8;
        loop {
            let byte = self.reader.read_u8_raw()?;
            if shift >= max_bits {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Signed LEB128 overflow (max_bits={max_bits})"
                )));
            }
            result |= u64::from(byte & 0x7F) << shift;
            shift += 7;
            if (byte & 0x80) == 0 {
                last_byte = byte;
                break;
            }
        }
        if shift < 64 && (last_byte & 0x40) != 0 {
            result |= (!0u64) << shift;
        }
        if max_bits < 64 {
            let sign_bit = 1u64 << (max_bits - 1);
            let mask = (1u64 << max_bits) - 1;
            result &= mask;
            if (result & sign_bit) != 0 {
                result |= !mask;
            }
        }
        Ok(i64::from_ne_bytes(result.to_ne_bytes()))
    }

    #[inline]
    pub fn read_u8(&mut self) -> MetaResult<u8> {
        let v = self.read_varint_u64(8)?;
        u8::try_from(v).map_err(|e| MetaReadError::Corrupt(vortex_err!("u8 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_i8(&mut self) -> MetaResult<i8> {
        let v = self.read_varint_i64(8)?;
        i8::try_from(v).map_err(|e| MetaReadError::Corrupt(vortex_err!("i8 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_u16(&mut self) -> MetaResult<u16> {
        let v = self.read_varint_u64(16)?;
        u16::try_from(v)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("u16 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_i16(&mut self) -> MetaResult<i16> {
        let v = self.read_varint_i64(16)?;
        i16::try_from(v)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("i16 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_u32(&mut self) -> MetaResult<u32> {
        let v = self.read_varint_u64(32)?;
        u32::try_from(v)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("u32 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_i32(&mut self) -> MetaResult<i32> {
        let v = self.read_varint_i64(32)?;
        i32::try_from(v)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("i32 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_u64(&mut self) -> MetaResult<u64> {
        self.read_varint_u64(64)
    }

    #[inline]
    pub fn read_i64(&mut self) -> MetaResult<i64> {
        self.read_varint_i64(64)
    }

    /// Reads a DuckDB `hugeint_t` (`upper: varint i64`, `lower: varint u64`).
    #[inline]
    pub fn read_i128(&mut self) -> MetaResult<i128> {
        let upper = self.read_i64()?;
        let lower = self.read_u64()?;
        Ok((i128::from(upper) << 64) | i128::from(lower))
    }

    /// Reads a DuckDB `uhugeint_t` (`upper: varint u64`, `lower: varint u64`).
    #[inline]
    pub fn read_u128(&mut self) -> MetaResult<u128> {
        let upper = self.read_u64()?;
        let lower = self.read_u64()?;
        Ok((u128::from(upper) << 64) | u128::from(lower))
    }

    #[inline]
    pub fn read_f32(&mut self) -> MetaResult<f32> {
        self.reader.read_f32_le()
    }

    #[inline]
    pub fn read_f64(&mut self) -> MetaResult<f64> {
        self.reader.read_f64_le()
    }

    /// Reads a length-prefixed UTF-8 string (`ReadString`).
    pub fn read_string(&mut self) -> MetaResult<String> {
        let bytes = self.read_bytes()?;
        String::from_utf8(bytes).map_err(|e| {
            MetaReadError::Corrupt(vortex_err!("Invalid UTF-8 string in DuckDB metadata: {e}"))
        })
    }

    /// Reads a length-prefixed byte vector (`ReadString` / `ReadDataPtr`).
    pub fn read_bytes(&mut self) -> MetaResult<Vec<u8>> {
        let len = usize::try_from(self.read_u64()?)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("Blob length overflow: {e}")))?;
        let mut buf = vec![0u8; len];
        self.reader.read_exact(&mut buf)?;
        Ok(buf)
    }

    /// Skips a length-prefixed byte blob / string without heap allocation.
    pub fn skip_bytes_blob(&mut self) -> MetaResult<()> {
        let len = usize::try_from(self.read_u64()?)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("Blob length overflow: {e}")))?;
        self.reader.skip_bytes(len)
    }

    /// Reads list count (`OnListBegin`).
    #[inline]
    pub fn read_list_len(&mut self) -> MetaResult<usize> {
        let n = self.read_u64()?;
        usize::try_from(n)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("List length overflow: {e}")))
    }

    /// Reads a `MetaBlockPointer` object (`100: block_pointer`, `101: offset`).
    pub fn read_meta_block_pointer(&mut self) -> MetaResult<MetaBlockPointer> {
        let mut bp = INVALID_INDEX;
        let mut off = 0u32;
        while self.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
            match self.next_field()? {
                100 => bp = self.read_u64()?,
                101 => off = self.read_u32()?,
                other => {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unexpected field {other} in MetaBlockPointer"
                    )));
                }
            }
        }
        self.end_object()?;
        Ok(MetaBlockPointer::new(bp, off))
    }

    /// Reads a `BlockPointer` object (`100: block_id (i64)`, `101: offset (u32)`).
    pub fn read_data_block_pointer(&mut self) -> MetaResult<DataBlockPointer> {
        let mut block_id = INVALID_BLOCK_ID;
        let mut offset = 0u32;
        while self.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
            match self.next_field()? {
                100 => block_id = self.read_i64()?,
                101 => offset = self.read_u32()?,
                other => {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unexpected field {other} in BlockPointer"
                    )));
                }
            }
        }
        self.end_object()?;
        Ok(DataBlockPointer { block_id, offset })
    }
}
