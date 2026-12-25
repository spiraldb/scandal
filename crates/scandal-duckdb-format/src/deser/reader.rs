//! Streaming block-chain reader (`MetaReader`) over [`MetadataBlockStore`].

use bytes::Bytes;
use vortex_error::{VortexError, vortex_err};

use super::{INVALID_INDEX, MAX_META_CHAIN_HOPS, MetaBlockPointer, MetadataBlockStore};

#[derive(Debug)]
pub enum MetaReadError {
    NeedBlock(i64),
    Corrupt(vortex_error::VortexError),
}

impl From<VortexError> for MetaReadError {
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
    pub pointer: MetaBlockPointer,
    hops: usize,
}

impl Bookmark {
    /// Bytes of the stream up to here, including what the first sub-block holds for others.
    pub fn position(&self, store: &MetadataBlockStore) -> usize {
        self.hops * store.sub_block_size + self.pointer.offset as usize
    }

    pub fn position_in_block(&self, store: &MetadataBlockStore) -> usize {
        self.pointer.sub_block_index() * store.sub_block_size + self.pointer.offset as usize
    }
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
