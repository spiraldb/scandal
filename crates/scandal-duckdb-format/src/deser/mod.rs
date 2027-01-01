//! Sans-IO `MetaBlockPointer` sub-block stream and DuckDB TLV `BinaryDeserializer`.

use std::sync::Arc;

use bytes::Bytes;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::header::{
    DEFAULT_BLOCK_HEADER_SIZE, DuckDbChecksum, DuckDbFileHeader, INVALID_BLOCK_ID, INVALID_INDEX,
    METADATA_BLOCK_COUNT,
};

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

/// Pre-fetched or lazily-populated, checksum-verified map of DuckDB metadata blocks (`block_id -> 262,136B payload`).
#[derive(Clone, Debug, Default)]
pub struct MetadataBlockStore {
    header: Option<DuckDbFileHeader>,
    sub_block_size: usize,
    blocks: Arc<RwLock<FxHashMap<i64, Bytes>>>,
    base: Option<Arc<MetadataBlockStore>>,
}

impl MetadataBlockStore {
    /// Creates a new `MetadataBlockStore` with `sub_block_size` (`4,088` B for default `256 KiB` blocks).
    #[must_use]
    pub fn new(sub_block_size: usize) -> Self {
        Self {
            header: None,
            sub_block_size,
            blocks: Arc::new(RwLock::new(FxHashMap::default())),
            base: None,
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

    pub(crate) fn file_header(&self) -> VortexResult<&DuckDbFileHeader> {
        self.header
            .as_ref()
            .ok_or_else(|| vortex_err!("missing DuckDB header"))
    }

    /// Bytes per block on disk.
    pub fn width(&self) -> VortexResult<u32> {
        u32::try_from(self.file_header()?.active_db.block_alloc_size)
            .map_err(|_| vortex_err!("oversized DuckDB block"))
    }

    /// Where block `id` starts in the file.
    pub fn offset(&self, id: i64) -> VortexResult<u64> {
        self.file_header()?.active_db.block_file_offset(id)
    }

    /// The payload of block `id`, if its checksum matches.
    pub fn verify(&self, id: i64, raw: Bytes) -> VortexResult<Bytes> {
        Self::verify_at(id, self.offset(id)?, self.width()?, raw)
    }

    pub(crate) fn verify_at(id: i64, offset: u64, width: u32, raw: Bytes) -> VortexResult<Bytes> {
        let len = width as usize;
        vortex_ensure!(
            raw.len() == len && raw.len() >= DEFAULT_BLOCK_HEADER_SIZE,
            "unexpected length for DuckDB block {id}"
        );
        DuckDbChecksum::verify_block(&raw, offset)?;
        Ok(raw.slice(DEFAULT_BLOCK_HEADER_SIZE..))
    }

    pub fn overlay(&self, extra: &[(i64, Bytes)]) -> Self {
        let mut map = FxHashMap::with_capacity_and_hasher(extra.len(), Default::default());
        for (id, payload) in extra {
            map.insert(*id, payload.clone());
        }
        Self {
            header: self.header.clone(),
            sub_block_size: self.sub_block_size,
            blocks: Arc::new(RwLock::new(map)),
            base: Some(Arc::new(self.clone())),
        }
    }

    /// Returns true if the block is already resident.
    #[must_use]
    pub fn contains(&self, id: i64) -> bool {
        self.blocks.read().contains_key(&id)
            || self.base.as_ref().is_some_and(|base| base.contains(id))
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
            return self
                .base
                .as_ref()
                .ok_or(MetaReadError::NeedBlock(bid))?
                .sub_block(ptr);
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
}

mod binary;
mod reader;

pub use self::binary::BinaryDeserializer;
pub(crate) use self::reader::Bookmark;
pub use self::reader::{MetaReadError, MetaReader, MetaResult};
