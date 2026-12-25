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

/// Maximum metadata blocks retained inside a reusable `DuckDbFile`'s in-file block map.
pub(crate) const MAX_RETAINED_BLOCKS: usize = 512;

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

    /// Bytes of the sub-blocks of a block.
    pub(crate) fn block_payload(&self) -> usize {
        self.sub_block_size * METADATA_BLOCK_COUNT
    }

    /// Where block `id` starts in the file.
    pub fn offset(&self, id: i64) -> VortexResult<u64> {
        self.file_header()?.active_db.block_file_offset(id)
    }

    pub(crate) fn valid_hint(&self, id: i64) -> bool {
        self.header.as_ref().is_some_and(|header| {
            u64::try_from(id).is_ok_and(|value| value < header.active_db.block_count)
        })
    }

    /// The payload of block `id`, if its checksum matches.
    pub fn verify(&self, id: i64, raw: Bytes) -> VortexResult<Bytes> {
        let len = self.width()? as usize;
        let offset = self.offset(id)?;
        vortex_ensure!(
            raw.len() == len && raw.len() >= DEFAULT_BLOCK_HEADER_SIZE,
            "unexpected length for DuckDB block {id}"
        );
        DuckDbChecksum::verify_block(&raw, offset)?;
        Ok(raw.slice(DEFAULT_BLOCK_HEADER_SIZE..))
    }

    pub(crate) fn load_image(&self, id: i64, bytes: &Bytes) -> VortexResult<()> {
        let offset = self.offset(id)?;
        let len = self.width()? as usize;
        let start =
            usize::try_from(offset).map_err(|_| vortex_err!("DuckDB block offset overflow"))?;
        let end = start
            .checked_add(len)
            .filter(|&end| end <= bytes.len())
            .ok_or_else(|| vortex_err!("truncated DuckDB image at block {id}"))?;
        self.insert(id, self.verify(id, bytes.slice(start..end))?);
        Ok(())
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

    /// Creates a private read-only overlay containing `extra` verified blocks
    /// above `self` so `FetchDecode::decode` can verify and advance in one
    /// compute turn without mutating the shared store prior to acceptance.
    pub fn overlay(&self, extra: &[(i64, Bytes)]) -> Self {
        let mut map = FxHashMap::with_capacity_and_hasher(extra.len(), Default::default());
        for (id, payload) in extra {
            map.insert(*id, payload.clone());
        }
        Self {
            header: self.header.clone(),
            sub_block_size: self.sub_block_size,
            blocks: Arc::new(RwLock::new(map)),
            retention: Retention::Operation(Arc::new(self.clone())),
        }
    }

    /// Commits a verified block payload into the store. When `detach` is true,
    /// copies the bytes to release any host-reserving transfer grant while
    /// keeping the reusable file independent of the opening execution.
    pub(crate) fn insert_retained(&self, block_id: i64, payload: Bytes, detach: bool) {
        let payload = if detach {
            Bytes::copy_from_slice(&payload)
        } else {
            payload
        };
        let mut blocks = self.blocks.write();
        if let std::collections::hash_map::Entry::Vacant(entry) = blocks.entry(block_id) {
            entry.insert(payload);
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
                    self.load_image(bid, bytes)?;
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
mod binary;
mod reader;

pub use self::binary::BinaryDeserializer;
pub(crate) use self::reader::Bookmark;
pub use self::reader::{MetaReadError, MetaReader, MetaResult};
