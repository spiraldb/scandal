//! DuckDB single-file `MainHeader`, dual `DatabaseHeader`, block checksum, and block layout (`v1.0`–`v2.0`).

use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

/// Size of each of the 3 file header pages (`MainHeader`, `DatabaseHeader 0`, `DatabaseHeader 1`).
pub const FILE_HEADER_SIZE: usize = 4096;

/// Byte offset where block `0` starts (`3 * 4096 = 12,288`).
pub const BLOCK_START: u64 = (FILE_HEADER_SIZE as u64) * 3;

/// Default 8-byte checksum header preceding every unencrypted DuckDB block and header page.
pub const DEFAULT_BLOCK_HEADER_SIZE: usize = 8;

/// Default DuckDB block allocation size (`256 KiB = 262,144` bytes).
pub const DEFAULT_BLOCK_ALLOC_SIZE: u64 = 262_144;

/// Number of metadata sub-blocks packed inside one `MetadataManager` block (`64`).
pub const METADATA_BLOCK_COUNT: usize = 64;

/// Sentinel `idx_t` / `u64` marking an absent block pointer (`u64::MAX`).
pub const INVALID_INDEX: u64 = u64::MAX;

/// Sentinel `block_id_t` (`i64`) marking an in-memory / constant / absent block (`-1`).
pub const INVALID_BLOCK_ID: i64 = -1;

pub(crate) const STANDARD_VECTOR_SIZE: usize = 2048;

const MAGIC_BYTES: &[u8; 4] = b"DUCK";
const VERSION_NUMBER_LOWER: u64 = 64;
const VERSION_NUMBER_UPPER: u64 = 69;
const DEPRECATED_VERSION_NUMBER: u64 = 999;
const ENCRYPTED_DATABASE_FLAG: u64 = 1 << 0;

/// Parsed DuckDB `MainHeader` (located at file offset `0..4096`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MainHeader {
    pub version_number: u64,
    pub flags: [u64; 4],
    pub library_git_desc: String,
    pub library_git_hash: String,
}

impl MainHeader {
    /// Parses and checksum-validates `MainHeader` from the first `4096` bytes of a `.duckdb` file.
    pub fn parse(page: &[u8]) -> VortexResult<Self> {
        vortex_ensure!(
            page.len() >= FILE_HEADER_SIZE,
            "DuckDB MainHeader requires {FILE_HEADER_SIZE} bytes, got {}",
            page.len()
        );
        let page = &page[..FILE_HEADER_SIZE];
        DuckDbChecksum::verify_block(page, 0)?;

        let payload = &page[DEFAULT_BLOCK_HEADER_SIZE..];
        if &payload[..4] != MAGIC_BYTES {
            vortex_bail!("Invalid DuckDB magic bytes (expected b\"DUCK\")");
        }
        let version_number = read_u64_le(payload, 4)?;
        if version_number != DEPRECATED_VERSION_NUMBER
            && !(VERSION_NUMBER_LOWER..=VERSION_NUMBER_UPPER).contains(&version_number)
        {
            vortex_bail!(
                "Unsupported DuckDB storage version {version_number} (supported {VERSION_NUMBER_LOWER}..={VERSION_NUMBER_UPPER})"
            );
        }

        let flags = [
            read_u64_le(payload, 12)?,
            read_u64_le(payload, 20)?,
            read_u64_le(payload, 28)?,
            read_u64_le(payload, 36)?,
        ];
        if (flags[0] & ENCRYPTED_DATABASE_FLAG) != 0 {
            vortex_bail!("Encrypted DuckDB database files are not supported");
        }

        let library_git_desc = parse_cstr_field(&payload[44..108]);
        let library_git_hash = parse_cstr_field(&payload[108..172]);

        Ok(Self {
            version_number,
            flags,
            library_git_desc,
            library_git_hash,
        })
    }
}

/// Parsed DuckDB `DatabaseHeader` (`4096..8192` or `8192..12288`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct DatabaseHeader {
    pub iteration: u64,
    pub meta_block: u64,
    pub free_list: u64,
    pub block_count: u64,
    pub block_alloc_size: u64,
    pub vector_size: u64,
    pub serialization_version: u64,
}

impl DatabaseHeader {
    /// Parses and checksum-validates a single `DatabaseHeader` page (`4096` bytes).
    pub fn parse(page: &[u8], file_offset: u64) -> VortexResult<Self> {
        vortex_ensure!(
            page.len() >= FILE_HEADER_SIZE,
            "DuckDB DatabaseHeader requires {FILE_HEADER_SIZE} bytes, got {}",
            page.len()
        );
        let page = &page[..FILE_HEADER_SIZE];
        DuckDbChecksum::verify_block(page, file_offset)?;

        let p = &page[DEFAULT_BLOCK_HEADER_SIZE..];
        let iteration = read_u64_le(p, 0)?;
        let meta_block = read_u64_le(p, 8)?;
        let free_list = read_u64_le(p, 16)?;
        let block_count = read_u64_le(p, 24)?;
        let mut block_alloc_size = read_u64_le(p, 32)?;
        if block_alloc_size == 0 {
            block_alloc_size = DEFAULT_BLOCK_ALLOC_SIZE;
        }
        vortex_ensure!(
            block_alloc_size.is_power_of_two()
                && (16_384..=268_435_456).contains(&block_alloc_size),
            "Invalid DuckDB block_alloc_size {block_alloc_size}"
        );
        let mut vector_size = read_u64_le(p, 40)?;
        if vector_size == 0 {
            vector_size = STANDARD_VECTOR_SIZE as u64;
        }
        vortex_ensure!(
            vector_size == STANDARD_VECTOR_SIZE as u64,
            "Unsupported DuckDB vector size {vector_size} (expected {STANDARD_VECTOR_SIZE})"
        );
        let serialization_version = read_u64_le(p, 48)?;

        Ok(Self {
            iteration,
            meta_block,
            free_list,
            block_count,
            block_alloc_size,
            vector_size,
            serialization_version,
        })
    }

    /// Usable payload bytes per block (`block_alloc_size - 8`, default `262,136` B).
    #[inline]
    #[must_use]
    #[expect(clippy::cast_possible_truncation)]
    pub const fn block_size(&self) -> usize {
        (self.block_alloc_size as usize).saturating_sub(DEFAULT_BLOCK_HEADER_SIZE)
    }

    /// Size of each of the `64` metadata sub-blocks (`AlignValueFloor(block_size / 64, 8)`, default `4,088` B).
    #[inline]
    #[must_use]
    pub const fn metadata_sub_block_size(&self) -> usize {
        ((self.block_size() / METADATA_BLOCK_COUNT) / 8) * 8
    }

    /// Physical byte offset in the `.duckdb` file where `block_id` starts (including its 8-byte checksum header).
    #[inline]
    pub fn block_file_offset(&self, block_id: i64) -> VortexResult<u64> {
        let bid = u64::try_from(block_id)
            .map_err(|_| vortex_error::vortex_err!("Negative DuckDB block_id {block_id}"))?;
        let byte_off = bid
            .checked_mul(self.block_alloc_size)
            .and_then(|v| v.checked_add(BLOCK_START))
            .ok_or_else(|| {
                vortex_error::vortex_err!("DuckDB block_id {block_id} byte offset overflow")
            })?;
        Ok(byte_off)
    }

    /// Returns `true` iff this database has a non-empty root `meta_block` pointer.
    #[inline]
    #[must_use]
    pub const fn has_meta_block(&self) -> bool {
        self.meta_block != INVALID_INDEX
            && (self.meta_block & 0x00FF_FFFF_FFFF_FFFF) != 0x00FF_FFFF_FFFF_FFFF
    }
}

/// Combined active file header parsed from the `12,288`-byte file prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DuckDbFileHeader {
    pub main: MainHeader,
    pub active_db: DatabaseHeader,
    pub active_slot: u8,
}

impl DuckDbFileHeader {
    /// Total byte length of the 3-page header prefix (`12,288` B).
    pub const PREFIX_BYTES: usize = FILE_HEADER_SIZE * 3;

    /// Parses `MainHeader` + both `DatabaseHeader` slots from `prefix` (`>= 12,288` bytes) and
    /// selects the active header with the strictly higher `iteration` (ties go to slot `1`, matching
    /// `SingleFileBlockManager::LoadExistingDatabase`).
    pub fn parse_prefix(prefix: &[u8]) -> VortexResult<Self> {
        vortex_ensure!(
            prefix.len() >= Self::PREFIX_BYTES,
            "DuckDB file header prefix requires {} bytes, got {}",
            Self::PREFIX_BYTES,
            prefix.len()
        );
        let main = MainHeader::parse(&prefix[0..4096])?;
        let h1 = DatabaseHeader::parse(&prefix[4096..8192], 4096)?;
        let h2 = DatabaseHeader::parse(&prefix[8192..12288], 8192)?;

        let (active_db, active_slot) = if h1.iteration > h2.iteration {
            (h1, 0)
        } else {
            (h2, 1)
        };
        Ok(Self {
            main,
            active_db,
            active_slot,
        })
    }
}

/// Pure-Rust implementation of DuckDB's 64-bit block checksum (`src/common/checksum.cpp`).
pub struct DuckDbChecksum;

impl DuckDbChecksum {
    /// Computes DuckDB's 64-bit checksum over `payload`.
    #[must_use]
    pub fn compute(payload: &[u8]) -> u64 {
        let mut result: u64 = 5381;
        let (chunks, rem) = payload.as_chunks::<8>();
        for chunk in chunks {
            let x = u64::from_le_bytes(*chunk);
            result ^= x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        }
        if !rem.is_empty() {
            result ^= Self::checksum_remainder(rem);
        }
        result
    }

    /// Verifies that `block_with_header` (`[8B stored_checksum][payload...]`) matches its checksum,
    /// returning the payload slice `&block_with_header[8..]`.
    pub fn verify_block(block_with_header: &[u8], file_offset: u64) -> VortexResult<&[u8]> {
        vortex_ensure!(
            block_with_header.len() >= DEFAULT_BLOCK_HEADER_SIZE,
            "DuckDB block at offset {file_offset} shorter than {DEFAULT_BLOCK_HEADER_SIZE}B header"
        );
        let stored = read_u64_le(block_with_header, 0)?;
        let payload = &block_with_header[DEFAULT_BLOCK_HEADER_SIZE..];
        let computed = Self::compute(payload);
        if stored != computed {
            vortex_bail!(
                "Corrupt DuckDB block at offset {file_offset}: computed checksum {computed} != stored {stored}"
            );
        }
        Ok(payload)
    }

    fn checksum_remainder(rem: &[u8]) -> u64 {
        const M: u64 = 0xc6a4_a793_5bd1_e995;
        const SEED: u64 = 0xe17a_1465;
        const R: u32 = 47;

        let mut h = SEED ^ ((rem.len() as u64).wrapping_mul(M));
        let mut tail = 0u64;
        for (i, &b) in rem.iter().enumerate() {
            tail |= u64::from(b) << (i * 8);
        }
        if !rem.is_empty() {
            h ^= tail;
            h = h.wrapping_mul(M);
        }
        h ^= h >> R;
        h = h.wrapping_mul(M);
        h ^= h >> R;
        h
    }
}

#[inline]
pub(crate) fn read_u64_le(buf: &[u8], offset: usize) -> VortexResult<u64> {
    let end = offset
        .checked_add(8)
        .ok_or_else(|| vortex_error::vortex_err!("u64 offset overflow"))?;
    let slice = buf
        .get(offset..end)
        .ok_or_else(|| vortex_error::vortex_err!("Buffer truncated reading u64 at {offset}"))?;
    let mut arr = [0u8; 8];
    arr.copy_from_slice(slice);
    Ok(u64::from_le_bytes(arr))
}

fn parse_cstr_field(bytes: &[u8]) -> String {
    let len = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..len]).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn database_header_vector_size() -> VortexResult<()> {
        for size in [0_u64, 2048, 1024] {
            let mut page = [0; FILE_HEADER_SIZE];
            page[48..56].copy_from_slice(&size.to_le_bytes());
            let checksum = DuckDbChecksum::compute(&page[8..]);
            page[..8].copy_from_slice(&checksum.to_le_bytes());
            let header = DatabaseHeader::parse(&page, 4096);
            if size == 1024 {
                assert!(header.is_err(), "{header:?}");
            } else {
                assert_eq!(header?.vector_size, 2048);
            }
        }
        Ok(())
    }
}
