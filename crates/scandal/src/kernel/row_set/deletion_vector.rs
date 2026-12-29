//! Portable Roaring64 deletion vectors shared by Delta Lake and Iceberg v3.
use roaring::RoaringTreemap;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::RowSet;

impl RowSet {
    pub const DV_MAGIC: [u8; 4] = 1681511377_u32.to_le_bytes();

    /// A length-prefixed deletion vector with a trailing CRC-32, both big endian.
    pub fn framed_deletion_vector(blob: &[u8]) -> VortexResult<Self> {
        vortex_ensure!(blob.len() >= 12, "short deletion vector");
        let (length, rest) = blob.split_at(4);
        let (body, crc) = rest.split_at(rest.len() - 4);
        vortex_ensure!(
            length == u32::try_from(body.len())?.to_be_bytes(),
            "deletion vector length mismatch"
        );
        vortex_ensure!(
            crc == crc32fast::hash(body).to_be_bytes(),
            "deletion vector CRC-32 mismatch"
        );
        Self::deletion_vector(body)
    }

    /// The unframed body, also used by inline Delta Lake vectors.
    pub fn deletion_vector(body: &[u8]) -> VortexResult<Self> {
        let mut payload = body
            .strip_prefix(&Self::DV_MAGIC)
            .ok_or_else(|| vortex_err!("invalid portable deletion vector magic"))?;
        let bitmap = RoaringTreemap::deserialize_from(&mut payload)
            .map_err(|e| vortex_err!("RoaringTreemap deserialize: {e}"))?;
        vortex_ensure!(payload.is_empty(), "trailing bytes in deletion vector");
        Self::from_roaring(bitmap)
    }
}
