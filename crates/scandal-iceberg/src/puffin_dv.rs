//! Iceberg v3 Puffin Deletion Vector (DV) parser -> `RowSet::Roaring(Arc<RoaringTreemap>)`.

use std::sync::Arc;

use roaring::RoaringTreemap;
use vortex_error::{VortexResult, vortex_bail};

use scandal::plan::RowSet;

/// Iceberg v3 Puffin Deletion Vector magic bytes (`0xD1, 0xD3, 0x39, 0x64`).
pub const PUFFIN_DV_MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];

/// Parser/encoder for Iceberg v3 Puffin Deletion Vector blobs.
#[derive(Debug, Default)]
pub struct PuffinDv;

impl PuffinDv {
    /// Parses a Puffin DV blob (`[4B len][4B magic][Roaring64][4B CRC-32]`) directly into
    /// `RowSet::Roaring(Arc<RoaringTreemap>)` with zero dense-bitmap expansion.
    pub fn parse(blob: &[u8]) -> VortexResult<RowSet> {
        if blob.len() < 12 {
            vortex_bail!("Puffin DV blob too short: {} bytes", blob.len());
        }
        let declared_len = u32::from_be_bytes([blob[0], blob[1], blob[2], blob[3]]) as usize;
        if blob.len() < 4 + declared_len + 4 {
            vortex_bail!(
                "Puffin DV length mismatch: declared {declared_len}, actual {}",
                blob.len()
            );
        }
        let body = &blob[4..4 + declared_len];
        if body.len() < 4 || body[..4] != PUFFIN_DV_MAGIC {
            vortex_bail!("invalid Puffin DV magic bytes");
        }
        let expected_crc = u32::from_be_bytes([
            blob[4 + declared_len],
            blob[4 + declared_len + 1],
            blob[4 + declared_len + 2],
            blob[4 + declared_len + 3],
        ]);
        let actual_crc = Self::crc32_ieee(body);
        if actual_crc != expected_crc {
            vortex_bail!(
                "Puffin DV CRC-32 mismatch: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            );
        }
        let payload = &body[4..];
        let treemap = RoaringTreemap::deserialize_from(payload)
            .map_err(|e| vortex_error::vortex_err!("RoaringTreemap deserialize: {e}"))?;
        Ok(RowSet::Roaring(Arc::new(treemap)))
    }

    /// Encodes a `RoaringTreemap` into an Iceberg v3 Puffin DV blob with CRC-32.
    pub fn encode(treemap: &RoaringTreemap) -> VortexResult<Vec<u8>> {
        let mut body = Vec::with_capacity(4 + treemap.serialized_size());
        body.extend_from_slice(&PUFFIN_DV_MAGIC);
        treemap
            .serialize_into(&mut body)
            .map_err(|e| vortex_error::vortex_err!("RoaringTreemap serialize: {e}"))?;
        let crc = Self::crc32_ieee(&body);
        let len_u32 = u32::try_from(body.len())
            .map_err(|_| vortex_error::vortex_err!("Puffin DV exceeds u32 length"))?;
        let mut out = Vec::with_capacity(4 + body.len() + 4);
        out.extend_from_slice(&len_u32.to_be_bytes());
        out.extend_from_slice(&body);
        out.extend_from_slice(&crc.to_be_bytes());
        Ok(out)
    }

    fn crc32_ieee(data: &[u8]) -> u32 {
        let mut crc: u32 = 0xFFFF_FFFF;
        for &b in data {
            crc ^= u32::from(b);
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
            }
        }
        !crc
    }
}
