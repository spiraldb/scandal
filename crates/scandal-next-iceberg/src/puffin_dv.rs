//! Iceberg v3 Puffin Deletion Vector (DV) parser -> `RowSet`.

use roaring::RoaringTreemap;
use vortex_error::{VortexResult, vortex_bail};

use scandal_next::plan::RowSet;

/// Iceberg v3 Puffin Deletion Vector magic bytes (`0xD1, 0xD3, 0x39, 0x64`).
pub const PUFFIN_DV_MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];

/// Parser/encoder for Iceberg v3 Puffin Deletion Vector blobs.
#[derive(Debug, Default)]
pub struct PuffinDv;

impl PuffinDv {
    /// Parses a Puffin DV blob (`[4B len][4B magic][Roaring64][4B CRC-32]`) directly into
    /// `RowSet` with zero dense-bitmap expansion.
    pub fn parse(blob: &[u8]) -> VortexResult<RowSet> {
        Self::parse_for_file(blob, u64::MAX, None)
    }

    pub fn parse_for_file(
        blob: &[u8],
        rows: u64,
        cardinality: Option<u64>,
    ) -> VortexResult<RowSet> {
        if blob.len() < 12 {
            vortex_bail!("Puffin DV blob too short: {} bytes", blob.len());
        }
        let declared_len = u32::from_be_bytes([blob[0], blob[1], blob[2], blob[3]]) as usize;
        if blob.len() - 8 != declared_len {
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
        let actual_crc = crc32fast::hash(body);
        if actual_crc != expected_crc {
            vortex_bail!(
                "Puffin DV CRC-32 mismatch: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            );
        }
        let mut payload = &body[4..];
        let treemap = RoaringTreemap::deserialize_from(&mut payload)
            .map_err(|e| vortex_error::vortex_err!("RoaringTreemap deserialize: {e}"))?;
        if !payload.is_empty() {
            vortex_bail!("trailing bytes in Puffin deletion vector bitmap");
        }
        if treemap.max().is_some_and(|position| position >= rows) {
            vortex_bail!("Puffin deletion vector position outside file of {rows} rows");
        }
        if let Some(expected) = cardinality
            && treemap.len() != expected
        {
            vortex_bail!(
                "Puffin deletion vector cardinality mismatch: expected {expected}, got {}",
                treemap.len()
            );
        }
        RowSet::from_roaring(treemap)
    }

    /// Encodes a `RoaringTreemap` into an Iceberg v3 Puffin DV blob with CRC-32.
    pub fn encode(treemap: &RoaringTreemap) -> VortexResult<Vec<u8>> {
        let mut body = Vec::with_capacity(4 + treemap.serialized_size());
        body.extend_from_slice(&PUFFIN_DV_MAGIC);
        treemap
            .serialize_into(&mut body)
            .map_err(|e| vortex_error::vortex_err!("RoaringTreemap serialize: {e}"))?;
        let crc = crc32fast::hash(&body);
        let len_u32 = u32::try_from(body.len())
            .map_err(|_| vortex_error::vortex_err!("Puffin DV exceeds u32 length"))?;
        let mut out = Vec::with_capacity(4 + body.len() + 4);
        out.extend_from_slice(&len_u32.to_be_bytes());
        out.extend_from_slice(&body);
        out.extend_from_slice(&crc.to_be_bytes());
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn puffin_dv_roundtrip_and_corrupt_crc_rejection() -> VortexResult<()> {
        let mut tm = RoaringTreemap::new();
        tm.insert(0);
        tm.insert(42);
        tm.insert(1_000_000);
        let mut blob = PuffinDv::encode(&tm)?;
        let parsed = PuffinDv::parse(&blob)?;
        assert_eq!(parsed, RowSet::from_roaring(tm)?);

        // Corrupt last CRC byte -> must error
        let last = blob.len() - 1;
        blob[last] ^= 0xFF;
        assert!(PuffinDv::parse(&blob).is_err());
        Ok(())
    }

    #[test]
    fn rejects_trailing_bytes_inside_and_outside_checked_body() -> VortexResult<()> {
        let mut blob = PuffinDv::encode(&RoaringTreemap::from_iter([7, 19]))?;
        blob.push(0);
        assert!(PuffinDv::parse(&blob).is_err());
        // Put the extra byte inside the CRC-protected range and repair both framing fields.
        let end = blob.len() - 4;
        let len = u32::try_from(end - 4).map_err(|e| vortex_error::vortex_err!("{e}"))?;
        blob[..4].copy_from_slice(&len.to_be_bytes());
        let crc = crc32fast::hash(&blob[4..end]);
        blob[end..].copy_from_slice(&crc.to_be_bytes());
        assert!(PuffinDv::parse(&blob).is_err());
        Ok(())
    }
}
