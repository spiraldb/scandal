//! Iceberg v3 Puffin Deletion Vector (DV) parser -> `RowSet`.

use roaring::RoaringTreemap;
use vortex_error::{VortexResult, vortex_bail};

use scandal_next::plan::RowSet;

/// Iceberg v3 Puffin Deletion Vector magic bytes (`0xD1, 0xD3, 0x39, 0x64`).
pub const PUFFIN_DV_MAGIC: [u8; 4] = RowSet::DV_MAGIC;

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
        let set = RowSet::framed_deletion_vector(blob)?;
        if set.bounds().is_some_and(|range| range.end > rows) {
            vortex_bail!("Puffin deletion vector position outside file of {rows} rows");
        }
        if let Some(expected) = cardinality
            && set.len() != expected
        {
            vortex_bail!(
                "Puffin deletion vector cardinality mismatch: expected {expected}, got {}",
                set.len()
            );
        }
        Ok(set)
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
