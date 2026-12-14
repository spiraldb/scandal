//! Reads a stripe file's `PostScript`, then its `IndexStreams` and `StripeFooter` in one coalesced
//! round trip ([`OrcStripeLayout`]).
//!
//! File layout: column data streams, then `IndexStreams` (`u32` columns, `u32` zones, then per
//! column per zone a `u64` null count and tagged min and max), then `StripeFooter` (`u32` columns,
//! then one [`OrcColumn`] entry each), then a 32-byte `PostScript` (`magic`, `u64` rows, `u64`
//! index offset, `u32` index length, `u32` footer length). The footer follows the index directly.

use scandal::compile::ZoneStats;
use scandal::io::{ByteRead, FetchPriority, IoRequest, ObjectId, ReadTarget};
use scandal::plan::NodeIo;
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::column::{ByteCursor, OrcColumn, OrcColumnKind};
use crate::{ORC_ROW_INDEX_STRIDE, OrcRowIndexZoneSource, OrcStripeLayout};

/// The `PostScript` magic.
pub(crate) const POSTSCRIPT_MAGIC: &[u8; 8] = b"SCORC001";
/// The `PostScript` length in bytes.
pub(crate) const POSTSCRIPT_LEN: u32 = 32;

/// A stripe file's parsed metadata: its columns and their per-stride statistics.
#[derive(Debug)]
pub(crate) struct StripeMetadata {
    pub(crate) row_count: u64,
    pub(crate) columns: Vec<OrcColumn>,
    /// Per column, its `RowIndex` strides' statistics, sanitized for pruning.
    pub(crate) zones: Vec<OrcRowIndexZoneSource>,
}

impl StripeMetadata {
    /// Reads the metadata of the file registered as `object`.
    pub(crate) async fn read(object: ObjectId, io: &mut NodeIo<'_>) -> VortexResult<Self> {
        let postscript = match io.scheduler().object_len(object) {
            Some(len) if len >= u64::from(POSTSCRIPT_LEN) => {
                ByteRead::range(len - u64::from(POSTSCRIPT_LEN), POSTSCRIPT_LEN)
            }
            _ => ByteRead::Suffix {
                len_bytes: POSTSCRIPT_LEN,
            },
        };
        let [postscript] = fetch::<1>(io, [ReadTarget::new(object, postscript)]).await?;
        let mut ps = ByteCursor::new(host(&postscript)?);
        if &ps.array::<8>()? != POSTSCRIPT_MAGIC {
            vortex_bail!("Invalid ORC PostScript magic");
        }
        let row_count = u64::from_le_bytes(ps.array()?);
        let index_offset = u64::from_le_bytes(ps.array()?);
        let index_len = u32::from_le_bytes(ps.array()?);
        let footer_len = u32::from_le_bytes(ps.array()?);

        let layout = OrcStripeLayout {
            object,
            index_offset,
            index_len,
            footer_offset: index_offset.saturating_add(u64::from(index_len)),
            footer_len,
        };
        let mut requests = Vec::with_capacity(2);
        layout.emit_1rtt_metadata_reads(&mut requests);
        let [index, footer] =
            fetch::<2>(io, requests.into_iter().map(|r: IoRequest| r.target)).await?;
        let columns = Self::parse_footer(host(&footer)?)?;
        let zones = Self::parse_index(host(&index)?, &columns, row_count)?;
        Ok(Self {
            row_count,
            columns,
            zones,
        })
    }

    fn parse_footer(bytes: &[u8]) -> VortexResult<Vec<OrcColumn>> {
        let mut cur = ByteCursor::new(bytes);
        let count = cur.len_u32()?;
        (0..count).map(|_| OrcColumn::decode(&mut cur)).collect()
    }

    fn parse_index(
        bytes: &[u8],
        columns: &[OrcColumn],
        row_count: u64,
    ) -> VortexResult<Vec<OrcRowIndexZoneSource>> {
        let mut cur = ByteCursor::new(bytes);
        let index_columns = cur.len_u32()?;
        let zones = cur.len_u32()?;
        vortex_ensure!(
            index_columns == columns.len(),
            "ORC IndexStreams has {index_columns} columns, StripeFooter {}",
            columns.len()
        );
        let expected = usize::try_from(row_count.div_ceil(ORC_ROW_INDEX_STRIDE))
            .map_err(|e| vortex_err!("{e}"))?;
        vortex_ensure!(
            zones == expected,
            "ORC IndexStreams has {zones} strides for {row_count} rows"
        );
        columns
            .iter()
            .map(|column| {
                let stats = (0..zones)
                    .map(|_| Self::parse_zone(&mut cur, column.kind))
                    .collect::<VortexResult<_>>()?;
                Ok(OrcRowIndexZoneSource::new(
                    row_count,
                    ORC_ROW_INDEX_STRIDE,
                    stats,
                ))
            })
            .collect()
    }

    fn parse_zone(cur: &mut ByteCursor<'_>, kind: OrcColumnKind) -> VortexResult<ZoneStats> {
        let null_count = u64::from_le_bytes(cur.array()?);
        let min = kind.decode_stat(cur)?;
        let max = kind.decode_stat(cur)?;
        Ok(ZoneStats {
            is_exact: min.is_some() && max.is_some(),
            min,
            max,
            null_count: Some(null_count),
            // The writer drops a float stride's bounds when it holds a `NaN` but keeps no count.
            nan_count: (kind != OrcColumnKind::Float64).then_some(0),
        })
    }
}

/// Fetches `targets` as one batch, returning the buffers in order.
async fn fetch<const N: usize>(
    io: &mut NodeIo<'_>,
    targets: impl IntoIterator<Item = ReadTarget>,
) -> VortexResult<[BufferHandle; N]> {
    let buffers = io
        .fetch_with_options(targets, FetchPriority::Pioneer, false)
        .await?;
    let handles: Vec<BufferHandle> = buffers
        .into_entries()
        .into_iter()
        .map(|(_, handle)| handle)
        .collect();
    handles
        .try_into()
        .map_err(|got: Vec<_>| vortex_err!("Expected {N} ORC metadata buffers, got {}", got.len()))
}

fn host(handle: &BufferHandle) -> VortexResult<&[u8]> {
    handle
        .as_host_opt()
        .map(|b| b.as_slice())
        .ok_or_else(|| vortex_err!("Expected a host buffer for ORC metadata"))
}
