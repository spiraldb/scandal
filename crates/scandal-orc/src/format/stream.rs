//! One `RowIndex` stride's columns: a [`FieldTable`] of leaves that decode a window of each
//! column's data stream, sharing whole streams through an [`OrcBlockCache`].
//!
//! A data stream is a validity bitmap over every row of the file (`1` = valid), then the payload:
//! little-endian fixed-width values, a value bitmap for booleans, or `rows + 1` `u32` offsets then
//! the concatenated bytes for strings.

use std::ops::Range;
use std::sync::Arc;

use scandal::io::{ByteRead, IoIntent, IoRequest, IoRequestId, ObjectId, Priority, ReadTarget};
use scandal::plan::{
    EvalCx, FieldMask, FieldMaskOps, FieldTable, LeafNode, Plan, ReadBuffers, RowSet,
    SeekGranularity,
};
use vortex_array::arrays::{BoolArray, ExtensionArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BitBufferMut, Buffer};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::column::{OrcColumn, OrcColumnKind};
use crate::{OrcBlockCache, OrcBlockKey};

/// The columns of rows `window` of a stripe file.
#[derive(Debug)]
pub(crate) struct StrideTable {
    pub(crate) object: ObjectId,
    pub(crate) file_rows: u64,
    pub(crate) window: Range<u64>,
    pub(crate) dtype: DType,
    pub(crate) columns: Arc<[OrcColumn]>,
    pub(crate) block_cache: Arc<OrcBlockCache>,
}

impl FieldTable for StrideTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
            .into_iter()
            .filter_map(|idx| Some((idx, self.columns.get(idx)?)))
            .map(|(idx, column)| {
                let leaf = ColumnStreamLeaf {
                    object: self.object,
                    stream_id: u32::try_from(idx).map_err(|e| vortex_err!("{e}"))?,
                    file_rows: self.file_rows,
                    window: self.window.clone(),
                    dtype: column.dtype(),
                    column: column.clone(),
                    block_cache: Arc::clone(&self.block_cache),
                };
                Ok((idx, Arc::new(Plan::Leaf(Arc::new(leaf)))))
            })
            .collect()
    }
}

/// Rows `window` of one column, decoded from the column's whole data stream.
#[derive(Debug)]
struct ColumnStreamLeaf {
    object: ObjectId,
    stream_id: u32,
    file_rows: u64,
    window: Range<u64>,
    dtype: DType,
    column: OrcColumn,
    block_cache: Arc<OrcBlockCache>,
}

impl ColumnStreamLeaf {
    const fn cache_key(&self) -> OrcBlockKey {
        OrcBlockKey {
            object: self.object,
            stream_id: self.stream_id,
            block_off: self.column.stream_offset,
        }
    }

    fn read_target(&self) -> ReadTarget {
        ReadTarget::new(
            self.object,
            ByteRead::range(self.column.stream_offset, self.column.stream_len),
        )
    }

    /// The file-absolute row indices of `rows`, which are relative to the window.
    fn file_rows_of(&self, rows: &RowSet) -> VortexResult<Vec<usize>> {
        rows.to_runs_vec()
            .into_iter()
            .flatten()
            .map(|rel| usize::try_from(self.window.start + rel).map_err(|e| vortex_err!("{e}")))
            .collect()
    }
}

impl LeafNode for ColumnStreamLeaf {
    fn row_count(&self) -> u64 {
        self.window.end.saturating_sub(self.window.start)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if rows.is_empty() || self.block_cache.get(&self.cache_key()).is_some() {
            return;
        }
        out.push(IoRequest::new(
            IoRequestId(u64::from(self.stream_id)),
            self.read_target(),
            IoIntent::Fetch(Priority::Demand),
        ));
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let key = self.cache_key();
        let stream = match self.block_cache.get(&key) {
            Some(cached) => cached,
            None => {
                let raw = bufs
                    .get(&self.read_target())
                    .ok_or_else(|| vortex_err!("Missing ORC column stream buffer"))?;
                self.block_cache.insert_slice(key, raw, 0..raw.len());
                self.block_cache.get(&key).unwrap_or_else(|| raw.clone())
            }
        };
        let bytes = stream
            .as_host_opt()
            .ok_or_else(|| vortex_err!("Expected host ORC stream buffer"))?
            .as_slice();
        let file_rows = usize::try_from(self.file_rows).map_err(|e| vortex_err!("{e}"))?;
        let bitmap_len = file_rows.div_ceil(8);
        if bytes.len() < bitmap_len {
            vortex_bail!("Corrupt ORC column stream: shorter than its validity bitmap");
        }
        let (valid_bits, payload) = bytes.split_at(bitmap_len);
        let rows = self.file_rows_of(rows)?;
        let validity = if self.column.nullable {
            Validity::from_iter(rows.iter().map(|&row| bit(valid_bits, row)))
        } else {
            Validity::NonNullable
        };
        match self.column.kind {
            OrcColumnKind::Int32 => fixed(payload, &rows, i32::from_le_bytes, validity),
            OrcColumnKind::Date32 => {
                let days = fixed(payload, &rows, i32::from_le_bytes, validity)?;
                let DType::Extension(ext) = self.column.dtype() else {
                    vortex_bail!("ORC dates are an extension type");
                };
                Ok(ExtensionArray::try_new(ext, days)?.into_array())
            }
            OrcColumnKind::Int64 => fixed(payload, &rows, i64::from_le_bytes, validity),
            OrcColumnKind::Float64 => fixed(payload, &rows, f64::from_le_bytes, validity),
            OrcColumnKind::Bool => {
                if payload.len() < bitmap_len {
                    vortex_bail!("Truncated ORC Bool stream");
                }
                let mut bits = BitBufferMut::with_capacity(rows.len());
                for &row in &rows {
                    bits.append(bit(payload, row));
                }
                Ok(BoolArray::new(bits.freeze(), validity).into_array())
            }
            OrcColumnKind::Utf8 => {
                let offsets_len = (file_rows + 1) * 4;
                if payload.len() < offsets_len {
                    vortex_bail!("Truncated ORC Utf8 offsets stream");
                }
                let (offsets, data) = payload.split_at(offsets_len);
                let offset = |row: usize| -> VortexResult<usize> {
                    let raw = offsets[row * 4..row * 4 + 4]
                        .try_into()
                        .map_err(|_| vortex_err!("Truncated ORC Utf8 offset"))?;
                    usize::try_from(u32::from_le_bytes(raw)).map_err(|e| vortex_err!("{e}"))
                };
                let strings = rows
                    .iter()
                    .map(|&row| {
                        if !bit(valid_bits, row) {
                            return Ok(None);
                        }
                        let slice = data
                            .get(offset(row)?..offset(row + 1)?)
                            .ok_or_else(|| vortex_err!("Out-of-bounds ORC Utf8 slice"))?;
                        std::str::from_utf8(slice)
                            .map(Some)
                            .map_err(|e| vortex_err!("{e}"))
                    })
                    .collect::<VortexResult<Vec<_>>>()?;
                Ok(VarBinViewArray::from_iter(strings, self.dtype.clone()).into_array())
            }
        }
    }
}

/// Bit `row` of a little-endian bitmap.
fn bit(bitmap: &[u8], row: usize) -> bool {
    (bitmap[row / 8] >> (row % 8)) & 1 == 1
}

/// Decodes `rows` of a stream of fixed-width little-endian values.
fn fixed<T, const N: usize>(
    payload: &[u8],
    rows: &[usize],
    from_le: fn([u8; N]) -> T,
    validity: Validity,
) -> VortexResult<ArrayRef>
where
    T: vortex_array::dtype::NativePType,
{
    let values = rows
        .iter()
        .map(|&row| {
            payload
                .get(row * N..row * N + N)
                .and_then(|s| s.try_into().ok())
                .map(from_le)
                .ok_or_else(|| vortex_err!("Truncated ORC fixed-width stream"))
        })
        .collect::<VortexResult<Vec<T>>>()?;
    Ok(PrimitiveArray::new(Buffer::from(values), validity).into_array())
}
