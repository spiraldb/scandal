//! Native Parquet-to-Vortex page decoding & `RowSet`-driven skipped decoding (`#152`).
//!
//! Eliminates `parquet::arrow` (`ParquetPushDecoder` -> `RecordBatch` -> `from_arrow_array`) from
//! flat column decoding, reading Parquet v1/v2 data and dictionary pages **directly** into Vortex
//! buffers and arrays (`PrimitiveArray`, `VarBinViewArray`, `DictArray`, `BoolArray`, `DecimalArray`,
//! `ExtensionArray`) with zero Arrow intermediate allocations.

pub mod array_reader;
pub mod buffer_pool;
pub mod decompress;
pub mod dict;
pub mod hybrid_codes;
pub mod plain;
pub(crate) mod selective_filter;
pub mod skipped;

#[cfg(test)]
mod tests;

pub use buffer_pool::{PageBuffer, PageBufferPool};
pub use decompress::{
    PagePeek, PageRangePlanner, PageStream, SparseChunkReader, trim_thread_local_page_caches,
};
pub use dict::{DecodedDictValues, ParquetDictDecoder};
pub use hybrid_codes::{DefLevelSplitter, HybridRleDecoder, PageValidity};
pub use plain::PlainDecoder;
pub use skipped::SkippedPageDecoder;

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use parquet::basic::Type as PhysicalType;
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, PType};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use scandal::plan::RowSet;

/// High-level facade for native Parquet-to-Vortex column-chunk and dictionary decoding.
#[derive(Debug, Default)]
pub struct ParquetPageDecoder;

impl ParquetPageDecoder {
    /// Returns `true` iff `(descr, dtype)` is a flat column supported by the native zero-Arrow
    /// Parquet-to-Vortex page decoder (`max_rep_level == 0` and `max_def_level <= 1`).
    #[must_use]
    pub fn supports_flat_column(descr: &ColumnDescPtr, dtype: &DType) -> bool {
        if descr.max_rep_level() != 0 || descr.max_def_level() > 1 {
            return false;
        }
        Self::supports_dtype(descr.physical_type(), dtype)
    }

    fn supports_dtype(phys: PhysicalType, dtype: &DType) -> bool {
        match dtype {
            DType::Bool(_) => phys == PhysicalType::BOOLEAN,
            DType::Primitive(p, _) => matches!(
                (phys, p),
                (
                    PhysicalType::INT32,
                    PType::I8 | PType::I16 | PType::I32 | PType::U8 | PType::U16 | PType::U32,
                ) | (PhysicalType::INT64, PType::I64 | PType::U64)
                    | (PhysicalType::FLOAT, PType::F32)
                    | (PhysicalType::DOUBLE, PType::F64)
                    | (PhysicalType::INT96, PType::I64)
            ),
            DType::Decimal(..) => matches!(
                phys,
                PhysicalType::INT32 | PhysicalType::INT64 | PhysicalType::FIXED_LEN_BYTE_ARRAY
            ),
            DType::Utf8(_) => phys == PhysicalType::BYTE_ARRAY,
            DType::Binary(_) => {
                matches!(
                    phys,
                    PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
                )
            }
            DType::Extension(ext) => {
                if phys == PhysicalType::INT96 {
                    matches!(ext.storage_dtype(), DType::Primitive(PType::I64, _))
                } else {
                    Self::supports_dtype(phys, ext.storage_dtype())
                }
            }
            _ => false,
        }
    }

    /// Plans the minimal `Alignment::none()` byte ranges needed to decode `rows` inside `window_range`.
    pub fn plan_ranges(
        col_meta: &ColumnChunkMetaData,
        locations: Option<&[PageLocation]>,
        file_len: u64,
        rg_rows: u64,
        window_range: &Range<u64>,
        rows: &RowSet,
        include_dictionary: bool,
    ) -> VortexResult<Vec<Range<u64>>> {
        PageRangePlanner::plan_ranges(
            col_meta,
            locations,
            file_len,
            rg_rows,
            window_range,
            rows,
            include_dictionary,
        )
    }

    /// Decodes a standalone `DICTIONARY_PAGE` byte slice `[dict_off .. data_off)` directly into
    /// an eager Vortex `ArrayRef` (used by `ParquetDictValuesLeaf` with zero Arrow intermediates!).
    pub fn decode_dictionary_slice(
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dict_range: &Range<u64>,
        dict_bytes: Bytes,
        value_dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let decode = |page: &Page| {
            // A placeholder dictionary value is valid only for all-null codes.
            if page.num_values() == 0
                && col_meta.num_values() > 0
                && (descr.max_def_level() == 0
                    || col_meta.statistics().and_then(|s| s.null_count_opt()) == Some(0))
            {
                vortex_bail!("Empty Parquet dictionary for non-null data");
            }
            ParquetDictDecoder::decode_eager_values(page, descr, value_dtype)
        };
        if let Some(page) = decompress::FastPageDecompressor::try_decode_page(
            &dict_bytes,
            dict_range.start,
            col_meta,
        )? && page.is_dictionary_page()
        {
            return decode(&page);
        }
        let reader = Arc::new(SparseChunkReader::from_contiguous(
            dict_range.end,
            dict_range.start,
            dict_bytes,
        ));
        let mut page_reader = SerializedPageReader::new(reader, col_meta, 1, None)
            .map_err(|e| vortex_err!("Failed to open dictionary SerializedPageReader: {e}"))?;
        let Some(page) = page_reader
            .get_next_page()
            .inspect(crate::pages::observe_fallback)
            .map_err(|e| vortex_err!("Failed to read Parquet dictionary page: {e}"))?
        else {
            vortex_bail!("Missing Parquet dictionary page at {dict_range:?}");
        };
        decode(&page)
    }

    /// Decodes `rows` (`0..window_len`) of a flat Parquet column chunk directly into Vortex arrays
    /// (`PrimitiveArray`, `VarBinViewArray`, `DictArray`, `BoolArray`, `DecimalArray`, `ExtensionArray`).
    #[expect(clippy::too_many_arguments)]
    pub fn decode_column(
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dtype: &DType,
        file_len: u64,
        rg_rows: u64,
        locations: Option<&[PageLocation]>,
        window_range: &Range<u64>,
        rows: &RowSet,
        slices: &[(Range<u64>, Bytes)],
        shared_dict: Option<&OnceLock<Arc<DecodedDictValues>>>,
    ) -> VortexResult<ArrayRef> {
        if let Some(arr) = array_reader::try_decode_flat_column_via_array_reader(
            col_meta,
            descr,
            dtype,
            file_len,
            rg_rows,
            locations,
            window_range,
            rows,
            slices,
            false,
            None,
            None,
            None,
            None,
        )? {
            return Ok(arr);
        }
        SkippedPageDecoder::decode_column_with_options(
            col_meta,
            descr,
            dtype,
            file_len,
            rg_rows,
            locations,
            window_range,
            rows,
            slices,
            shared_dict,
            false,
        )
    }

    /// Decodes `rows` (`0..window_len`) of a flat Parquet column chunk, optionally materializing
    /// `RLE_DICTIONARY` pages directly into a fused `PrimitiveArray` / `VarBinViewArray` (`eager_dict = true`).
    #[expect(clippy::too_many_arguments)]
    pub fn decode_column_with_options(
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dtype: &DType,
        file_len: u64,
        rg_rows: u64,
        locations: Option<&[PageLocation]>,
        window_range: &Range<u64>,
        rows: &RowSet,
        slices: &[(Range<u64>, Bytes)],
        shared_dict: Option<&OnceLock<Arc<DecodedDictValues>>>,
        eager_dict: bool,
    ) -> VortexResult<ArrayRef> {
        if let Some(arr) = array_reader::try_decode_flat_column_via_array_reader(
            col_meta,
            descr,
            dtype,
            file_len,
            rg_rows,
            locations,
            window_range,
            rows,
            slices,
            eager_dict,
            None,
            None,
            None,
            None,
        )? {
            return Ok(arr);
        }
        SkippedPageDecoder::decode_column_with_options(
            col_meta,
            descr,
            dtype,
            file_len,
            rg_rows,
            locations,
            window_range,
            rows,
            slices,
            shared_dict,
            eager_dict,
        )
    }

    /// Decodes **only** `u32` dictionary codes (`PrimitiveArray`) for `Plan::Dict::codes`
    /// (`ParquetDictCodesLeaf`) with zero dictionary I/O and zero Arrow intermediates.
    #[expect(clippy::too_many_arguments)]
    pub fn decode_dict_codes(
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dict_len: Option<usize>,
        nullable_codes: bool,
        file_len: u64,
        rg_rows: u64,
        locations: Option<&[PageLocation]>,
        window_range: &Range<u64>,
        rows: &RowSet,
        slices: &[(Range<u64>, Bytes)],
    ) -> VortexResult<ArrayRef> {
        SkippedPageDecoder::decode_dict_codes_column(
            col_meta,
            descr,
            dict_len,
            nullable_codes,
            file_len,
            rg_rows,
            locations,
            window_range,
            rows,
            slices,
        )
    }
}

#[inline]
fn observe_fallback(page: &Option<Page>) {
    #[cfg(feature = "page-trace")]
    if page.is_some() {
        crate::page_trace::record(crate::page_trace::PageDecode::Fallback);
    }
    #[cfg(not(feature = "page-trace"))]
    let _ = page;
}
