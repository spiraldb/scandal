//! Flat projection through parquet-rs ArrayReader, with direct Vortex
//! materialization for selected views, dictionary values and codes.

pub mod array_reader;
mod boundary_cache;
pub mod buffer_pool;
pub mod decompress;
pub mod dict;
pub mod hybrid_codes;
mod lz4;
pub mod plain;
pub mod skipped;
mod snappy;
pub mod vortex_page;

#[cfg(test)]
mod tests;

pub use boundary_cache::BoundaryPageCache;

pub use buffer_pool::{PageBuffer, PageBufferPool};
pub use decompress::{
    PagePeek, PageRangePlanner, PageStream, SparseChunkReader, trim_thread_local_page_caches,
};
pub use dict::{DecodedDictValues, ParquetDictDecoder};
pub use hybrid_codes::{DefLevelSplitter, HybridRleDecoder, PageValidity};
pub use plain::PlainDecoder;
pub use skipped::SkippedPageDecoder;

use crate::chunk::Chunk;
use crate::footer::Footer;
use parquet::file::page_index::index_reader::decode_offset_index;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use scandal_next::plan::{Cell, ColumnPlan as Plan, Step};
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::Type as PhysicalType;
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, PType};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal_next::plan::RowSet;

/// High-level facade for native Parquet-to-Vortex column-chunk and dictionary decoding.
#[derive(Debug, Default)]
pub struct ParquetPageDecoder;

impl ParquetPageDecoder {
    /// Returns `true` iff `(descr, dtype)` is a flat column supported by the flat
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
            DType::FixedSizeList(elem, _, _) => {
                phys == PhysicalType::FIXED_LEN_BYTE_ARRAY
                    && matches!(elem.as_ref(), DType::Primitive(PType::U8, _))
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
}

#[cfg(test)]
impl ParquetPageDecoder {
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
    /// an eager Vortex `ArrayRef` .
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
            .map_err(|e| vortex_err!("Failed to read Parquet dictionary page: {e}"))?
        else {
            vortex_bail!("Missing Parquet dictionary page at {dict_range:?}");
        };
        decode(&page)
    }
}

/// Where the pages of a chunk are, checked against the chunk.
#[derive(Debug)]
pub(crate) struct PageIndex {
    pub offsets: OffsetIndexMetaData,
    pub row_ends: Arc<[u64]>,
}

impl PageIndex {
    pub fn rows(&self, page: usize) -> Range<u64> {
        page.checked_sub(1)
            .map_or(0, |before| self.row_ends[before])..self.row_ends[page]
    }
}

impl Footer {
    pub fn offsets(&self, group: usize, leaf: usize) -> VortexResult<Option<Cell<PageIndex>>> {
        let metadata = self.group(group, leaf)?;
        let column = metadata.column(self.projected(leaf));
        let Some(range) = column.offset_index_range() else {
            return Ok(None);
        };
        let span = self.need(&range)?;
        let (start, len) = column.byte_range();
        let rows = u64::try_from(metadata.num_rows())?;
        Ok(Some(
            Cell::read(span, move |bytes| {
                let offsets = decode_offset_index(bytes).map_err(|e| vortex_err!("{e}"))?;
                let pages = offsets.page_locations();
                vortex_ensure!(
                    PageRangePlanner::offset_index_is_sound(pages, &(start..start + len), rows),
                    "Parquet offset index contradicts its column chunk"
                );
                let ends = pages[1..].iter().map(|page| page.first_row_index as u64);
                let row_ends = ends.chain([rows]).collect();
                let weight = pages.len() * size_of::<u64>() + bytes.len();
                Ok(Step::Ready(PageIndex { offsets, row_ends }, weight))
            })
            .keyed_range::<PageIndex>(span, self.ordinal(group, leaf)),
        ))
    }
}

/// The chunk again, as one leaf per page.
pub(crate) fn refine(chunk: &Arc<Chunk>, index: &Cell<PageIndex>) -> Cell<Arc<Plan>> {
    let chunk = Arc::clone(chunk);
    Cell::read(index.clone(), move |index| {
        let weight = index.row_ends.len() * size_of::<(u64, u64, u64)>();
        // Some writers do not mention the dictionary in the footer. It fills the gap at the front.
        let first = index.offsets.page_locations()[0].offset as u64;
        let chunk = chunk
            .dictionary_before(first)
            .transpose()?
            .unwrap_or_else(|| Chunk::clone(&chunk));
        let chunk = Arc::new(chunk);
        Ok(Step::Ready(
            Arc::new(chunk.holding(paged(Arc::clone(&chunk), index)?)?),
            weight,
        ))
    })
}

fn paged(chunk: Arc<Chunk>, index: Arc<PageIndex>) -> VortexResult<Plan> {
    let (dtype, row_ends) = (chunk.output.clone(), Arc::clone(&index.row_ends));
    let (plain, keys) = (chunk.decoder(false), chunk.decoder(true));
    let pages = move |page| {
        let rows = index.rows(page);
        let at = &index.offsets.page_locations()[page];
        let bytes = at.offset as u64..at.offset as u64 + at.compressed_page_size as u64;
        chunk
            .page(
                &plain,
                &keys,
                rows.end - rows.start,
                chunk.footer.need(&bytes)?,
            )
            .map(Arc::new)
    };
    Plan::lazy(dtype, row_ends, pages)
}
