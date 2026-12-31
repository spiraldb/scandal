//! Flat projection through parquet-rs ArrayReader, with direct Vortex
//! materialization for selected views, dictionary values and codes.

pub mod array_reader;
pub mod buffer_pool;
mod code_bits;
mod compare;
pub mod decompress;
pub mod dict;
pub mod hybrid_codes;
mod lz4;
#[cfg(target_arch = "x86_64")]
mod packed;
pub mod plain;
mod snappy;
pub mod vortex_page;

#[cfg(test)]
mod tests;

pub use decompress::{PageRangePlanner, SparseChunkReader};
pub use dict::ParquetDictDecoder;
pub use hybrid_codes::{HybridRleDecoder, PageValidity};
pub use plain::PlainDecoder;

use crate::chunk::Chunk;
use crate::footer::Footer;
use parquet::file::page_index::index_reader::decode_offset_index;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use scandal::plan::{Cell, ColumnPlan as Plan, Step};
use std::ops::Range;
use std::sync::Arc;

use parquet::basic::Type as PhysicalType;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::dtype::{DType, PType};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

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
        Self::supports_dtype(descr, dtype)
    }

    pub(crate) fn supports_dtype(descr: &ColumnDescPtr, dtype: &DType) -> bool {
        let phys = descr.physical_type();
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
                PhysicalType::INT32
                    | PhysicalType::INT64
                    | PhysicalType::BYTE_ARRAY
                    | PhysicalType::FIXED_LEN_BYTE_ARRAY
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
                    Self::supports_dtype(descr, ext.storage_dtype())
                }
            }
            _ => false,
        }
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
        let repeated = column.column_descr().max_rep_level() != 0;
        let (start, len) = column.byte_range();
        let rows = u64::try_from(metadata.num_rows())?;
        Ok(Some(
            Cell::read(span, move |bytes| {
                let offsets = decode_offset_index(bytes).map_err(|e| vortex_err!("{e}"))?;
                let pages = offsets.page_locations();
                vortex_ensure!(
                    PageRangePlanner::offset_index_is_sound(
                        pages,
                        &(start..start + len),
                        rows,
                        repeated
                    ),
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
            .map_or_else(|| Arc::clone(&chunk), Arc::new);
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
