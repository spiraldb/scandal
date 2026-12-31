//! The level prefix and the values share a single decompression buffer.
use super::dict_array::dense_codes;
use crate::pages::{HybridRleDecoder, PageValidity};
use bytes::{Buf, Bytes};
use parquet::basic::Encoding;
#[cfg(test)]
use parquet::basic::Type as PhysicalType;
use parquet::column::page::Page;
use parquet::schema::types::ColumnDescPtr;
#[cfg(test)]
use parquet::schema::types::{ColumnDescriptor, ColumnPath, Type};
use std::fmt::{self, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::Arc;
use vortex_array::dtype::Nullability;
use vortex_array::validity::Validity;
use vortex_array::{ArrayEq, ArrayHash, EqMode};
use vortex_buffer::{BitBuffer, BitBufferMut, BufferAllocatorRef, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Levels {
    Required,
    RleV1,
    BitPacked,
    RleV2 { bytes: usize, present: usize },
}

/// Per-array metadata and payload owned by [`super::ParquetPage`].
#[derive(Clone, Debug)]
pub struct ParquetPageData {
    pub(crate) payload: Bytes,
    pub(crate) encoding: Encoding,
    pub(super) column: ColumnDescPtr,
    pub(crate) page_rows: usize,
    pub(crate) slice_offset: usize,
    levels: Levels,
    pub(super) validity: PageValidity,
    values_offset: usize,
    /// The size of the dictionary, once known. Codes decode only within it.
    pub(super) entries: Option<usize>,
}

impl ParquetPageData {
    /// Constructs a new [`ParquetPageData`] covering the entire `page_rows` payload.
    #[cfg(test)]
    pub fn new(
        payload: Bytes,
        encoding: Encoding,
        physical_type: PhysicalType,
        type_length: i32,
        page_rows: usize,
    ) -> Self {
        let field = Type::primitive_type_builder("value", physical_type)
            .with_length(type_length)
            .build()
            .unwrap();
        Self {
            payload,
            encoding,
            column: Arc::new(ColumnDescriptor::new(
                Arc::new(field),
                0,
                0,
                ColumnPath::from("value"),
            )),
            page_rows,
            slice_offset: 0,
            levels: Levels::Required,
            validity: PageValidity::NonNullable(page_rows),
            values_offset: 0,
            entries: None,
        }
    }

    /// Codes of a page whose rows are all present and whose levels were read already.
    pub(crate) fn present_codes(bytes: Bytes, column: ColumnDescPtr, rows: usize) -> Self {
        Self {
            payload: bytes,
            encoding: Encoding::RLE_DICTIONARY,
            column,
            page_rows: rows,
            slice_offset: 0,
            levels: Levels::Required,
            validity: PageValidity::NonNullable(rows),
            values_offset: 0,
            entries: None,
        }
    }

    pub(crate) fn sliced(mut self, extra_offset: usize) -> Self {
        self.slice_offset += extra_offset;
        self
    }
}

impl Display for ParquetPageData {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "encoding={:?}, phys={:?}, rows={}, slice_offset={}, bytes={}",
            self.encoding,
            self.column.physical_type(),
            self.page_rows,
            self.slice_offset,
            self.payload.len()
        )
    }
}

impl ArrayHash for ParquetPageData {
    fn array_hash<H: Hasher>(&self, state: &mut H, _accuracy: EqMode) {
        self.levels.hash(state);
        self.payload.hash(state);
        (self.encoding as i32).hash(state);
        (self.column.physical_type() as i32).hash(state);
        self.column.type_length().hash(state);
        self.page_rows.hash(state);
        self.slice_offset.hash(state);
        self.entries.hash(state);
    }
}

impl ArrayEq for ParquetPageData {
    fn array_eq(&self, other: &Self, _accuracy: EqMode) -> bool {
        self.encoding == other.encoding
            && self.column.physical_type() == other.column.physical_type()
            && self.column.type_length() == other.column.type_length()
            && self.page_rows == other.page_rows
            && self.slice_offset == other.slice_offset
            && self.payload == other.payload
            && self.levels == other.levels
            && self.entries == other.entries
    }
}

impl ParquetPageData {
    pub fn from_page(page: Page, column: &ColumnDescPtr) -> VortexResult<Self> {
        let page_rows = usize::try_from(page.num_values())?;
        let encoding = page.encoding();
        let required = column.max_def_level() == 0;
        vortex_ensure!(
            column.max_rep_level() == 0 && (0..=1).contains(&column.max_def_level()),
            "Expected a flat Parquet column"
        );
        let (payload, levels) = match page {
            Page::DictionaryPage { .. } => vortex_bail!("Expected a Parquet data page"),
            Page::DataPage {
                buf,
                def_level_encoding,
                ..
            } => {
                let levels = if required {
                    Levels::Required
                } else {
                    match def_level_encoding {
                        Encoding::RLE => Levels::RleV1,
                        #[allow(deprecated)]
                        Encoding::BIT_PACKED => Levels::BitPacked,
                        other => vortex_bail!("Unsupported v1 definition-level encoding {other:?}"),
                    }
                };
                (buf, levels)
            }
            Page::DataPageV2 {
                buf,
                num_values,
                num_rows,
                num_nulls,
                def_levels_byte_len,
                rep_levels_byte_len,
                ..
            } => {
                vortex_ensure!(
                    rep_levels_byte_len == 0 && num_rows == num_values && num_nulls <= num_values,
                    "Invalid flat DataPageV2 counts"
                );
                let levels = if required {
                    vortex_ensure!(
                        num_nulls == 0 && def_levels_byte_len == 0,
                        "Invalid required DataPageV2 counts"
                    );
                    Levels::Required
                } else {
                    Levels::RleV2 {
                        bytes: usize::try_from(def_levels_byte_len)?,
                        present: usize::try_from(num_values - num_nulls)?,
                    }
                };
                (buf, levels)
            }
        };
        let mut bytes = payload.clone();
        let validity = levels.decode(&mut bytes, page_rows)?;
        Ok(Self {
            values_offset: payload.len() - bytes.len(),
            validity,
            payload,
            encoding,
            column: Arc::clone(column),
            page_rows,
            slice_offset: 0,
            levels,
            entries: None,
        })
    }

    pub(crate) fn wide_packed(&self) -> VortexResult<bool> {
        HybridRleDecoder::wide_packed(
            &self.payload[self.values_offset..],
            self.validity.present_count(),
        )
    }

    /// Whether a lookup should read the codes from the page. It cannot expand
    /// nulls, and a cursor over the codes is faster for a few rows.
    pub(crate) fn direct_lookup(&self, rows: &Mask) -> bool {
        self.validity.is_all_present() && dense_codes(rows.true_count(), rows.len())
    }

    pub(super) fn values(&self, len: usize) -> VortexResult<PageValues> {
        self.clone().into_values(0..len)
    }

    pub(crate) fn into_values(self, rows: Range<usize>) -> VortexResult<PageValues> {
        vortex_ensure!(
            rows.start <= rows.end
                && self
                    .slice_offset
                    .checked_add(rows.end)
                    .is_some_and(|end| end <= self.page_rows),
            "Invalid Parquet page slice"
        );
        let rows = self.slice_offset + rows.start..self.slice_offset + rows.end;
        Ok(PageValues {
            bytes: self.payload.slice(self.values_offset..),
            validity: self.validity,
            rows,
        })
    }
}

impl Levels {
    fn decode(self, buf: &mut Bytes, count: usize) -> VortexResult<PageValidity> {
        let (end, expected) = match self {
            Self::Required => return Ok(PageValidity::NonNullable(count)),
            Self::RleV1 => {
                let len = buf
                    .try_get_u32_le()
                    .map_err(|_| vortex_err!("Truncated Parquet v1 RLE definition-level length"))?;
                (usize::try_from(len)?, None)
            }
            Self::RleV2 { bytes, present } => (bytes, Some(present)),
            Self::BitPacked => {
                // Legacy levels start in the high bit of each byte.
                let len = count.div_ceil(8);
                let levels = buf
                    .get(..len)
                    .ok_or_else(|| vortex_err!("Truncated BIT_PACKED definition levels"))?;
                let bytes = levels.iter().map(|b| b.reverse_bits()).collect::<Vec<_>>();
                let valid = BitBuffer::new(ByteBuffer::from(bytes), count);
                let present = valid.true_count();
                buf.advance(len);
                return Ok(PageValidity::from_bits(valid, present));
            }
        };
        vortex_ensure!(end <= buf.len(), "Definition levels exceed page buffer");
        let validity = HybridRleDecoder::decode_bool_levels(buf, end, count)?;
        vortex_ensure!(
            expected.is_none_or(|n| n == validity.present_count()),
            "DataPageV2 null count disagrees with definition levels"
        );
        buf.advance(end);
        Ok(validity)
    }
}

/// A page with its levels opened once, also used by the nested level reader.
/// The slice is in logical rows. Physical values are ranked from row zero.
pub(crate) struct PageValues {
    pub bytes: Bytes,
    pub validity: PageValidity,
    pub rows: Range<usize>,
}

impl PageValues {
    pub(crate) fn required(bytes: Bytes, n: usize) -> Self {
        Self {
            bytes,
            validity: PageValidity::NonNullable(n),
            rows: 0..n,
        }
    }

    /// A validity query borrows the bitmap. Kernel results own their bits so
    /// a small output never pins the page and the host accounts for them.
    pub(super) fn validity(
        &self,
        nullability: Nullability,
        output: Option<&BufferAllocatorRef>,
    ) -> VortexResult<Validity> {
        if let PageValidity::Nullable { valid, .. } = &self.validity {
            let bits = valid.slice(self.rows.clone());
            if bits.true_count() != bits.len() {
                vortex_ensure!(
                    nullability == Nullability::Nullable,
                    "Null in required Parquet page"
                );
                return Ok(Validity::from(match output {
                    Some(allocator) => {
                        BitBufferMut::copy_from_in(&bits, allocator.clone()).freeze()
                    }
                    None => bits,
                }));
            }
        }
        Ok(Validity::from(nullability))
    }
}
