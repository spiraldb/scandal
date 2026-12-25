//! A dictionary page, and columns that stay encoded with it.

use std::sync::OnceLock;

use bytes::Bytes;
use parquet::column::page::Page;
use parquet::file::metadata::ColumnChunkMetaData;
use scandal_parquet::pages::decompress::FastPageDecompressor;
use scandal_parquet::pages::vortex_page::ParquetPageDict;
use scandal_parquet::pages::vortex_page::decode::finalize_validity;
use scandal_parquet::pages::vortex_page::dict_array::append_dict_codes;
use scandal_parquet::pages::{DecodedDictValues, PageValidity, ParquetDictDecoder};
use vortex_array::arrays::{DictArray, PrimitiveArray};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BitBufferMut, BufferAllocatorRef, BufferMut};
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;

/// Decompressed once. What is decoded depends on which form a batch asks for.
pub(crate) struct Dictionary {
    page: Page,
    pub len: usize,
    values: OnceLock<DecodedDictValues>,
    lookup: OnceLock<ParquetPageDict>,
}

impl Dictionary {
    pub fn try_new(raw: &Bytes, offset: u64, meta: &ColumnChunkMetaData) -> VortexResult<Self> {
        let page = FastPageDecompressor::try_decode_page(raw, offset, meta)?
            .ok_or_else(|| vortex_err!("malformed Parquet dictionary page at {offset}"))?;
        let (_, len) = ParquetDictDecoder::dictionary_payload(&page)?;
        Ok(Self { page, len, values: OnceLock::new(), lookup: OnceLock::new() })
    }

    pub fn weight(&self) -> usize {
        self.page.buffer().len()
    }

    fn values(&self, meta: &ColumnChunkMetaData, dtype: &DType) -> VortexResult<&DecodedDictValues> {
        if let Some(values) = self.values.get() {
            return Ok(values);
        }
        let values = ParquetDictDecoder::decode_dictionary_page(&self.page, &meta.column_descr_ptr(), dtype)?;
        Ok(self.values.get_or_init(|| values))
    }

    /// All entries.
    pub fn array(&self, meta: &ColumnChunkMetaData, dtype: &DType) -> VortexResult<ArrayRef> {
        self.values(meta, dtype)?.resolve_values_for_codes(&(0..self.len as u32).collect::<Vec<_>>())
    }

    /// For expanding codes while decoding. None if there are no entries, as when all rows are null.
    pub fn lookup(&self, meta: &ColumnChunkMetaData, dtype: &DType) -> VortexResult<Option<&ParquetPageDict>> {
        if self.len == 0 || self.lookup.get().is_some() {
            return Ok(self.lookup.get());
        }
        let (payload, len) = ParquetDictDecoder::dictionary_payload(&self.page)?;
        let column = meta.column_descr();
        let lookup = ParquetPageDict::try_decode(payload.clone(), len, column.physical_type(), column.type_length(), dtype)?;
        Ok(Some(self.lookup.get_or_init(|| lookup)))
    }
}

/// Codes of the selected rows of consecutive pages.
pub(crate) struct Codes<'a> {
    dictionary: &'a Dictionary,
    codes: BufferMut<u32>,
    scratch: BufferMut<u32>,
    validity: Option<BitBufferMut>,
    expected: usize,
}

impl<'a> Codes<'a> {
    pub fn new(dictionary: &'a Dictionary, expected: usize, allocator: &BufferAllocatorRef) -> Self {
        Self { dictionary, codes: allocator.with_capacity(expected), scratch: BufferMut::empty(), validity: None, expected }
    }

    pub fn append(&mut self, page: &[u8], valid: &PageValidity, from: usize, len: usize, mask: Option<&Mask>) -> VortexResult<()> {
        append_dict_codes(
            page,
            valid.logical_len(),
            valid,
            self.dictionary.len,
            from,
            len,
            mask,
            self.expected,
            &mut self.codes,
            &mut self.scratch,
            &mut self.validity,
        )
    }

    pub fn finish(self, meta: &ColumnChunkMetaData, dtype: &DType) -> VortexResult<ArrayRef> {
        let values = self.dictionary.values(meta, dtype)?.resolve_values_for_codes(&self.codes)?;
        let codes = PrimitiveArray::new(self.codes.freeze(), finalize_validity(self.validity, dtype)?);
        Ok(DictArray::try_new(codes.into_array(), values)?.into_array())
    }
}
