//! Expand a complete required INT32 dictionary column into one primitive array.

use crate::pages::PageBufferPool;
use parquet::basic::Encoding;
use parquet::column::page::{Page, PageReader};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Alignment, Buffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::SingleColumnRowGroup;
use crate::pages::{DefLevelSplitter, HybridRleDecoder, PageValidity, ParquetDictDecoder};

impl SingleColumnRowGroup<'_> {
    #[allow(deprecated)]
    pub(super) fn dictionary_integers(&self, dtype: &DType) -> VortexResult<Option<ArrayRef>> {
        let mut reader = self.page_reader().map_err(|e| vortex_err!("{e}"))?;
        let Some(page @ Page::DictionaryPage { .. }) =
            reader.get_next_page().map_err(|e| vortex_err!("{e}"))?
        else {
            return Ok(None);
        };
        let (bytes, len) = ParquetDictDecoder::dictionary_payload(&page)?;
        let (words, tail) = bytes.as_chunks::<4>();
        vortex_ensure!(
            len > 0 && words.len() == len && tail.is_empty(),
            "Invalid INT32 dictionary length"
        );

        let rows = usize::try_from(self.rg_rows)?;
        let size = rows
            .checked_mul(4)
            .ok_or_else(|| vortex_err!("INT32 byte count overflow"))?;
        let mut values = PageBufferPool::acquire(size);
        values.as_mut_vec().resize(size, 0);
        let (mut remaining, _) = values.as_mut_vec().as_chunks_mut::<4>();
        while let Some(page) = reader.get_next_page().map_err(|e| vortex_err!("{e}"))? {
            vortex_ensure!(page.is_data_page(), "Unexpected second dictionary page");
            if !matches!(
                page.encoding(),
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
            ) {
                return Ok(None);
            }
            let (encoded, validity) = DefLevelSplitter::split_flat_page(&page, 0)?;
            let count = validity.logical_len();
            vortex_ensure!(count <= remaining.len(), "Too many Parquet rows");
            if count == 0 {
                continue;
            }
            let (&width, stream) = encoded
                .split_first()
                .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
            let (dst, rest) = remaining.split_at_mut(count);
            HybridRleDecoder::expand_i32(stream, width, words, dst)?;
            remaining = rest;
        }
        vortex_ensure!(remaining.is_empty(), "Missing Parquet rows");
        let validity = PageValidity::NonNullable(rows).to_vortex_validity(dtype.is_nullable());
        Ok(Some(
            PrimitiveArray::new(
                Buffer::<i32>::from_byte_buffer(
                    values.into_byte_buffer().aligned(Alignment::of::<i32>()),
                ),
                validity,
            )
            .into_array(),
        ))
    }
}
