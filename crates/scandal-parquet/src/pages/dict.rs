//! Dictionary values shared by data pages.
use bytes::Bytes;
use parquet::basic::Encoding;
use parquet::column::page::Page;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::plain::PlainDecoder;

/// Native Parquet dictionary page decoder.
#[derive(Debug, Default)]
pub struct ParquetDictDecoder;

impl ParquetDictDecoder {
    /// Standalone values leaves require every entry. Build and validate string
    /// views in one pass for each dictionary.
    pub fn decode_eager_values(
        page: &Page,
        descr: &ColumnDescPtr,
        dtype: &DType,
        allocator: &BufferAllocatorRef,
    ) -> VortexResult<ArrayRef> {
        let (buf, len) = Self::dictionary_payload(page)?;
        PlainDecoder::decode_present_values(
            allocator,
            descr.physical_type(),
            descr.type_length(),
            buf,
            len,
            &dtype.as_nonnullable(),
        )
    }

    pub fn dictionary_payload(dict_page: &Page) -> VortexResult<(&Bytes, usize)> {
        let Page::DictionaryPage {
            buf,
            num_values,
            encoding,
            ..
        } = dict_page
        else {
            vortex_bail!(
                "Expected Page::DictionaryPage, got {:?}",
                dict_page.page_type()
            );
        };
        #[allow(deprecated)]
        // parquet-rs also accepts writers that label the dictionary with its data-page encoding.
        let valid_enc = matches!(
            encoding,
            Encoding::PLAIN | Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY
        );
        vortex_ensure!(
            valid_enc,
            "Unsupported Parquet dictionary page encoding {encoding:?}"
        );

        let dict_len = usize::try_from(*num_values)
            .map_err(|e| vortex_err!("Dictionary num_values overflow: {e}"))?;
        Ok((buf, dict_len))
    }
}
