//! Dictionary values shared by data pages.
use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, IntoArray};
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
    ) -> VortexResult<ArrayRef> {
        let (buf, len) = Self::dictionary_payload(page)?;
        Self::decode_values(buf, len, descr, &dtype.as_nonnullable())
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

    fn decode_values(
        buf: &Bytes,
        dict_len: usize,
        descr: &ColumnDescPtr,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        if dict_len == 0 {
            // All-null pages still need a valid slot for the placeholder code.
            return Self::one_zero_value_array(descr, dtype);
        }
        PlainDecoder::decode_present_values(
            Encoding::PLAIN,
            descr.physical_type(),
            descr.type_length(),
            buf,
            dict_len,
            dtype,
        )
    }

    fn one_zero_value_array(descr: &ColumnDescPtr, non_null_dt: &DType) -> VortexResult<ArrayRef> {
        if descr.physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY
            && matches!(non_null_dt, DType::Binary(_))
        {
            let width = usize::try_from(descr.type_length()).unwrap_or(16).max(1);
            let zero_vec = Bytes::from(vec![0u8; width]);
            return PlainDecoder::decode_present_values(
                Encoding::PLAIN,
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                descr.type_length(),
                &zero_vec,
                1,
                non_null_dt,
            );
        }
        let scalar = vortex_array::scalar::Scalar::default_value(non_null_dt);
        Ok(vortex_array::arrays::ConstantArray::new(scalar, 1).into_array())
    }
}
