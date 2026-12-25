//! A dictionary page, and columns that stay encoded with it.

use std::sync::Arc;

use bytes::Bytes;
use parquet::column::page::Page;
use parquet::file::metadata::ColumnChunkMetaData;
use scandal_next::plan::{Cell, ColumnPlan, Span, Step};
use scandal_parquet::pages::decompress::FastPageDecompressor;
use scandal_parquet::pages::vortex_page::ParquetPageDict;
use scandal_parquet::pages::vortex_page::decode::finalize_validity;
use scandal_parquet::pages::vortex_page::dict_array::append_dict_codes;
use scandal_parquet::pages::{PageValidity, ParquetDictDecoder};
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{ConstantArray, DictArray, PrimitiveArray};
use vortex_array::scalar::Scalar;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_buffer::{BitBufferMut, BufferAllocatorRef, BufferMut};
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;

/// Recipes shared by all pages, including the coarse leaf.
#[derive(Clone)]
pub(crate) struct Dictionary {
    page: Cell<Page>,
    pub values: Cell<ArrayRef>,
    pub lookup: Cell<Option<ParquetPageDict>>,
}

impl Dictionary {
    pub fn new(span: Span, meta: &ColumnChunkMetaData, dtype: &DType) -> Self {
        let (meta, dtype) = (Arc::new(meta.clone()), dtype.clone());
        let owner = meta.clone();
        let page = Cell::read(span, move |input| {
            let page = Self::page(&input.clone().into_bytes(), span.offset, &owner)?;
            let weight = page.buffer().len();
            Ok(Step::Ready(page, weight))
        });
        let (column, target) = (meta.column_descr_ptr(), dtype.clone());
        let values = Cell::read(page.clone(), move |page| {
            // The general decoder adds a placeholder for null codes. Keep the
            // actual cardinality here for both evidence and code validation.
            if matches!(&*page, Page::DictionaryPage { num_values: 0, .. }) {
                ParquetDictDecoder::dictionary_payload(&page)?;
                return Ok(Step::Ready(Canonical::empty(&target.as_nonnullable()).into_array(), 0));
            }
            let array = ParquetDictDecoder::decode_eager_values(&page, &column, &target)?;
            // BYTE_ARRAY views share the payload charged to the page.
            let weight = if column.physical_type() == parquet::basic::Type::BYTE_ARRAY {
                array.len() * size_of::<BinaryView>()
            } else { array.nbytes() as usize };
            Ok(Step::Ready(array, weight))
        });
        let lookup = Cell::read(page.clone(), move |page| {
            let (lookup, weight) = Self::lookup(&page, &meta, &dtype)?;
            Ok(Step::Ready(lookup, weight))
        });
        Self { page, values, lookup }
    }

    pub fn holding(&self, plan: ColumnPlan) -> ColumnPlan {
        plan.holding(&self.page).holding(&self.lookup).holding(&self.values)
    }

    pub fn page(raw: &Bytes, offset: u64, meta: &ColumnChunkMetaData) -> VortexResult<Page> {
        FastPageDecompressor::try_decode_page(raw, offset, meta)?
            .ok_or_else(|| vortex_err!("malformed Parquet dictionary page at {offset}"))
    }

    pub fn lookup(page: &Page, meta: &ColumnChunkMetaData, dtype: &DType) -> VortexResult<(Option<ParquetPageDict>, usize)> {
        let (payload, len) = ParquetDictDecoder::dictionary_payload(page)?;
        if len == 0 { return Ok((None, 0)) }
        let column = meta.column_descr();
        let (lookup, weight) = ParquetPageDict::try_decode_eager(
            payload.clone(), len, column.physical_type(), column.type_length(), dtype,
        )?;
        Ok((Some(lookup), weight))
    }
}

/// Codes of the selected rows of consecutive pages.
pub(crate) struct Codes<'a> {
    dictionary: &'a ArrayRef,
    codes: BufferMut<u32>,
    scratch: BufferMut<u32>,
    validity: Option<BitBufferMut>,
    expected: usize,
}

impl<'a> Codes<'a> {
    pub fn new(dictionary: &'a ArrayRef, expected: usize, allocator: &BufferAllocatorRef) -> Self {
        Self { dictionary, codes: allocator.with_capacity(expected), scratch: BufferMut::empty(), validity: None, expected }
    }

    pub fn append(&mut self, page: &[u8], valid: &PageValidity, from: usize, len: usize, mask: Option<&Mask>) -> VortexResult<()> {
        append_dict_codes(
            page,
            valid.logical_len(),
            valid,
            self.dictionary.len(),
            from,
            len,
            mask,
            self.expected,
            &mut self.codes,
            &mut self.scratch,
            &mut self.validity,
        )
    }

    pub fn finish(self, dtype: &DType) -> VortexResult<ArrayRef> {
        let validity = finalize_validity(self.validity, dtype)?;
        if self.dictionary.is_empty() {
            // append_dict_codes checked that every selected row is null.
            return Ok(ConstantArray::new(Scalar::null(dtype.clone()), self.codes.len()).into_array());
        }
        let codes = PrimitiveArray::new(self.codes.freeze(), validity);
        Ok(DictArray::try_new(codes.into_array(), self.dictionary.clone())?.into_array())
    }
}

#[cfg(test)]
mod tests {
    use scandal_next::plan::{Input, Inputs, Need};
    use vortex_buffer::{BitBuffer, ByteBuffer};

    use arrow_array::{ArrayRef, RecordBatch, StringArray};
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Encoding;
    use parquet::file::metadata::ParquetMetaDataReader;
    use vortex_array::dtype::Nullability;

    use super::*;

    #[test]
    fn each_form_charges_only_its_own_work() {
        let text: StringArray = (0..2000).map(|row| Some(format!("entry {row}"))).collect();
        let batch = RecordBatch::try_from_iter([("a", Arc::new(text) as ArrayRef)]).unwrap();
        let mut file = vec![];
        let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let file = Bytes::from(file);
        let metadata = ParquetMetaDataReader::new().parse_and_finish(&file).unwrap();
        let meta = metadata.row_group(0).column(0);
        let first = meta.dictionary_page_offset().unwrap() as u64;
        let raw = file.slice(first as usize..meta.data_page_offset() as usize);
        let span = Span { object: 0, offset: first, len: raw.len() as u32 };
        let dictionary = Dictionary::new(span, meta, &DType::Utf8(Nullability::NonNullable));
        let page = dictionary.page.erase();
        let input = [Input::Bytes(ByteBuffer::from(raw))];
        let Step::Ready(value, weight) = page.parse(&Inputs(&input)).unwrap() else { panic!() };
        assert_eq!(weight, value.downcast_ref::<Page>().unwrap().buffer().len());
        // A dummy value for null codes must never make code 0 legal.
        let empty = Page::DictionaryPage {
            buf: Bytes::new(), num_values: 0, encoding: Encoding::PLAIN, is_sorted: false,
        };
        let empty = Inputs(&[Input::Value(Arc::new(empty))]);
        let Step::Ready(entries, _) = dictionary.values.erase().parse(&empty).unwrap() else { panic!() };
        let entries = entries.downcast_ref::<vortex_array::ArrayRef>().unwrap();
        let mut codes = Codes::new(entries, 1, BufferAllocatorRef::static_ref());
        assert!(codes.append(&[1, 2, 0], &PageValidity::NonNullable(1), 0, 1, None).is_err());
        let mut codes = Codes::new(entries, 1, BufferAllocatorRef::static_ref());
        let null = PageValidity::Nullable { valid: BitBuffer::new_unset(1), present_count: 0 };
        codes.append(&[], &null, 0, 1, None).unwrap();
        let result = codes.finish(&DType::Utf8(Nullability::Nullable)).unwrap();
        assert!(matches!(result.validity().unwrap(), vortex_array::validity::Validity::AllInvalid));
        let invalid = Page::DictionaryPage {
            buf: Bytes::from_static(b"\x01\x00\x00\x00\xff"), num_values: 1,
            encoding: Encoding::PLAIN, is_sorted: false,
        };
        let invalid = Inputs(&[Input::Value(Arc::new(invalid))]);
        let input = [Input::Value(value)];
        for form in [dictionary.values.erase(), dictionary.lookup.erase()] {
            let [Need::Value(shared)] = form.inputs() else { panic!() };
            assert!(Arc::ptr_eq(&page, shared));
            let Step::Ready(_, weight) = form.parse(&Inputs(&input)).unwrap() else { panic!() };
            assert!(weight >= 16 * 2000);
            assert!(form.parse(&invalid).is_err(), "deferred validation until row decode");
        }
    }
}
