//! A dictionary page, and columns that stay encoded with it.

use std::sync::Arc;
use vortex_error::VortexExpect;

use crate::pages::array_reader::decode_payload;
use crate::pages::buffer_pool::CodeStorage;
use crate::pages::decompress::{FastPageDecompressor, PageHead};
use crate::pages::vortex_page::decode::{PageLayout, finalize_validity};
use crate::pages::vortex_page::dict_array::append_dict_codes;
use crate::pages::vortex_page::dict_array::dense_codes;
use crate::pages::{HybridRleDecoder, PageValidity, ParquetDictDecoder};
use bytes::Bytes;
use parquet::basic::Encoding;
use parquet::column::page::Page;
use parquet::file::metadata::ColumnChunkMetaData;
use scandal::destination::{EncodedPage, Packed};
use scandal::kernel::FILTER_SLACK_BYTES;
use scandal::plan::{Buffer, Cell, ColumnPlan, Span, Step};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::memory::MemorySessionExt;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_buffer::{BitBufferMut, BufferAllocatorRef, BufferMut};
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

/// Recipes shared by the pages of a column chunk.
#[derive(Clone)]
pub(crate) struct Dictionary {
    pub values: Arc<ColumnPlan>,
}

impl Dictionary {
    /// Estimate the population of a string dictionary from the footer alone.
    /// A b-bit packed stream suggests between 2^(b-1)+1 and 2^b entries.
    /// RLE can make the stream much smaller, and page headers, levels or a
    /// plain fallback can make it larger. This supplies no bound.
    pub(crate) fn estimated_distinct(chunk: &ColumnChunkMetaData) -> Option<u64> {
        let stats = chunk.statistics()?;
        if stats.distinct_count_opt().is_some()
            || !chunk.encodings_mask().is_set(Encoding::RLE_DICTIONARY)
            || chunk
                .page_encoding_stats_mask()
                .is_some_and(|pages| !pages.is_only(Encoding::RLE_DICTIONARY))
        {
            return None;
        }
        let rows = u64::try_from(chunk.num_values())
            .ok()?
            .checked_sub(stats.null_count_opt()?)?;
        let dictionary = u64::try_from(
            chunk
                .data_page_offset()
                .checked_sub(chunk.dictionary_page_offset()?)?,
        )
        .ok()?;
        let raw = u64::try_from(chunk.uncompressed_size()).ok()?;
        let compressed = u64::try_from(chunk.compressed_size()).ok()?;
        // Start with the on-disk dictionary size. Compression may hide
        // some of its cost, but every PLAIN string needs a u32 prefix.
        let width = raw
            .checked_sub(dictionary)?
            .checked_mul(8)?
            .checked_div(rows)?;
        if width > u64::from(u32::BITS) || (1_u64 << width) > rows {
            return None;
        }
        let prefix = u64::from(u32::BITS / 8);
        let bits = raw.checked_mul(8)?;
        let width = (1..=width).rev().find(|&b| {
            let minimum = (1_u64 << (b - 1)) + 1;
            bits - b * rows >= 8 * prefix * minimum
        })?;
        let capacity = 1_u64 << width;
        // Decline a compressed stream fitting a narrower width, or a
        // dictionary too large for this many typical strings. The longer
        // endpoint is just a sample of their length.
        let len = stats
            .min_bytes_opt()?
            .len()
            .max(stats.max_bytes_opt()?.len());
        let entry = prefix.checked_add(u64::try_from(len).ok()?)?;
        let data_bits = compressed.checked_sub(dictionary)?.checked_mul(8)?;
        if data_bits <= (width - 1) * rows || dictionary > capacity.checked_mul(entry)? {
            return None;
        }
        Some(capacity.midpoint(capacity / 2 + 1))
    }

    pub fn new(
        span: Span,
        embedded: Option<Cell<(PageHead, Bytes)>>,
        ordinal: usize,
        meta: &ColumnChunkMetaData,
        dtype: &DType,
        output: &DType,
        session: &VortexSession,
    ) -> Self {
        // A whole chunk already paid for the bytes. Its dictionary
        // has the same physical identity as a separately read page.
        let input = embedded.map_or(Buffer::Read(span), Buffer::Shared);
        let compression = meta.compression();
        let page = Cell::read(input, move |input| {
            let parsed;
            let (head, bytes) = match &input {
                Buffer::Read(b) => {
                    parsed = FastPageDecompressor::page_head(b)
                        .ok_or_else(|| vortex_err!("malformed dictionary at {}", span.offset))?;
                    (&parsed, (*b).clone().into_bytes())
                }
                Buffer::Shared(data) => (&data.0, data.1.clone()),
            };
            let mut page = head.decode(&bytes, span.offset, compression)?;
            // A compressed page owns its output. An uncompressed page
            // can point into a larger paid read.
            if let Page::DictionaryPage { buf, .. } = &mut page
                && bytes.as_ptr_range().contains(&buf.as_ptr())
            {
                *buf = Bytes::copy_from_slice(buf);
            }
            let weight = page.buffer().len();
            Ok(Step::Ready(page, weight))
        });
        let page = page.keyed_range::<Page>(span, ordinal);
        Self::from_page(page, meta, dtype, output, session)
    }

    pub(crate) fn from_page(
        page: Cell<Page>,
        meta: &ColumnChunkMetaData,
        dtype: &DType,
        output: &DType,
        session: &VortexSession,
    ) -> Self {
        let (column, target, ty) = (
            meta.column_descr_ptr(),
            dtype.clone(),
            output.as_nonnullable(),
        );
        let allocator = session.allocator();
        let session = session.clone();
        let values = ColumnPlan::read_entries(ty.clone(), page, move |page| {
            let mut array =
                if PageLayout::classify(column.physical_type(), column.type_length(), &target)
                    .is_some()
                {
                    ParquetDictDecoder::decode_eager_values(&page, &column, &target, &allocator)?
                } else {
                    let (bytes, n) = ParquetDictDecoder::dictionary_payload(&page)?;
                    let array = decode_payload(
                        &column,
                        &target.as_nonnullable(),
                        Encoding::PLAIN,
                        bytes.clone(),
                        &PageValidity::NonNullable(n),
                    )?;
                    scandal::session::import_array(array, &session.create_execution_ctx())?
                };
            if array.dtype() != &ty {
                array = array.cast(ty.clone())?;
            }
            // Only the default allocator can share the page payload.
            let weight = if column.physical_type() == parquet::basic::Type::BYTE_ARRAY
                && allocator.ptr_eq(BufferAllocatorRef::static_ref())
            {
                array.len() * size_of::<BinaryView>()
            } else {
                usize::try_from(array.nbytes()).vortex_expect("buffer fits the address space")
            };
            Ok(Step::Ready(array, weight))
        });
        Self { values }
    }
}

/// Keep projected dense codes packed until a piece needs addressable codes.
pub(crate) struct CodeRun<'a> {
    selected: usize,
    projected: bool,
    allocator: &'a BufferAllocatorRef,
    packed: Vec<EncodedPage>,
    codes: Option<Codes>,
}

impl<'a> CodeRun<'a> {
    pub fn new(selected: usize, projected: bool, allocator: &'a BufferAllocatorRef) -> Self {
        Self {
            selected,
            projected,
            allocator,
            packed: vec![],
            codes: None,
        }
    }

    pub fn append(
        &mut self,
        values: Bytes,
        validity: &PageValidity,
        from: usize,
        mask: Mask,
    ) -> VortexResult<()> {
        if self.projected
            && self.codes.is_none()
            && validity.is_all_present()
            && from == 0
            && dense_codes(mask.true_count(), mask.len())
        {
            self.packed.push(EncodedPage {
                bytes: ByteBuffer::from(values),
                selection: mask,
            });
            return Ok(());
        }
        let out = self
            .codes
            .get_or_insert_with(|| Codes::new(self.selected, self.allocator));
        for p in self.packed.drain(..) {
            let m = &p.selection;
            out.append(
                &p.bytes,
                &PageValidity::AllValid(m.len()),
                0,
                m.len(),
                (!m.all_true()).then_some(m),
            )?;
        }
        out.append(
            &values,
            validity,
            from,
            mask.len(),
            (!mask.all_true()).then_some(&mask),
        )
    }

    pub fn finish(self, dtype: &DType) -> VortexResult<ArrayRef> {
        match self.codes {
            Some(out) => out.finish(dtype),
            None => Packed::encode(HybridRleDecoder, self.packed, dtype.clone()),
        }
    }
}

/// Codes of the selected rows of consecutive pages.
struct Codes {
    allocator: BufferAllocatorRef,
    codes: BufferMut<u32>,
    scratch: BufferMut<u32>,
    validity: Option<BitBufferMut>,
    expected: usize,
}

impl Codes {
    pub fn new(expected: usize, allocator: &BufferAllocatorRef) -> Self {
        // vortex_buffer::filter::append_filtered reserves one 64-byte SIMD
        // store past the selected rows. Leave it room on the last page so
        // the preceding pages never move to make space for that store.
        let capacity = expected + FILTER_SLACK_BYTES / size_of::<u32>();
        let pooled = allocator.ptr_eq(BufferAllocatorRef::static_ref());
        Self {
            allocator: allocator.clone(),
            codes: if pooled {
                CodeStorage::acquire(capacity)
            } else {
                allocator.with_capacity(capacity)
            },
            scratch: BufferMut::empty(),
            validity: None,
            expected,
        }
    }

    pub fn append(
        &mut self,
        page: &[u8],
        valid: &PageValidity,
        from: usize,
        len: usize,
        mask: Option<&Mask>,
    ) -> VortexResult<()> {
        append_dict_codes(
            page,
            valid.logical_len(),
            valid,
            from,
            len,
            mask,
            self.expected,
            &self.allocator,
            &mut self.codes,
            &mut self.scratch,
            &mut self.validity,
        )
    }

    pub fn finish(self, dtype: &DType) -> VortexResult<ArrayRef> {
        let validity = finalize_validity(self.validity, dtype)?;
        CodeStorage::release(self.scratch);
        let values = if self.allocator.ptr_eq(BufferAllocatorRef::static_ref()) {
            CodeStorage::share(self.codes)
        } else {
            self.codes.freeze()
        };
        let codes = PrimitiveArray::new(values, validity);
        Ok(codes.into_array())
    }
}

#[cfg(test)]
mod tests {
    use scandal::plan::{Input, Inputs, Need, Span};
    use vortex_buffer::ByteBuffer;

    use arrow_array::{ArrayRef, RecordBatch, StringArray};
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Encoding;
    use parquet::file::metadata::ParquetMetaDataReader;
    use vortex_array::dtype::Nullability;

    use super::*;
    use vortex_array::ExecutionCtx;

    #[test]
    fn filtered_tail_keeps_the_first_pages_codes_in_place() {
        let ctx = ExecutionCtx::new(scandal::session::new_scan_session());
        let mut out = Codes::new(192, ctx.allocator());
        let valid = PageValidity::NonNullable(128);
        // Hybrid RLE, width one. A full page of zeros, then two runs of 64.
        out.append(&[1, 128, 2, 0], &valid, 0, 128, None).unwrap();
        let first = out.codes.as_ptr();
        let mask = Mask::from_iter((0..128).map(|i| i % 2 == 0));
        out.append(&[1, 128, 1, 0, 128, 1, 1], &valid, 0, 128, Some(&mask))
            .unwrap();
        assert_eq!(first, out.codes.as_ptr());
        assert_eq!(
            out.codes.as_slice(),
            &[[0u32; 160].as_slice(), &[1; 32]].concat()
        );
    }

    #[test]
    fn dictionary_page_and_values_have_independent_charges() {
        let text: StringArray = (0..2000).map(|row| Some(format!("entry {row}"))).collect();
        let batch = RecordBatch::try_from_iter([("a", Arc::new(text) as ArrayRef)]).unwrap();
        let mut file = vec![];
        let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let file = Bytes::from(file);
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&file)
            .unwrap();
        let meta = metadata.row_group(0).column(0);
        let first = meta.dictionary_page_offset().unwrap() as u64;
        let raw = file.slice(first as usize..meta.data_page_offset() as usize);
        let span = Span {
            object: 0,
            offset: first,
            len: raw.len() as u32,
        };
        let ty = DType::Utf8(Nullability::NonNullable);
        let dictionary = Dictionary::new(
            span,
            None,
            0,
            meta,
            &ty,
            &ty,
            &scandal::session::new_scan_session(),
        );
        let extent = dictionary.values.refinement().unwrap().erase();
        let [Need::Value(values)] = extent.inputs() else {
            panic!()
        };
        let [Need::Value(page)] = values.inputs() else {
            panic!()
        };
        let input = [Input::Bytes(ByteBuffer::from(raw))];
        let Step::Ready(value, weight) = page.parse(&Inputs(&input)).unwrap() else {
            panic!()
        };
        assert_eq!(weight, value.downcast_ref::<Page>().unwrap().buffer().len());
        // A dummy value for null codes must never make code 0 legal.
        let empty = Page::DictionaryPage {
            buf: Bytes::new(),
            num_values: 0,
            encoding: Encoding::PLAIN,
            is_sorted: false,
        };
        let empty = Inputs(&[Input::Value(Arc::new(empty))]);
        let Step::Ready(entries, _) = values.parse(&empty).unwrap() else {
            panic!()
        };
        let input = [Input::Value(entries)];
        let Step::Ready(plan, _) = extent.parse(&Inputs(&input)).unwrap() else {
            panic!()
        };
        assert_eq!(plan.downcast_ref::<Arc<ColumnPlan>>().unwrap().rows(), 0);
        let invalid = Page::DictionaryPage {
            buf: Bytes::from_static(b"\x01\x00\x00\x00\xff"),
            num_values: 1,
            encoding: Encoding::PLAIN,
            is_sorted: false,
        };
        let invalid = Inputs(&[Input::Value(Arc::new(invalid))]);
        let input = [Input::Value(value)];
        let [Need::Value(shared)] = values.inputs() else {
            panic!()
        };
        assert!(Arc::ptr_eq(page, shared));
        let Step::Ready(_, weight) = values.parse(&Inputs(&input)).unwrap() else {
            panic!()
        };
        assert_eq!(weight, 16 * 2000);
        assert!(
            values.parse(&invalid).is_err(),
            "deferred validation until row decode"
        );
    }
}
