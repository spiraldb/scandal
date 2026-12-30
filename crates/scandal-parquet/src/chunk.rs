//! A column chunk: its leaves, its dictionary, and decoding.

use std::ops::Range;
use std::sync::Arc;

use crate::pages::HybridRleDecoder;
use crate::pages::array_reader::try_decode_flat_column_via_array_reader;
use crate::pages::decompress::{FastPageDecompressor, PageHead};
use crate::pages::vortex_page::decode::{
    PageAccumulator, PageLayout, is_supported_encoding, try_decode_single_plain_zero_copy,
};
use crate::pages::vortex_page::dict_array::dense_codes;
use crate::pages::vortex_page::{ParquetPage, ParquetPageData};
use crate::pages::{DefLevelSplitter, PageRangePlanner, PageValidity, ParquetPageDecoder};
use bytes::Bytes;
use parquet::basic::{Compression, Encoding, PageType, Type as PhysicalType};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::schema::types::ColumnDescPtr;
use scandal::destination::{EncodedPage, Packed};
use scandal::plan::RowSet;
use scandal::plan::{
    Bound, Buffer, Cell, Codec, ColumnPlan as Plan, Opening, Piece, Run, Shape, Span, Step,
};
use vortex_array::arrays::ChunkedArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, PType};
use vortex_array::memory::MemorySessionExt;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexExpect, VortexResult, vortex_ensure, vortex_err};

use crate::dictionary::{Codes, Dictionary};
use crate::footer::Footer;

#[derive(Clone)]
pub(crate) struct Chunk {
    pub footer: Arc<Footer>,
    pub group: usize,
    pub leaf: usize,
    pub rows: u64,
    pub dtype: DType,
    pub output: DType,
    /// Dictionary page included.
    pub bytes: Range<u64>,
    /// Where the pages after `dictionary` start.
    pub(crate) data_start: u64,
    column: ColumnDescPtr,
    /// None if only parquet-rs can decode it, and then only as a whole.
    layout: Option<PageLayout>,
    dictionary: Option<Dictionary>,
    /// Every page needs the dictionary.
    pub(crate) all_dictionary: bool,
}

/// One directory per dependency. A separately read page has the same
/// representation once its header has arrived.
pub(crate) struct Data {
    raw: Bytes,
    head: PageHead,
}

pub(crate) enum Input {
    Resident(usize),
    Indexed(Arc<Data>),
}

pub(crate) struct Pages {
    chunk: Arc<Chunk>,
    dtype: DType,
    codes: bool,
    pages: Vec<Data>,
}

impl Chunk {
    // The descriptor for this chunk is fixed by the same pinned footer.
    pub(crate) fn ordinal(&self) -> usize {
        self.footer.ordinal(self.group, self.leaf)
    }

    pub fn try_new(
        footer: &Arc<Footer>,
        group: usize,
        leaf: usize,
        dtype: DType,
        target: Option<&DType>,
    ) -> VortexResult<Self> {
        let mut chunk = Self::physical(footer, group, leaf, dtype, target)?;
        let meta = chunk.meta();
        if chunk.layout.is_some() && meta.dictionary_page_offset().is_some() {
            let first = u64::try_from(meta.data_page_offset())?;
            if let Some(with) = chunk.dictionary_before(first) {
                chunk = with?;
            }
        }
        Ok(chunk)
    }

    pub fn physical(
        footer: &Arc<Footer>,
        group: usize,
        leaf: usize,
        dtype: DType,
        target: Option<&DType>,
    ) -> VortexResult<Self> {
        let group_meta = footer.group(group, leaf)?;
        let meta = group_meta.column(footer.projected(leaf));
        let column = meta.column_descr_ptr();
        vortex_ensure!(
            ParquetPageDecoder::supports_flat_column(&column, &dtype),
            "Parquet column {} ({:?} as {dtype}) is not supported",
            column.path(),
            column.physical_type()
        );
        let bytes = PageRangePlanner::validate_chunk_bounds(meta, footer.len)?;
        Ok(Self {
            footer: Arc::clone(footer),
            group,
            leaf,
            rows: u64::try_from(group_meta.num_rows())?,
            data_start: bytes.start,
            bytes,
            layout: PageLayout::classify(column.physical_type(), column.type_length(), &dtype)
                .filter(|layout| has_known_encodings(meta, *layout)),
            dictionary: None,
            all_dictionary: is_all_dictionary_encoded(meta),
            column,
            output: target.unwrap_or(&dtype).clone(),
            dtype,
        })
    }

    pub fn meta(&self) -> &ColumnChunkMetaData {
        self.footer
            .column(self.group, self.leaf)
            .vortex_expect("validated chunk")
    }

    pub fn holding(&self, plan: Plan) -> VortexResult<Plan> {
        match (plan.shape(), &self.dictionary) {
            (Shape::Dict { .. }, _) | (_, None) => Ok(plan),
            (_, Some(d)) => plan.holding_column(&d.values),
        }
    }

    /// Whether pages can be decoded one by one.
    pub fn has_page_decoder(&self) -> bool {
        self.layout.is_some()
    }

    /// The chunk with a dictionary that ends at `first`. None if it has one or there is no room.
    pub fn dictionary_before(&self, first: u64) -> Option<VortexResult<Self>> {
        if self.dictionary.is_some() || !(self.bytes.start + 1..self.bytes.end).contains(&first) {
            return None;
        }
        Some(self.footer.need(&(self.bytes.start..first)).map(|span| {
            let dictionary = Dictionary::new(
                span,
                None,
                self.ordinal(),
                self.meta(),
                &self.dtype,
                &self.output,
                self.footer.session.allocator(),
            );
            Self {
                dictionary: Some(dictionary),
                data_start: first,
                ..self.clone()
            }
        }))
    }

    pub fn whole(self: &Arc<Self>) -> VortexResult<Plan> {
        let coded = self.all_dictionary && self.dictionary.is_some();
        let start = if coded {
            self.data_start
        } else {
            self.bytes.start
        };
        let bytes = self.footer.need(&(start..self.bytes.end))?;
        if self.layout.is_none() {
            let chunk = Arc::clone(self);
            return Ok(Plan::array(
                self.rows,
                self.output.clone(),
                bytes,
                move |raw| chunk.decode_whole(&raw.clone().into_bytes()),
            ));
        }
        let owner = Arc::clone(self);
        let contents = Cell::read(bytes, move |raw| {
            let plan = owner.split(raw, bytes.offset, coded)?;
            Ok(Step::Ready(Arc::new(plan), raw.len()))
        });
        let plan = Plan::packed(self.rows, self.page_type(coded), contents);
        if coded {
            Plan::dict(
                Arc::new(plan),
                Arc::clone(
                    &self
                        .dictionary
                        .as_ref()
                        .vortex_expect("dictionary encoded column")
                        .values,
                ),
            )
        } else {
            Ok(plan)
        }
    }

    fn page_type(&self, codes: bool) -> DType {
        if codes {
            DType::Primitive(PType::U32, self.output.nullability())
        } else {
            self.output.clone()
        }
    }

    pub fn decoder(self: &Arc<Self>, codes: bool) -> Arc<Pages> {
        Arc::new(Pages {
            chunk: Arc::clone(self),
            dtype: self.page_type(codes),
            codes,
            pages: Vec::new(),
        })
    }

    /// A switch between indices and values changes the dependencies.
    /// Preserve the page boundaries within each such extent.
    fn split(self: &Arc<Self>, raw: &ByteBuffer, offset: u64, coded: bool) -> VortexResult<Plan> {
        let bytes = raw.clone().into_bytes();
        let mut dict = None;
        let mut pages: Vec<Data> = vec![];
        let mut parts = vec![];
        let (mut at, mut rows) = (0, 0);
        while rows < self.rows {
            let head = FastPageDecompressor::page_head(&raw[at..])
                .filter(|h| h.len <= raw.len() - at && h.len > 0)
                .ok_or_else(|| vortex_err!("malformed Parquet page at {}", offset + at as u64))?;
            let start = at;
            at += head.len;
            let Some(count) = head.values else {
                vortex_ensure!(dict.is_none() && rows == 0, "unexpected dictionary page");
                dict = Some(Dictionary::new(
                    self.footer
                        .need(&(offset + start as u64..offset + at as u64))?,
                    Some(Cell::ready((head, bytes.slice(start..at)))),
                    self.ordinal(),
                    self.meta(),
                    &self.dtype,
                    &self.output,
                    self.footer.session.allocator(),
                ));
                continue;
            };
            if count == 0 {
                continue;
            }
            let encoded = uses_dictionary(head.encoding);
            vortex_ensure!(!coded || encoded, "expected dictionary codes");
            if pages
                .last()
                .is_some_and(|p| uses_dictionary(p.head.encoding) != encoded)
            {
                parts.push(Arc::new(self.extent(
                    std::mem::take(&mut pages),
                    dict.as_ref(),
                    coded,
                )?));
            }
            pages.push(Data {
                raw: bytes.slice(start..at),
                head,
            });
            rows += u64::from(count);
        }
        vortex_ensure!(rows == self.rows, "wrong Parquet chunk length");
        if !pages.is_empty() {
            let last = self.extent(pages, dict.as_ref(), coded)?;
            if parts.is_empty() {
                return Ok(last);
            }
            parts.push(Arc::new(last));
        }
        let plan = Plan::concat(self.page_type(coded), parts)?;
        match dict {
            Some(d) => plan.holding_column(&d.values),
            None => Ok(plan),
        }
    }

    fn extent(
        self: &Arc<Self>,
        pages: Vec<Data>,
        dict: Option<&Dictionary>,
        coded: bool,
    ) -> VortexResult<Plan> {
        let codes = uses_dictionary(pages[0].head.encoding);
        let entries = if codes && !coded {
            Some(Arc::clone(
                &dict
                    .ok_or_else(|| vortex_err!("missing Parquet dictionary"))?
                    .values,
            ))
        } else {
            None
        };
        let codec = Arc::new(Pages {
            chunk: Arc::clone(self),
            dtype: self.page_type(codes),
            codes,
            pages,
        });
        let lengths = codec.pages.iter().map(Data::rows);
        let owner = Arc::clone(&codec);
        let leaf = move |first: usize, rows| {
            let plan = Plan::leaf(rows, owner.leaf(u32::try_from(first)?, None));
            match &entries {
                Some(values) => Plan::dict(Arc::new(plan), Arc::clone(values)),
                None => Ok(plan),
            }
        };
        Plan::blocks(lengths, leaf)
    }

    pub fn page(
        self: &Arc<Self>,
        plain: &Arc<Pages>,
        keys: &Arc<Pages>,
        rows: u64,
        bytes: Span,
    ) -> VortexResult<Plan> {
        let n = u32::try_from(rows)?;
        let Some(dict) = &self.dictionary else {
            return Ok(Plan::leaf(rows, plain.leaf(n, Some(Buffer::Read(bytes)))));
        };
        if self.all_dictionary {
            return Plan::dict(
                Arc::new(Plan::leaf(rows, keys.leaf(n, Some(Buffer::Read(bytes))))),
                Arc::clone(&dict.values),
            );
        }
        let values = Arc::clone(&dict.values);
        let (plain, keys) = (Arc::clone(plain), Arc::clone(keys));
        let contents = Cell::read(bytes, move |raw| {
            let data = Data::indexed(raw, n)?;
            let codes = uses_dictionary(data.head.encoding);
            let input = Some(Buffer::Shared(Cell::ready(data)));
            let plan = if codes {
                Plan::dict(
                    Arc::new(Plan::leaf(rows, keys.leaf(n, input))),
                    Arc::clone(&values),
                )?
            } else {
                Plan::leaf(rows, plain.leaf(n, input))
            };
            Ok(Step::Ready(Arc::new(plan), raw.len()))
        });
        Ok(Plan::packed(rows, self.output.clone(), contents))
    }

    /// Encodings that the page decoder does not know.
    pub(crate) fn decode_whole(&self, raw: &Bytes) -> VortexResult<ArrayRef> {
        let array = try_decode_flat_column_via_array_reader(
            &self.footer.session.allocator(),
            &Arc::new(self.meta().clone()),
            &self.column,
            &self.dtype,
            self.footer.len,
            self.rows,
            None,
            &(0..self.rows),
            &RowSet::from_range(0..self.rows),
            &[(self.bytes.clone(), raw.clone())],
        )?
        .ok_or_else(|| vortex_err!("Parquet column {} cannot be decoded", self.column.path()))?;
        scandal::session::import_array(
            self.promote(array)?,
            &self.footer.session.create_execution_ctx(),
        )
    }

    fn promote(&self, array: ArrayRef) -> VortexResult<ArrayRef> {
        if self.output == self.dtype {
            Ok(array)
        } else {
            array.cast(self.output.clone())
        }
    }
}

/// Whether the page decoder knows it.
fn is_known_encoding(layout: PageLayout, encoding: Encoding) -> bool {
    match layout {
        PageLayout::Bool => encoding == Encoding::PLAIN,
        _ => is_supported_encoding(encoding),
    }
}

/// If the footer does not list the encodings of data pages, RLE may mean levels or booleans.
fn has_known_encodings(meta: &ColumnChunkMetaData, layout: PageLayout) -> bool {
    let known = |encoding| is_known_encoding(layout, encoding);
    let mut pages = data_page_encodings(meta).peekable();
    if pages.peek().is_some() {
        return pages.all(known);
    }
    #[allow(deprecated)]
    let levels = |encoding| {
        layout != PageLayout::Bool && matches!(encoding, Encoding::RLE | Encoding::BIT_PACKED)
    };
    meta.column_type() != PhysicalType::INT96
        && meta
            .encodings()
            .all(|encoding| known(encoding) || levels(encoding))
}

impl Data {
    fn indexed(raw: &ByteBuffer, rows: u32) -> VortexResult<Self> {
        let head = FastPageDecompressor::page_head(raw)
            .ok_or_else(|| vortex_err!("malformed Parquet page"))?;
        vortex_ensure!(
            head.values == Some(rows) && head.len == raw.len(),
            "Parquet page does not match offset index"
        );
        Ok(Self {
            raw: raw.clone().into_bytes(),
            head,
        })
    }

    fn rows(&self) -> u64 {
        self.head.values.vortex_expect("data page").into()
    }
}

impl Codec for Pages {
    type Inputs = Option<Buffer<Cell<Data>>>;
    type Opened = Input;
    fn dtype(&self) -> DType {
        self.dtype.clone()
    }

    fn open(&self, part: u32, raw: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let input = match raw {
            Some(Buffer::Read(bytes)) => Input::Indexed(Arc::new(Data::indexed(bytes, part)?)),
            Some(Buffer::Shared(data)) => Input::Indexed(data),
            None => Input::Resident(part as usize),
        };
        Ok(Step::Ready(input, 0))
    }

    fn decode(&self, run: Run<'_, Input>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let selected = run.selected();
        let pages = run.blocks(|input| {
            let pages = match input {
                Input::Indexed(data) => std::slice::from_ref(data.as_ref()),
                Input::Resident(first) => &self.pages[*first..],
            };
            pages.iter().map(|p| (p.rows(), p))
        });
        let chunk = &self.chunk;
        let layout = chunk.layout.vortex_expect("parsed chunk has a page layout");
        let compression = chunk.meta().compression();
        let mut packed = Vec::<EncodedPage>::new();
        let mut codes = None;
        let mut acc = None;
        let mut chunks = vec![];
        let byte_kernel = run.reads_page_bytes()
            && !self.codes
            && self.dtype == chunk.dtype
            && matches!(layout, PageLayout::ByteArray { .. });
        let direct = matches!(compression, Compression::ZSTD(_))
            && chunk.column.max_def_level() == 0
            && !byte_kernel
            && match layout {
                PageLayout::Fixed4 | PageLayout::Fixed8 => cfg!(target_endian = "little"),
                PageLayout::ByteArray { .. } => true,
                _ => false,
            };
        for Piece { opened, rows, mask } in pages {
            let encoding = opened.head.encoding;
            vortex_ensure!(
                self.codes == uses_dictionary(encoding) && is_known_encoding(layout, encoding),
                "Parquet column {} has unlisted encoding {}",
                chunk.column.path(),
                encoding
            );
            if direct
                && encoding == Encoding::PLAIN
                && mask.true_count() as u64 == opened.rows()
                && let Some(body) = opened
                    .head
                    .compressed_values(&opened.raw, chunk.data_start)?
            {
                acc.get_or_insert_with(|| PageAccumulator::new(layout, selected, ctx.allocator()))
                    .inflate_plain(&body, opened.head.uncompressed_len, mask.len())?;
                continue;
            }
            let decoded = opened
                .head
                .decode(&opened.raw, chunk.data_start, compression)?;
            let (values, validity) =
                DefLevelSplitter::split_flat_page(decoded, chunk.column.max_def_level())?;
            let n = validity.logical_len();
            let from = usize::try_from(rows.start)?;
            let filter = (!mask.all_true()).then_some(&mask);
            if self.codes {
                // Sparse masks can skip entire unpack blocks via SelectedCodes.
                if run.projected()
                    && codes.is_none()
                    && validity.is_all_present()
                    && from == 0
                    && dense_codes(mask.true_count(), mask.len())
                {
                    packed.push(EncodedPage {
                        bytes: ByteBuffer::from(values),
                        selection: mask,
                    });
                    continue;
                }
                let out = codes.get_or_insert_with(|| Codes::new(selected, ctx.allocator()));
                // Once a piece needs addressable codes, finish the run in that form.
                for p in packed.drain(..) {
                    let m = &p.selection;
                    out.append(
                        &p.bytes,
                        &PageValidity::AllValid(m.len()),
                        0,
                        m.len(),
                        (!m.all_true()).then_some(m),
                    )?;
                }
                out.append(&values, &validity, from, mask.len(), filter)?;
                continue;
            }
            if byte_kernel
                && encoding == Encoding::PLAIN
                && validity.is_all_present()
                && mask.true_count() == n
            {
                let data =
                    ParquetPageData::new(values, encoding, PhysicalType::BYTE_ARRAY, 0, n, None);
                chunks.push(ParquetPage::try_new(data, self.dtype.clone(), n)?);
                continue;
            }
            if selected == mask.true_count()
                && encoding == Encoding::PLAIN
                && let Some(a) = try_decode_single_plain_zero_copy(
                    ctx.allocator(),
                    layout,
                    &values,
                    n,
                    &validity,
                    &chunk.dtype,
                    from,
                    mask.len(),
                    filter,
                )?
            {
                return chunk.promote(a);
            }
            let out = acc.get_or_insert_with(|| {
                PageAccumulator::new(
                    layout,
                    if byte_kernel {
                        mask.true_count()
                    } else {
                        selected
                    },
                    ctx.allocator(),
                )
            });
            out.append_page(
                &values,
                encoding,
                n,
                &validity,
                None,
                from,
                mask.len(),
                filter,
            )?;
            if byte_kernel {
                chunks.push(
                    acc.take()
                        .vortex_expect("initialized accumulator")
                        .finish(&chunk.dtype, None)?,
                );
            }
        }
        if self.codes {
            return match codes {
                Some(out) => out.finish(&self.dtype),
                None => Packed::encode(HybridRleDecoder, packed, self.dtype.clone()),
            };
        }
        if byte_kernel {
            if chunks.len() == 1 {
                return Ok(chunks.pop().vortex_expect("one chunk"));
            }
            return Ok(ChunkedArray::try_new(chunks, self.dtype.clone())?.into_array());
        }
        let out = acc.unwrap_or_else(|| PageAccumulator::new(layout, selected, ctx.allocator()));
        chunk.promote(out.finish_chunk(chunk)?)
    }
}

/// Returns `true` iff `col_meta` has a dictionary page AND either
/// `page_encoding_stats_mask` / `page_encoding_stats` proves **100%** of data pages are
/// dictionary-encoded, or (when encoding stats are omitted on non-`BOOLEAN` chunks)
/// `col_meta.encodings()` contains dictionary encoding and no non-dictionary value encoding.
#[must_use]
#[allow(deprecated)]
pub fn is_all_dictionary_encoded(col_meta: &ColumnChunkMetaData) -> bool {
    if col_meta.column_type() == PhysicalType::INT96 {
        return false;
    }
    let Some(dict_off) = col_meta.dictionary_page_offset() else {
        return false;
    };
    let data_off = col_meta.data_page_offset();
    if dict_off < 0 || data_off <= dict_off {
        return false;
    }

    let mut encodings = data_page_encodings(col_meta).peekable();
    if encodings.peek().is_some() {
        return encodings.all(uses_dictionary);
    }

    // Without `page_encoding_stats`, only treat the chunk as 100%-dict when no other value
    // encoding (like `PLAIN`, `DELTA_*`, `BYTE_STREAM_SPLIT`, `ALP`) appears in `encodings()`.
    // (For `BOOLEAN`, `RLE`/`BIT_PACKED` can be value encodings rather than level encodings.)
    if col_meta.column_type() == PhysicalType::BOOLEAN {
        return false;
    }
    let mut saw_dict = false;
    for enc in col_meta.encodings() {
        if uses_dictionary(enc) {
            saw_dict = true;
        } else if !matches!(enc, Encoding::RLE | Encoding::BIT_PACKED) {
            return false;
        }
    }
    saw_dict
}

/// Only data pages count. A PLAIN dictionary page says nothing about fallback.
pub fn data_page_encodings(meta: &ColumnChunkMetaData) -> impl Iterator<Item = Encoding> + '_ {
    let mask = meta
        .page_encoding_stats_mask()
        .into_iter()
        .flat_map(|mask| mask.encodings());
    let stats = meta
        .page_encoding_stats()
        .into_iter()
        .flatten()
        .filter(|entry| {
            entry.count > 0
                && matches!(
                    entry.page_type,
                    PageType::DATA_PAGE | PageType::DATA_PAGE_V2
                )
        })
        .map(|entry| entry.encoding);
    mask.chain(stats)
}

#[allow(deprecated)]
pub fn uses_dictionary(encoding: Encoding) -> bool {
    matches!(
        encoding,
        Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
    )
}
