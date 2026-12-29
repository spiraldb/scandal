//! A column chunk: its leaves, its dictionary, and decoding.

use std::ops::Range;
use std::sync::Arc;

use crate::pages::HybridRleDecoder;
use crate::pages::array_reader::try_decode_flat_column_via_array_reader;
use crate::pages::decompress::FastPageDecompressor;
use crate::pages::vortex_page::decode::{
    PageAccumulator, PageLayout, is_supported_encoding, try_decode_single_plain_zero_copy,
};
use crate::pages::vortex_page::{ParquetPage, ParquetPageData};
use crate::pages::{DefLevelSplitter, PageRangePlanner, PageValidity, ParquetPageDecoder};
use bytes::Bytes;
use parquet::basic::{Encoding, PageType, Type as PhysicalType};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::schema::types::ColumnDescPtr;
use scandal_next::destination::{EncodedPage, Packed};
use scandal_next::plan::RowSet;
use scandal_next::plan::{
    Bound, Buffer, Cell, Codec, ColumnPlan as Plan, Opening, Piece, Run, Span, Step,
};
use vortex_array::arrays::ChunkedArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, PType};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BufferAllocatorRef, ByteBuffer};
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

pub(crate) struct Page {
    encoding: Encoding,
    values: Bytes,
    validity: PageValidity,
    pub(crate) weight: usize,
}

/// One decoder per physical type, shared by all its pages.
pub(crate) struct Pages {
    chunk: Arc<Chunk>,
    dtype: DType,
    codes: bool,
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
        match &self.dictionary {
            Some(d) => plan.holding_column(&d.values),
            None => Ok(plan),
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
        let plan = Plan::packed(self.rows, self.decoder(coded).dtype(), contents);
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

    pub fn decoder(self: &Arc<Self>, codes: bool) -> Arc<Pages> {
        let dtype = if codes {
            DType::Primitive(PType::U32, self.output.nullability())
        } else {
            self.output.clone()
        };
        Arc::new(Pages {
            chunk: Arc::clone(self),
            dtype,
            codes,
        })
    }

    /// Coarse reads reveal page boundaries before any decompression.
    fn split(self: &Arc<Self>, raw: &ByteBuffer, offset: u64, coded: bool) -> VortexResult<Plan> {
        let (plain, keys) = (self.decoder(false), self.decoder(true));
        let mut dict = None;
        let (mut at, mut rows, mut pages) = (0, 0, vec![]);
        while rows < self.rows {
            let head = FastPageDecompressor::page_head(&raw[at..])
                .filter(|h| h.len <= raw.len() - at && h.len > 0)
                .ok_or_else(|| vortex_err!("malformed Parquet page at {}", offset + at as u64))?;
            let start = at;
            at += head.len;
            let page = Cell::ready(raw.slice(start..at));
            let Some(count) = head.values else {
                vortex_ensure!(dict.is_none() && rows == 0, "unexpected dictionary page");
                dict = Some(Dictionary::new(
                    self.footer
                        .need(&(offset + start as u64..offset + at as u64))?,
                    Some(page),
                    self.ordinal(),
                    self.meta(),
                    &self.dtype,
                    &self.output,
                ));
                continue;
            };
            if count == 0 {
                continue;
            }
            let encoded = uses_dictionary(head.encoding);
            vortex_ensure!(!coded || encoded, "expected dictionary codes");
            let codec = if encoded { &keys } else { &plain };
            let leaf = Plan::leaf(count.into(), codec.leaf(count, Buffer::Shared(page)));
            let plan = if encoded && !coded {
                let dict = dict
                    .as_ref()
                    .ok_or_else(|| vortex_err!("missing Parquet dictionary"))?;
                Plan::dict(Arc::new(leaf), Arc::clone(&dict.values))?
            } else {
                leaf
            };
            rows += u64::from(count);
            if pages.is_empty() && rows == self.rows {
                // The header established the whole extent. A single page
                // already names the only legal run and its decoder.
                let dtype = if coded { &keys.dtype } else { &self.output };
                vortex_ensure!(plan.dtype() == dtype, "wrong Parquet page type");
                return Ok(plan);
            }
            pages.push(Arc::new(plan));
        }
        vortex_ensure!(rows == self.rows, "wrong Parquet chunk length");
        let dtype = if coded {
            keys.dtype()
        } else {
            self.output.clone()
        };
        let plan = Plan::concat(dtype, pages)?;
        match dict {
            Some(d) => plan.holding_column(&d.values),
            None => Ok(plan),
        }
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
            return Ok(Plan::leaf(rows, plain.leaf(n, Buffer::Read(bytes))));
        };
        let values = Arc::clone(&dict.values);
        if self.all_dictionary {
            return Plan::dict(
                Arc::new(Plan::leaf(rows, keys.leaf(n, Buffer::Read(bytes)))),
                values,
            );
        }
        let (plain, keys) = (Arc::clone(plain), Arc::clone(keys));
        let contents = Cell::read(bytes, move |raw| {
            let head = FastPageDecompressor::page_head(raw)
                .ok_or_else(|| vortex_err!("malformed Parquet page"))?;
            let input = Buffer::Shared(Cell::ready(raw.clone()));
            let plan = if uses_dictionary(head.encoding) {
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
            BufferAllocatorRef::static_ref(),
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
        self.promote(array)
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

impl Codec for Pages {
    type Inputs = Buffer<Cell<ByteBuffer>>;
    type Opened = Page;
    fn dtype(&self) -> DType {
        self.dtype.clone()
    }

    fn open(&self, rows: u32, raw: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let raw = match raw {
            Buffer::Read(b) => b.clone(),
            Buffer::Shared(b) => b.as_ref().clone(),
        };
        let page = self.decompress(raw)?;
        let validity = &page.validity;
        vortex_ensure!(
            validity.logical_len() == rows as usize,
            "Parquet page has {} rows, offset index says {rows}",
            validity.logical_len()
        );
        let weight = page.weight;
        Ok(Step::Ready(page, weight))
    }

    fn decode(&self, run: Run<'_, Page>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        if self.codes
            && run.projected()
            && run
                .iter()
                .all(|p| p.opened.validity.is_all_present() && p.rows.start == 0)
        {
            let pages = run
                .iter()
                .map(|p| EncodedPage {
                    bytes: ByteBuffer::from(p.opened.values.clone()),
                    selection: p.mask,
                })
                .collect();
            return Packed::encode(HybridRleDecoder, pages, self.dtype.clone());
        }
        // Keep the physical page boundaries for byte kernels. A
        // promoted column still needs the ordinary conversion below.
        if run.reads_page_bytes()
            && !self.codes
            && self.dtype == self.chunk.dtype
            && matches!(self.chunk.layout, Some(PageLayout::ByteArray { .. }))
            && run.iter().all(|p| {
                p.opened.encoding == Encoding::PLAIN
                    && p.opened.validity.is_all_present()
                    && p.mask.all_true()
                    && p.rows == (0..p.opened.validity.logical_len() as u64)
            })
        {
            let chunks = run
                .iter()
                .map(|p| {
                    let data = ParquetPageData::new(
                        p.opened.values.clone(),
                        Encoding::PLAIN,
                        PhysicalType::BYTE_ARRAY,
                        0,
                        p.mask.len(),
                        None,
                    );
                    ParquetPage::try_new(data, self.dtype.clone(), p.mask.len())
                })
                .collect::<VortexResult<Vec<_>>>()?;
            if let [only] = chunks.as_slice() {
                return Ok(only.clone());
            }
            return Ok(ChunkedArray::try_new(chunks, self.dtype.clone())?.into_array());
        }
        let selected = run.iter().map(|p| p.mask.true_count()).sum();
        self.decode_run(selected, run.iter(), ctx)
    }
}

impl Pages {
    pub(crate) fn decompress(&self, raw: ByteBuffer) -> VortexResult<Page> {
        let chunk = &self.chunk;
        let decoded = FastPageDecompressor::try_decode_page(
            &raw.into_bytes(),
            chunk.data_start,
            chunk.meta(),
        )?
        .ok_or_else(|| vortex_err!("malformed Parquet page in column {}", chunk.column.path()))?;
        let encoding = decoded.encoding();
        vortex_ensure!(
            self.codes == uses_dictionary(encoding)
                && is_known_encoding(
                    chunk.layout.vortex_expect("parsed chunk has a page layout"),
                    encoding
                ),
            "Parquet column {} has unlisted encoding {}",
            chunk.column.path(),
            encoding
        );
        let (values, validity) =
            DefLevelSplitter::split_flat_page(&decoded, chunk.column.max_def_level())?;
        let mut weight = decoded.buffer().len();
        if let PageValidity::Nullable { valid, .. } = &validity {
            weight += valid.len().div_ceil(8)
        }
        Ok(Page {
            encoding,
            values,
            validity,
            weight,
        })
    }

    pub(crate) fn decode_run<'a>(
        &self,
        selected: usize,
        run: impl ExactSizeIterator<Item = Piece<&'a Page>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let single = run.len() == 1;
        let layout = self.chunk.layout.vortex_expect("pages have a layout");
        if self.codes {
            let mut codes = Codes::new(selected, ctx.allocator());
            for p in run {
                codes.append(
                    &p.opened.values,
                    &p.opened.validity,
                    usize::try_from(p.rows.start)?,
                    p.mask.len(),
                    (!p.mask.all_true()).then_some(&p.mask),
                )?;
            }
            return codes.finish(&self.dtype);
        }
        let mut acc = None;
        for p in run {
            let Page {
                encoding,
                values,
                validity,
                ..
            } = p.opened;
            let from = usize::try_from(p.rows.start)?;
            let mask = (!p.mask.all_true()).then_some(&p.mask);
            if single
                && *encoding == Encoding::PLAIN
                && let Some(a) = try_decode_single_plain_zero_copy(
                    layout,
                    values,
                    validity.logical_len(),
                    validity,
                    &self.chunk.dtype,
                    from,
                    p.mask.len(),
                    mask,
                )?
            {
                return self.chunk.promote(a);
            }
            let out =
                acc.get_or_insert_with(|| PageAccumulator::new(layout, selected, ctx.allocator()));
            out.append_page(
                values,
                *encoding,
                validity.logical_len(),
                validity,
                None,
                from,
                p.mask.len(),
                mask,
            )?;
        }
        let out = acc.unwrap_or_else(|| PageAccumulator::new(layout, selected, ctx.allocator()));
        self.chunk.promote(out.finish(&self.chunk.dtype, None)?)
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
