//! A column chunk: its leaves, its dictionary, and decoding.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::schema::types::ColumnDescPtr;
use scandal::plan::RowSet;
use scandal_next::plan::{Bound, Cell, Codec, Opening, Piece, ColumnPlan as Plan, Run, Span, Step};
use scandal_parquet::chunk::{data_page_encodings, is_all_dictionary_encoded, uses_dictionary};
use scandal_parquet::pages::array_reader::try_decode_flat_column_via_array_reader;
use scandal_parquet::pages::decompress::FastPageDecompressor;
use scandal_parquet::pages::vortex_page::ParquetPageDict;
use scandal_parquet::pages::vortex_page::decode::{
    PageAccumulator, PageLayout, is_supported_encoding, try_decode_single_plain_zero_copy,
};
use scandal_parquet::pages::{DefLevelSplitter, PageRangePlanner, PageValidity, ParquetPageDecoder};
use smallvec::{SmallVec, smallvec};
use vortex_array::arrays::ChunkedArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexExpect, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::dictionary::{Codes, Dictionary};
use crate::footer::Footer;
use crate::pages::PageIndex;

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
    data_start: u64,
    column: ColumnDescPtr,
    /// None if only parquet-rs can decode it, and then only as a whole.
    layout: Option<PageLayout>,
    dictionary: Option<Dictionary>,
    /// Every page needs the dictionary.
    all_dictionary: bool,
    /// If its leaves are pages. A part is then a page, and otherwise the whole chunk.
    pub pages: Option<Arc<PageIndex>>,
}

/// The opened leaf owns the decompressed pages. Its dictionary is a shared input.
pub(crate) struct Values(Vec<Page>, Option<Entries>);

enum Entries {
    Codes(Arc<ArrayRef>),
    Lookup(Arc<Option<ParquetPageDict>>),
}

struct Page {
    start: u64,
    rows: usize,
    encoding: Encoding,
    values: Bytes,
    validity: PageValidity,
}

pub(crate) struct Coded(pub Arc<Chunk>);

impl Chunk {
    pub fn try_new(footer: &Arc<Footer>, group: usize, leaf: usize, dtype: DType, target: Option<&DType>) -> VortexResult<Self> {
        let group_meta = footer.metadata.row_group(group);
        let meta = group_meta.column(leaf);
        let column = meta.column_descr_ptr();
        vortex_ensure!(
            ParquetPageDecoder::supports_flat_column(&column, &dtype),
            "Parquet column {} ({:?} as {dtype}) is not supported",
            column.path(),
            column.physical_type()
        );
        let bytes = PageRangePlanner::validate_chunk_bounds(meta, footer.len)?;
        let mut chunk = Self {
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
            pages: None,
            column,
            output: target.unwrap_or(&dtype).clone(),
            dtype,
        };
        if chunk.layout.is_some() && meta.dictionary_page_offset().is_some() {
            let first = u64::try_from(meta.data_page_offset())?;
            if let Some(with) = chunk.dictionary_before(first) {
                chunk = with?;
            }
        }
        Ok(chunk)
    }

    pub fn meta(&self) -> &ColumnChunkMetaData {
        self.footer.metadata.row_group(self.group).column(self.leaf)
    }

    /// The entries of the dictionary, if every value is known to be among them.
    pub fn values(self: &Arc<Self>) -> Option<Cell<ArrayRef>> {
        self.dictionary.as_ref().filter(|_| self.all_dictionary).map(|dict| dict.values.clone())
    }

    /// Declares the dictionary, which everything below the plan shares.
    pub fn holding(&self, plan: Plan) -> Plan {
        match &self.dictionary { Some(dictionary) => dictionary.holding(plan), None => plan }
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
            let dictionary = Dictionary::new(span, self.meta(), &self.dtype);
            Self { dictionary: Some(dictionary), data_start: first, ..self.clone() }
        }))
    }

    pub fn whole(self: &Arc<Self>) -> VortexResult<Plan> {
        let bytes = self.footer.need(&(self.data_start..self.bytes.end))?;
        if self.layout.is_none() {
            let chunk = Arc::clone(self);
            return Ok(Plan::array(self.rows, self.output.clone(), bytes, move |raw| chunk.decode_whole(&raw.clone().into_bytes())));
        }
        self.page(&Arc::new(Coded(self.clone())), 0, self.rows, bytes)
    }

    pub fn page(self: &Arc<Self>, coded: &Arc<Coded>, part: u32, rows: u64, bytes: Span) -> VortexResult<Plan> {
        let Some(dict) = &self.dictionary else {
            return Ok(Plan::leaf(rows, self.leaf(part, (bytes, None))));
        };
        // Without encoding statistics only the data page header establishes the dependency.
        let known = self.pages.is_none() || self.all_dictionary;
        let plain = self.leaf(part, (bytes, known.then(|| dict.lookup.clone())));
        let codes = coded.leaf(part, (bytes, known.then(|| dict.values.clone())));
        if known {
            Plan::forms(rows, plain, codes)
        } else {
            Plan::forms(rows, plain.likely(dict.lookup.clone()), codes.likely(dict.values.clone()))
        }
    }

    fn open_pages<T: Clone>(&self, part: u32, raw: Bytes, mut dictionary: Option<Entries>, more: Option<&T>)
        -> VortexResult<Step<Values, T>>
    {
        let rows = self.pages.as_ref().map_or(self.rows, |index| {
            let listed = index.rows(part as usize);
            listed.end - listed.start
        });
        let (mut pages, mut at, mut start, mut weight) = (vec![], 0, 0, 0);
        while start < rows {
            let head = FastPageDecompressor::page_head(&raw[at..])
                .filter(|head| head.len <= raw.len() - at)
                .ok_or_else(|| vortex_err!("malformed Parquet page at {}", self.data_start + at as u64))?;
            let raw = raw.slice(at..at + head.len);
            let offset = self.data_start + at as u64;
            at += head.len;
            let Some(count) = head.values else {
                // Only a coarse leaf whose footer omitted the dictionary can own it privately.
                vortex_ensure!(self.pages.is_none() && dictionary.is_none() && start == 0, "unexpected dictionary page");
                let page = Dictionary::page(&raw, offset, self.meta())?;
                let (lookup, bytes) = Dictionary::lookup(&page, self.meta(), &self.dtype)?;
                dictionary = Some(Entries::Lookup(Arc::new(lookup)));
                weight += page.buffer().len() + bytes;
                continue;
            };
            vortex_ensure!(count != 0 || self.pages.is_none(), "empty indexed page");
            if self.pages.is_some() {
                vortex_ensure!(u64::from(count) == rows, "Parquet page has {count} rows, offset index says {rows}");
            }
            if uses_dictionary(head.encoding) && dictionary.is_none() {
                let Some(cell) = more else { vortex_bail!("missing dictionary for {}", self.column.path()) };
                return Ok(Step::More(cell.clone()));
            }
            let known = self.layout.is_some_and(|layout| is_known_encoding(layout, head.encoding));
            vortex_ensure!(known, "Parquet column {} has unlisted encoding {}", self.column.path(), head.encoding);
            let decoded = FastPageDecompressor::try_decode_page(&raw, offset, self.meta())?
                .ok_or_else(|| vortex_err!("malformed Parquet page in column {}", self.column.path()))?;
            let (values, validity) = DefLevelSplitter::split_flat_page(&decoded, self.column.max_def_level())?;
            vortex_ensure!(validity.logical_len() == count as usize, "inconsistent data page length");
            weight += decoded.buffer().len();
            if let PageValidity::Nullable { valid, .. } = &validity { weight += valid.len().div_ceil(8) }
            pages.push(Page { start, rows: count as usize, encoding: head.encoding, values, validity });
            start += u64::from(count);
        }
        vortex_ensure!(start == rows, "Parquet pages hold {start} rows, expected {rows}");
        weight += pages.capacity() * size_of::<Page>();
        Ok(Step::Ready(Values(pages, dictionary), weight))
    }

    /// Encodings that the page decoder does not know.
    fn decode_whole(&self, raw: &Bytes) -> VortexResult<ArrayRef> {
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
            false,
            None,
            None,
            None,
            None,
        )?
        .ok_or_else(|| vortex_err!("Parquet column {} cannot be decoded", self.column.path()))?;
        self.promote(array)
    }

    fn promote(&self, array: ArrayRef) -> VortexResult<ArrayRef> {
        if self.output == self.dtype { Ok(array) } else { array.cast(self.output.clone()) }
    }

}

/// A single codec per chunk and form, shared across indexed pages.
impl Codec for Coded {
    type Inputs = (Span, Option<Cell<ArrayRef>>);
    type Opened = Values;
    fn dtype(&self) -> DType { self.0.output.clone() }

    fn open(&self, part: u32, (raw, values): Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let more = self.0.dictionary.as_ref().map(|dict| &dict.values);
        self.0.open_pages(part, raw.clone().into_bytes(), values.map(Entries::Codes), more)
    }

    fn decode(&self, run: Run<'_, Values>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        self.0.decode(run, ctx)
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
    let levels = |encoding| layout != PageLayout::Bool && matches!(encoding, Encoding::RLE | Encoding::BIT_PACKED);
    meta.column_type() != PhysicalType::INT96 && meta.encodings().all(|encoding| known(encoding) || levels(encoding))
}

impl Codec for Chunk {
    type Inputs = (Span, Option<Cell<Option<ParquetPageDict>>>);
    type Opened = Values;
    fn dtype(&self) -> DType { self.output.clone() }

    fn open(&self, part: u32, (raw, lookup): Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let more = self.dictionary.as_ref().map(|dict| &dict.lookup);
        self.open_pages(part, raw.clone().into_bytes(), lookup.map(Entries::Lookup), more)
    }

    fn decode(&self, run: Run<'_, Values>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        self.promote(self.decode_physical(run, ctx)?)
    }
}

impl Chunk {
    fn decode_physical(&self, run: Run<'_, Values>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let selected = run.iter().map(|piece| piece.mask.true_count()).sum();
        if selected == 0 {
            return Ok(Canonical::empty(&self.dtype).into_array());
        }
        let mut parts: SmallVec<[Part; 8]> = smallvec![];
        let mut dictionary = None;
        for piece in run.iter().filter(|piece| !piece.mask.all_false()) {
            let Values(pages, with) = piece.opened;
            self.select(pages, piece, &mut parts)?;
            dictionary = dictionary.or(with.as_ref());
        }
        match dictionary {
            Some(Entries::Codes(values)) => {
                // A physical plain page can interrupt a run of dictionary pages.
                let mut arrays = vec![];
                for group in parts.chunk_by(|a, b| uses_dictionary(a.page.encoding) == uses_dictionary(b.page.encoding)) {
                    let n = group.iter().map(|p| p.mask.as_ref().map_or(p.len, Mask::true_count)).sum();
                    if !uses_dictionary(group[0].page.encoding) {
                        arrays.push(self.plain(group, n, None, ctx)?);
                        continue;
                    }
                    let mut codes = Codes::new(values, n, ctx.allocator());
                    for Part { page, from, len, mask } in group {
                        codes.append(&page.values, &page.validity, *from, *len, mask.as_ref())?;
                    }
                    arrays.push(codes.finish(&self.dtype)?);
                }
                if arrays.len() == 1 { return Ok(arrays.pop().unwrap()) }
                Ok(ChunkedArray::try_new(arrays, self.dtype.clone())?.into_array())
            }
            Some(Entries::Lookup(lookup)) => self.plain(&parts, selected, lookup.as_ref().as_ref(), ctx),
            None => self.plain(&parts, selected, None, ctx),
        }
    }

    fn plain(&self, parts: &[Part<'_>], selected: usize, lookup: Option<&ParquetPageDict>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let layout = self.layout.vortex_expect("pages are only made with a layout");
        if let [Part { page, from, len, mask }] = parts
            && page.encoding == Encoding::PLAIN
        {
            let array = try_decode_single_plain_zero_copy(
                layout, &page.values, page.rows, &page.validity, &self.dtype, *from, *len, mask.as_ref(),
            )?;
            if let Some(array) = array {
                return Ok(array);
            }
        }
        let mut out = PageAccumulator::new(layout, selected, ctx.allocator());
        for Part { page, from, len, mask } in parts {
            out.append_page(&page.values, page.encoding, page.rows, &page.validity, lookup, *from, *len, mask.as_ref())?;
        }
        out.finish(&self.dtype, None)
    }
}

/// Some rows of a page.
struct Part<'a> {
    page: &'a Page,
    from: usize,
    len: usize,
    /// Of `len` rows, or None if all are selected.
    mask: Option<Mask>,
}

impl Chunk {
    /// The pages that hold selected rows of `piece`.
    fn select<'a>(&self, pages: &'a [Page], piece: Piece<&Values>, parts: &mut SmallVec<[Part<'a>; 8]>) -> VortexResult<()> {
        let first = pages.partition_point(|page| page.start + page.rows as u64 <= piece.rows.start);
        for page in pages[first..].iter().take_while(|page| page.start < piece.rows.end) {
            let start = piece.rows.start.max(page.start);
            let len = (piece.rows.end.min(page.start + page.rows as u64) - start) as usize;
            let at = (start - piece.rows.start) as usize;
            let mask = piece.mask.slice(at..at + len);
            if !mask.all_false() {
                let mask = (!mask.all_true()).then_some(mask);
                let from = (start - page.start) as usize;
                parts.push(Part { page, from, len, mask });
            }
        }
        Ok(())
    }
}
