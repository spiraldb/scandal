//! A column chunk: its leaves, its dictionary, and decoding.

use std::borrow::Cow;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::schema::types::ColumnDescPtr;
use scandal::plan::RowSet;
use scandal_next::plan::{Cell, Codec, Inputs, Leaf, Need, Opened, Piece, Plan, Step};
use scandal_parquet::chunk::{data_page_encodings, is_all_dictionary_encoded, uses_dictionary};
use scandal_parquet::pages::array_reader::try_decode_flat_column_via_array_reader;
use scandal_parquet::pages::decompress::FastPageDecompressor;
use scandal_parquet::pages::vortex_page::decode::{
    PageAccumulator, PageLayout, is_supported_encoding, try_decode_single_plain_zero_copy,
};
use scandal_parquet::pages::{DefLevelSplitter, PageRangePlanner, PageValidity, ParquetPageDecoder};
use smallvec::{SmallVec, smallvec};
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
    /// Dictionary page included.
    pub bytes: Range<u64>,
    /// Where the pages after `dictionary` start.
    data_start: u64,
    column: ColumnDescPtr,
    /// None if only parquet-rs can decode it, and then only as a whole.
    layout: Option<PageLayout>,
    dictionary: Option<Cell<Dictionary>>,
    /// Every page needs the dictionary.
    all_dictionary: bool,
    /// If its leaves are pages. A part is then a page, and otherwise the whole chunk.
    pub pages: Option<Arc<PageIndex>>,
}

/// An opened leaf.
enum Values {
    /// In row order.
    Pages(Vec<Page>, Option<Arc<Dictionary>>),
    Decoded(ArrayRef),
}

/// A data page. In a chunk opened as a whole, only pages with selected rows are decompressed. The
/// result is kept if another batch needs it too.
struct Page {
    start: u64,
    rows: usize,
    encoding: Encoding,
    raw: Bytes,
    data: OnceLock<PageData>,
}

#[derive(Clone)]
struct PageData {
    values: Bytes,
    validity: PageValidity,
}

impl Chunk {
    pub fn try_new(footer: &Arc<Footer>, group: usize, leaf: usize, dtype: DType) -> VortexResult<Self> {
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
        let dictionary = self.dictionary.as_ref().filter(|_| self.all_dictionary)?;
        let chunk = Arc::clone(self);
        Some(Cell::new(vec![Need::Value(dictionary.erase())], move |inputs| {
            let values = inputs.value::<Dictionary>(0).array(chunk.meta(), &chunk.dtype)?;
            let weight = values.nbytes() as usize;
            Ok(Step::Ready(values, weight))
        }))
    }

    /// Declares the dictionary, which everything below the plan shares.
    pub fn holding(&self, plan: Plan) -> Plan {
        match &self.dictionary { Some(dictionary) => plan.holding(dictionary), None => plan }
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
        let owner = self.clone();
        Some(self.footer.span(&(self.bytes.start..first)).map(|span| {
            let cell = Cell::new(vec![Need::Bytes(span)], move |inputs| {
                let raw = inputs.bytes(0).clone().into_bytes();
                let dictionary = Dictionary::try_new(&raw, owner.bytes.start, owner.meta())?;
                let weight = dictionary.weight();
                Ok(Step::Ready(dictionary, weight))
            });
            Self { dictionary: Some(cell), data_start: first, ..self.clone() }
        }))
    }

    /// A value parsed from footer-adjacent bytes, which need no read if they came with the footer.
    /// `others` are the first inputs.
    pub fn metadata_cell<T: Send + Sync + 'static>(
        &self,
        range: Range<u64>,
        others: Vec<Need>,
        parse: impl Fn(&[u8], &Inputs) -> VortexResult<T> + Send + Sync + 'static,
    ) -> VortexResult<Cell<T>> {
        let (at, mut inputs, resident) = (others.len(), others, self.footer.resident(&range));
        if resident.is_none() {
            inputs.push(Need::Bytes(self.footer.span(&range)?));
        }
        Ok(Cell::new(inputs, move |inputs| {
            let bytes = resident.as_deref().unwrap_or_else(|| inputs.bytes(at).as_slice());
            Ok(Step::Ready(parse(bytes, inputs)?, bytes.len()))
        }))
    }

    /// The chunk as a single leaf. A dictionary that the footer locates is a value of its own, because
    /// evidence and pages use it too.
    pub fn whole(self: &Arc<Self>) -> VortexResult<Plan> {
        let mut inputs = smallvec![Need::Bytes(self.footer.span(&(self.data_start..self.bytes.end))?)];
        inputs.extend(self.dictionary.as_ref().map(|dictionary| Need::Value(dictionary.erase())));
        Ok(self.plan(0, self.rows, inputs, smallvec![]))
    }

    pub fn page(self: &Arc<Self>, page: u32, rows: u64, bytes: &Range<u64>) -> VortexResult<Plan> {
        let mut inputs: SmallVec<[Need; 2]> = smallvec![Need::Bytes(self.footer.span(bytes)?)];
        let mut likely: SmallVec<[Need; 1]> = smallvec![];
        if let Some(dictionary) = &self.dictionary {
            let need = Need::Value(dictionary.erase());
            if self.all_dictionary { inputs.push(need) } else { likely.push(need) }
        }
        Ok(self.plan(page, rows, inputs, likely))
    }

    fn plan(self: &Arc<Self>, part: u32, rows: u64, inputs: SmallVec<[Need; 2]>, likely: SmallVec<[Need; 1]>) -> Plan {
        let codec = Arc::clone(self) as Arc<dyn Codec>;
        Plan::leaf(rows, self.dtype.clone(), Leaf { part, inputs, likely, codec })
    }

    /// `raw` starts at the first page after `dictionary`, or with the dictionary page if there is one that
    /// the footer does not mention. The weight comes from the pages, as nothing checks the footer's sizes.
    fn open_whole(&self, raw: &Bytes, mut dictionary: Option<Arc<Dictionary>>) -> VortexResult<(Values, usize)> {
        if self.layout.is_none() {
            let array = self.decode_whole(raw)?;
            let weight = array.nbytes() as usize;
            return Ok((Values::Decoded(array), weight));
        }
        let (mut pages, mut at, mut start, mut weight) = (vec![], 0, 0, 0);
        while start < self.rows {
            let head = FastPageDecompressor::page_head(&raw[at..])
                .filter(|head| head.len <= raw.len() - at)
                .ok_or_else(|| vortex_err!("malformed Parquet page at {}", self.data_start + at as u64))?;
            let page = raw.slice(at..at + head.len);
            match head.values {
                Some(rows) => {
                    pages.push(self.data_page(start, rows, head.encoding, page)?);
                    start += u64::from(rows);
                    weight += head.uncompressed_len;
                }
                None => {
                    let found = Dictionary::try_new(&page, self.data_start + at as u64, self.meta())?;
                    weight += found.weight();
                    dictionary = Some(Arc::new(found));
                }
            }
            at += head.len;
        }
        vortex_ensure!(start == self.rows, "Parquet pages hold {start} rows, not {}", self.rows);
        Ok((Values::Pages(pages, dictionary), weight.max(raw.len())))
    }

    /// Encodings that the page decoder does not know.
    fn decode_whole(&self, raw: &Bytes) -> VortexResult<ArrayRef> {
        try_decode_flat_column_via_array_reader(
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
        .ok_or_else(|| vortex_err!("Parquet column {} cannot be decoded", self.column.path()))
    }

    /// The footer may not list the encoding of every page.
    fn data_page(&self, start: u64, rows: u32, encoding: Encoding, raw: Bytes) -> VortexResult<Page> {
        let known = self.layout.is_some_and(|layout| is_known_encoding(layout, encoding));
        vortex_ensure!(known, "Parquet column {} has a page in {encoding}, which its footer does not list", self.column.path());
        Ok(Page { start, rows: rows as usize, encoding, raw, data: OnceLock::new() })
    }

    fn page_data<'a>(&self, page: &'a Page) -> VortexResult<&'a PageData> {
        if let Some(data) = page.data.get() {
            return Ok(data);
        }
        let data = self.decompress(page)?;
        Ok(page.data.get_or_init(|| data))
    }

    fn decompress(&self, page: &Page) -> VortexResult<PageData> {
        let decoded = FastPageDecompressor::try_decode_page(&page.raw, self.bytes.start, self.meta())?
            .ok_or_else(|| vortex_err!("malformed Parquet page in column {}", self.column.path()))?;
        let (values, validity) = DefLevelSplitter::split_flat_page(&decoded, self.column.max_def_level())?;
        vortex_ensure!(validity.logical_len() == page.rows, "a Parquet page of {} rows holds {}", page.rows, validity.logical_len());
        Ok(PageData { values, validity })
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
    fn open(&self, part: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let raw = inputs.bytes(0).clone().into_bytes();
        let Some(pages) = &self.pages else {
            let dictionary = self.dictionary.as_ref().map(|_| inputs.value::<Dictionary>(1));
            let (values, weight) = self.open_whole(&raw, dictionary)?;
            return Ok(Step::Ready(Arc::new(values), weight));
        };
        let head = FastPageDecompressor::page_head(&raw)
            .ok_or_else(|| vortex_err!("malformed Parquet page in column {}", self.column.path()))?;
        let coded = uses_dictionary(head.encoding);
        if coded && inputs.len() == 1 {
            let Some(dictionary) = &self.dictionary else {
                vortex_bail!("Parquet column {} has no dictionary page", self.column.path());
            };
            return Ok(Step::More(vec![Need::Value(dictionary.erase())]));
        }
        let Some(rows) = head.values else { vortex_bail!("a Parquet dictionary page among data pages") };
        let listed = pages.rows(part as usize);
        vortex_ensure!(u64::from(rows) == listed.end - listed.start, "a Parquet page of {rows} rows is {listed:?} in the offset index");
        let page = self.data_page(0, rows, head.encoding, raw)?;
        let weight = self.page_data(&page)?.values.len();
        let dictionary = coded.then(|| inputs.value::<Dictionary>(1));
        Ok(Step::Ready(Arc::new(Values::Pages(vec![page], dictionary)), weight))
    }

    fn decode(&self, run: &[Piece], ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let selected = run.iter().map(|piece| piece.mask.true_count()).sum();
        if selected == 0 {
            return Ok(Canonical::empty(&self.dtype).into_array());
        }
        let mut parts: SmallVec<[Part; 8]> = smallvec![];
        let mut dictionary = None;
        for piece in run.iter().filter(|piece| !piece.mask.all_false()) {
            match piece.opened.downcast_ref::<Values>().vortex_expect("opened by this codec") {
                Values::Pages(pages, with) => {
                    self.select(pages, piece, &mut parts)?;
                    dictionary = dictionary.or(with.as_deref());
                }
                Values::Decoded(array) => {
                    let rows = array.slice(piece.rows.start as usize..piece.rows.end as usize)?;
                    return if piece.mask.all_true() { Ok(rows) } else { rows.filter(piece.mask.clone()) };
                }
            }
        }
        // Conditions on text are cheaper on the dictionary than on rows, unless there are fewer rows.
        // Values of fixed width are expanded page by page.
        if let Some(dictionary) = dictionary.filter(|d| matches!(self.dtype, DType::Utf8(_) | DType::Binary(_)) && (1..=selected).contains(&d.len))
            && parts.iter().all(|part| uses_dictionary(part.page.encoding))
        {
            let mut codes = Codes::new(dictionary, selected, ctx.allocator());
            for Part { page, from, len, mask } in &parts {
                let data = self.part_data(page, *len)?;
                codes.append(&data.values, &data.validity, *from, *len, mask.as_ref())?;
            }
            return codes.finish(self.meta(), &self.dtype);
        }
        let layout = self.layout.vortex_expect("pages are only made with a layout");
        if let [Part { page, from, len, mask }] = &parts[..]
            && page.encoding == Encoding::PLAIN
        {
            let PageData { values, validity } = self.page_data(page)?;
            let array = try_decode_single_plain_zero_copy(
                layout, values, page.rows, validity, &self.dtype, *from, *len, mask.as_ref(),
            )?;
            if let Some(array) = array {
                return Ok(array);
            }
        }
        let lookup = dictionary.map(|dictionary| dictionary.lookup(self.meta(), &self.dtype)).transpose()?.flatten();
        let mut out = PageAccumulator::new(layout, selected, ctx.allocator());
        for Part { page, from, len, mask } in &parts {
            let PageData { values, validity } = &*self.part_data(page, *len)?;
            out.append_page(values, page.encoding, page.rows, validity, lookup, *from, *len, mask.as_ref())?;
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
    /// A page that one batch covers is let go of at once. Its memory serves the next one.
    fn part_data<'a>(&self, page: &'a Page, len: usize) -> VortexResult<Cow<'a, PageData>> {
        if len == page.rows && page.data.get().is_none() { self.decompress(page).map(Cow::Owned) } else { self.page_data(page).map(Cow::Borrowed) }
    }

    /// The pages that hold selected rows of `piece`.
    fn select<'a>(&self, pages: &'a [Page], piece: &Piece, parts: &mut SmallVec<[Part<'a>; 8]>) -> VortexResult<()> {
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
