//! Flat column chunks expressed through the author API.
use std::sync::Arc;
use vortex_error::VortexExpect;

use parquet::basic::Type;
use parquet::column::page::Page as DictionaryPage;
use parquet::file::page_index::index_reader::decode_column_index;
use scandal::plan::FieldOrdinal;
use scandal_next_format::{
    Bloom, Bytes, Cell, Col, CutCost::Whole, Decoder, Ends, Evidence, Exact, File, Integer, Node,
    Part, Run, Shared, Unknown, any_of, concat, dict, each, known, parse, when,
};
use scandal_parquet::ParquetBloom;
use scandal_parquet::chunk::uses_dictionary;
use scandal_parquet::pages::decompress::FastPageDecompressor;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::chunk::{Chunk, Page, Pages};
use crate::dictionary::Dictionary;
use crate::footer::Footer;
use crate::pages::PageIndex;
use crate::stats;

impl Decoder for Pages {
    type Opened = Page;
    fn dtype(&self) -> DType {
        self.output()
    }
    fn len(&self, input: &Page) -> u64 {
        input.len()
    }
    fn decode(&self, run: Run<'_, Page>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let selected = run.iter().map(|p| p.mask.true_count()).sum();
        self.decode_run(selected, run.iter(), ctx)
    }
}

#[derive(Clone)]
struct PageDecoder {
    pages: Arc<Pages>,
    decoder: Arc<Shared<Pages>>,
}

impl PageDecoder {
    fn new(c: &Arc<Chunk>, codes: bool) -> Self {
        let pages = c.decoder(codes);
        Self {
            decoder: Shared::new(Arc::clone(&pages)),
            pages,
        }
    }

    fn page(&self, b: Bytes) -> Node {
        let pages = Arc::clone(&self.pages);
        let open = parse(b, move |raw| pages.decompress(raw)).weighing(|p| p.weight);
        Col::leaf(open, &self.decoder, known(Whole))
    }

    fn coded(&self, keys: Node, entries: &Entries) -> Node {
        dict(Integer(self.pages.output(), keys), entries.values.clone())
    }
}

#[derive(Clone)]
struct Entries {
    page: Cell<DictionaryPage>,
    values: Col,
}

impl Entries {
    fn new(c: &Chunk, b: Bytes) -> VortexResult<Self> {
        let (offset, meta) = (c.bytes.start, c.meta().clone());
        let page = parse(b, move |b| Dictionary::page(&b.into_bytes(), offset, &meta))
            .weighing(|p| p.buffer().len())
            .cell();
        let (column, physical, ty) = (
            c.meta().column_descr_ptr(),
            c.dtype.clone(),
            c.output.as_nonnullable(),
        );
        let views = column.physical_type() == Type::BYTE_ARRAY;
        let values = parse(page.clone(), move |p| {
            Dictionary::decode(&p, &column, &physical, &ty)
        })
        .weighing(move |a| {
            if views {
                a.len() * size_of::<BinaryView>()
            } else {
                usize::try_from(a.nbytes()).vortex_expect("buffer fits the address space")
            }
        });
        Ok(Self {
            page,
            values: Col::new(c.output.as_nonnullable(), Unknown, Col::array(values))?,
        })
    }

    fn hold(&self, n: Node) -> Node {
        n.holding(&self.page).holding_column(&self.values)
    }
}

fn source(c: &Chunk) -> File {
    File {
        object: c.footer.object,
        len: c.footer.len,
    }
}

/// Inline page headers describe one extent. Dictionary decompression stays deferred.
fn split(c: &Arc<Chunk>, raw: ByteBuffer, coded: bool) -> VortexResult<Node> {
    let (plain, keys) = (PageDecoder::new(c, false), PageDecoder::new(c, true));
    let (mut at, mut rows, mut entries) = (0, 0u64, None);
    let (mut ends, mut pages) = (vec![], vec![]);
    while rows < c.rows {
        let head = FastPageDecompressor::page_head(&raw[at..])
            .filter(|h| h.len > 0 && h.len <= raw.len() - at)
            .ok_or_else(|| vortex_err!("malformed Parquet page at +{at}"))?;
        let bytes = raw.slice(at..at + head.len).into();
        at += head.len;
        let Some(n) = head.values else {
            vortex_ensure!(entries.is_none() && rows == 0, "unexpected dictionary page");
            entries = Some(Entries::new(c, bytes)?);
            continue;
        };
        if n == 0 {
            continue;
        }
        let page = if uses_dictionary(head.encoding) {
            let codes = keys.page(bytes);
            if coded {
                codes
            } else {
                keys.coded(
                    codes,
                    entries
                        .as_ref()
                        .ok_or_else(|| vortex_err!("missing dictionary"))?,
                )
            }
        } else {
            vortex_ensure!(!coded, "expected dictionary codes");
            plain.page(bytes)
        };
        rows += u64::from(n);
        if pages.is_empty() && rows == c.rows {
            return Ok(page);
        }
        ends.push(rows);
        pages.push(page);
    }
    let parts = concat(Ends::new(ends)?, pages);
    Ok(match entries {
        Some(d) => d.hold(parts),
        None => parts,
    })
}

fn coarse(c: &Arc<Chunk>, entries: Option<&Entries>) -> VortexResult<Node> {
    let d = entries.filter(|_| c.all_dictionary);
    let start = if d.is_some() {
        c.data_start
    } else {
        c.bytes.start
    };
    let bytes = source(c).bytes(start..c.bytes.end)?;
    let owner = Arc::clone(c);
    if !c.has_page_decoder() {
        return Ok(Col::array(parse(bytes, move |b| {
            owner.decode_whole(&b.into_bytes())
        })));
    }
    let coded = d.is_some();
    let len = usize::try_from(c.bytes.end - start)?;
    let headers = parse(bytes, move |raw| split(&owner, raw, coded)).weighing(move |_| len);
    let parts = any_of([headers.into()]);
    Ok(match d {
        Some(d) => dict(Integer(c.decoder(true).output(), parts), d.values.clone()),
        None => parts,
    })
}

fn indexed(
    c: &Arc<Chunk>,
    index: Arc<PageIndex>,
    mut entries: Option<Entries>,
) -> VortexResult<Node> {
    let file = source(c);
    let first = index.offsets.page_locations()[0].offset as u64;
    if entries.is_none() && first > c.bytes.start {
        entries = Some(Entries::new(c, file.bytes(c.bytes.start..first)?)?);
    }
    let (plain, keys) = (PageDecoder::new(c, false), PageDecoder::new(c, true));
    let all = c.all_dictionary;
    let shared = entries.clone();
    let ends = Ends::new(Arc::clone(&index.row_ends))?;
    let parts = concat(
        ends,
        each(move |p: Part| {
            let loc = &index.offsets.page_locations()[p.index];
            let start = loc.offset as u64;
            let len = loc.compressed_page_size as u64;
            let bytes = file.bytes(start..start + len)?;
            let Some(d) = &shared else {
                return Ok(plain.page(bytes));
            };
            if all {
                return Ok(keys.coded(keys.page(bytes), d));
            }
            // Bind the tag and lend the same bytes to the selected arm.
            let (plain, keys, d) = (plain.clone(), keys.clone(), d.clone());
            let hint = d.page.clone();
            let weight = usize::try_from(len)?;
            let page = parse(bytes, move |raw| {
                let head = FastPageDecompressor::page_head(&raw)
                    .ok_or_else(|| vortex_err!("bad page at {start}"))?;
                let tag = known(uses_dictionary(head.encoding));
                Ok(any_of([
                    when(
                        tag.clone(),
                        true,
                        keys.coded(keys.page(raw.clone().into()), &d),
                    ),
                    when(tag, false, plain.page(raw.into())),
                ]))
            })
            .weighing(move |_| weight);
            Ok(any_of([page.with_hints(vec![hint])]))
        }),
    );
    Ok(match entries {
        Some(d) => d.hold(parts),
        None => parts,
    })
}

fn evidence(
    mut col: Node,
    c: &Arc<Chunk>,
    field: FieldOrdinal,
    ix: Option<Cell<PageIndex>>,
) -> VortexResult<Node> {
    let file = source(c);
    let meta = c.meta();
    if let (Some(start), Some(len)) = (meta.bloom_filter_offset(), meta.bloom_filter_length())
        && start >= 0
        && len > 0
        && start as u64 + len as u64 <= file.len
        && ParquetBloom::leaf(&c.footer.schema, field) == Some(c.leaf)
    {
        let descriptor = meta.column_descr_ptr();
        let b = file.bytes(start as u64..start as u64 + len as u64)?;
        let test = parse(b, move |b| {
            let bloom = ParquetBloom::decode(&b, Arc::clone(&descriptor))?;
            Ok(Bloom::clause(move |query| bloom.excludes(query)))
        })
        .weighing(move |_| len as usize);
        col = col.evidence([], Evidence::Bloom(test.cell()));
    }
    if let (Some(ix), Some(range)) = (ix, meta.column_index_range()) {
        let physical = meta.column_type();
        let len = usize::try_from(range.end.saturating_sub(range.start))?;
        let columns = parse(file.bytes(range)?, move |b| {
            decode_column_index(&b, physical).map_err(|e| vortex_err!("{e}"))
        })
        .weighing(move |_| len)
        .cell();
        let owner = Arc::clone(c);
        let zones = parse((ix, columns), move |(ix, columns)| {
            stats::page_table(&owner, field, columns, ix)
        });
        col = col.evidence([], Evidence::Zones(zones.into()));
    }
    Ok(col)
}

pub(crate) fn column(
    footer: &Arc<Footer>,
    group: usize,
    field: usize,
    leaf: usize,
    dtype: DType,
    target: Option<&DType>,
) -> VortexResult<scandal_next::plan::ColumnPlan> {
    let mut chunk = Chunk::physical(footer, group, leaf, dtype, target)?;
    let file = source(&chunk);
    let mut entries = None;
    if chunk.has_page_decoder() && chunk.meta().dictionary_page_offset().is_some() {
        let first = u64::try_from(chunk.meta().data_page_offset())?;
        if first > chunk.bytes.start && first < chunk.bytes.end {
            chunk.data_start = first;
            entries = Some(Entries::new(&chunk, file.bytes(chunk.bytes.start..first)?)?);
        }
    }
    let c = Arc::new(chunk);
    let ix = if let Some(range) = c.meta().offset_index_range() {
        let owner = Arc::clone(&c);
        let len = usize::try_from(range.end.saturating_sub(range.start))?;
        Some(
            parse(file.bytes(range)?, move |b| PageIndex::decode(&owner, &b))
                .weighing(move |_| len)
                .cell(),
        )
    } else {
        None
    };
    let mut routes = vec![];
    if let Some(ix) = ix.clone().filter(|_| c.has_page_decoder()) {
        let (c, d) = (Arc::clone(&c), entries.clone());
        let pages = parse(ix, move |index| indexed(&c, index, d.clone()));
        routes.push(pages.retaining(|ix| ix.row_ends.len() * size_of::<(u64, u64, u64)>()));
    }
    let start = if c.all_dictionary {
        c.data_start
    } else {
        c.bytes.start
    };
    if c.bytes.end - start <= u32::MAX as u64 || routes.is_empty() {
        routes.push(coarse(&c, entries.as_ref())?.into());
    }
    let mut col = any_of(routes);
    if let Some(d) = entries {
        col = d.hold(col)
    }
    if let Some(ix) = &ix {
        col = col.holding(ix)
    }
    if c.dtype == c.output {
        col = evidence(col, &c, FieldOrdinal(field), ix)?
    }
    Col::at(
        format!("group[{group}].field[{field}]"),
        c.output.clone(),
        Exact(c.rows),
        col,
    )
}
