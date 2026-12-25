//! A paged columnar format. It writes real bytes and then knows the data only through them.
//!
//! One object per file: column chunks (dictionary, then pages), offset indexes, statistics,
//! deletes, footer. Everything is little-endian `u64` words and length-prefixed strings.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use parking_lot::Mutex;
use scandal::plan::RowSet;
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::plan::*;
use smallvec::{SmallVec, smallvec};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

use crate::table::*;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Paging {
    /// Pages are known from the footer.
    Pages,
    /// The chunk is one leaf, and `refine` reads an offset index.
    Refine,
    /// The chunk is one leaf and there is nothing finer.
    Whole,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Dict {
    None,
    /// `open` asks for it, unannounced.
    Hidden,
    /// `open` asks for it, and the leaf lists it in `likely`.
    Likely,
    /// The leaf lists it in `inputs`.
    Declared,
}

/// Where a dictionary is offered as evidence of the values in its chunk.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Offered {
    Nowhere,
    /// By the row group, under the path of the field.
    Group,
    /// By the chunk itself.
    Column,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Place {
    Absent,
    Resident,
    Read,
}

#[derive(Clone, Copy, Debug)]
pub struct ColumnOptions {
    pub paging: Paging,
    pub dict: Dict,
    pub values: Offered,
    /// The dictionary has entries that occur in no row, and the evidence says null too.
    pub superset: bool,
    pub page_rows: usize,
    /// Page ends at multiples of `page_rows` instead of random cuts.
    pub even: bool,
    pub group_zones: Place,
    pub page_zones: Place,
    /// Bytes added to each page. They cost I/O and CPU in the simulator but no real memory.
    pub pad: u64,
}

/// What the root says of files that are not open.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Layout {
    /// How many rows they have.
    Exact,
    /// Often more rows than they have.
    AtMost,
    /// Nothing, for these and for the open ones. The catalog may keep statistics of each file.
    Directory { catalog: bool },
}

#[derive(Clone, Debug)]
pub struct Options {
    pub file_rows: Vec<usize>,
    pub layout: Layout,
    /// Files that need no footer read.
    pub open: Vec<bool>,
    pub group_rows: usize,
    pub even_groups: bool,
    pub columns: [ColumnOptions; COLUMNS],
    pub deletes: Place,
    pub deletes_on_groups: bool,
    /// One row in this many is deleted.
    pub delete_one_in: usize,
    /// Statistics are sometimes missing or truncated.
    pub sloppy: bool,
    /// With one file, the root of the plan is the file itself.
    pub bare_root: bool,
    /// Some rows are null as a whole. Statistics and dictionaries describe what is stored in their fields
    /// all the same.
    pub null_roots: bool,
    /// One node stands for both `n.t` and `q`.
    pub twins: bool,
}

/// Virtual CPU cost, charged to the running step.
#[derive(Clone, Copy, Debug)]
pub struct Costs {
    pub open_ps_per_byte: u64,
    pub decode_ps_per_value: u64,
}

/// What the format was asked to do. One per scan.
#[derive(Default)]
pub struct Probe {
    pub cpu_ns: AtomicU64,
    /// (file, field, part), successful opens only.
    pub opens: Mutex<HashMap<(u32, u32, u32), u32>>,
    pub parses: Mutex<HashMap<(u32, u64), u32>>,
    /// Bytes given to a codec or parser that finished, by object and offset.
    pub used: Mutex<HashMap<(u32, u64), u64>>,
    pub decoded: AtomicU64,
}

impl Probe {
    fn charge(&self, ps: u64) {
        self.cpu_ns.fetch_add(ps.div_ceil(1000), Relaxed);
    }
    pub fn reparsed(&self) -> u64 {
        self.parses.lock().values().map(|&n| u64::from(n - 1)).sum()
    }
    pub fn used_bytes(&self) -> u64 {
        self.used.lock().values().sum()
    }
}

/// Bytes with holes. Holes read as zero.
#[derive(Default)]
pub struct Object {
    len: u64,
    segments: BTreeMap<u64, Vec<u8>>,
}

impl Object {
    pub fn len(&self) -> u64 {
        self.len
    }

    fn push(&mut self, bytes: Vec<u8>, pad: u64) -> (u64, u64) {
        let (at, len) = (self.len, bytes.len() as u64 + pad);
        self.segments.insert(at, bytes);
        self.len += len;
        (at, len)
    }

    pub fn read(&self, offset: u64, len: u32) -> ByteBuffer {
        let end = offset + u64::from(len);
        assert!(end <= self.len, "read {offset}..{end} past the end {}", self.len);
        let mut out = vec![0_u8; len as usize];
        let first = self.segments.range(..=offset).next_back().map_or(offset, |(&at, _)| at);
        for (&at, bytes) in self.segments.range(first..end) {
            let (from, to) = (at.max(offset), (at + bytes.len() as u64).min(end));
            if from < to {
                out[(from - offset) as usize..(to - offset) as usize]
                    .copy_from_slice(&bytes[(from - at) as usize..(to - at) as usize]);
            }
        }
        ByteBuffer::from(out)
    }
}

pub struct Toy {
    pub options: Options,
    pub objects: Vec<Object>,
    footers: Vec<(u64, u64)>,
    pub deleted: Vec<bool>,
    /// Rows that are null. A plan cannot say so yet, so whoever reads it has to be told.
    pub null_roots: Option<Vec<bool>>,
    /// Statistics of files by field, outside of them.
    catalog: Vec<Vec<u8>>,
    /// Largest row group in bytes, for judging the memory limit.
    pub largest_group: u64,
    pub largest_file_metadata: u64,
}

// ---- words

#[derive(Default)]
struct Out(Vec<u8>);

impl Out {
    fn u(&mut self, v: u64) -> &mut Self {
        self.0.extend(v.to_le_bytes());
        self
    }
    fn span(&mut self, (at, len): (u64, u64)) -> &mut Self {
        self.u(at).u(len)
    }
    fn value(&mut self, v: &Option<V>) {
        match v {
            None => self.u(0),
            Some(V::I(v)) => self.u(1).u(*v as u64),
            Some(V::F(v)) => self.u(2).u(*v),
            Some(V::T(_)) => unreachable!("columns hold no structs"),
            Some(V::S(s)) => {
                self.u(3).u(s.len() as u64);
                self.0.extend(s.as_bytes());
                self
            }
        };
    }
    fn maybe(&mut self, v: Option<u64>) {
        self.u(v.is_some().into()).u(v.unwrap_or(0));
    }
}

struct In<'a>(&'a [u8]);

impl In<'_> {
    fn u(&mut self) -> u64 {
        let (word, rest) = self.0.split_at(8);
        self.0 = rest;
        u64::from_le_bytes(word.try_into().unwrap())
    }
    fn span(&mut self) -> (u64, u64) {
        (self.u(), self.u())
    }
    fn value(&mut self) -> Option<V> {
        Some(match self.u() {
            0 => return None,
            1 => V::I(self.u() as i64),
            2 => V::F(self.u()),
            3 => {
                let len = self.u() as usize;
                let (s, rest) = self.0.split_at(len);
                self.0 = rest;
                V::S(String::from_utf8(s.to_vec()).unwrap())
            }
            tag => panic!("tag {tag}"),
        })
    }
    fn maybe(&mut self) -> Option<u64> {
        let some = self.u() == 1;
        let v = self.u();
        some.then_some(v)
    }
    fn list(&mut self) -> Vec<u64> {
        let n = self.u();
        (0..n).map(|_| self.u()).collect()
    }
}

// ---- writing

const MAGIC: u64 = 0x5459_4F54;
const WHOLE: u32 = 0xFFFF;

fn scalar(v: V) -> Scalar {
    match v {
        V::I(v) => v.into(),
        V::F(v) => f64::from_bits(v).into(),
        V::S(v) => v.as_str().into(),
        V::T(_) => unreachable!("columns hold no structs"),
    }
}

/// `min, max, nulls, nans, maximum is a bound`
fn write_zone(out: &mut Out, values: &[Option<V>], sloppy: Option<&mut Rng>) {
    let nan = |v: &V| matches!(v, V::F(f) if f64::from_bits(*f).is_nan());
    let real = || values.iter().flatten().filter(|v| !nan(v));
    let order = |a: &&V, b: &&V| match (a, b) {
        (V::F(_), V::F(_)) => float(a).partial_cmp(&float(b)).unwrap(),
        _ => a.cmp(b),
    };
    let (mut min, mut max) = (real().min_by(order).cloned(), real().max_by(order).cloned());
    let mut nulls = Some(values.iter().filter(|v| v.is_none()).count() as u64);
    let mut nans = Some(values.iter().flatten().filter(|v| nan(v)).count() as u64);
    let mut upper = true;
    if let Some(rng) = sloppy {
        if let (Some(V::S(lo)), Some(V::S(hi))) = (&mut min, &mut max)
            && rng.one_in(3)
        {
            *lo = lo.chars().take(1).collect();
            // Store either a raw prefix or a bound rounded strictly outward.
            upper = rng.one_in(2);
            if upper {
                hi.push('~');
            } else {
                *hi = hi.chars().take(1).collect();
            }
        }
        if rng.one_in(12) {
            min = None;
        }
        if rng.one_in(12) {
            max = None;
        }
        if rng.one_in(12) {
            nulls = None;
        }
        if rng.one_in(4) {
            nans = None;
        }
    }
    out.value(&min);
    out.value(&max);
    out.maybe(nulls);
    out.maybe(nans);
    out.u(upper.into());
}

fn ends(rng: &mut Rng, n: usize, size: usize, even: bool) -> Vec<u64> {
    if even {
        (1..=n.div_ceil(size)).map(|i| (i * size).min(n) as u64).collect()
    } else {
        rng.cuts(n, size)
    }
}

fn place(footer: &mut Out, object: &mut Object, place: Place, body: Out) {
    match place {
        Place::Absent => footer.u(0),
        Place::Resident => {
            footer.u(1).u(body.0.len() as u64);
            footer.0.extend(body.0);
            footer
        }
        // A file with no rows has no statistics, but nobody should have to read zero bytes.
        Place::Read => {
            let pad = if body.0.is_empty() { 8 } else { 0 };
            footer.u(2).span(object.push(body.0, pad))
        }
    };
}

fn runs(rows: &[bool]) -> Out {
    let mut out = Out::default();
    let hits: Vec<_> = (0..rows.len()).filter(|&i| rows[i]).collect();
    out.u(hits.len() as u64);
    for i in hits {
        out.u(i as u64);
    }
    out
}

impl Toy {
    pub fn write(table: &Table, options: Options, rng: &mut Rng) -> Self {
        assert_eq!(options.file_rows.iter().sum::<usize>(), table.rows);
        assert_eq!(options.file_rows.len(), options.open.len());
        let deleted: Vec<_> = (0..table.rows)
            .map(|_| options.deletes != Place::Absent && rng.one_in(options.delete_one_in))
            .collect();
        let null_roots = options.null_roots.then(|| (0..table.rows).map(|_| rng.one_in(6)).collect());
        let (mut objects, mut footers) = (vec![], vec![]);
        let (mut start, mut largest_group, mut largest_file_metadata) = (0, 0, 0);
        for (file, &rows) in options.file_rows.iter().enumerate() {
            let mut object = Object::default();
            let mut footer = Out::default();
            let groups = ends(rng, rows, options.group_rows, options.even_groups);
            footer.u(rows as u64).u(groups.len() as u64);
            for &end in &groups {
                footer.u(end);
            }
            let bounds: Vec<_> = (0..groups.len())
                .map(|g| start + if g == 0 { 0 } else { groups[g - 1] as usize }..start + groups[g] as usize)
                .collect();
            for (g, range) in bounds.iter().enumerate() {
                let before = object.len;
                // A visibility bitmap can travel with any column chunk.
                let owner = (options.deletes_on_groups && options.deletes != Place::Absent).then(|| rng.below(options.columns.len()));
                for (field, o) in options.columns.iter().enumerate() {
                    let values = &table.columns[field][range.clone()];
                    chunk(&mut object, &mut footer, (file, g, field), values, o, options.sloppy, rng);
                    if owner == Some(field) {
                        place(&mut footer, &mut object, options.deletes, runs(&deleted[range.clone()]));
                    } else {
                        footer.u(0);
                    }
                }
                largest_group = largest_group.max(object.len - before);
            }
            let metadata = object.len;
            for (field, o) in options.columns.iter().enumerate() {
                let mut body = Out::default();
                for range in &bounds {
                    let sloppy = options.sloppy.then_some(&mut *rng);
                    write_zone(&mut body, &table.columns[field][range.clone()], sloppy);
                }
                place(&mut footer, &mut object, o.group_zones, body);
            }
            let file_deletes = if options.deletes_on_groups { Place::Absent } else { options.deletes };
            place(&mut footer, &mut object, file_deletes, runs(&deleted[start..start + rows]));
            let end = if options.open[file] { object.len } else { object.len + footer.0.len() as u64 };
            largest_file_metadata = largest_file_metadata.max(end - metadata);
            footers.push(object.push(footer.0, 0));
            objects.push(object);
            start += rows;
        }
        let mut rng = Rng::new(table.rows as u64);
        let catalog = (0..LEAVES).map(|field| {
            let (mut body, mut from) = (Out::default(), 0);
            for rows in &options.file_rows {
                let values = &table.columns[field][from..from + rows];
                write_zone(&mut body, values, options.sloppy.then_some(&mut rng));
                from += rows;
            }
            body.0
        });
        let catalog = catalog.collect();
        Self { options, objects, footers, deleted, null_roots, catalog, largest_group, largest_file_metadata }
    }

    /// Whether a read covers the footer of its file.
    pub fn is_footer(&self, span: Span) -> bool {
        let (offset, len) = self.footers[span.object as usize];
        span.offset <= offset && offset + len <= span.offset + u64::from(span.len)
    }

    /// The first address past each file.
    fn row_ends(&self) -> Arc<[u64]> {
        if let Layout::Directory { .. } = self.options.layout {
            return Directory::row_ends(self.options.file_rows.len());
        }
        let slack = |file: usize| match self.options.layout {
            Layout::AtMost if !self.options.open[file] => file as u64 * 7919 % 1000,
            _ => 0,
        };
        let mut end = 0;
        self.options.file_rows.iter().enumerate().map(|(file, &rows)| { end += rows as u64 + slack(file); end }).collect()
    }

    /// The row of the table at an address.
    pub fn row(&self, address: u64) -> usize {
        let ends = self.row_ends();
        let file = ends.partition_point(|&end| end <= address);
        let row = (address - file.checked_sub(1).map_or(0, |before| ends[before])) as usize;
        if let Layout::Directory { .. } = self.options.layout {
            assert_eq!(Directory::locate(address), (file, row as u64));
        }
        assert!(row < self.options.file_rows[file], "no row {row} in file {file}");
        self.options.file_rows[..file].iter().sum::<usize>() + row
    }

    pub fn device(&self, span: Span) -> ByteBuffer {
        self.objects[span.object as usize].read(span.offset, span.len)
    }

    pub fn dtype(&self) -> DType { nullable_root_dtype(self.options.null_roots) }

    /// Files whose footer is known are described anew, with other cells, on every call.
    pub fn plan(&self, probe: &Arc<Probe>, costs: Costs, session: &VortexSession) -> VortexResult<Arc<Plan>> {
        let shared = Arc::new(Shared { probe: Arc::clone(probe), costs, session: session.clone(), root: self.dtype(), twins: self.options.twins });
        let spans: Vec<_> = self.footers.iter().enumerate().map(|(file, footer)| shared.span(file as u32, *footer)).collect();
        let open: Vec<_> = spans.iter().zip(&self.options.open).map(|(span, open)| open.then(|| self.device(*span))).collect();
        let (row_ends, dtype, s) = (self.row_ends(), self.dtype(), Arc::clone(&shared));
        let footer = move |file: usize| {
            let (s, span) = (Arc::clone(&s), spans[file]);
            Cell::new(vec![Need::Bytes(span)], move |inputs| {
                let bytes = inputs.bytes(0);
                s.parsed(span, bytes);
                Ok(Step::Ready(parse_footer(&s, file as u32, bytes.as_slice())?, bytes.len()))
            })
        };
        if let Layout::Directory { catalog } = self.options.layout {
            let files = open.iter().enumerate().map(|(file, open)| Ok(match open {
                Some(bytes) => Cell::ready(parse_footer(&shared, file as u32, bytes.as_slice())?),
                None => footer(file),
            }));
            let mut plan = Directory::plan(dtype, files.collect::<VortexResult<_>>()?);
            if catalog {
                let zones = self.catalog.iter().enumerate().map(|(field, body)| {
                    Ok(Some(Cell::ready(zone_table(&shared, field, Arc::clone(&row_ends), body)?)))
                });
                plan.evidence = evidence(zones.collect::<VortexResult<_>>()?);
            }
            return Ok(Arc::new(plan));
        }
        let ends = Arc::clone(&row_ends);
        let files = Children::new(move |file| {
            Ok(if let Some(footer) = &open[file] {
                parse_footer(&shared, file as u32, footer.as_slice())?
            } else {
                let rows = ends[file] - file.checked_sub(1).map_or(0, |before| ends[before]);
                Arc::new(Plan::unopened(rows, shared.root.clone(), footer(file)))
            })
        });
        if self.options.bare_root && row_ends.len() == 1 {
            return files.get(0);
        }
        Ok(Arc::new(Plan::concat(dtype, row_ends, files)))
    }
}

fn chunk(
    object: &mut Object,
    footer: &mut Out,
    (file, group, field): (usize, usize, usize),
    values: &[Option<V>],
    o: &ColumnOptions,
    sloppy: bool,
    rng: &mut Rng,
) {
    let dict = (o.dict != Dict::None).then(|| {
        let mut dict: Vec<_> = values.iter().flatten().cloned().collect();
        if o.superset {
            dict.extend((0..1 + rng.below(3)).map(|_| any_value(rng, field)));
        }
        dict.sort();
        dict.dedup();
        dict
    });
    let dict_span = dict.as_ref().map(|dict| {
        let mut out = Out::default();
        out.u(MAGIC).u(dict.len() as u64);
        for v in dict {
            out.value(&Some(v.clone()));
        }
        object.push(out.0, 0)
    });
    let row_ends = ends(rng, values.len(), o.page_rows, o.even);
    let (chunk, mut pages, mut from) = (object.len, vec![], 0);
    for (page, &end) in row_ends.iter().enumerate() {
        let values = &values[std::mem::replace(&mut from, end as usize)..end as usize];
        let mut body = Out::default();
        for v in values {
            match (&dict, v) {
                (Some(dict), Some(v)) => body.value(&Some(V::I(dict.binary_search(v).unwrap() as i64))),
                _ => body.value(v),
            }
        }
        let len = 72 + body.0.len() as u64 + o.pad;
        let mut out = Out::default();
        out.u(MAGIC).u(file as u64).u(group as u64).u(field as u64).u(page as u64);
        out.u(object.len).u(len).u(values.len() as u64).u(dict.is_some().into());
        out.0.extend(body.0);
        pages.push(object.push(out.0, o.pad));
    }
    footer.span((chunk, object.len - chunk));
    // The plan of a struct that is never null may leave its validity out.
    footer.u((field >= LEAVES && values.iter().all(|v| *v == Some(V::I(1))) && rng.one_in(2)).into());
    footer.span(dict_span.unwrap_or_default());
    footer.u(match o.dict { Dict::None => 0, Dict::Hidden => 1, Dict::Likely => 2, Dict::Declared => 3 });
    footer.u(match o.values { Offered::Nowhere => 0, Offered::Group => 1, Offered::Column => 2 }).u(o.superset.into());
    // The offset index: page row ends, then page byte ends relative to the chunk.
    let mut index = Out::default();
    index.u(pages.len() as u64);
    row_ends.iter().for_each(|&end| { index.u(end); });
    index.u(pages.len() as u64);
    pages.iter().for_each(|&(at, len)| { index.u(at + len - chunk); });
    let index_at = match o.paging { Paging::Pages => Place::Resident, Paging::Refine => Place::Read, Paging::Whole => Place::Absent };
    place(footer, object, index_at, index);
    let mut zones = Out::default();
    let mut from = 0;
    for &end in &row_ends {
        let values = &values[std::mem::replace(&mut from, end as usize)..end as usize];
        write_zone(&mut zones, values, sloppy.then_some(&mut *rng));
    }
    let zones_at = if o.paging == Paging::Whole { Place::Absent } else { o.page_zones };
    place(footer, object, zones_at, zones);
}

// ---- lowering

struct Shared {
    probe: Arc<Probe>,
    costs: Costs,
    session: VortexSession,
    root: DType,
    twins: bool,
}

impl Shared {
    fn span(&self, object: u32, (offset, len): (u64, u64)) -> Span {
        Span { object, offset, len: len.try_into().unwrap() }
    }
    fn parsed(&self, span: Span, bytes: &ByteBuffer) {
        assert_eq!(bytes.len(), span.len as usize, "wrong bytes for {span:?}");
        *self.probe.parses.lock().entry((span.object, span.offset)).or_default() += 1;
        self.used(span.object, span.offset, u64::from(span.len));
    }
    fn used(&self, object: u32, offset: u64, len: u64) {
        self.probe.used.lock().insert((object, offset), len);
        self.probe.charge(len * self.costs.open_ps_per_byte);
    }
}

struct PageIndex {
    row_ends: Arc<[u64]>,
    byte_ends: Vec<u64>,
}

fn parse_index(bytes: &[u8]) -> PageIndex {
    let mut r = In(bytes);
    PageIndex { row_ends: r.list().into(), byte_ends: r.list() }
}

enum Placed {
    Absent,
    Resident(Vec<u8>),
    Read(Span),
}

fn placed(r: &mut In, object: u32) -> Placed {
    match r.u() {
        0 => Placed::Absent,
        1 => {
            let len = r.u() as usize;
            let (body, rest) = r.0.split_at(len);
            r.0 = rest;
            Placed::Resident(body.to_vec())
        }
        _ => {
            let (offset, len) = r.span();
            Placed::Read(Span { object, offset, len: len as u32 })
        }
    }
}

fn zone_table(s: &Shared, field: usize, row_ends: Arc<[u64]>, bytes: &[u8]) -> VortexResult<ZoneTable> {
    let mut r = In(bytes);
    let zones: Vec<_> = row_ends
        .iter()
        .map(|_| {
            let (min, max) = (r.value().map(scalar), r.value().map(scalar));
            let (null_count, nan_count) = (r.maybe(), r.maybe());
            let is_bound = r.u() == 1;
            let upper = max.filter(|_| is_bound).map(InclusiveUpper);
            Zone { min, upper, null_count, nan_count }
        })
        .collect();
    ZoneTable::from_zones(field_dtype(field), row_ends, &zones, &mut ExecutionCtx::new(s.session.clone()))
}

fn deletes(s: &Arc<Shared>, at: Placed) -> Option<Cell<RowSet>> {
    let parse = |bytes: &[u8]| RowSet::from_indices(In(bytes).list());
    match at {
        Placed::Absent => None,
        Placed::Resident(bytes) => Some(Cell::ready(parse(&bytes).unwrap())),
        Placed::Read(span) => {
            let s = Arc::clone(s);
            Some(Cell::new(vec![Need::Bytes(span)], move |inputs| {
                s.parsed(span, inputs.bytes(0));
                Ok(Step::Ready(parse(inputs.bytes(0).as_slice())?, span.len as usize))
            }))
        }
    }
}

type ZoneCells = Arc<Vec<Option<Cell<ZoneTable>>>>;

fn evidence(cells: Vec<Option<Cell<ZoneTable>>>) -> Vec<Evidence> {
    if cells.iter().all(Option::is_none) {
        return vec![];
    }
    let cells: ZoneCells = Arc::new(cells);
    vec![Evidence::Zones(Arc::new(move |path: &FieldPath| cells[leaf_at(path)?].clone()))]
}

/// The dictionary of a chunk as an array.
fn dict_values(dict: &Cell<Vec<V>>, field: u32, null: bool, depth: usize) -> Cell<ArrayRef> {
    let values = Cell::new(vec![Need::Value(dict.erase())], move |inputs| {
        let entries = inputs.value::<Vec<V>>(0);
        let entries = entries.iter().cloned().map(Some).chain(null.then_some(None));
        Ok(Step::Ready(array(field as usize, entries), 64))
    });
    if depth == 0 { return values }
    // Two consumers at each level share both inputs of the previous level.
    let mut needs = vec![Need::Value(values.erase())];
    let alias = |inputs: &Inputs| {
        let entries = inputs.value::<ArrayRef>(0);
        if inputs.len() == 2 {
            assert_eq!(entries.len(), inputs.value::<ArrayRef>(1).len());
        }
        Ok(Step::Ready((*entries).clone(), 0))
    };
    for _ in 0..depth {
        needs = (0..2).map(|_| Need::Value(Cell::new(needs.clone(), alias).erase())).collect();
    }
    Cell::new(needs, alias)
}

struct Group {
    rows: u64,
    chunks: Vec<Chunk>,
    zones: Vec<Option<Cell<ZoneTable>>>,
    deletes: Option<Cell<RowSet>>,
}

#[derive(Clone)]
struct Chunk {
    group: u32,
    field: u32,
    rows: u64,
    /// All of it is true.
    unused: bool,
    bytes: Span,
    dict: Option<Cell<Vec<V>>>,
    dict_mode: u64,
    /// The dictionary as evidence, and whether the chunk offers it rather than the row group.
    values: Option<(Cell<ArrayRef>, bool)>,
    /// Known from the footer.
    pages: Option<Arc<PageIndex>>,
    refine: Option<Cell<Arc<Plan>>>,
    codec: Option<Arc<ToyCodec>>,
}

/// One per file and field, so a run of leaves may cross row groups.
struct ToyCodec {
    shared: Arc<Shared>,
    file: u32,
    field: u32,
    dicts: Vec<Option<Cell<Vec<V>>>>,
}

fn parse_footer(s: &Arc<Shared>, file: u32, bytes: &[u8]) -> VortexResult<Arc<Plan>> {
    let mut r = In(bytes);
    let rows = r.u();
    let row_ends: Arc<[u64]> = r.list().into();
    let mut groups = vec![];
    for (g, &end) in row_ends.iter().enumerate() {
        let rows = end - if g == 0 { 0 } else { row_ends[g - 1] };
        let (mut chunks, mut zones, mut visibility) = (vec![], vec![], None);
        for field in 0..COLUMNS as u32 {
            let bytes = s.span(file, r.span());
            let unused = r.u() == 1;
            let dict = r.span();
            let dict_mode = r.u();
            let (offered, superset) = (r.u(), r.u() == 1);
            let dict = (dict_mode > 0).then(|| {
                let (s, span) = (Arc::clone(s), s.span(file, dict));
                Cell::new(vec![Need::Bytes(span)], move |inputs| {
                    s.parsed(span, inputs.bytes(0));
                    let mut r = In(inputs.bytes(0).as_slice());
                    vortex_ensure!(r.u() == MAGIC, "not a dictionary");
                    let n = r.u();
                    Ok(Step::Ready((0..n).map(|_| r.value().unwrap()).collect::<Vec<V>>(), span.len as usize))
                })
            });
            let values = dict.as_ref().filter(|_| offered > 0).map(|dict| {
                let depth = if (file + field) % 7 == 0 { 5 } else { 0 };
                (dict_values(dict, field, superset && field != X as u32, depth), offered == 2)
            });
            let (mut pages, mut index_cell) = (None, None);
            match placed(&mut r, file) {
                Placed::Absent => {}
                Placed::Resident(bytes) => pages = Some(Arc::new(parse_index(&bytes))),
                Placed::Read(span) => {
                    let s = Arc::clone(s);
                    index_cell = Some(Cell::new(vec![Need::Bytes(span)], move |inputs| {
                        s.parsed(span, inputs.bytes(0));
                        Ok(Step::Ready(parse_index(inputs.bytes(0).as_slice()), span.len as usize))
                    }));
                }
            }
            let stats = placed(&mut r, file);
            zones.push(page_zones(s, field as usize, stats, pages.as_ref(), index_cell.as_ref())?);
            visibility = visibility.or(deletes(s, placed(&mut r, file)));
            let chunk = Chunk {
                group: g as u32,
                field,
                rows,
                unused,
                bytes,
                dict,
                dict_mode,
                values,
                pages,
                refine: None,
                codec: None,
            };
            chunks.push((chunk, index_cell));
        }
        groups.push((rows, chunks, zones, visibility));
    }
    let codecs: Vec<_> = (0..COLUMNS)
        .map(|field| {
            let dicts = groups.iter().map(|(_, chunks, ..)| chunks[field].0.dict.clone()).collect();
            Arc::new(ToyCodec { shared: Arc::clone(s), file, field: field as u32, dicts })
        })
        .collect();
    let mut zones = vec![];
    for field in 0..COLUMNS {
        zones.push(match placed(&mut r, file) {
            Placed::Absent => None,
            Placed::Resident(bytes) => Some(Cell::ready(zone_table(s, field, Arc::clone(&row_ends), &bytes)?)),
            Placed::Read(span) => {
                let (s, ends) = (Arc::clone(s), Arc::clone(&row_ends));
                Some(Cell::new(vec![Need::Bytes(span)], move |inputs| {
                    s.parsed(span, inputs.bytes(0));
                    Ok(Step::Ready(
                        zone_table(&s, field, Arc::clone(&ends), inputs.bytes(0).as_slice())?,
                        span.len as usize,
                    ))
                }))
            }
        });
    }
    let file_deletes = deletes(s, placed(&mut r, file));
    let groups: Arc<Vec<Group>> = Arc::new(
        groups
            .into_iter()
            .enumerate()
            .map(|(g, (rows, chunks, zones, visibility))| Group {
                deletes: visibility.or_else(|| file_deletes.as_ref().map(|file| {
                    let start = row_ends[g] - rows;
                    let local = move |set: &RowSet| set.intersect(&RowSet::from_range(start..start + rows)).shifted_back(start);
                    if let Some(set) = file.erase().ready() {
                        Cell::ready(local(set.downcast_ref().unwrap()))
                    } else {
                        Cell::new(vec![Need::Value(file.erase())], move |inputs| {
                            Ok(Step::Ready(local(&inputs.value::<RowSet>(0)), rows.div_ceil(8) as usize))
                        })
                    }
                })),
                rows,
                zones,
                chunks: chunks
                    .into_iter()
                    .map(|(mut chunk, index)| {
                        chunk.codec = Some(Arc::clone(&codecs[chunk.field as usize]));
                        chunk.refine = index.map(|index| {
                            let inner = chunk.clone();
                            Cell::new(vec![Need::Value(index.erase())], move |inputs| {
                                Ok(Step::Ready(Arc::new(inner.paged(inputs.value(0))), 64))
                            })
                        });
                        chunk
                    })
                    .collect(),
            })
            .collect(),
    );
    let (root, twins) = (s.root.clone(), s.twins);
    let children = Children::new(move |g| {
        let twin = twins.then(|| Arc::new(node(&groups, g, Some(T), &root, None)));
        Ok(Arc::new(node(&groups, g, None, &root, twin)))
    });
    let mut plan = Plan::concat(s.root.clone(), row_ends, children);
    plan.evidence = evidence(zones);
    if let Some(deletes) = &file_deletes {
        plan = plan.holding(deletes);
    }
    vortex_ensure!(plan.rows == rows, "row groups do not cover the file");
    Ok(Arc::new(plan))
}

/// A field of a row group, or all of it. What is given as `twin` stands for both structs that hold the same.
fn node(groups: &Arc<Vec<Group>>, g: usize, field: Option<usize>, root: &DType, twin: Option<Arc<Plan>>) -> Plan {
    let group = &groups[g];
    if let Some(field) = field.filter(|field| *field < LEAVES) {
        return group.chunks[field].plan();
    }
    let dtype = field.map_or_else(|| root.clone(), field_dtype);
    let (all, root) = (Arc::clone(groups), root.clone());
    let children = Children::new(move |i| Ok(match (parts(field)[i], &twin) {
        (T | Q, Some(twin)) => Arc::clone(twin),
        (part, twin) => Arc::new(node(&all, g, Some(part), &root, twin.clone())),
    }));
    let validity = field.and_then(|field| group.chunks.get(field)).filter(|chunk| !chunk.unused);
    let deletes = group.deletes.clone().filter(|_| field.is_none());
    let mut plan = Plan::structure(group.rows, dtype.clone(), children, validity.map(|chunk| Arc::new(chunk.plan())), deletes);
    // Groups differ in which struct on the way to a field has its evidence.
    let above = field.map_or(vec![], path);
    let here = move |below: &FieldPath| {
        let whole = [&above, below].concat();
        leaf_at(&whole).filter(|_| (g % 3).min(whole.len() - 1) == above.len())
    };
    let (all, at) = (Arc::clone(groups), here.clone());
    let zones = Evidence::Zones(Arc::new(move |path| all[g].zones[at(path)?].clone()));
    let all = Arc::clone(groups);
    let values = Evidence::Values(Arc::new(move |path| {
        let (cell, _) = all[g].chunks[here(path)?].values.as_ref().filter(|(_, own)| !own)?;
        Some(cell.clone())
    }));
    // Either may help the other, so the order must not matter.
    plan.evidence = if g % 2 == 0 { vec![values, zones] } else { vec![zones, values] };
    if field.is_some() && g % 5 == 1 { Plan::unopened(group.rows, dtype, Cell::ready(Arc::new(plan))) } else { plan }
}

fn page_zones(
    s: &Arc<Shared>,
    field: usize,
    stats: Placed,
    pages: Option<&Arc<PageIndex>>,
    index: Option<&Cell<PageIndex>>,
) -> VortexResult<Option<Cell<ZoneTable>>> {
    let s = Arc::clone(s);
    Ok(match (stats, pages, index) {
        (Placed::Absent, ..) | (_, None, None) => None,
        (Placed::Resident(bytes), Some(pages), _) => {
            Some(Cell::ready(zone_table(&s, field, Arc::clone(&pages.row_ends), &bytes)?))
        }
        (Placed::Read(span), Some(pages), _) => {
            let ends = Arc::clone(&pages.row_ends);
            Some(Cell::new(vec![Need::Bytes(span)], move |inputs| {
                s.parsed(span, inputs.bytes(0));
                let table = zone_table(&s, field, Arc::clone(&ends), inputs.bytes(0).as_slice())?;
                Ok(Step::Ready(table, span.len as usize))
            }))
        }
        (Placed::Resident(bytes), None, Some(index)) => {
            Some(Cell::new(vec![Need::Value(index.erase())], move |inputs| {
                let ends = Arc::clone(&inputs.value::<PageIndex>(0).row_ends);
                Ok(Step::Ready(zone_table(&s, field, ends, &bytes)?, bytes.len()))
            }))
        }
        (Placed::Read(span), None, Some(index)) => {
            Some(Cell::new(vec![Need::Bytes(span), Need::Value(index.erase())], move |inputs| {
                s.parsed(span, inputs.bytes(0));
                let ends = Arc::clone(&inputs.value::<PageIndex>(1).row_ends);
                Ok(Step::Ready(zone_table(&s, field, ends, inputs.bytes(0).as_slice())?, span.len as usize))
            }))
        }
    })
}

impl Chunk {
    fn leaf(&self, page: u32, rows: u64, bytes: Span) -> Plan {
        let mut inputs: SmallVec<[Need; 2]> = smallvec![Need::Bytes(bytes)];
        let mut likely: SmallVec<[Need; 1]> = smallvec![];
        if let Some(dict) = &self.dict {
            match self.dict_mode {
                2 => likely.push(Need::Value(dict.erase())),
                3 => inputs.push(Need::Value(dict.erase())),
                _ => {}
            }
        }
        let leaf = Leaf { part: self.group << 16 | page, inputs, likely, codec: self.codec.clone().unwrap() };
        Plan::leaf(rows, column_dtype(self.field as usize), leaf)
    }

    fn plan(&self) -> Plan {
        let mut plan = match &self.pages {
            Some(pages) => self.paged(Arc::clone(pages)),
            None => self.leaf(WHOLE, self.rows, self.bytes),
        };
        plan.refine = self.refine.clone();
        if let Some(dict) = &self.dict {
            plan = plan.holding(dict);
        }
        if let Some((cell, true)) = self.values.clone() {
            plan = plan.with_evidence(Evidence::Values(Arc::new(move |path| {
                assert!(path.is_empty(), "{path:?} from a column");
                Some(cell.clone())
            })));
        }
        plan
    }

    fn paged(&self, pages: Arc<PageIndex>) -> Plan {
        let (chunk, row_ends) = (self.clone(), Arc::clone(&pages.row_ends));
        let children = Children::new(move |page| {
            let at = |ends: &[u64]| if page == 0 { 0 } else { ends[page - 1] };
            let from = at(&pages.byte_ends);
            let bytes = Span {
                object: chunk.bytes.object,
                offset: chunk.bytes.offset + from,
                len: (pages.byte_ends[page] - from) as u32,
            };
            Ok(Arc::new(chunk.leaf(page as u32, pages.row_ends[page] - at(&pages.row_ends), bytes)))
        });
        Plan::concat(column_dtype(self.field as usize), row_ends, children)
    }
}

impl Codec for ToyCodec {
    fn open(&self, part: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let (group, page) = (part >> 16, part & 0xFFFF);
        let dict = &self.dicts[group as usize];
        let bytes = inputs.bytes(0);
        if let Some(dict) = dict
            && inputs.len() == 1
        {
            return Ok(Step::More(vec![Need::Value(dict.erase())]));
        }
        let dict = dict.as_ref().map(|_| inputs.value::<Vec<V>>(1));
        let mut rest = bytes.as_slice();
        let (mut values, mut next, mut offset) = (Column::new(), if page == WHOLE { 0 } else { page }, 0);
        while !rest.is_empty() {
            let mut r = In(rest);
            let head = [r.u(), r.u(), r.u(), r.u(), r.u()];
            let want = [MAGIC, self.file.into(), group.into(), self.field.into(), next.into()];
            assert_eq!(head, want, "the bytes of another page");
            let (at, len, rows, coded) = (r.u(), r.u(), r.u(), r.u());
            assert_eq!(coded == 1, dict.is_some());
            if next == 0 || page != WHOLE {
                offset = at;
            }
            for _ in 0..rows {
                let v = r.value();
                values.push(match &dict {
                    Some(dict) => v.map(|v| dict[int(&v) as usize].clone()),
                    None => v,
                });
            }
            rest = &rest[len as usize..];
            assert!(rest.is_empty() || page == WHOLE, "a page with trailing bytes");
            next += 1;
        }
        self.shared.used(self.file, offset, bytes.len() as u64);
        *self.shared.probe.opens.lock().entry((self.file, self.field, part)).or_default() += 1;
        Ok(Step::Ready(Arc::new(values), bytes.len()))
    }

    fn decode(&self, run: &[Piece], _ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = vec![];
        let mut covered = 0;
        for piece in run {
            let values = piece.opened.downcast_ref::<Column>().expect("opened by this codec");
            let rows = piece.rows.start as usize..piece.rows.end as usize;
            assert_eq!(piece.mask.len(), rows.len(), "one mask entry per covered row");
            covered += rows.len() as u64;
            out.extend(values[rows].iter().zip(piece.mask.iter()).filter(|x| x.1).map(|x| x.0.clone()));
        }
        self.shared.probe.decoded.fetch_add(covered, Relaxed);
        self.shared.probe.charge(covered * self.shared.costs.decode_ps_per_value);
        Ok(array(self.field as usize, out.into_iter()))
    }
}
