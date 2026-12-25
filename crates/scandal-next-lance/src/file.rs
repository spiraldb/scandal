//! From the end of a file to its plan.

use std::ops::Range;
use std::sync::Arc;

use arrow::datatypes::{Field, Schema as ArrowSchema};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use lance_core::datatypes::Schema;
use lance_encoding::decoder::ColumnInfo;
use lance_encoding::encoder::EncodedBatch;
use lance_file::datatypes::{Fields, FieldsWithMeta};
use lance_file::format::{MAGIC, pb};
use lance_file::reader::EncodedBatchReaderExt;
use lance_file::version::ConcreteFileVersion;
use lance_file::versions;
use prost::Message;
use scandal_lance_file::{arrow_schema, schema_dtype};
use scandal_next::plan::{Bound, Cell, Children, Plan, Span, Step};
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::external;
use crate::page::Pages;

/// How much of the end to read at once.
const TAIL: u64 = 64 << 10;
const TRAILER: u64 = 40;

pub(crate) fn span(object: u32, range: Range<u64>) -> VortexResult<Span> {
    Ok(Span { object, offset: range.start, len: u32::try_from(range.end - range.start)? })
}

/// The end of a file, and parts of it before that.
struct Held(Vec<(u64, Bytes)>);

impl Held {
    /// The bytes, or what is missing of them.
    fn find(&self, range: &Range<u64>) -> Result<Bytes, Range<u64>> {
        let (mut found, mut end) = (vec![], range.end);
        while end > range.start {
            let Some((start, piece)) = self.0.iter().find(|(start, piece)| *start < end && start + piece.len() as u64 >= end) else {
                return Err(range.start..end);
            };
            let from = range.start.max(*start);
            found.push(piece.slice((from - start) as usize..(end - start) as usize));
            end = from;
        }
        if found.len() <= 1 {
            return Ok(found.pop().unwrap_or_default());
        }
        found.reverse();
        Ok(found.concat().into())
    }
}

/// What every part of a file's plan can use without a read.
struct File {
    object: u32,
    version: ConcreteFileVersion,
    rows: u64,
    session: VortexSession,
    schema: Schema,
    arrow: ArrowSchema,
    dtype: DType,
    /// Where the metadata of each column is.
    metadata: Vec<Range<u64>>,
    /// The column of each field, if it has exactly one.
    columns: Vec<Option<usize>>,
    /// The part of the metadata that came with the footer.
    held: Held,
}

struct Trailer { version: ConcreteFileVersion, offsets: u64, globals: u64, columns: u32 }

impl Trailer {
    fn parse(mut bytes: Bytes, len: u64) -> VortexResult<Self> {
        vortex_ensure!(bytes.len() as u64 == TRAILER, "a Lance file of {len} bytes");
        let (_, offsets, globals) = (bytes.get_u64_le(), bytes.get_u64_le(), bytes.get_u64_le());
        let (buffers, columns) = (bytes.get_u32_le(), bytes.get_u32_le());
        let (major, minor) = (bytes.get_u16_le(), bytes.get_u16_le());
        vortex_ensure!(bytes.as_ref() == MAGIC, "not a Lance file");
        let version = ConcreteFileVersion::from_footer_numbers(major, minor).map_err(external)?;
        vortex_ensure!(version != ConcreteFileVersion::V1, "Lance files of version 1 are not supported");
        vortex_ensure!(
            offsets <= globals && globals <= len - TRAILER && u64::from(columns) * 16 == globals - offsets
                && buffers > 0 && u64::from(buffers) * 16 == len - TRAILER - globals,
            "invalid Lance footer"
        );
        Ok(Self { version, offsets, globals, columns })
    }
}

fn range(table: &mut Bytes, end: u64) -> VortexResult<Range<u64>> {
    let (start, len) = (table.get_u64_le(), table.get_u64_le());
    vortex_ensure!(start <= end && len <= end - start, "a Lance buffer of {len} bytes at {start} ends after {end}");
    Ok(start..start + len)
}

fn parse<T>(
    object: u32, len: u64, session: &VortexSession,
    (tail, mut inputs): Bound<'_, (Span, Vec<Span>)>,
    bind: &impl Fn(Arc<File>) -> VortexResult<T>,
) -> VortexResult<Step<T, Vec<Span>>> {
    let mut held = Held(vec![(len - TAIL.min(len), tail.clone().into_bytes())]);
    let more = |missing| Ok(Step::More(vec![span(object, missing)?]));
    let Ok(trailer) = held.find(&(len.saturating_sub(TRAILER)..len)) else { vortex_bail!("a Lance file of {len} bytes") };
    let trailer = Trailer::parse(trailer, len)?;
    let mut find = |at: Range<u64>| loop {
        match held.find(&at) {
            Ok(data) => return Ok(data),
            Err(missing) => match inputs.next() {
                None => return Err(missing),
                Some(bytes) => held.0.push((missing.start, bytes.clone().into_bytes())),
            },
        }
    };
    // The offsets of the columns, and then those of the global buffers, of which the first is the schema.
    let mut table = match find(trailer.offsets..len - TRAILER) { Ok(t) => t, Err(r) => return more(r) };
    let metadata = (0..trailer.columns).map(|_| range(&mut table, trailer.offsets)).collect::<VortexResult<Vec<_>>>()?;
    let at = range(&mut table, trailer.globals)?;
    let schema = match find(at) { Ok(s) => s, Err(r) => return more(r) };
    let weight = held.0.iter().map(|(_, piece)| piece.len()).sum::<usize>() + 2 * schema.len();
    let descriptor = pb::FileDescriptor::decode(schema).map_err(external)?;
    let schema = descriptor.schema.ok_or_else(|| vortex_err!("a Lance file without a schema"))?;
    let schema = Schema::try_from(FieldsWithMeta { fields: Fields(schema.fields), metadata: schema.metadata }).map_err(external)?;
    let (ids, physical) = versions::data_file_columns(trailer.version, &schema);
    let columns = schema.fields.iter().map(|field| {
        let column = ids.iter().zip(&physical).find(|(id, _)| **id == field.id)?.1;
        if field.children.is_empty() { usize::try_from(*column).ok() } else { None }
    });
    let file = File {
        object,
        version: trailer.version,
        rows: descriptor.length,
        session: session.clone(),
        arrow: arrow_schema(&schema)?,
        dtype: schema_dtype(&schema)?,
        metadata,
        columns: columns.collect(),
        held,
        schema,
    };
    Ok(Step::Ready(bind(Arc::new(file))?, weight))
}

fn footer<T: Send + Sync + 'static>(
    object: u32, len: u64, session: &VortexSession,
    bind: impl Fn(Arc<File>) -> VortexResult<T> + Send + Sync + 'static,
) -> Cell<T> {
    let session = session.clone();
    let tail = Span { object, offset: len - TAIL.min(len), len: TAIL.min(len) as u32 };
    Cell::read((tail, Vec::<Span>::new()), move |inputs| parse(object, len, &session, inputs, &bind))
}

/// The plan of one file of `len` bytes.
pub fn open(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    footer(object, len, session, |file| {
        let (rows, dtype) = (file.rows, file.dtype.clone());
        let fields = Children::new(move |field| file.field(field, None));
        Ok(Arc::new(Plan::structure(rows, dtype, fields, None, None)))
    })
}

/// Table manifests address columns by physical index, even after a rename or drop.
pub fn open_columns(
    object: u32, len: u64, rows: u64, session: &VortexSession,
) -> Cell<impl Fn(usize, &DType) -> VortexResult<Arc<Plan>> + Send + Sync + use<>> {
    footer(object, len, session, move |file| {
        vortex_ensure!(rows == file.rows, "Lance fragment and file row counts differ");
        let mut fields = vec![None; file.metadata.len()];
        for (field, column) in file.columns.iter().enumerate() {
            if let Some(column) = column {
                let slot = fields.get_mut(*column).ok_or_else(|| vortex_err!("missing column {column}"))?;
                vortex_ensure!(slot.replace(field).is_none(), "duplicate column {column}");
            }
        }
        Ok(move |column: usize, target: &DType| {
            let field = fields.get(column).copied().flatten()
                .ok_or_else(|| vortex_err!("no flat Lance field at column {column}"))?;
            file.field(field, Some(target))
        })
    })
}

impl File {
    fn field(self: &Arc<Self>, field: usize, target: Option<&DType>) -> VortexResult<Arc<Plan>> {
        let name = &self.schema.fields.get(field).ok_or_else(|| vortex_err!("no field {field}"))?.name;
        let Some(column) = self.columns[field] else { vortex_bail!("Lance column {name}: nested fields are not supported") };
        let at_file = self.metadata.get(column).ok_or_else(|| vortex_err!("Lance column {name}: no metadata"))?.clone();
        let needs = match self.held.find(&at_file) {
            Ok(_) => None,
            Err(missing) => Some(span(self.object, missing)?),
        };
        let dtype = self.dtype.as_struct_fields_opt().and_then(|fields| fields.field_by_index(field)).ok_or_else(|| vortex_err!("no type"))?;
        // A manifest may change nullability without rewriting older files.
        let target = target.unwrap_or(&dtype);
        vortex_ensure!(dtype.eq_ignore_nullability(target), "Lance column {name} has type {dtype}, expected {target}");
        let dtype = target.clone();
        let (file, typed) = (Arc::clone(self), dtype.clone());
        let refine = Cell::read(needs, move |input| {
            let message = match file.held.find(&at_file) {
                Ok(message) => message,
                Err(missing) => {
                    let rest = file.held.find(&(missing.end..at_file.end)).map_err(|_| vortex_err!("internal: the footer changed"))?;
                    let bytes = input.ok_or_else(|| vortex_err!("missing column metadata"))?.clone().into_bytes();
                    if rest.is_empty() { bytes } else { [bytes, rest].concat().into() }
                }
            };
            let weight = 4 * message.len();
            let info = file.column(field, column, message)?;
            let field = Field::new("", file.arrow.field(field).data_type().clone(), typed.is_nullable());
            let pages = Pages { object: file.object, rows: file.rows, field, dtype: typed.clone(), session: file.session.clone() };
            Ok(Step::Ready(Arc::new(pages.plan(&info)?), weight))
        });
        Ok(Arc::new(Plan::unopened(self.rows, dtype, refine)))
    }

    /// Lance's parser of column metadata only takes whole files, so this wraps one message in a file
    /// without data. The offsets in it are still those of the real file.
    fn column(&self, field: usize, column: usize, message: Bytes) -> VortexResult<Arc<ColumnInfo>> {
        let mut file = BytesMut::with_capacity(message.len() + 64);
        file.extend_from_slice(&message);
        let offsets = file.len() as u64;
        file.put_u64_le(0);
        file.put_u64_le(offsets);
        let globals = file.len() as u64;
        [0, offsets, globals].into_iter().for_each(|at| file.put_u64_le(at));
        file.put_u32_le(0);
        file.put_u32_le(1);
        let (major, minor) = self.version.to_embedded_footer_numbers();
        file.put_u16_le(major);
        file.put_u16_le(minor);
        file.extend_from_slice(MAGIC);
        let schema = Schema { fields: vec![self.schema.fields[field].clone()], metadata: Default::default() };
        let batch = EncodedBatch::try_from_mini_lance(file.freeze(), &schema).map_err(external)?;
        batch.page_table.into_iter().next().ok_or_else(|| vortex_err!("no metadata for Lance column {column}"))
    }
}
