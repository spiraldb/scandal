//! From the end of a file to its plan.

use std::collections::BTreeMap;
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
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::external;
use crate::page::Pages;

const TRAILER: u64 = 40;

pub(crate) fn span(object: u32, range: Range<u64>) -> VortexResult<Span> {
    Ok(Span {
        object,
        offset: range.start,
        len: u32::try_from(range.end - range.start)?,
    })
}

/// What every part of a file's plan can use without a read.
struct File {
    object: u32,
    session: VortexSession,
    parsed: Arc<Parsed>,
}
impl std::ops::Deref for File {
    type Target = Parsed;
    fn deref(&self) -> &Parsed {
        &self.parsed
    }
}

struct Parsed {
    tail: ByteBuffer,
    version: ConcreteFileVersion,
    rows: u64,
    schema: Schema,
    arrow: ArrowSchema,
    dtype: DType,
    /// Where the metadata of each column is.
    metadata: Vec<Range<u64>>,
    /// Structural files number leaves only.
    columns: BTreeMap<i32, usize>,
}

struct Trailer {
    version: ConcreteFileVersion,
    offsets: u64,
    globals: u64,
    columns: u32,
}

impl Trailer {
    fn parse(mut bytes: Bytes, len: u64) -> VortexResult<Self> {
        vortex_ensure!(bytes.len() as u64 == TRAILER, "a Lance file of {len} bytes");
        let (_, offsets, globals) = (bytes.get_u64_le(), bytes.get_u64_le(), bytes.get_u64_le());
        let (buffers, columns) = (bytes.get_u32_le(), bytes.get_u32_le());
        let (major, minor) = (bytes.get_u16_le(), bytes.get_u16_le());
        vortex_ensure!(bytes.as_ref() == MAGIC, "not a Lance file");
        let version = ConcreteFileVersion::from_footer_numbers(major, minor).map_err(external)?;
        vortex_ensure!(
            version != ConcreteFileVersion::V1,
            "Lance files of version 1 are not supported"
        );
        vortex_ensure!(
            offsets <= globals
                && globals <= len - TRAILER
                && u64::from(columns) * 16 == globals - offsets
                && buffers > 0
                && u64::from(buffers) * 16 == len - TRAILER - globals,
            "invalid Lance footer"
        );
        Ok(Self {
            version,
            offsets,
            globals,
            columns,
        })
    }
}

fn range(table: &mut Bytes, end: u64) -> VortexResult<Range<u64>> {
    let (start, len) = (table.get_u64_le(), table.get_u64_le());
    vortex_ensure!(
        start <= end && len <= end - start,
        "a Lance buffer of {len} bytes at {start} ends after {end}"
    );
    Ok(start..start + len)
}

fn parse(
    object: u32,
    len: u64,
    (tail, mut inputs): Bound<'_, (Span, Vec<Span>)>,
) -> VortexResult<Step<Parsed, Vec<Span>>> {
    let start = len - tail.len() as u64;
    let last = tail.clone().into_bytes();
    let trailer = Trailer::parse(
        last.slice(last.len().saturating_sub(usize::try_from(TRAILER)?)..),
        len,
    )?;
    // Hosts may parse the footer before creating a scan. Request only
    // the prefix of the offset table or schema missing from its first input.
    let mut find = |at: Range<u64>| {
        let from = usize::try_from(at.start.saturating_sub(start)).map_err(|_| at.clone())?;
        let to = usize::try_from(at.end.saturating_sub(start)).map_err(|_| at.clone())?;
        if at.start >= start {
            return Ok(last.slice(from..to));
        }
        let Some(prefix) = inputs.next() else {
            return Err(at.start..at.end.min(start));
        };
        Ok(if to == 0 {
            prefix.clone().into_bytes()
        } else {
            [prefix.as_slice(), &last[..to]].concat().into()
        })
    };
    let more = |missing| Ok(Step::More(vec![span(object, missing)?]));
    // The offsets of the columns, and then those of the global buffers, of which the first is the schema.
    let mut table = match find(trailer.offsets..len - TRAILER) {
        Ok(t) => t,
        Err(r) => return more(r),
    };
    let metadata = (0..trailer.columns)
        .map(|_| range(&mut table, trailer.offsets))
        .collect::<VortexResult<Vec<_>>>()?;
    let at = range(&mut table, trailer.globals)?;
    let schema = match find(at) {
        Ok(s) => s,
        Err(r) => return more(r),
    };
    let weight = tail.len() + 2 * schema.len();
    let descriptor = pb::FileDescriptor::decode(schema).map_err(external)?;
    let schema = descriptor
        .schema
        .ok_or_else(|| vortex_err!("a Lance file without a schema"))?;
    let schema = Schema::try_from(FieldsWithMeta {
        fields: Fields(schema.fields),
        metadata: schema.metadata,
    })
    .map_err(external)?;
    let (ids, physical) = versions::data_file_columns(trailer.version, &schema);
    let columns = ids
        .into_iter()
        .zip(physical)
        .filter_map(|(id, col)| Some((id, usize::try_from(col).ok()?)))
        .collect();
    let file = Parsed {
        tail: tail.clone(),
        version: trailer.version,
        rows: descriptor.length,
        arrow: arrow_schema(&schema)?,
        dtype: schema_dtype(&schema)?,
        metadata,
        columns,
        schema,
    };
    Ok(Step::Ready(file, weight))
}

fn footer<T: Send + Sync + 'static>(
    tail: Span,
    session: &VortexSession,
    bind: impl Fn(Arc<File>, u64, ByteBuffer) -> VortexResult<T> + Send + Sync + 'static,
) -> Cell<T> {
    let session = session.clone();
    let object = tail.object;
    let len = tail.offset + u64::from(tail.len);
    let parsed = Cell::read((tail, Vec::<Span>::new()), move |inputs| {
        parse(object, len, inputs)
    })
    .keyed::<Parsed>(object, len, 0);
    Cell::read(parsed, move |parsed| {
        let file = Arc::new(File {
            object,
            session: session.clone(),
            parsed: Arc::clone(&parsed),
        });
        Ok(Step::Ready(
            bind(file, len - parsed.tail.len() as u64, parsed.tail.clone())?,
            0,
        ))
    })
}

/// The plan of one file of `len` bytes.
pub fn open(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    footer(
        Span::trailer(object, len),
        session,
        move |file, start, tail| {
            let (rows, dtype) = (file.rows, file.dtype.clone());
            let fields = Children::new(move |field| file.field(field, None).map(Arc::new));
            Ok(Arc::new(
                Plan::group(rows, dtype, fields)?.holding_bytes(object, start, tail),
            ))
        },
    )
}

/// Table manifests address columns by physical index, even after a rename or drop.
pub type Columns = (
    u64,
    Arc<dyn Fn(usize, &DType) -> VortexResult<Arc<Plan<false>>> + Send + Sync>,
);

pub fn open_columns(object: u32, len: u64, session: &VortexSession) -> Cell<Columns> {
    columns_from_tail(Span::trailer(object, len), session)
}

pub fn columns_from_tail(tail: Span, session: &VortexSession) -> Cell<Columns> {
    let object = tail.object;
    footer(
        tail,
        session,
        move |file, start, tail| -> VortexResult<Columns> {
            let mut fields = vec![None; file.metadata.len()];
            for (field, root) in file.schema.fields.iter().enumerate() {
                if let Some(column) = file.columns.get(&root.id) {
                    let slot = fields
                        .get_mut(*column)
                        .ok_or_else(|| vortex_err!("missing column {column}"))?;
                    vortex_ensure!(slot.replace(field).is_none(), "duplicate column {column}");
                }
            }
            Ok((
                file.rows,
                Arc::new(move |column: usize, target: &DType| {
                    let field = fields
                        .get(column)
                        .copied()
                        .flatten()
                        .ok_or_else(|| vortex_err!("no flat Lance field at column {column}"))?;
                    Ok(Arc::new(file.field(field, Some(target))?.holding_bytes(
                        object,
                        start,
                        tail.clone(),
                    )))
                }),
            ))
        },
    )
}

impl File {
    fn field(self: &Arc<Self>, field: usize, target: Option<&DType>) -> VortexResult<Plan<false>> {
        let name = &self
            .schema
            .fields
            .get(field)
            .ok_or_else(|| vortex_err!("no field {field}"))?
            .name;
        let root = &self.schema.fields[field];
        let dtype = self
            .dtype
            .as_struct_fields_opt()
            .and_then(|fields| fields.field_by_index(field))
            .ok_or_else(|| vortex_err!("no type"))?;
        // A manifest may change nullability without rewriting older files.
        let target = target.unwrap_or(&dtype);
        vortex_ensure!(
            dtype.eq_ignore_nullability(target),
            "Lance column {name} has type {dtype}, expected {target}"
        );
        let dtype = target.clone();
        if !root.children.is_empty() {
            let columns = root
                .children
                .iter()
                .map(|child| {
                    self.columns
                        .get(&child.id)
                        .copied()
                        .ok_or_else(|| vortex_err!("no physical column for {}", child.name))
                })
                .collect::<VortexResult<Vec<_>>>()?;
            return self.nested(field, dtype, columns);
        }
        let column = *self
            .columns
            .get(&root.id)
            .ok_or_else(|| vortex_err!("no Lance column {name}"))?;
        let (file, typed) = (Arc::clone(self), dtype.clone());
        let refine = Cell::read(self.metadata_cell(field, column)?, move |info| {
            let field = Field::new(
                "",
                file.arrow.field(field).data_type().clone(),
                typed.is_nullable(),
            );
            let pages = Pages {
                object: file.object,
                field,
                dtype: typed.clone(),
                session: file.session.clone(),
            };
            Ok(Step::Ready(Arc::new(pages.plan(&info)?), 0))
        });
        Ok(Plan::unopened(self.rows, dtype, refine))
    }

    fn nested(
        self: &Arc<Self>,
        field: usize,
        dtype: DType,
        columns: Vec<usize>,
    ) -> VortexResult<Plan<false>> {
        let file = Arc::clone(self);
        let physical = self.arrow.field(field).data_type().clone();
        let output = dtype.clone();
        let metadata = columns
            .into_iter()
            .map(|i| self.metadata_cell(field, i))
            .collect::<VortexResult<Vec<_>>>()?;
        let describe = move |i: usize, info: &ColumnInfo| {
            let (child, ty) = match (&physical, &output) {
                (
                    arrow::datatypes::DataType::List(child)
                    | arrow::datatypes::DataType::LargeList(child),
                    DType::List(ty, _),
                ) => (child, ty.as_ref().clone()),
                (arrow::datatypes::DataType::Struct(children), DType::Struct(fields, _)) => (
                    &children[i],
                    fields
                        .field_by_index(i)
                        .ok_or_else(|| vortex_err!("missing struct child"))?,
                ),
                _ => vortex_bail!("unsupported Lance field {physical}"),
            };
            let pages = Pages {
                object: file.object,
                field: child.as_ref().clone(),
                dtype: ty,
                session: file.session.clone(),
            };
            if i == 0 {
                pages.nested(info, &output)
            } else {
                pages.nested(info, &output.as_nonnullable())
            }
        };
        let rows = self.rows;
        let mut children = vec![];
        if let DType::Struct(fields, nulls) = &dtype {
            // Only nullable structs need a shared source of parent levels.
            for (i, cell) in metadata[..fields.nfields()]
                .iter()
                .enumerate()
                .skip(usize::from(nulls.is_nullable()))
            {
                let ty = fields
                    .field_by_index(i)
                    .ok_or_else(|| vortex_err!("missing Lance child"))?;
                let describe = describe.clone();
                let read = Cell::read(cell.clone(), move |info| {
                    let (child, _, _) = describe(i, &info)?;
                    Ok(Step::Ready(child, 0))
                });
                children.push(Arc::new(Plan::unopened(rows, ty, read)));
            }
            if !nulls.is_nullable() {
                return Plan::structure(rows, dtype, Children::resident(children), None);
            }
        }
        let ty = dtype.clone();
        let read = Cell::read(metadata[0].clone(), move |info| {
            let (first, flags, shared) = describe(0, &info)?;
            let plan = if ty.is_struct() {
                let mut fields = vec![first];
                fields.extend(children.iter().cloned());
                let mut plan =
                    Plan::structure(rows, ty.clone(), Children::resident(fields), flags)?;
                for cell in shared {
                    plan = plan.holding(&cell);
                }
                Arc::new(plan)
            } else {
                first
            };
            Ok(Step::Ready(plan, 0))
        });
        Ok(Plan::unopened(rows, dtype, read))
    }

    fn metadata_cell(
        self: &Arc<Self>,
        field: usize,
        column: usize,
    ) -> VortexResult<Cell<Arc<ColumnInfo>>> {
        let range = self
            .metadata
            .get(column)
            .ok_or_else(|| vortex_err!("missing Lance column {column}"))?;
        let span = span(self.object, range.clone())?;
        let file = Arc::clone(self);
        Ok(Cell::read(span, move |input| {
            Ok(Step::Ready(
                file.column(field, column, input.clone().into_bytes())?,
                4 * input.len(),
            ))
        })
        .keyed_range::<ColumnInfo>(span, column))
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
        [0, offsets, globals]
            .into_iter()
            .for_each(|at| file.put_u64_le(at));
        file.put_u32_le(0);
        file.put_u32_le(1);
        let (major, minor) = self.version.to_embedded_footer_numbers();
        file.put_u16_le(major);
        file.put_u16_le(minor);
        file.extend_from_slice(MAGIC);
        let schema = Schema {
            fields: vec![self.schema.fields[field].clone()],
            metadata: Default::default(),
        };
        let batch = EncodedBatch::try_from_mini_lance(file.freeze(), &schema).map_err(external)?;
        batch
            .page_table
            .into_iter()
            .next()
            .ok_or_else(|| vortex_err!("no metadata for Lance column {column}"))
    }
}
