//! Fixed offsets are shared by every batch. Only view buffer counts vary.
use std::collections::BTreeMap;
use std::sync::Arc;
use vortex_error::VortexExpect;

use arrow_data::layout;
use arrow_ipc::{Block, BodyCompressionMethod, RecordBatch, convert::MessageBuffer};
use arrow_schema::{DataType, Field, FieldRef, Fields};
use scandal::condition::{ZoneColumns, ZoneTable};
use scandal::plan::{Cell, Children, ColumnPlan as Plan, Span};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, StructFields};
use vortex_array::memory::MemorySessionExt;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::codec::Column;

pub(crate) type Dictionaries = BTreeMap<i64, Arc<Plan>>;

#[derive(Clone, Copy, Default)]
pub(crate) struct Position {
    node: usize,
    buffer: usize,
    view: usize,
}

pub(crate) struct Layout {
    field: FieldRef,
    at: Position,
    children: Arc<[Layout]>,
}

impl Layout {
    // An unsupported child occupies its ordinal. Only requesting that child
    // requires a successful conversion, including inside a projected struct.
    pub fn schema(fields: &[Self], session: &VortexSession) -> StructFields {
        let names = fields.iter().map(|l| l.field.name().as_str()).collect();
        let types = fields
            .iter()
            .map(|l| l.dtype(session).unwrap_or(DType::Null))
            .collect();
        StructFields::new(names, types)
    }

    fn dtype(&self, session: &VortexSession) -> VortexResult<DType> {
        if matches!(self.field.data_type(), DataType::Struct(_))
            && self.field.extension_type_name().is_none()
        {
            return Ok(DType::Struct(
                Self::schema(&self.children, session),
                self.field.is_nullable().into(),
            ));
        }
        session.arrow().from_arrow_field(&self.field)
    }
}

fn width(ty: &DataType) -> usize {
    let physical = layout(ty);
    usize::from(physical.can_contain_null_mask) + physical.buffers.len()
}

impl Position {
    pub fn fields(&mut self, fields: &Fields) -> Arc<[Layout]> {
        fields.iter().map(|field| self.field(field)).collect()
    }

    fn field(&mut self, field: &FieldRef) -> Layout {
        let at = *self;
        let ty = field.data_type();
        self.node += 1;
        self.buffer += width(ty);
        self.view += usize::from(matches!(ty, DataType::Utf8View | DataType::BinaryView));
        let children = match ty {
            DataType::Struct(fields) => self.fields(fields),
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::FixedSizeList(f, _)
            | DataType::ListView(f)
            | DataType::LargeListView(f)
            | DataType::Map(f, _) => Arc::from([self.field(f)]),
            DataType::Union(fields, _) => fields.iter().map(|(_, f)| self.field(f)).collect(),
            DataType::RunEndEncoded(ends, values) => {
                Arc::from([self.field(ends), self.field(values)])
            }
            _ => Arc::default(),
        };
        Layout {
            field: Arc::clone(field),
            at,
            children,
        }
    }

    pub fn offsets(batch: RecordBatch<'_>) -> VortexResult<Vec<usize>> {
        let mut offsets = vec![0usize];
        for n in batch.variadicBufferCounts().into_iter().flatten() {
            let n = u32::try_from(n).map_err(|_| vortex_err!("invalid IPC view count"))?;
            offsets.push(offsets.last().vortex_expect("offsets start at zero") + n as usize);
        }
        Ok(offsets)
    }

    pub fn column(
        self,
        ty: &DataType,
        batch: RecordBatch<'_>,
        block: &Block,
        object: u32,
        offsets: &[usize],
    ) -> VortexResult<(Column, u64)> {
        let nodes = batch
            .nodes()
            .ok_or_else(|| vortex_err!("missing IPC nodes"))?;
        vortex_ensure!(self.node < nodes.len(), "missing IPC field");
        let node = nodes.get(self.node);
        vortex_ensure!(
            (0..=node.length()).contains(&node.null_count()),
            "invalid IPC field counts"
        );
        let compression = batch.compression();
        vortex_ensure!(
            compression.is_none_or(|c| c.method() == BodyCompressionMethod::BUFFER),
            "unsupported IPC compression"
        );
        let mut column = Column {
            ty: ty.clone(),
            rows: usize::try_from(node.length())?,
            compression: compression.map(|c| c.codec()),
            validity: None,
            buffers: vec![],
        };
        if *ty != DataType::Null {
            let end =
                self.view + usize::from(matches!(ty, DataType::Utf8View | DataType::BinaryView));
            vortex_ensure!(end < offsets.len(), "missing IPC view count");
            let start = self.buffer + offsets[self.view];
            let count = width(ty) + offsets[end] - offsets[self.view];
            let buffers = batch
                .buffers()
                .ok_or_else(|| vortex_err!("missing IPC buffers"))?;
            vortex_ensure!(start + count <= buffers.len(), "missing IPC buffer");
            let span = |i| {
                let b = buffers.get(i);
                vortex_ensure!(
                    b.offset() >= 0
                        && b.length() >= 0
                        && b.offset() <= block.bodyLength() - b.length(),
                    "IPC buffer outside block"
                );
                let len = u32::try_from(b.length())
                    .map_err(|_| vortex_err!("IPC buffer exceeds span limit"))?;
                let offset =
                    block.offset() as u64 + block.metaDataLength() as u64 + b.offset() as u64;
                Ok((len > 0).then_some(Span {
                    object,
                    offset,
                    len,
                }))
            };
            if node.null_count() > 0 {
                column.validity =
                    Some(span(start)?.ok_or_else(|| vortex_err!("missing IPC validity"))?);
            }
            column.buffers = (start + 1..start + count)
                .map(span)
                .collect::<VortexResult<_>>()?;
        }
        Ok((column, node.null_count() as u64))
    }
}

pub(crate) struct Batch {
    pub message: MessageBuffer,
    pub block: Block,
    pub object: u32,
    pub offsets: Vec<usize>,
    pub session: VortexSession,
    pub dicts: Arc<Dictionaries>,
}

impl Batch {
    pub fn fields(self: Arc<Self>, fields: Arc<[Layout]>) -> Children {
        Children::new(move |i| self.plan(&fields[i]))
    }

    #[allow(deprecated)]
    fn plan(self: &Arc<Self>, layout: &Layout) -> VortexResult<Arc<Plan>> {
        let field = &layout.field;
        let batch = self
            .message
            .as_ref()
            .header_as_record_batch()
            .vortex_expect("validated record");
        let dtype = layout.dtype(&self.session)?;
        let ty = field.data_type();
        vortex_ensure!(
            !matches!(
                ty,
                DataType::Map(..) | DataType::RunEndEncoded(..) | DataType::Union(..)
            ),
            "unsupported IPC field {ty}"
        );
        vortex_ensure!(
            !ty.is_nested() || field.extension_type_name().is_none(),
            "unsupported nested extension"
        );
        let (mut column, nulls) =
            layout
                .at
                .column(ty, batch, &self.block, self.object, &self.offsets)?;
        let rows = column.rows as u64;
        let buffer = |ty: DataType, rows, span| -> VortexResult<Arc<Plan>> {
            let field = Arc::new(Field::new("", ty.clone(), false));
            let dtype = self.session.arrow().from_arrow_field(&field)?;
            let part = Column {
                ty,
                rows,
                compression: column.compression,
                validity: None,
                buffers: vec![span],
            };
            Ok(Arc::new(part.plan(dtype, field, self.session.clone())))
        };
        let flags = || match column.validity {
            Some(span) => buffer(DataType::Boolean, column.rows, Some(span)).map(Some),
            None => Ok(dtype
                .is_nullable()
                .then(|| scandal::fields::all_valid(rows))),
        };
        let plan = match ty {
            DataType::Struct(_) => Plan::structure(
                rows,
                dtype.clone(),
                Arc::clone(self).fields(Arc::clone(&layout.children)),
                flags()?,
            )?,
            DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_) => {
                let index = if matches!(ty, DataType::LargeList(_) | DataType::LargeListView(_)) {
                    DataType::Int64
                } else {
                    DataType::Int32
                };
                let sizes = column
                    .buffers
                    .get(1)
                    .map(|&span| buffer(index.clone(), column.rows, span))
                    .transpose()?;
                let offsets = buffer(
                    index,
                    column.rows + usize::from(sizes.is_none()),
                    column.buffers[0],
                )?;
                let list = Plan::list(
                    dtype.as_nonnullable(),
                    offsets,
                    self.plan(&layout.children[0])?,
                    sizes,
                )?;
                match flags()? {
                    Some(valid) => Plan::nullable(Arc::new(list), valid)?,
                    None => list,
                }
            }
            DataType::FixedSizeList(child, _) => {
                // Plan::list accepts only variable lists. Preserve the native fixed-width
                // schema and let a validity probe skip the child buffer.
                vortex_ensure!(
                    !child.data_type().is_nested()
                        && !matches!(child.data_type(), DataType::Dictionary(..)),
                    "unsupported fixed list child"
                );
                let (values, _) = layout.children[0].at.column(
                    child.data_type(),
                    batch,
                    &self.block,
                    self.object,
                    &self.offsets,
                )?;
                let session = self.session.clone();
                let required = field.as_ref().clone().with_nullable(false);
                let spans = values.spans().collect::<Vec<_>>();
                let values = Plan::array(rows, dtype.as_nonnullable(), spans, move |mut bytes| {
                    let data = arrow_data::ArrayData::builder(required.data_type().clone())
                        .len(usize::try_from(rows)?)
                        .add_child_data(
                            values
                                .array(&mut bytes, &session.allocator(), false)?
                                .to_data(),
                        )
                        .build()?;
                    session
                        .arrow()
                        .from_arrow_array(arrow_array::make_array(data), &required)
                });
                match flags()? {
                    Some(valid) => Plan::nullable(Arc::new(values), valid)?,
                    None => values,
                }
            }
            DataType::Dictionary(key, _) => {
                let values = field
                    .dict_id()
                    .and_then(|id| self.dicts.get(&id))
                    .ok_or_else(|| vortex_err!("missing dictionary"))?;
                column.ty = *key.clone();
                let spans = column.spans().collect::<Vec<_>>();
                let session = self.session.clone();
                let key = session.arrow().from_arrow_field(&Field::new(
                    "",
                    column.ty.clone(),
                    field.is_nullable(),
                ))?;
                let DType::Primitive(ty, nulls) = key else {
                    vortex_bail!("non-integer dictionary key")
                };
                let unsigned = DType::Primitive(ty.to_unsigned(), nulls);
                let codes = Plan::array(rows, unsigned.clone(), spans, move |mut bytes| {
                    session
                        .arrow()
                        .from_arrow_array(
                            column.array(&mut bytes, &session.allocator(), false)?,
                            nulls.is_nullable(),
                        )?
                        .cast(unsigned.clone())
                });
                return Ok(Arc::new(Plan::dict(Arc::new(codes), Arc::clone(values))?));
            }
            // The validity is a buffer of its own, so it is a plan of its own: whoever asks only
            // whether a value is null reads only that buffer.
            _ => match column.validity {
                Some(span) if dtype.is_nullable() => {
                    let flags = buffer(DataType::Boolean, column.rows, Some(span))?;
                    let values = Column {
                        ty: column.ty.clone(),
                        rows: column.rows,
                        compression: column.compression,
                        validity: None,
                        buffers: column.buffers.clone(),
                    };
                    let required = Arc::new(field.as_ref().clone().with_nullable(false));
                    let values =
                        values.plan(dtype.as_nonnullable(), required, self.session.clone());
                    Plan::nullable(Arc::new(values), flags)?
                }
                _ => column.plan(dtype.clone(), Arc::clone(field), self.session.clone()),
            },
        };
        if field.extension_type_name().is_some() {
            return Ok(Arc::new(plan));
        }
        let session = self.session.clone();
        let table = Cell::zones(Cell::ready(nulls), move |&nulls| {
            let counts = ZoneColumns {
                null_count: Some(PrimitiveArray::from_option_iter([Some(nulls)]).into_array()),
                ..ZoneColumns::default()
            };
            ZoneTable::try_new(
                dtype.clone(),
                Arc::from([rows]),
                counts,
                &mut session.create_execution_ctx(),
            )
        });
        Ok(Arc::new(plan.with_zones(table)))
    }
}
