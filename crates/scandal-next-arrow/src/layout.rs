//! IPC flattens nodes, buffers and variable buffer counts in depth-first order.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_ipc::{Block, BodyCompressionMethod, RecordBatch};
use arrow_schema::{DataType, Field, Fields};
use scandal_next::condition::{ZoneColumns, ZoneTable};
use scandal_next::plan::{Cell, Children, Evidence, Need, Plan, Span};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::codec::Column;

pub(crate) struct Dictionary {
    pub values: Cell<ArrayRef>,
    pub has_nulls: bool,
}

pub(crate) struct Layout<'a> {
    batch: RecordBatch<'a>,
    block: &'a Block,
    object: u32,
    node: usize,
    buffer: usize,
    view: usize,
    session: &'a VortexSession,
    ctx: &'a mut ExecutionCtx,
}

impl<'a> Layout<'a> {
    pub fn new(batch: RecordBatch<'a>, block: &'a Block, object: u32, session: &'a VortexSession, ctx: &'a mut ExecutionCtx) -> VortexResult<Self> {
        vortex_ensure!(batch.length() >= 0, "negative IPC row count");
        if let Some(compression) = batch.compression() {
            vortex_ensure!(compression.method() == BodyCompressionMethod::BUFFER, "unsupported IPC compression method");
        }
        Ok(Self { batch, block, object, session, ctx, node: 0, buffer: 0, view: 0 })
    }

    fn nulls(&mut self) -> VortexResult<u64> {
        let nodes = self.batch.nodes().ok_or_else(|| vortex_err!("missing IPC nodes"))?;
        vortex_ensure!(self.node < nodes.len(), "missing IPC field");
        let node = nodes.get(self.node);
        self.node += 1;
        vortex_ensure!(node.length() == self.batch.length() && (0..=node.length()).contains(&node.null_count()), "invalid IPC field counts");
        Ok(node.null_count() as u64)
    }

    fn buffer(&mut self) -> VortexResult<Option<Need>> {
        let buffers = self.batch.buffers().ok_or_else(|| vortex_err!("missing IPC buffers"))?;
        vortex_ensure!(self.buffer < buffers.len(), "missing IPC buffer");
        let b = buffers.get(self.buffer);
        self.buffer += 1;
        vortex_ensure!(b.offset() >= 0 && b.length() >= 0 && b.offset() <= self.block.bodyLength() - b.length(), "IPC buffer outside block");
        let len = u32::try_from(b.length()).map_err(|_| vortex_err!("IPC buffer exceeds span limit"))?;
        let offset = self.block.offset() as u64 + self.block.metaDataLength() as u64 + b.offset() as u64;
        Ok((len > 0).then_some(Need::Bytes(Span { object: self.object, offset, len })))
    }

    fn column(&self, physical: DataType, nullable: bool) -> Column {
        Column {
            physical, nullable,
            rows: self.batch.length() as usize,
            has_nulls: false,
            buffers: vec![],
            compression: self.batch.compression().map(|c| c.codec()),
            dictionary: None,
            session: self.session.clone(),
        }
    }

    fn scalar(&mut self, ty: &DataType, nullable: bool, nulls: u64) -> VortexResult<Column> {
        let mut column = self.column(ty.clone(), nullable);
        let count = match ty {
            DataType::Null => return Ok(column),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => 2,
            DataType::Utf8View | DataType::BinaryView => {
                let counts = self.batch.variadicBufferCounts().ok_or_else(|| vortex_err!("missing IPC view counts"))?;
                vortex_ensure!(self.view < counts.len(), "missing IPC view count");
                let count = counts.get(self.view);
                self.view += 1;
                vortex_ensure!(count >= 0, "negative IPC view count");
                1 + count as usize
            }
            DataType::Boolean => 1,
            _ if ty.primitive_width().is_some() => 1,
            _ => vortex_bail!("unsupported IPC field {ty}"),
        };
        let validity = self.buffer()?;
        if nulls != 0 {
            vortex_ensure!(validity.is_some(), "missing IPC validity");
            column.has_nulls = true;
            column.buffers.push(validity);
        }
        for _ in 0..count {
            column.buffers.push(self.buffer()?);
        }
        Ok(column)
    }

    pub fn dictionary(&mut self, ty: &DataType, base: Option<&Dictionary>) -> VortexResult<Dictionary> {
        let nulls = self.nulls()?;
        Ok(Dictionary {
            values: self.scalar(ty, true, nulls)?.dictionary(base.map(|d| d.values.clone())),
            has_nulls: nulls > 0 || base.is_some_and(|d| d.has_nulls),
        })
    }

    pub fn fields(&mut self, fields: &Fields, dicts: &HashMap<i64, Dictionary>) -> VortexResult<Children> {
        fields.iter().map(|f| self.field(f, dicts)).collect::<VortexResult<Vec<_>>>().map(Children::resident)
    }

    #[allow(deprecated)] // IPC dictionary IDs are part of the file schema.
    fn field(&mut self, field: &Field, dicts: &HashMap<i64, Dictionary>) -> VortexResult<Arc<Plan>> {
        let dtype = self.session.arrow().from_arrow_field(field)?;
        let rows = self.batch.length() as u64;
        let nulls = self.nulls()?;
        let mut exact = true;
        let plan = match field.data_type() {
            DataType::Struct(fields) => {
                let bitmap = self.buffer()?;
                let validity = if nulls == 0 { None } else {
                    vortex_ensure!(bitmap.is_some(), "missing struct validity");
                    let mut column = self.column(DataType::Boolean, false);
                    column.buffers.push(bitmap);
                    Some(Arc::new(Plan::leaf(rows, DType::Bool(Nullability::NonNullable), column.leaf())))
                };
                Plan::structure(rows, dtype.clone(), self.fields(fields, dicts)?, validity, None)
            }
            ty => {
                let column = if let DataType::Dictionary(key, _) = ty {
                    let dict = field.dict_id().and_then(|id| dicts.get(&id)).ok_or_else(|| vortex_err!("missing dictionary"))?;
                    exact = !dict.has_nulls || nulls == rows;
                    let mut column = self.scalar(key, field.is_nullable(), nulls)?;
                    column.dictionary = Some(dict.values.clone());
                    column
                } else {
                    self.scalar(ty, field.is_nullable(), nulls)?
                };
                Plan::leaf(rows, dtype.clone(), column.leaf())
            }
        };
        if !exact || rows == 0 {
            return Ok(Arc::new(plan));
        }
        let counts = ZoneColumns {
            min: None,
            max: None,
            null_count: Some(PrimitiveArray::from_option_iter([Some(nulls)]).into_array()),
            nan_count: None,
            max_exact: Mask::new_false(1),
        };
        let table = ZoneTable::try_new(dtype, Arc::from([rows]), counts, self.ctx)?;
        Ok(Arc::new(plan.with_evidence(Evidence::zones(Cell::ready(table)))))
    }
}
