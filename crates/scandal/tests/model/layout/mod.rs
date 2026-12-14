// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! A single immutable object holding every page. Leaves know only a byte
//! range, a field type and a row count. Lazy nodes read a footer to open.

mod codec;
mod nodes;

use std::collections::BTreeMap;
use std::sync::Arc;

use scandal::compile::evidence::ZoneFacts;
use scandal::compile::{ScanProgram, ZoneStats};
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
    ReadTarget,
};
use scandal::kernel::LateMaterializationMode;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanRequest};
use scandal::plan::{
    ColMask, Expression, FieldId, Plan, RowRestriction, RowSet, ShareId, ZoneBounds, and, col,
    compare_with_mode, is_null, lit, not, or,
};
use scandal::split::ResolvedDeleteSource;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar_fn::builtin::operators::{
    CompareMode, CompareOperator, FloatOrder as VxOrder,
};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{
    Case, Direction, Float, FloatOrder, Materialization, Node, Op, Output, Predicate, Value,
};
use codec::{Field, INDEX, dtype, encode, name, scalar, value};
use nodes::{FOOTER, Fields, Open, Page, Zones};

pub(super) struct Engine {
    pub scan: Arc<Scan>,
    pub io: Arc<IoScheduler>,
    pub storage: ByteBuffer,
    pub object: ObjectId,
}

struct Writer<'a> {
    case: &'a Case,
    dtype: DType,
    object: ObjectId,
    bytes: Vec<u8>,
}

impl Writer<'_> {
    fn target(&self, start: usize) -> VortexResult<ReadTarget> {
        let len =
            u32::try_from(self.bytes.len() - start).map_err(|_| vortex_err!("page too large"))?;
        Ok(ReadTarget::new(
            self.object,
            ByteRead::range(start as u64, len),
        ))
    }

    fn page<'v>(
        &mut self,
        field: Field,
        values: impl ExactSizeIterator<Item = Option<&'v Value>>,
    ) -> VortexResult<Arc<Plan>> {
        let start = self.bytes.len();
        let count = values.len();
        values.for_each(|v| encode(&mut self.bytes, v));
        Ok(Arc::new(Plan::Leaf(Arc::new(Page {
            target: self.target(start)?,
            field,
            dtype: dtype(field),
            count,
        }))))
    }

    fn field(
        &mut self,
        f: usize,
        start: usize,
        rows: usize,
        cuts: &[usize],
        dict: bool,
    ) -> VortexResult<Arc<Plan>> {
        let ordinals: Vec<_> = (start..start + rows)
            .map(|i| Some(Value::I32(i32::try_from(i).expect("bounded rows"))))
            .collect();
        let (field, values) = match f {
            0 => (None, &ordinals),
            _ => (
                Some(self.case.columns[f - 1].ty),
                &self.case.columns[f - 1].values,
            ),
        };
        let mut pages = Vec::new();
        let mut first = start;
        for end in cuts.iter().map(|c| start + c).chain([start + rows]) {
            let slice = if f == 0 {
                &values[first - start..end - start]
            } else {
                &values[first..end]
            };
            first = end;
            if !dict {
                pages.push(self.page(field, slice.iter().map(Option::as_ref))?);
                continue;
            }
            // The null, if present, lives in the dictionary alongside other values.
            let mut keys = BTreeMap::new();
            let mut unique = Vec::new();
            let codes: Vec<_> = slice
                .iter()
                .map(|v| {
                    let code = *keys.entry(v).or_insert_with(|| {
                        unique.push(v.as_ref());
                        unique.len() - 1
                    });
                    Value::I32(i32::try_from(code).expect("bounded"))
                })
                .collect();
            let codes = self.page(None, codes.iter().map(Some))?;
            let id = ShareId(self.bytes.len() as u64);
            pages.push(Arc::new(Plan::dict(
                codes,
                self.page(field, unique.into_iter())?,
                true,
                id,
            )));
        }
        match pages.as_slice() {
            [only] => Ok(Arc::clone(only)),
            _ => Plan::try_from_partitions(dtype(field), pages),
        }
    }

    fn zones(&self, start: usize, rows: usize, cuts: &[usize]) -> VortexResult<Zones> {
        let ends: Vec<_> = cuts.iter().copied().chain([rows]).collect();
        let bounds: Vec<_> = ends
            .iter()
            .scan(0, |s, &e| Some(std::mem::replace(s, e) as u64..e as u64))
            .collect();
        let bounds = ZoneBounds::Ragged(bounds.into());
        let mut facts = Vec::new();
        for (i, column) in self.case.columns.iter().enumerate() {
            let stats = ends
                .iter()
                .scan(0, |s, &e| Some(std::mem::replace(s, e)..e))
                .map(|zone| {
                    let cells = &column.values[start + zone.start..start + zone.end];
                    let nan = |v: &&Value| matches!(v, Value::F64(Float(x)) if x.is_nan());
                    let numbers = cells.iter().flatten().filter(|v| !nan(v));
                    Some(ZoneStats::from_raw_bounds(
                        numbers.clone().min().map(scalar),
                        numbers.max().map(scalar),
                        Some(cells.iter().filter(|v| v.is_none()).count() as u64),
                        Some(cells.iter().flatten().filter(nan).count() as u64),
                        true,
                        &dtype(Some(column.ty)),
                    ))
                })
                .collect();
            let input = col(name(i)).bind(&self.dtype)?;
            facts.push((
                input.clone(),
                Arc::new(ZoneFacts::column(bounds.clone(), input, stats)?),
            ));
        }
        Ok(Zones { bounds, facts })
    }

    fn rowset(rows: &[usize]) -> RowSet {
        RowSet::from_sorted_unique_indices(rows.iter().map(|&r| r as u64).collect())
    }

    fn plan(&mut self, node: &Node, start: usize) -> VortexResult<Arc<Plan>> {
        match node {
            Node::Columns { rows, cuts, dict } => {
                let fields = self.case.columns.len() + 1;
                let columns = (0..fields)
                    .map(|f| {
                        let cuts = cuts.get(f).map_or(&[][..], Vec::as_slice);
                        self.field(f, start, *rows, cuts, dict.get(f).copied().unwrap_or(false))
                    })
                    .collect::<VortexResult<_>>()?;
                Ok(Arc::new(Plan::Struct {
                    row_count: *rows as u64,
                    fields: Arc::new(Fields {
                        dtype: self.dtype.clone(),
                        columns,
                    }),
                }))
            }
            Node::Partitions(children) => {
                let mut first = start;
                let mut parts = Vec::new();
                for child in children {
                    parts.push(self.plan(child, first)?);
                    first += child.rows();
                }
                Plan::try_from_partitions(self.dtype.clone(), parts)
            }
            Node::Empty => Ok(Arc::new(Plan::Empty {
                dtype: self.dtype.clone(),
            })),
            Node::Zoned { zones, child } => {
                let zones = Arc::new(self.zones(start, child.rows(), zones)?);
                let data = self.plan(child, start)?;
                Ok(Arc::new(Plan::zoned(data, zones)))
            }
            Node::Selected {
                include,
                rows,
                child,
            } => {
                let rows = Self::rowset(rows);
                let restriction = if *include {
                    RowRestriction::Include(rows)
                } else {
                    RowRestriction::Exclude(rows)
                };
                let data = self.plan(child, start)?;
                Ok(Arc::new(Plan::Selected { data, restriction }))
            }
            Node::Deleted { rows, child } => {
                let deletes = Arc::new(ResolvedDeleteSource::new(Self::rowset(rows)));
                let data = self.plan(child, start)?;
                Ok(Arc::new(Plan::Deleted { data, deletes }))
            }
            Node::Lazy { opaque, child } => {
                let plan = self.plan(child, start)?;
                let at = self.bytes.len();
                self.bytes.extend(FOOTER);
                let target = self.target(at)?;
                Ok(Arc::new(Plan::Lazy(Arc::new(Open {
                    plan,
                    target,
                    opaque: *opaque,
                }))))
            }
        }
    }
}

impl Predicate {
    fn expression(&self, order: FloatOrder) -> Expression {
        match self {
            Self::Cmp(c, op, value) => {
                let op = match op {
                    Op::Lt => CompareOperator::Lt,
                    Op::Le => CompareOperator::Lte,
                    Op::Eq => CompareOperator::Eq,
                    Op::Ne => CompareOperator::NotEq,
                    Op::Ge => CompareOperator::Gte,
                    Op::Gt => CompareOperator::Gt,
                };
                let order = match order {
                    FloatOrder::TotalOrder => VxOrder::TotalOrder,
                    FloatOrder::ZerosEqual => VxOrder::ZerosEqual,
                    FloatOrder::Canonical => VxOrder::Canonical,
                    FloatOrder::Ieee754 => VxOrder::Ieee754,
                };
                let mode = CompareMode::new(order);
                compare_with_mode(op, mode, col(name(*c)), lit(scalar(value)))
            }
            Self::IsNull(c) => is_null(col(name(*c))),
            Self::And(a, b) => and(a.expression(order), b.expression(order)),
            Self::Or(a, b) => or(a.expression(order), b.expression(order)),
            Self::Not(a) => not(a.expression(order)),
        }
    }
}

fn output_dtype(c: &Case) -> DType {
    let ordinal = c.ordinal.then(|| ("id".to_owned(), INDEX));
    let columns = c
        .projection
        .iter()
        .map(|&i| (name(i), dtype(Some(c.columns[i].ty))));
    let (names, types): (Vec<_>, Vec<_>) = ordinal.into_iter().chain(columns).unzip();
    DType::struct_(names.into_iter().zip(types), Nullability::NonNullable)
}

pub(super) fn build(c: &Case) -> VortexResult<Engine> {
    let io = Arc::new(IoScheduler::new(IoLimits::new(0, c.reads), None));
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("memory://generated"),
        c.reads,
        (c.merge > 0).then(|| CoalesceConfig::new(0, c.merge as u64)),
        None,
    ));
    let fields = [("id".to_owned(), INDEX)].into_iter().chain(
        c.columns
            .iter()
            .enumerate()
            .map(|(i, col)| (name(i), dtype(Some(col.ty)))),
    );
    let dtype = DType::struct_(fields, Nullability::NonNullable);
    let mut writer = Writer {
        case: c,
        dtype: dtype.clone(),
        object,
        bytes: Vec::new(),
    };
    let root = writer.plan(&c.plan, 0)?;
    let predicate = c.predicate.expression(c.float_order).bind(&dtype)?;
    let mask = c.ordinal.then_some(FieldId(0)).into_iter();
    let mask = mask
        .chain(c.projection.iter().map(|&i| FieldId(i + 1)))
        .collect::<Vec<_>>();
    let program = ScanProgram::compile(&dtype, Some(predicate), ColMask::from_indices(mask))?;
    let expected = output_dtype(c);
    let actual = program.expected_output_dtype();
    if actual.as_ref() != Some(&expected) {
        vortex_bail!("compiled schema {actual:?}, expected {expected}");
    }
    let order = match c.direction {
        Direction::Forward => ScanOrder::RowOrdered,
        Direction::Reverse => ScanOrder::Reverse,
        Direction::Unordered => ScanOrder::Unordered,
    };
    let mode = match c.materialization {
        Materialization::Adaptive => LateMaterializationMode::Adaptive,
        Materialization::Eager => LateMaterializationMode::AlwaysFuseSingleRtt,
        Materialization::Late => LateMaterializationMode::AlwaysLate,
    };
    let mut builder = Scan::builder_with_scheduler(
        root,
        ScanRequest::from(Arc::new(program)),
        Arc::clone(&io),
        order,
    )?
    .with_options(
        ScanOptions::new()
            .with_expected_workers(c.workers)
            .with_late_materialization_mode(mode),
    );
    if let Some(limit) = c.limit {
        builder = builder.with_row_limit(limit as u64);
    }
    Ok(Engine {
        scan: Arc::new(builder.start()),
        io,
        storage: ByteBuffer::from(writer.bytes),
        object,
    })
}

pub(super) fn decode(
    batch: ArrayRef,
    c: &Case,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<Output>> {
    let expected = output_dtype(c);
    if batch.dtype() != &expected {
        vortex_bail!("batch schema {}, expected {expected}", batch.dtype());
    }
    let len = batch.len();
    let fields = batch.execute::<StructArray>(ctx)?;
    let columns: Vec<_> = (0..fields.struct_fields().nfields())
        .map(|i| fields.unmasked_field(i).clone())
        .collect();
    let mut output = Vec::with_capacity(len);
    for row in 0..len {
        let mut values = columns
            .iter()
            .map(|a| a.execute_scalar(row, ctx).map(|s| value(&s)))
            .collect::<VortexResult<Vec<_>>>()?;
        let ordinal = match c.ordinal.then(|| values.remove(0)) {
            Some(Some(Value::I32(x))) => Some(x as u32),
            None => None,
            Some(other) => vortex_bail!("ordinal {other:?}"),
        };
        output.push(Output { ordinal, values });
    }
    Ok(output)
}
