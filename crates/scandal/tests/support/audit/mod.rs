//! Eager interpreter for reader tests. No query, pruning or execution shell.

use std::sync::Arc;

use crate::kernel::RowSet;
use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{
    BoolArray, ChunkedArray, ListArray, ListViewArray, MaskedArray, StructArray,
};
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::plan::{AnyCell, Cell, Input, Inputs, Need, Piece, Plan, Retained, Shape, Step, Value};

#[cfg(test)]
mod tests;
mod tracking;
mod zones;
pub use tracking::Tracking;

/// Check a plan over revision-bound objects. Returns all visible rows for
/// comparison with an independent reader, in physical order without gaps.
pub fn audit(
    plan: &Plan,
    objects: &[(u32, &[u8])],
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    Audit::new(objects, session).table(plan)
}

/// Include the opening recipe for a single file at object zero.
pub fn file(
    open: Cell<Arc<Plan>>,
    bytes: &[u8],
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    let objects = [(0, bytes)];
    let mut audit = Audit::new(&objects, session);
    let plan = audit.get(&open)?;
    audit.table(&plan)
}

type AuditedCell = (Arc<dyn AnyCell>, Value, Vec<Need>);

struct Audit<'a> {
    objects: &'a [(u32, &'a [u8])],
    ctx: ExecutionCtx,
    // Retain the allocation as long as its address is a key.
    cells: FxHashMap<*const (), AuditedCell>,
    opening: FxHashSet<*const ()>,
    ancestors: FxHashSet<*const ()>,
}

struct Rows {
    array: ArrayRef,
    addresses: Vec<u64>,
    deleted: RowSet,
}

impl Rows {
    fn dense(array: ArrayRef) -> Self {
        Self {
            addresses: (0..array.len() as u64).collect(),
            array,
            deleted: RowSet::default(),
        }
    }

    fn compare(&self, other: &Self, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        vortex_ensure!(
            self.addresses == other.addresses,
            "refinement changed row addresses"
        );
        vortex_ensure!(
            self.deleted.to_runs_vec() == other.deleted.to_runs_vec(),
            "refinement changed deletes"
        );
        let (mut left, mut right) = (self.array.repeated_probe(), other.array.repeated_probe());
        for (i, row) in self.addresses.iter().enumerate() {
            let (a, b) = (left.execute_scalar(i, ctx)?, right.execute_scalar(i, ctx)?);
            vortex_ensure!(a == b, "refinement changed row {row} from {a:?} to {b:?}");
        }
        Ok(())
    }
}

impl<'a> Audit<'a> {
    fn new(objects: &'a [(u32, &'a [u8])], session: &VortexSession) -> Self {
        Self {
            objects,
            ctx: session.create_execution_ctx(),
            cells: FxHashMap::default(),
            opening: FxHashSet::default(),
            ancestors: FxHashSet::default(),
        }
    }

    fn table(&mut self, plan: &Plan) -> VortexResult<ArrayRef> {
        let rows = self.walk(plan)?;
        if rows.deleted.is_empty() {
            return Ok(rows.array);
        }
        rows.array.filter(Mask::from_iter(
            rows.addresses.iter().map(|&r| !rows.deleted.contains(r)),
        ))
    }

    fn bytes(&self, object: u32, offset: u64, len: usize) -> VortexResult<&[u8]> {
        self.objects
            .iter()
            .find(|(id, _)| *id == object)
            .and_then(|(_, data)| data.get(usize::try_from(offset).ok()?..)?.get(..len))
            .ok_or_else(|| vortex_err!("outside object {object} at {offset} for {len} bytes"))
    }

    fn get<T: Send + Sync + 'static>(&mut self, cell: &Cell<T>) -> VortexResult<Arc<T>> {
        Ok(self.cell(&cell.erase())?.downcast().expect("typed cell"))
    }

    fn cell(&mut self, cell: &Arc<dyn AnyCell>) -> VortexResult<Value> {
        let id = Arc::as_ptr(cell).cast();
        if let Some((_, value, _)) = self.cells.get(&id) {
            return Ok(value.clone());
        }
        vortex_ensure!(self.opening.insert(id), "cyclic cell");
        let (value, needs) = match cell.ready() {
            Some(value) => (value, vec![]),
            None => {
                let session = self.ctx.session().clone();
                self.run(cell.inputs(), |args| cell.parse_in(args, Some(&session)))?
            }
        };
        if let Some(tail) = value.downcast_ref::<Retained>() {
            vortex_ensure!(
                self.bytes(tail.object, tail.offset, tail.bytes.len())? == &tail.bytes[..],
                "retained bytes differ from object {} at {}",
                tail.object,
                tail.offset
            );
        }
        self.opening.remove(&id);
        self.cells.insert(id, (cell.clone(), value.clone(), needs));
        Ok(value)
    }

    fn input(&mut self, need: &Need) -> VortexResult<Input> {
        Ok(match need {
            Need::Value(cell) => Input::Value(self.cell(cell)?),
            Need::Bytes(s) => Input::Bytes(ByteBuffer::from(
                self.bytes(s.object, s.offset, s.len as usize)?.to_vec(),
            )),
        })
    }

    // A diamond through a shared cell names its bytes once. Distinct
    // recipes used together must not claim any of the same bytes. Check
    // each invocation independently so alternatives may overlap freely.
    fn disjoint(&self, needs: &[Need]) -> VortexResult<()> {
        let mut spans = vec![];
        let mut seen = FxHashSet::default();
        let mut pending = vec![needs];
        while let Some(inputs) = pending.pop() {
            for input in inputs {
                match input {
                    Need::Bytes(span) if span.len > 0 => spans.push(*span),
                    Need::Value(cell) => {
                        let id = Arc::as_ptr(cell).cast();
                        if seen.insert(id) {
                            pending.push(&self.cells[&id].2);
                        }
                    }
                    _ => {}
                }
            }
        }
        spans.sort_unstable();
        for pair in spans.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            vortex_ensure!(
                a.object != b.object || b.offset - a.offset >= u64::from(a.len),
                "overlapping inputs {a:?} and {b:?}"
            );
        }
        Ok(())
    }

    fn run(
        &mut self,
        needs: &[Need],
        parse: impl Fn(&Inputs) -> VortexResult<Step<Value>>,
    ) -> VortexResult<(Value, Vec<Need>)> {
        let mut needs = needs.to_vec();
        let mut args = Vec::new();
        loop {
            for need in &needs[args.len()..] {
                args.push(self.input(need)?);
            }
            self.disjoint(&needs)?;
            match parse(&Inputs(&args))? {
                Step::Ready(value, _) => {
                    return Ok((value, needs));
                }
                Step::More(more) => {
                    vortex_ensure!(!more.is_empty(), "empty continuation");
                    needs.extend(more);
                }
            }
        }
    }

    fn walk<const R: bool>(&mut self, plan: &Plan<R>) -> VortexResult<Rows> {
        self.walk_under(plan, &Validity::NonNullable)
    }

    // Carry ancestor validity along row-aligned edges. Independent domains
    // (dictionary entries, list items, and the flags themselves) start afresh.
    fn walk_under<const R: bool>(
        &mut self,
        plan: &Plan<R>,
        parents: &Validity,
    ) -> VortexResult<Rows> {
        let id = std::ptr::from_ref(plan).cast();
        vortex_ensure!(self.ancestors.insert(id), "cyclic plan");
        for held in plan.held() {
            self.cell(held)?;
        }
        let rows = self.decode(plan, parents)?;
        vortex_ensure!(
            rows.array.dtype() == plan.dtype(),
            "decoded {} for {}",
            rows.array.dtype(),
            plan.dtype()
        );
        if plan.zone_sources().next().is_some() {
            self.check_zones(plan, &rows, &rows.array, parents, &mut vec![])?;
        }
        if let Some(cell) = plan.refinement()
            && !matches!(plan.shape(), Shape::Unopened(_))
        {
            let child = plan.refined((*self.get(cell)?).clone())?;
            rows.compare(&self.walk_under(&child, parents)?, &mut self.ctx)?;
        }
        self.ancestors.remove(&id);
        Ok(rows)
    }

    fn decode<const R: bool>(&mut self, plan: &Plan<R>, parents: &Validity) -> VortexResult<Rows> {
        match plan.shape() {
            Shape::Unopened(cell) => {
                let child = plan.refined((*self.get(cell)?).clone())?;
                self.walk_under(&child, parents)
            }
            Shape::Packed(cell) => {
                let child = self.get(cell)?;
                let rows = self.walk_under(&child, parents)?;
                vortex_ensure!(
                    rows.array.len() as u64 == plan.rows(),
                    "packed column changed row count"
                );
                Ok(rows)
            }
            Shape::Dict { codes, values } => {
                let keys = self.walk_under(codes, parents)?;
                let entries = self.walk(values)?;
                let dictionary = self.get(values.entries())?;
                let codes = keys.array;
                let array = dictionary.bind(codes.clone(), &mut self.ctx)?;
                let mut actual = array.repeated_probe();
                let mut entries = entries.array.repeated_probe();
                for i in 0..codes.len() {
                    let key = codes.execute_scalar(i, &mut self.ctx)?;
                    let value = actual.execute_scalar(i, &mut self.ctx)?;
                    if key.is_null() {
                        vortex_ensure!(value.is_null(), "non-null value for null code at {i}");
                    } else {
                        let at = key.as_primitive().as_::<usize>().unwrap();
                        vortex_ensure!(
                            value == entries.execute_scalar(at, &mut self.ctx)?,
                            "wrong entry at {i}"
                        );
                    }
                }
                Ok(Rows::dense(array))
            }
            Shape::Leaf(leaf) => {
                let (opened, _) = self.run(leaf.inputs(), |args| leaf.open(args))?;
                let piece = Piece {
                    opened,
                    rows: 0..plan.rows(),
                    mask: RowSet::from_range(0..plan.rows()),
                };
                let array = leaf.codec().decode_erased(&[piece], &mut self.ctx)?;
                vortex_ensure!(
                    array.len() as u64 == plan.rows(),
                    "decoded {} rows for {}",
                    array.len(),
                    plan.rows()
                );
                let rows = Rows::dense(array.execute::<Canonical>(&mut self.ctx)?.into_array());
                Ok(rows)
            }
            Shape::Concat { row_ends, .. } => {
                let (mut arrays, mut addresses, mut deleted) = (vec![], vec![], RowSet::default());
                let mut start = 0u64;
                for (i, &end) in row_ends.iter().enumerate() {
                    let child = plan.get(i)?;
                    let valid = parents.slice(start.try_into()?..end.try_into()?)?;
                    let part = self
                        .walk_under(&child, &valid)
                        .map_err(|e| e.with_context(format!("child {i}")))?;
                    arrays.push(part.array);
                    addresses.extend(part.addresses.into_iter().map(|r| start + r));
                    deleted = deleted.union(&part.deleted.shifted_forward(start)?);
                    start = end;
                }
                vortex_ensure!(start == plan.rows(), "concat extent mismatch");
                let array = ChunkedArray::try_new(arrays, plan.dtype().clone())?.into_array();
                Ok(Rows {
                    array,
                    addresses,
                    deleted,
                })
            }
            Shape::Deletes { child, deleted } => {
                let mut rows = self.walk_under(child.as_ref(), parents)?;
                let flags = self
                    .walk(deleted.as_ref())?
                    .array
                    .execute::<BoolArray>(&mut self.ctx)?;
                let gone = RowSet::from_mask(0, flags.to_mask_fill_null_false(&mut self.ctx)?)?;
                rows.deleted = rows.deleted.union(&gone);
                Ok(rows)
            }
            Shape::Validity { child, valid } => {
                let validity = Validity::Array(self.walk(valid.as_ref())?.array);
                let nested = if child.dtype().is_struct() {
                    parents.clone().and(validity.clone())?
                } else {
                    parents.clone()
                };
                let values = self.walk_under(child, &nested)?.array;
                let array = MaskedArray::try_new(values, validity, &mut self.ctx)?.into_array();
                let rows = Rows::dense(array.execute::<Canonical>(&mut self.ctx)?.into_array());
                Ok(rows)
            }
            Shape::List {
                offsets,
                elements,
                sizes,
            } => {
                let offsets = self.walk(offsets.as_ref())?.array;
                let elements = self.walk(elements.as_ref())?.array;
                let array = match sizes {
                    Some(sizes) => {
                        let sizes = self.walk(sizes.as_ref())?.array;
                        ListViewArray::try_new(
                            elements,
                            offsets,
                            sizes,
                            Validity::NonNullable,
                            &mut self.ctx,
                        )?
                        .into_array()
                    }
                    None => {
                        ListArray::try_new(elements, offsets, Validity::NonNullable, &mut self.ctx)?
                            .into_array()
                    }
                };
                Ok(Rows::dense(
                    array.execute::<Canonical>(&mut self.ctx)?.into_array(),
                ))
            }
            Shape::Struct { .. } => {
                let DType::Struct(schema, _) = plan.dtype() else {
                    return Err(vortex_err!("expected struct"));
                };
                let mut columns = vec![];
                for i in 0..schema.names().len() {
                    let field = plan.field(i)?;
                    columns.push(
                        self.walk_under(&field, parents)
                            .map_err(|e| e.with_context(format!("field {i}")))?
                            .array,
                    );
                }
                let array = StructArray::try_new(
                    schema.names().clone(),
                    columns,
                    plan.rows().try_into()?,
                    Validity::NonNullable,
                )?;
                Ok(Rows::dense(array.into_array()))
            }
        }
    }
}
