//! A reader with no policy: it resolves the whole plan, one round trip at a time, then filters.
//! It checks the toy format, the simulator and the oracle without the real scan.

use rustc_hash::FxHashMap as HashMap;
use std::ops::Range;
use std::sync::Arc;

use parking_lot::Mutex;
use scandal::plan::RowSet;
use scandal_next::condition::{Conditions, ZoneTable};
use scandal_next::fields::Path;
use scandal_next::plan::*;
use scandal_next::scan::{Batch, Stats};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray};
use vortex_array::dtype::FieldNames;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::driver::{Act, Engine, Issued, Stepper};
use crate::table::*;

type Notify = Arc<dyn Fn() + Send + Sync>;

pub struct Naive(Arc<Inner>);

struct Inner {
    plan: Arc<Plan>,
    conditions: Conditions,
    projection: Vec<usize>,
    limit: Option<u64>,
    null_roots: Option<Vec<bool>>,
    /// Prefer finer descriptions where there is a choice.
    refine: bool,
    host: (Notify, VortexSession),
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    bytes: HashMap<Span, VortexResult<ByteBuffer>>,
    wanted: Vec<Span>,
    in_flight: Vec<Span>,
    /// By address, which the cell keeps unique.
    values: HashMap<usize, (Arc<dyn AnyCell>, Value)>,
    /// By the address of the parent, because a second call may return other cells.
    children: HashMap<(usize, usize), Value>,
    /// By their bytes, because plans may be built anew.
    opened: HashMap<Span, Opened>,
    end: Option<VortexResult<()>>,
    stats: Stats,
}

/// What a node describes. The root is no field.
#[derive(Clone, Copy)]
enum Of {
    Field(Option<usize>),
    Validity(usize),
}

/// Whole-plan contents. What is said of rows is in addresses.
#[expect(
    clippy::type_complexity,
    reason = "Keep the fixture and its expected values together."
)]
struct Found {
    /// Of the rows in `table`.
    addresses: Vec<u64>,
    /// As stored.
    table: Table,
    deleted: RowSet,
    /// First row, and the tables of every field that has one.
    zones: Vec<(u64, Vec<(usize, Arc<ZoneTable>)>)>,
    /// Rows, field and what is said to hold their values.
    values: Vec<(Range<u64>, usize, Arc<ArrayRef>)>,
    complete: bool,
}

impl Naive {
    pub fn new(
        plan: Arc<Plan>,
        conditions: Conditions,
        projection: Vec<usize>,
        limit: Option<u64>,
        null_roots: Option<Vec<bool>>,
        refine: bool,
        host: (Notify, VortexSession),
    ) -> Self {
        Self(Arc::new(Inner {
            plan,
            conditions,
            projection,
            limit,
            null_roots,
            refine,
            host,
            state: Default::default(),
        }))
    }
}

impl Inner {
    /// The rows, and where the first of them is.
    fn finish(&self, mut found: Found, ctx: &mut ExecutionCtx) -> VortexResult<Batch> {
        let rows = found.addresses.len();
        found.table.rows = rows;
        assert!(
            found.table.columns.iter().all(|c| c.len() == rows),
            "rows of every column"
        );
        let mut keep: Vec<_> = (0..rows)
            .filter(|&r| !found.deleted.contains(found.addresses[r]))
            .collect();
        for condition in self.conditions.iter() {
            let input = found.table.stored(None, &keep);
            let mask = condition.filter(&input, ctx)?;
            if !condition.is_advice() {
                check_proofs(condition, &found, &keep, &mask, ctx)?;
            }
            keep = keep
                .into_iter()
                .zip(mask.iter())
                .filter(|x| x.1)
                .map(|x| x.0)
                .collect();
        }
        keep.truncate(self.limit.map_or(usize::MAX, |l| l as usize));
        let columns = self.projection.iter().map(|&f| found.table.seen(f, &keep));
        let names: FieldNames = self.projection.iter().map(|&f| name(f)).collect();
        let array = StructArray::try_new(
            names,
            columns.collect::<Vec<_>>(),
            keep.len(),
            Validity::NonNullable,
        )?
        .into_array();
        let start = keep.first().map_or(0, |&row| found.addresses[row]);
        let rows =
            RowSet::from_indices(keep.into_iter().map(|row| found.addresses[row]).collect())?;
        Ok(Batch {
            array,
            rows,
            start,
            sequence: 0,
        })
    }
}

fn check_proofs(
    condition: &scandal_next::condition::Condition,
    found: &Found,
    rows: &[usize],
    mask: &Mask,
    ctx: &mut ExecutionCtx,
) -> VortexResult<()> {
    for (base, tables) in &found.zones {
        let paths: Vec<Path> = tables.iter().map(|(f, _)| (&path(*f)[..]).into()).collect();
        let tables: Vec<_> = paths
            .iter()
            .zip(tables)
            .map(|(path, (_, t))| (path, &**t))
            .collect();
        let proof = condition.prove(
            0..tables
                .iter()
                .filter_map(|(_, t)| t.row_ends().last().copied())
                .max()
                .unwrap_or(0),
            &tables,
            ctx,
        )?;
        for (&row, hit) in rows.iter().zip(mask.iter()) {
            let Some(row) = found.addresses[row].checked_sub(*base) else {
                continue;
            };
            assert!(
                proof.permits(row, hit),
                "row {row} decided incorrectly: {}",
                condition.expr()
            );
        }
    }
    for (span, field, array) in &found.values {
        let at = |address| found.addresses.partition_point(|row| *row < address);
        let rows_held = at(span.start)..at(span.end);
        let held = &found.table.columns[*field][rows_held.clone()];
        let entries = values(array, ctx);
        assert!(
            held.iter()
                .flatten()
                .all(|value| entries.contains(&Some(value.clone()))),
            "a value of field {field} is not in its set"
        );
        if condition
            .decided_by()
            .is_none_or(|decides| decides[..] != path(*field))
        {
            continue;
        }
        let proof = condition.prove_values(span.clone(), array, ctx)?;
        for (&row, hit) in rows
            .iter()
            .zip(mask.iter())
            .filter(|(row, _)| rows_held.contains(row))
        {
            if found.table.value(*field, row).is_some() {
                assert!(
                    proof.permits_value(found.addresses[row], hit),
                    "wrong implication on value at {row}: {}",
                    condition.expr()
                );
            }
            assert!(
                proof.permits(found.addresses[row], hit),
                "row {row} decided incorrectly by values: {}",
                condition.expr()
            );
        }
    }
    Ok(())
}

impl State {
    /// None while bytes are missing.
    fn need(&mut self, need: &Need) -> VortexResult<Option<Input>> {
        Ok(match need {
            Need::Bytes(span) => match self.bytes.get(span) {
                Some(Ok(bytes)) => Some(Input::Bytes(bytes.clone())),
                Some(Err(e)) => return Err(vortex_err!("{e}")),
                None => {
                    if !self.wanted.contains(span) && !self.in_flight.contains(span) {
                        self.wanted.push(*span);
                    }
                    None
                }
            },
            Need::Value(cell) => self.cell(cell)?.map(Input::Value),
        })
    }

    fn run<T>(
        &mut self,
        declared: &[Need],
        mut call: impl FnMut(&Inputs) -> VortexResult<Step<T>>,
    ) -> VortexResult<Option<T>> {
        let mut needs = declared.to_vec();
        loop {
            let mut inputs = vec![];
            for need in &needs {
                inputs.push(self.need(need)?);
            }
            let Some(inputs) = inputs.into_iter().collect::<Option<Vec<_>>>() else {
                return Ok(None);
            };
            match call(&Inputs(&inputs))? {
                Step::Ready(value, _) => return Ok(Some(value)),
                Step::More(more) => {
                    assert!(!more.is_empty());
                    needs.extend(more);
                }
            }
        }
    }

    fn cell(&mut self, cell: &Arc<dyn AnyCell>) -> VortexResult<Option<Value>> {
        let at = Arc::as_ptr(cell).cast::<()>() as usize;
        let known = cell
            .ready()
            .or_else(|| self.values.get(&at).map(|(_, value)| Arc::clone(value)));
        if known.is_some() {
            return Ok(known);
        }
        let value = self.run(cell.inputs(), |inputs| cell.parse(inputs))?;
        if let Some(value) = &value {
            self.values
                .insert(at, (Arc::clone(cell), Arc::clone(value)));
        }
        Ok(value)
    }

    fn typed<T: Send + Sync + 'static>(&mut self, cell: &Cell<T>) -> VortexResult<Option<Arc<T>>> {
        Ok(self
            .cell(&cell.erase())?
            .map(|v| v.downcast().expect("cell type")))
    }

    #[expect(
        clippy::map_entry,
        reason = "The reference evaluator populates its cache recursively."
    )]
    fn child<const R: bool>(
        &mut self,
        key: (usize, usize),
        get: impl FnOnce() -> VortexResult<Arc<Plan<R>>>,
    ) -> VortexResult<Arc<Plan<R>>> {
        if !self.children.contains_key(&key) {
            self.children.insert(key, get()?);
        }
        Ok(self.children[&key].clone().downcast().unwrap())
    }

    fn open(&mut self, leaf: &Leaf) -> VortexResult<Option<Opened>> {
        let span = leaf.inputs().first().and_then(|n| match n {
            Need::Bytes(s) => Some(*s),
            _ => None,
        });
        if let Some(opened) = span.and_then(|k| self.opened.get(&k)) {
            return Ok(Some(opened.clone()));
        }
        let Some(opened) = self.run(leaf.inputs(), |i| leaf.open(i))? else {
            return Ok(None);
        };
        self.stats.leaves_opened += 1;
        if let Some(span) = span {
            self.opened.insert(span, opened.clone());
        }
        Ok(Some(opened))
    }

    // Decode independent domains directly and use ordinary take, without
    // the engine's lowering, evidence or dictionary mask cache.
    fn array(
        &mut self,
        plan: &ColumnPlan,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        match plan.shape() {
            Shape::Dict { codes, values } => {
                let Some(c) = self.array(codes, ctx)? else {
                    return Ok(None);
                };
                let Some(v) = self.array(values, ctx)? else {
                    return Ok(None);
                };
                Ok(Some(
                    v.take(c)?
                        .execute::<vortex_array::Canonical>(ctx)?
                        .into_array(),
                ))
            }
            Shape::Leaf(leaf) => {
                let Some(opened) = self.open(leaf)? else {
                    return Ok(None);
                };
                let piece = Piece {
                    opened,
                    rows: 0..plan.rows(),
                    mask: Mask::new_true(plan.rows() as usize),
                };
                Ok(Some(leaf.codec().decode_erased(&[piece], ctx)?))
            }
            _ => panic!("unexpected toy dictionary child"),
        }
    }

    fn walk<const R: bool>(
        &mut self,
        plan: &Plan<R>,
        base: u64,
        of: Of,
        fine: bool,
        out: &mut Found,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        // Fields as the node sees them.
        let (dtype, above) = match of {
            Of::Field(None) => (root_dtype(), vec![]),
            Of::Field(Some(field)) => (field_dtype(field), path(field)),
            Of::Validity(field) => (column_dtype(field), vec![]),
        };
        assert_eq!(plan.dtype(), &dtype);
        let seen = |field: usize| Some((field, path(field).strip_prefix(&above[..])?.to_vec()));
        let paths: Vec<_> = (0..LEAVES)
            .filter(|_| matches!(of, Of::Field(_)))
            .filter_map(seen)
            .collect();
        if let Shape::Deletes { deleted, .. } = plan.shape() {
            assert!(
                matches!(of, Of::Field(None)),
                "deletes below a struct field"
            );
            match self.array(deleted, ctx)? {
                Some(flags) => {
                    let gone = flags
                        .execute::<BoolArray>(ctx)?
                        .to_mask_fill_null_false(ctx)?;
                    out.deleted = out.deleted.union(&RowSet::from_mask(base, gone)?);
                }
                None => out.complete = false,
            }
        }
        for evidence in plan.evidence() {
            let paths = paths.clone();
            let zones = match evidence {
                Evidence::Zones(zones) => zones,
                _ => panic!("unknown evidence"),
            };
            let mut tables = vec![];
            for (f, path) in paths {
                let Some(cell) = zones(&path) else { continue };
                assert!(
                    Arc::ptr_eq(&cell.erase(), &zones(&path).unwrap().erase()),
                    "stable cells"
                );
                match self.typed(&cell)? {
                    Some(table) => {
                        assert_eq!(table.row_ends().last().copied().unwrap_or(0), plan.rows());
                        tables.push((f, table));
                    }
                    None => out.complete = false,
                }
            }
            out.zones.push((base, tables));
        }
        if let Some(refine) = plan.refinement()
            && (fine || matches!(plan.shape(), Shape::Unopened(_)))
        {
            match self.typed(refine)? {
                Some(finer) => {
                    // Only a file above the struct level may turn out to have fewer.
                    assert!(
                        finer.rows() == plan.rows()
                            || matches!(plan.shape(), Shape::Unopened(_))
                                && matches!(of, Of::Field(None))
                                && finer.rows() < plan.rows()
                    );
                    return self.walk(&finer, base, of, fine, out, ctx);
                }
                None => {
                    out.complete = false;
                    return Ok(());
                }
            }
        }
        match plan.shape() {
            Shape::Unopened(_) | Shape::Packed(_) => unreachable!("refined above"),
            Shape::List { .. } => panic!("the simulator's plans hold no lists"),
            Shape::Deletes { child, .. } => self.walk(child, base, of, fine, out, ctx)?,
            Shape::Dict {
                codes,
                values: entries,
            } => {
                let field = match of {
                    Of::Field(Some(f)) | Of::Validity(f) => f,
                    _ => unreachable!(),
                };
                let keys = self.array(codes, ctx)?;
                let vals = self.array(entries, ctx)?;
                let (Some(keys), Some(vals)) = (keys, vals) else {
                    out.complete = false;
                    return Ok(());
                };
                let dict = values(&vals, ctx);
                assert_eq!(dict.len() as u64, entries.rows());
                let keys = keys.execute::<PrimitiveArray>(ctx)?;
                let valid = keys.validity()?.execute_mask(keys.len(), ctx)?;
                match_each_integer_ptype!(keys.ptype(), |I| {
                    out.table.columns[field].extend(
                        keys.as_slice::<I>()
                            .iter()
                            .zip(valid.iter())
                            .map(|(&k, ok)| if ok { dict[k as usize].clone() } else { None }),
                    );
                });
                if field < LEAVES {
                    out.values
                        .push((base..base + plan.rows(), field, Arc::new(vals)));
                }
            }
            Shape::Validity { child, valid, .. } => {
                let Of::Field(Some(field)) = of else {
                    panic!("a validity above no field")
                };
                assert!(field < COLUMNS && child.dtype().is_struct());
                self.walk(valid, base, Of::Validity(field), fine, out, ctx)?;
                for (i, &f) in parts(Some(field)).iter().enumerate() {
                    let below = self.child((Arc::as_ptr(child) as usize, i), || child.field(i))?;
                    assert_eq!(below.rows(), plan.rows());
                    self.walk(&below, base, Of::Field(Some(f)), fine, out, ctx)?;
                }
            }
            Shape::Struct { .. } => {
                let Of::Field(field) = of else {
                    panic!("the validity of a struct is no struct")
                };
                if field.is_none() {
                    out.addresses.extend(base..base + plan.rows());
                }
                if let Some(field) = field.filter(|field| *field < COLUMNS) {
                    out.table.columns[field].extend((0..plan.rows()).map(|_| Some(V::I(1))));
                }
                for (i, &f) in parts(field).iter().enumerate() {
                    let child =
                        self.child((std::ptr::from_ref(plan) as usize, i), || plan.field(i))?;
                    assert_eq!(child.rows(), plan.rows());
                    self.walk(&child, base, Of::Field(Some(f)), fine, out, ctx)?;
                }
            }
            Shape::Concat { row_ends, .. } => {
                let mut start = 0;
                let mut leaves = vec![];
                for (i, &end) in row_ends.iter().enumerate() {
                    let child =
                        self.child((std::ptr::from_ref(plan) as usize, i), || plan.get(i))?;
                    assert_eq!(child.rows(), end - start);
                    if let Shape::Leaf(leaf) = child.shape()
                        && child.refinement().is_none()
                    {
                        leaves.push((leaf.clone(), child.rows()));
                    } else {
                        self.leaves(&leaves, of, out, ctx)?;
                        leaves.clear();
                        self.walk(&child, base + start, of, fine, out, ctx)?;
                    }
                    start = end;
                }
                self.leaves(&leaves, of, out, ctx)?;
            }
            Shape::Leaf(leaf) => self.leaves(&[(leaf.clone(), plan.rows())], of, out, ctx)?,
        }
        Ok(())
    }

    /// One decode call for the whole run, with leaves split so that a run repeats one.
    fn leaves(
        &mut self,
        leaves: &[(Leaf, u64)],
        of: Of,
        out: &mut Found,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let Some((first, _)) = leaves.first() else {
            return Ok(());
        };
        let mut run = vec![];
        for (leaf, rows) in leaves {
            assert!(Arc::ptr_eq(leaf.codec(), first.codec()));
            let Some(opened) = self.open(leaf)? else {
                out.complete = false;
                continue;
            };
            let mid = rows / 2;
            for rows in [0..mid, mid..*rows] {
                let mask = Mask::new_true((rows.end - rows.start) as usize);
                run.push(Piece {
                    opened: opened.clone(),
                    rows,
                    mask,
                });
            }
        }
        let decoded = if out.complete {
            values(&first.codec().decode_erased(&run, ctx)?, ctx)
        } else {
            vec![]
        };
        let column = match of {
            Of::Field(field) => field
                .filter(|field| *field < LEAVES)
                .expect("leaves are fields"),
            Of::Validity(field) => field,
        };
        out.table.columns[column].extend(decoded);
        Ok(())
    }
}

impl Engine for Naive {
    fn worker(&self) -> Box<dyn Stepper> {
        Box::new(Arc::clone(&self.0))
    }
    fn cancel(&self) {
        self.0.state.lock().end = Some(Err(vortex_err!("cancelled")));
        self.0.host.0();
    }
    fn stats(&self) -> Stats {
        self.0.state.lock().stats.clone()
    }
}

impl Stepper for Arc<Inner> {
    fn step(&mut self, _: &dyn Fn() -> u64, max_reads: usize) -> VortexResult<Act> {
        let mut state = self.state.lock();
        if let Some(end) = &state.end {
            return end.clone().map(|()| Act::Done);
        }
        if max_reads > 0 && !state.wanted.is_empty() {
            let count = max_reads.min(state.wanted.len());
            let spans: Vec<_> = state.wanted.drain(..count).collect();
            state.in_flight.extend(&spans);
            return Ok(Act::Reads(
                spans
                    .into_iter()
                    .map(|span| {
                        let naive = Arc::clone(self);
                        Issued {
                            span,
                            settle: Box::new(move |_, result| naive.complete(span, result)),
                        }
                    })
                    .collect(),
            ));
        }
        if !state.in_flight.is_empty() || !state.wanted.is_empty() {
            return Ok(Act::Idle);
        }
        let table = Table {
            rows: 0,
            columns: vec![vec![]; COLUMNS],
            null_roots: self.null_roots.clone(),
        };
        let mut found = Found {
            addresses: vec![],
            table,
            deleted: RowSet::from_ranges([]),
            zones: vec![],
            values: vec![],
            complete: true,
        };
        let mut ctx = ExecutionCtx::new(self.host.1.clone());
        let result = state
            .walk(
                &self.plan,
                0,
                Of::Field(None),
                self.refine,
                &mut found,
                &mut ctx,
            )
            .and_then(|()| {
                found
                    .complete
                    .then(|| self.finish(found, &mut ctx))
                    .transpose()
            });
        let act = match result {
            Ok(None) => Act::Continue,
            Ok(Some(batch)) => {
                state.end = Some(Ok(()));
                Act::Output(batch)
            }
            Err(error) => {
                state.end = Some(Err(error));
                Act::Continue
            }
        };
        drop(state);
        self.host.0();
        Ok(act)
    }
}

impl Inner {
    fn complete(&self, span: Span, result: VortexResult<ByteBuffer>) {
        let mut state = self.state.lock();
        state.in_flight.retain(|other| *other != span);
        if result.is_ok() {
            state.stats.reads += 1;
            state.stats.bytes_read += u64::from(span.len);
        }
        state.bytes.insert(span, result);
        // Until all are here there is nothing to do.
        let is_news = state.in_flight.is_empty();
        drop(state);
        if is_news {
            self.host.0();
        }
    }
}
