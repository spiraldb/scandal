//! A reader with no policy: it resolves the whole plan, one round trip at a time, then filters.
//! It checks the toy format, the simulator and the oracle without the real scan.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use parking_lot::Mutex;
use scandal::plan::{FieldOrdinal, RowSet};
use scandal_next::condition::{Conditions, ZoneTable};
use scandal_next::plan::*;
use scandal_next::scan::{Batch, Progress, Read, ReadId, Stats, Wake};
use vortex_array::arrays::StructArray;
use vortex_array::dtype::FieldNames;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;

use crate::driver::Engine;
use crate::table::*;

pub struct Naive {
    plan: Arc<Plan>,
    conditions: Arc<Conditions>,
    projection: Vec<usize>,
    limit: Option<u64>,
    null_roots: Vec<bool>,
    /// Prefer finer descriptions where there is a choice.
    refine: bool,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    bytes: HashMap<Span, VortexResult<ByteBuffer>>,
    wanted: Vec<Span>,
    in_flight: HashMap<ReadId, Span>,
    next: u64,
    /// By address, which the cell keeps unique.
    values: HashMap<usize, (Arc<dyn AnyCell>, Value)>,
    /// By the address of the parent, because a second call may return other cells.
    children: HashMap<(usize, usize), Arc<Plan>>,
    /// By their bytes, because plans may be built anew.
    opened: HashMap<Span, Opened>,
    wake: Option<Arc<dyn Fn(Wake) + Send + Sync>>,
    idle: usize,
    done: bool,
    stats: Stats,
}

impl State {
    fn wake_all(&mut self) { (0..std::mem::take(&mut self.idle)).for_each(|_| self.wake.as_ref().unwrap()(Wake::Step)) }
}

/// Whole-plan contents, in root rows.
struct Found {
    columns: Vec<Column>,
    deleted: RowSet,
    /// First row, and the tables of every field that has one.
    zones: Vec<(u64, Vec<(usize, Arc<ZoneTable>)>)>,
    /// Rows, field and what is said to hold their values.
    values: Vec<(Range<usize>, usize, Arc<ArrayRef>)>,
    complete: bool,
}

impl Naive {
    pub fn new(plan: Arc<Plan>, conditions: Arc<Conditions>, projection: Vec<usize>, limit: Option<u64>, null_roots: Vec<bool>, refine: bool) -> Self {
        Self { plan, conditions, projection, limit, null_roots, refine, state: Default::default() }
    }

    fn finish(&self, mut found: Found, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let rows = self.plan.rows as usize;
        assert!(found.columns.iter().all(|c| c.len() == rows), "rows of every column");
        let mut keep: Vec<_> = (0..rows).filter(|&r| !found.deleted.contains(r as u64)).collect();
        for condition in self.conditions.iter() {
            let input = StructArray::try_new(
                FieldNames::from(NAMES),
                (0..6).map(|f| array(f, keep.iter().map(|&r| found.columns[f][r].clone()))).collect::<Vec<_>>(),
                keep.len(),
                if self.plan.dtype.is_nullable() { keep.iter().map(|&r| !self.null_roots[r]).collect() } else { Validity::NonNullable },
            )?
            .into_array();
            let mask = condition.filter(&input, ctx)?;
            if !condition.is_dynamic() {
                check_proofs(condition, &found, &keep, &mask, ctx)?;
            }
            keep = keep.into_iter().zip(mask.iter()).filter(|x| x.1).map(|x| x.0).collect();
        }
        keep.truncate(self.limit.map_or(usize::MAX, |l| l as usize));
        let columns = self.projection.iter().map(|&f| {
            let column = std::mem::take(&mut found.columns[f]);
            let out = array(f, keep.iter().map(|&r| column[r].clone().filter(|_| !self.null_roots[r])));
            found.columns[f] = column;
            out
        });
        let names: FieldNames = self.projection.iter().map(|&f| NAMES[f]).collect();
        Ok(StructArray::try_new(names, columns.collect::<Vec<_>>(), keep.len(), Validity::NonNullable)?.into_array())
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
        let tables: Vec<_> = tables.iter().map(|(f, t)| (FieldOrdinal(*f), &**t)).collect();
        let proof = condition.prove(&tables, ctx)?;
        for (&row, hit) in rows.iter().zip(mask.iter()) {
            let Some(row) = (row as u64).checked_sub(*base) else { continue };
            assert!(!(hit && proof.proven_false.contains(row)), "row {row} proven false: {}", condition.expr());
            assert!(hit || !proof.proven_true.contains(row), "row {row} proven true: {}", condition.expr());
        }
    }
    for (span, field, array) in &found.values {
        let held = &found.columns[*field][span.clone()];
        let entries = values(array, ctx);
        assert!(held.iter().flatten().all(|value| entries.contains(&Some(value.clone()))), "a value of field {field} is not in its set");
        if condition.decided_by() != Some(FieldOrdinal(*field)) {
            continue;
        }
        let not_null = held.iter().all(Option::is_some);
        for not_null in [false, not_null] {
            let proof = condition.prove_values(array, not_null, span.len() as u64, ctx)?;
            for (&row, hit) in rows.iter().zip(mask.iter()).filter(|(row, _)| span.contains(row)) {
                let at = (row - span.start) as u64;
                assert!(!(hit && proof.proven_false.contains(at)), "row {row} proven false by values: {}", condition.expr());
                assert!(hit || !proof.proven_true.contains(at), "row {row} proven true by values: {}", condition.expr());
            }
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
                    if !self.wanted.contains(span) && !self.in_flight.values().any(|s| s == span) {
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
            let Some(inputs) = inputs.into_iter().collect::<Option<Vec<_>>>() else { return Ok(None) };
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
        let known = cell.ready().or_else(|| self.values.get(&at).map(|(_, value)| Arc::clone(value)));
        if known.is_some() {
            return Ok(known);
        }
        let value = self.run(cell.inputs(), |inputs| cell.parse(inputs))?;
        if let Some(value) = &value {
            self.values.insert(at, (Arc::clone(cell), Arc::clone(value)));
        }
        Ok(value)
    }

    fn typed<T: Send + Sync + 'static>(&mut self, cell: &Cell<T>) -> VortexResult<Option<Arc<T>>> {
        Ok(self.cell(&cell.erase())?.map(|v| v.downcast().expect("cell type")))
    }

    fn child(&mut self, plan: &Plan, children: &Children, i: usize) -> VortexResult<Arc<Plan>> {
        let key = (std::ptr::from_ref(plan) as usize, i);
        if !self.children.contains_key(&key) {
            self.children.insert(key, children.get(i)?);
        }
        Ok(Arc::clone(&self.children[&key]))
    }

    fn walk(&mut self, plan: &Plan, base: u64, field: Option<usize>, fine: bool, out: &mut Found, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        assert_eq!(plan.dtype, field.map_or_else(|| nullable_root_dtype(plan.dtype.is_nullable()), field_dtype));
        if let Some(Shape::Struct { deletes: Some(cell), .. }) = &plan.shape {
            match self.typed(cell)? {
                Some(rows) => {
                    assert!(rows.bounds().is_none_or(|b| b.end <= plan.rows));
                    out.deleted = out.deleted.union(&rows.shifted_forward(base)?);
                }
                None => out.complete = false,
            }
        }
        for evidence in &plan.evidence {
            // Fields as the node sees them.
            let paths = field.map_or_else(|| (0..6).map(|f| (f, vec![FieldOrdinal(f)])).collect(), |f| vec![(f, vec![])]);
            let zones = match evidence {
                Evidence::Zones(zones) => zones,
                Evidence::Values(values) => {
                    for (f, path) in paths {
                        let Some(cell) = values(&path) else { continue };
                        assert!(Arc::ptr_eq(&cell.erase(), &values(&path).unwrap().erase()), "stable cells");
                        match self.typed(&cell)? {
                            Some(array) => out.values.push((base as usize..(base + plan.rows) as usize, f, array)),
                            None => out.complete = false,
                        }
                    }
                    continue;
                }
                _ => panic!("unknown evidence"),
            };
            let mut tables = vec![];
            for (f, path) in paths {
                let Some(cell) = zones(&path) else { continue };
                assert!(Arc::ptr_eq(&cell.erase(), &zones(&path).unwrap().erase()), "stable cells");
                match self.typed(&cell)? {
                    Some(table) => {
                        assert_eq!(table.row_ends().last().copied().unwrap_or(0), plan.rows);
                        tables.push((f, table));
                    }
                    None => out.complete = false,
                }
            }
            out.zones.push((base, tables));
        }
        if let Some(refine) = &plan.refine
            && (fine || plan.shape.is_none())
        {
            match self.typed(refine)? {
                Some(finer) => {
                    assert_eq!(finer.rows, plan.rows);
                    return self.walk(&finer, base, field, fine, out, ctx);
                }
                None => {
                    out.complete = false;
                    return Ok(());
                }
            }
        }
        match plan.shape.as_ref().expect("a shape or a refinement") {
            Shape::Struct { fields, .. } => {
                for f in 0..6 {
                    let child = self.child(plan, fields, f)?;
                    assert_eq!(child.rows, plan.rows);
                    self.walk(&child, base, Some(f), fine, out, ctx)?;
                }
            }
            Shape::Concat { row_ends, children } => {
                let mut start = 0;
                let mut leaves = vec![];
                for (i, &end) in row_ends.iter().enumerate() {
                    let child = self.child(plan, children, i)?;
                    assert_eq!(child.rows, end - start);
                    if let (Some(Shape::Leaf(leaf)), None) = (&child.shape, &child.refine) {
                        leaves.push((leaf.clone(), child.rows));
                    } else {
                        self.walk(&child, base + start, field, fine, out, ctx)?;
                    }
                    start = end;
                }
                self.leaves(&leaves, field, out, ctx)?;
            }
            Shape::Leaf(leaf) => self.leaves(&[(leaf.clone(), plan.rows)], field, out, ctx)?,
        }
        Ok(())
    }

    /// One decode call for the whole run, with leaves split so that a run repeats one.
    fn leaves(&mut self, leaves: &[(Leaf, u64)], field: Option<usize>, out: &mut Found, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let Some((first, _)) = leaves.first() else { return Ok(()) };
        let mut run = vec![];
        for (leaf, rows) in leaves {
            assert!(Arc::ptr_eq(&leaf.codec, &first.codec));
            let Need::Bytes(key) = leaf.inputs[0] else { panic!("a leaf without bytes") };
            if !self.opened.contains_key(&key) {
                let opened = self.run(&leaf.inputs, |inputs| leaf.codec.open(leaf.part, inputs))?;
                let Some(opened) = opened else {
                    out.complete = false;
                    continue;
                };
                self.stats.leaves_opened += 1;
                self.opened.insert(key, opened);
            }
            let mid = rows / 2;
            for rows in [0..mid, mid..*rows] {
                let mask = Mask::new_true((rows.end - rows.start) as usize);
                run.push(Piece { opened: Arc::clone(&self.opened[&key]), rows, mask });
            }
        }
        let decoded = if out.complete { values(&first.codec.decode(&run, ctx)?, ctx) } else { vec![] };
        out.columns[field.expect("leaves are fields")].extend(decoded);
        Ok(())
    }
}

impl Engine for Naive {
    fn step(&self, ctx: &mut ExecutionCtx) -> VortexResult<Progress> {
        let mut state = self.state.lock();
        if state.done {
            return Ok(Progress::Done);
        }
        if !state.in_flight.is_empty() || !state.wanted.is_empty() {
            state.idle += 1;
            return Ok(Progress::Idle);
        }
        let mut found = Found { columns: vec![vec![]; 6], deleted: RowSet::from_ranges([]), zones: vec![], values: vec![], complete: true };
        state.walk(&self.plan, 0, None, self.refine, &mut found, ctx)?;
        if !found.complete {
            return Ok(Progress::Continue);
        }
        let array = self.finish(found, ctx)?;
        state.done = true;
        state.wake_all();
        Ok(Progress::Batch(Batch { array, start: 0, sequence: 0 }))
    }

    fn take_reads(&self, max: usize) -> Vec<Read> {
        let mut state = self.state.lock();
        let n = max.min(state.wanted.len());
        let spans: Vec<_> = state.wanted.drain(..n).collect();
        spans
            .into_iter()
            .map(|span| {
                let id = ReadId(state.next);
                state.next += 1;
                state.in_flight.insert(id, span);
                Read { id, span }
            })
            .collect()
    }

    fn complete(&self, id: ReadId, result: VortexResult<ByteBuffer>) {
        let mut state = self.state.lock();
        let span = state.in_flight.remove(&id).expect("a read in flight");
        if result.is_ok() {
            state.stats.reads += 1;
            state.stats.bytes_read += u64::from(span.len);
        }
        state.bytes.insert(span, result);
        state.wake_all();
    }

    fn set_wake(&self, wake: Arc<dyn Fn(Wake) + Send + Sync>) {
        self.state.lock().wake = Some(wake);
    }

    fn cancel(&self) {
        let mut state = self.state.lock();
        state.done = true;
        state.wanted.clear();
        state.wake_all();
    }

    fn stats(&self) -> Stats {
        self.state.lock().stats.clone()
    }
}
