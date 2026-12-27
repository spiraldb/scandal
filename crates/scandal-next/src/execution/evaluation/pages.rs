//! What a file states of its columns, and how a page of one is made.
//! A page owns the inputs of all its nodes: values, flags and entries.
use super::*;
use crate::condition::{InclusiveUpper, Zone};
use crate::fields::all_valid;
use crate::ledger::Kind;
use crate::plan::{self, AnyCell, Cuts, Input, Inputs, Need, Piece, Plan, Step};
use rustc_hash::FxHashMap;
use scandal::plan::{AggRequest, FieldOrdinal};
use std::cell::RefCell;
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min, null_count::NullCount};
use vortex_array::arrays::{ChunkedArray, ConstantArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::{Canonical, ExecutionCtx, IntoArray};
use vortex_error::{vortex_bail, vortex_ensure, vortex_err};
use vortex_functions::is_null::IsNull;

/// Tables on the rows they describe, by column.
pub(super) type Found = Vec<(Range<u64>, Vec<(usize, Kind, Arc<dyn AnyCell>)>)>;
/// A cell that several pages use, and its value once one of them has made it.
pub(crate) type Shared = (Arc<dyn AnyCell>, Slot<plan::Value>);

type DeleteGroup = (Range<u64>, Vec<(u64, Arc<ColumnPlan>)>);

type Columns = (Vec<Column>, Vec<Range<u64>>, Found);

/// What a take can see. It collects the spans it lacks, and the take runs again when they are there.
pub(crate) struct Arrived<'a> {
    read: &'a Read<'a>,
    ctx: &'a ExecutionCtx,
    pub scope: &'a Scope,
    pub(crate) cells: RefCell<Vec<Arc<Shared>>>,
    resolving: RefCell<Vec<usize>>,
    pub missing: RefCell<Vec<Address>>,
    /// Of nodes that reach past the rows taken, so that a neighbour may need them.
    pub edges: RefCell<Vec<Address>>,
    pub edge_cells: RefCell<Vec<Arc<Shared>>>,
    /// What the nodes visited hold.
    pub held: RefCell<Vec<Arc<dyn AnyCell>>>,
}

impl<'a> Arrived<'a> {
    pub fn new(read: &'a Read<'a>, ctx: &'a ExecutionCtx, scope: &'a Scope) -> Self {
        Self {
            read,
            ctx,
            scope,
            cells: Default::default(),
            resolving: Default::default(),
            missing: Default::default(),
            edges: Default::default(),
            edge_cells: Default::default(),
            held: Default::default(),
        }
    }

    pub fn hold<const R: bool>(&self, plan: &Plan<R>) {
        self.held.borrow_mut().extend(plan.held().iter().cloned())
    }

    fn inputs(&self, scope: &Scope, needs: &[Need], args: &mut Vec<Input>) -> VortexResult<bool> {
        let mut all = true;
        for need in needs {
            let input = match need {
                Need::Bytes(span) => {
                    let addr = scope.bind(*span);
                    (self.read)(&addr)
                        .transpose()?
                        .map(Bytes)
                        .or_else(|| scope.lend(&addr))
                        .or_else(|| {
                            self.held
                                .borrow()
                                .iter()
                                .find_map(|c| {
                                    c.ready()?.downcast_ref::<plan::Retained>()?.lend(*span)
                                })
                                .map(Bytes)
                                .filter(|_| self.scope.bind(*span) == addr)
                        })
                        .map(Ok)
                        .or_else(|| scope.extend(&addr, self.read))
                        .transpose()?
                        .map(|b| b.input())
                        .or_else(|| {
                            self.missing.borrow_mut().push(addr);
                            None
                        })
                }
                Need::Value(cell) => self.resolve(scope, cell)?.map(Input::Value),
            };
            all &= input.is_some();
            args.extend(input);
        }
        Ok(all)
    }

    fn make(
        &self,
        scope: &Scope,
        needs: &[Need],
        parse: impl Fn(&Inputs) -> VortexResult<Step<plan::Value>>,
    ) -> VortexResult<Option<plan::Value>> {
        let (mut args, mut more) = (vec![], needs.to_vec());
        while self.inputs(scope, &more, &mut args)? {
            match parse(&Inputs(&args))? {
                Step::Ready(value, _) => return Ok(Some(value)),
                Step::More(next) if next.is_empty() => {
                    vortex_bail!("a parser asked for more and named nothing")
                }
                Step::More(next) => more = next,
            }
        }
        Ok(None)
    }

    pub fn value(&self, cell: &Arc<dyn AnyCell>) -> VortexResult<Option<plan::Value>> {
        self.resolve(self.scope, cell)
    }

    fn resolve(&self, scope: &Scope, cell: &Arc<dyn AnyCell>) -> VortexResult<Option<plan::Value>> {
        if let Some(value) = cell.ready() {
            return Ok(Some(value));
        }
        let (owner, shared) = scope.find(cell).unwrap_or_else(|| {
            let slot = scope.intern(cell.clone());
            self.cells.borrow_mut().push(slot.clone());
            (scope, slot)
        });
        if let Some(value) = shared.1.get() {
            return Ok(Some(value.clone()));
        }
        let key = Arc::as_ptr(cell).cast::<()>() as usize;
        vortex_ensure!(
            !self.resolving.borrow().contains(&key),
            "cyclic cell dependency"
        );
        self.resolving.borrow_mut().push(key);
        // Resolve prerequisites outside the maker lock. Even two concurrent
        // walks entering a cycle from opposite ends must be able to report it.
        let answer = (|| {
            let mut args = vec![];
            let mut needs = cell.inputs().to_vec();
            while self.inputs(owner, &needs, &mut args)? {
                let value = shared.1.try_make(|| {
                    match cell.parse_in(&Inputs(&args), Some(self.ctx.session()))? {
                        Step::Ready(value, _) => Ok(Some(value)),
                        Step::More(next) => {
                            vortex_ensure!(
                                !next.is_empty(),
                                "a parser asked for more and named nothing"
                            );
                            needs = next;
                            Ok(None)
                        }
                    }
                })?;
                if value.is_some() {
                    return Ok(value.cloned());
                }
            }
            Ok(None)
        })();
        self.resolving.borrow_mut().pop();
        answer
    }

    fn edge(
        &self,
        range: Range<u64>,
        rows: &RowSet,
        inputs: &[Need],
        whole: Option<&plan::Cell<ArrayRef>>,
    ) {
        let taken = rows.bounds().unwrap();
        if range.start < taken.start || range.end > taken.end {
            needs(
                inputs,
                self.scope,
                &mut self.edges.borrow_mut(),
                &mut vec![],
            );
            // A list can discover this leaf only after its offsets land.
            // Keep the result alive across the handoff to the adjacent page.
            if let Some(cell) = whole {
                self.edge_cells
                    .borrow_mut()
                    .push(self.scope.intern(cell.erase()));
            }
        }
    }

    pub fn plan(
        &self,
        cell: &crate::plan::Cell<Arc<ColumnPlan>>,
    ) -> VortexResult<Option<Arc<ColumnPlan>>> {
        Ok(self
            .value(&cell.erase())?
            .map(|v| v.downcast_ref::<Arc<ColumnPlan>>().unwrap().clone()))
    }

    /// The column at a path below this one, or the flags of a struct. Child zones
    /// describe the child alone. Conditions add nulls from its parents separately.
    fn reach(
        &self,
        plan: &Arc<ColumnPlan>,
        path: &[FieldOrdinal],
        dtype: &DType,
        mut zones: Option<&mut Vec<(Kind, Arc<dyn AnyCell>)>>,
    ) -> VortexResult<Option<Arc<ColumnPlan>>> {
        self.hold(plan);
        if let Some(zones) = &mut zones {
            // A miss on a whole dictionary does not price a map that can
            // also split the stream into independently skippable pages.
            let stream = match plan.shape() {
                Shape::Validity { child, .. } => child,
                _ => plan,
            };
            for (kind, cell) in plan.zone_cells(path, true) {
                if zones.iter().any(|(_, c)| Arc::ptr_eq(c, &cell)) {
                    continue;
                }
                let kind = if kind == Kind::ColumnZones
                    && stream.refinement().is_some()
                    && !matches!(stream.shape(), Shape::Unopened(_))
                {
                    Kind::Refinement
                } else {
                    kind
                };
                zones.push((kind, cell));
            }
        }
        let inner = plan.dtype().is_struct();
        match plan.shape() {
            Shape::Unopened(cell) => match self.plan(cell)? {
                Some(finer) => self.reach(&plan.refined(finer)?, path, dtype, zones),
                None => Ok(None),
            },
            Shape::Packed(cell) if inner => match self.plan(cell)? {
                Some(finer) => self.reach(&finer, path, dtype, zones),
                None => Ok(None),
            },
            // A single part speaks of all the rows too.
            Shape::Concat { row_ends, .. } if row_ends.len() == 1 => {
                self.reach(&plan.get(0)?, path, dtype, zones)
            }
            Shape::Concat { row_ends, .. } if inner => {
                let parts = (0..row_ends.len())
                    .map(|i| self.reach(&plan.get(i)?, path, dtype, None))
                    .collect::<VortexResult<Vec<_>>>()?;
                parts
                    .into_iter()
                    .collect::<Option<_>>()
                    .map(|parts| ColumnPlan::concat(dtype.clone(), parts).map(Arc::new))
                    .transpose()
            }
            Shape::Validity { valid, .. } if inner && path.is_empty() => {
                self.reach(valid, path, dtype, None)
            }
            Shape::Validity { child, .. } if inner => self.reach(child, path, dtype, zones),
            Shape::Struct { .. } => match path.split_first() {
                Some((field, rest)) => self.reach(&plan.field(field.0)?, rest, dtype, zones),
                None => Ok(Some(all_valid(plan.rows()))),
            },
            _ => Ok(Some(plan.clone())),
        }
    }

    /// The selected rows of a column. None if an input is missing.
    pub(super) fn chunk(
        &self,
        plan: &Arc<ColumnPlan>,
        base: u64,
        rows: &RowSet,
        wanted: &lists::Wanted<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if !rows.overlaps_range(base..base + plan.rows()) {
            return Ok(Some(lists::empty(plan.dtype())));
        }
        let mut parts = vec![];
        let all = self.parts(plan, base, rows, &mut parts)?;
        // Every run asks for what it lacks, even after one that has to wait.
        let arrays = parts
            .chunk_by(|(_, a), (_, b)| alike(a, b))
            .map(|run| self.run(run, rows, wanted, ctx))
            .collect::<VortexResult<Vec<_>>>()?;
        Ok(
            match arrays
                .into_iter()
                .collect::<Option<Vec<_>>>()
                .filter(|_| all)
            {
                Some(mut one) if one.len() == 1 => one.pop(),
                Some(arrays) => {
                    Some(ChunkedArray::try_new(arrays, plan.dtype().clone())?.into_array())
                }
                None => None,
            },
        )
    }

    /// The nodes that hold the selected rows, with their first rows. False if a layout is missing.
    fn parts(
        &self,
        plan: &Arc<ColumnPlan>,
        base: u64,
        rows: &RowSet,
        out: &mut Vec<(u64, Arc<ColumnPlan>)>,
    ) -> VortexResult<bool> {
        match plan.shape() {
            Shape::Packed(cell) | Shape::Unopened(cell) => {
                self.edge(
                    base..base + plan.rows(),
                    rows,
                    &[Need::Value(cell.erase())],
                    None,
                );
                match self.plan(cell)? {
                    Some(plan) => {
                        // A deferred description can bring a retained tail that
                        // also covers the selected pages.
                        self.hold(&plan);
                        self.parts(&plan, base, rows, out)
                    }
                    None => Ok(false),
                }
            }
            Shape::Concat { row_ends, .. } => {
                let bounds = rows.bounds().unwrap();
                let mut all = true;
                for i in row_ends.partition_point(|&e| base + e <= bounds.start)..row_ends.len() {
                    let start = base + if i == 0 { 0 } else { row_ends[i - 1] };
                    if start >= bounds.end {
                        break;
                    }
                    if rows.overlaps_range(start..base + row_ends[i]) {
                        all &= self.parts(&plan.get(i)?, start, rows, out)?
                    }
                }
                Ok(all)
            }
            _ => {
                out.push((base, plan.clone()));
                Ok(true)
            }
        }
    }

    /// One codec call for consecutive leaves, so what follows does not have to join their values.
    fn run(
        &self,
        run: &[(u64, Arc<ColumnPlan>)],
        rows: &RowSet,
        wanted: &lists::Wanted<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let (base, plan) = &run[0];
        Ok(match plan.shape() {
            Shape::Dict { codes, values } => {
                let codes = if matches!(codes.shape(), Shape::Leaf(_)) {
                    let codes: Vec<_> = run
                        .iter()
                        .map(|(base, plan)| {
                            (
                                *base,
                                match plan.shape() {
                                    Shape::Dict { codes, .. } => codes.clone(),
                                    _ => unreachable!(),
                                },
                            )
                        })
                        .collect();
                    self.run(&codes, rows, wanted, ctx)?
                } else {
                    self.chunk(codes, *base, rows, wanted, ctx)?
                };
                match codes.zip(
                    self.value(&values.entries().erase())?
                        .map(|v| v.downcast::<Dictionary>().unwrap()),
                ) {
                    Some((codes, dict)) => Some(dict.select(dict.checked(codes, ctx)?)?),
                    None => None,
                }
            }
            Shape::Validity { child, valid } if matches!(child.shape(), Shape::List { .. }) => {
                self.lists(child, Some(valid), *base, rows, wanted, ctx)?
            }
            Shape::Validity { child, valid } => match self
                .chunk(child, *base, rows, wanted, ctx)?
                .zip(self.chunk(valid, *base, rows, wanted, ctx)?)
            {
                Some((values, flags)) => Some(ColumnPlan::mask(values, flags, ctx)?),
                None => None,
            },
            Shape::Leaf(first) => {
                let (mut pieces, mut anywhere, mut count) = (vec![], true, 0);
                for (base, plan) in run {
                    let Shape::Leaf(leaf) = plan.shape() else {
                        unreachable!("alike")
                    };
                    let whole = leaf.codec().array_cell();
                    self.edge(*base..*base + plan.rows(), rows, leaf.inputs(), whole);
                    let opened = match whole {
                        Some(cell) => self.value(&cell.erase())?,
                        None => self.make(self.scope, leaf.inputs(), |args| leaf.open(args))?,
                    };
                    let Some(opened) = opened else { continue };
                    let mut span = *base..*base + plan.rows();
                    if leaf.cuts(Some(&opened)) == Cuts::Anywhere {
                        let b = rows.bounds().unwrap();
                        span = span.start.max(b.start)..span.end.min(b.end);
                    } else {
                        anywhere = false
                    }
                    let mask = rows.slice_to_mask(span.clone()).expect("page mask");
                    count += mask.true_count();
                    pieces.push(Piece {
                        opened,
                        rows: span.start - base..span.end - base,
                        mask,
                    });
                }
                if pieces.len() < run.len() {
                    return Ok(None);
                }
                #[cfg(feature = "counters")]
                crate::counters::codec();
                let array = first.codec().decode_erased(&pieces, ctx)?;
                vortex_ensure!(
                    array.dtype() == plan.dtype() && array.len() == count,
                    "invalid decoded page"
                );
                Some(if anywhere {
                    array
                } else {
                    array.execute::<Canonical>(ctx)?.into_array()
                })
            }
            Shape::List { .. } => self.lists(plan, None, *base, rows, wanted, ctx)?,
            Shape::Struct { .. } => self.fields(plan, *base, rows, wanted, ctx)?,
            _ => unreachable!("column parts"),
        })
    }
}

/// Whether one codec call can decode both, with the same entries.
fn alike(a: &Arc<ColumnPlan>, b: &Arc<ColumnPlan>) -> bool {
    match (a.shape(), b.shape()) {
        (Shape::Leaf(a), Shape::Leaf(b)) => Arc::ptr_eq(a.codec(), b.codec()),
        (
            Shape::Dict {
                codes: a,
                values: x,
            },
            Shape::Dict {
                codes: b,
                values: y,
            },
        ) => {
            matches!(a.shape(), Shape::Leaf(_))
                && alike(a, b)
                && Arc::ptr_eq(&x.entries().erase(), &y.entries().erase())
        }
        _ => false,
    }
}

pub(super) fn page_at(column: &Column, at: u64) -> usize {
    column.2.partition_point(|p| p.rows.end <= at)
}

/// A leaf that opens without a read and decodes any rows has no page of its own.
fn free(plan: &ColumnPlan) -> bool {
    matches!(plan.shape(),Shape::Leaf(leaf) if leaf.cuts(None)==Cuts::Anywhere && leaf.inputs().iter().all(|n|matches!(n,Need::Value(_))))
}

/// The cells of leaves that stand under several pages.
fn rows_of(plan: &ColumnPlan, cells: &mut Vec<Arc<dyn AnyCell>>) -> VortexResult<()> {
    match plan.shape() {
        Shape::Concat { row_ends, .. } => {
            for i in 0..row_ends.len() {
                rows_of(&*plan.get(i)?, cells)?
            }
        }
        Shape::Leaf(leaf) => cells.extend(leaf.inputs().iter().filter_map(|n| match n {
            Need::Value(c) => Some(c.clone()),
            Need::Bytes(_) => None,
        })),
        _ => (),
    }
    Ok(())
}

/// The ends that the values state, and those of the grid where they state none.
fn ends(plan: &ColumnPlan, grid: &[Range<u64>]) -> VortexResult<Vec<u64>> {
    Ok(match plan.shape() {
        Shape::Dict { codes: child, .. } | Shape::Validity { child, .. } => ends(child, grid)?,
        Shape::Concat { row_ends, .. } => row_ends.to_vec(),
        Shape::List { offsets, sizes, .. } => {
            let mut ends = ends(sizes.as_ref().unwrap_or(offsets), grid)?;
            for end in &mut ends {
                *end = plan.rows().min(*end)
            }
            ends.dedup();
            ends
        }
        _ if free(plan) && !grid.is_empty() => grid.iter().map(|r| r.end).collect(),
        _ => vec![plan.rows()],
    })
}

/// Every node of rows with its place.
fn visit(
    plan: &Arc<Plan>,
    start: u64,
    at: &Arrived<'_>,
    data_needed: bool,
    nodes: &mut Vec<(u64, Arc<Plan>)>,
) -> VortexResult<bool> {
    if let Shape::Unopened(cell) = plan.shape() {
        if !data_needed {
            return Ok(true);
        }
        let Some(value) = at.value(&cell.erase())? else {
            return Ok(false);
        };
        let refined = plan.refined(value.downcast_ref::<Arc<Plan>>().unwrap().clone())?;
        vortex_ensure!(
            refined.rows() == plan.rows(),
            "exact unopened refinement changed row count"
        );
        return visit(&refined, start, at, data_needed, nodes);
    }
    nodes.push((start, plan.clone()));
    match plan.shape() {
        Shape::Struct { .. } => Ok(true),
        Shape::Deletes { child, .. } => visit(child, start, at, data_needed, nodes),
        Shape::Concat { row_ends, .. } => {
            let mut all = true;
            for (i, end) in row_ends.iter().enumerate() {
                let child = plan.get(i)?;
                all &= visit(&child, start + end - child.rows(), at, data_needed, nodes)?;
            }
            Ok(all)
        }
        _ => vortex_bail!("unsupported scan input: {plan:?} below a file"),
    }
}

// Integer storage, including dates and timestamps. The encoding is
// injective here. A scheduling prefix is not enough to prove a tie.
fn exact_rank(dtype: &DType) -> bool {
    dtype.is_int()
        || dtype
            .as_extension_opt()
            .is_some_and(|ext| ext.storage_dtype().is_int())
}

pub(in crate::execution) fn extrema(
    query: &crate::query::BoundQuery,
    limit: u64,
) -> Vec<ArcSwapOption<Scalar>> {
    let Some(Output::Aggregate { keys, requests }) = query.aggregate() else {
        return vec![];
    };
    if !keys.is_empty()
        || !query.conditions.is_empty()
        || query.rows.is_some()
        || limit != u64::MAX
        || !requests.iter().any(|r| {
            r.top_field_ordinal().is_some()
                && exact_rank(&r.input_dtype())
                && (r.func().is::<Max>() || r.func().is::<Min>())
        })
    {
        return vec![];
    }
    requests.iter().map(|_| ArcSwapOption::empty()).collect()
}

impl Program {
    /// Only share a partial that came from rows already in the final reduction.
    /// The choice of seat and the order of publication can only affect pruning.
    pub(super) fn publish_extrema(&self, acc: &AccumulatorSet) {
        if self.extrema.is_empty() {
            return;
        }
        let Some(Output::Aggregate { requests, .. }) = self.query.aggregate() else {
            return;
        };
        let Ok(partials) = acc.export_partials() else {
            return;
        };
        for ((slot, req), partial) in self.extrema.iter().zip(requests).zip(partials) {
            let Some(value) = partial.filter(|v| exact_rank(v.dtype()) && !v.is_null()) else {
                continue;
            };
            let max = req.func().is::<Max>();
            if !max && !req.func().is::<Min>() {
                continue;
            }
            let value = Arc::new(value);
            slot.rcu(|old| match old {
                Some(v) if if max { v >= &value } else { v <= &value } => old.clone(),
                _ => Some(value.clone()),
            });
        }
    }

    /// If only MIN or only MAX consumes a column, repeating the winning value
    /// leaves the state unchanged. All rows must contribute. An attained bound
    /// wins even against inexact bounds that cannot improve it.
    fn extremum(&self, col: usize, plan: &ColumnPlan) -> Option<Arc<ColumnPlan>> {
        let Some(Output::Aggregate { keys, requests }) = self.query.aggregate() else {
            return None;
        };
        if !keys.is_empty()
            || !self.query.conditions.is_empty()
            || self.query.rows.is_some()
            || self.limit != u64::MAX
            || !plan.dtype().is_int()
            || self.query.measures.len() != requests.len()
        {
            return None;
        }
        let mut uses = self
            .query
            .measures
            .iter()
            .zip(requests)
            .enumerate()
            .filter(|(_, (input, _))| input.columns.contains(&col));
        let (index, (_, req)) = uses.next()?;
        if uses.next().is_some() || req.top_field_ordinal().is_none() {
            return None;
        }
        let max = req.func().is::<Max>();
        if !max && !req.func().is::<Min>() {
            return None;
        }
        let mut ctx = self.ctx.clone();
        let table = plan
            .zone_cells(&[], false)
            .find_map(|(_, c)| c.ready()?.downcast::<ZoneTable>().ok())?;
        if !table.covers(plan.rows()) || !table.dtype().eq_ignore_nullability(plan.dtype()) {
            return None;
        }
        let value = self.winning_extremum(index, req, &table, &mut ctx)?;
        Some(Arc::new(ColumnPlan::constant(
            plan.rows(),
            value.cast(plan.dtype()).ok()?,
        )))
    }

    /// A bound need not itself be attained when a contributing row
    /// matches or beats it. MIN and MAX have independent witnesses.
    pub(super) fn winning_extremum(
        &self,
        index: usize,
        req: &AggRequest,
        table: &ZoneTable,
        ctx: &mut ExecutionCtx,
    ) -> Option<Scalar> {
        let slot = self.extrema.get(index)?;
        let max = req.func().is::<Max>();
        if !(max || req.func().is::<Min>()) || !exact_rank(table.dtype()) {
            return None;
        }
        let rank = |value: &Scalar| {
            let key = crate::execution::rank::encode(value)?;
            Some(if max { key } else { !key })
        };
        let mut required = None;
        let mut witnessed = None;
        for i in 0..table.row_ends().len() {
            let zone = table.claim(i, ctx).ok()?;
            let rows = table.zone_len(i);
            if rows == 0 || zone.null_count == Some(rows) {
                continue;
            }
            let constant = zone.constant(rows).is_some();
            let (value, exact) = if max {
                (zone.upper?.0, zone.max_exact)
            } else {
                (zone.min?, zone.min_exact)
            };
            let key = rank(&value)?;
            required = required.max(Some(key));
            if (exact || constant) && witnessed.as_ref().is_none_or(|(best, _)| key > *best) {
                witnessed = Some((key, value));
            }
        }
        let required = required?;
        if let Some((key, value)) = witnessed {
            let value = Arc::new(value.into_nullable());
            slot.rcu(|old| match old {
                Some(v) if rank(v) >= Some(key) => old.clone(),
                _ => Some(value.clone()),
            });
        }
        let best = slot.load_full()?;
        (rank(&best)? >= required).then(|| (*best).clone())
    }

    /// Keep a shared column intact if any consumer needs its values. In
    /// particular, a floating count can distinguish NaNs from other values.
    fn only_validity(&self, i: usize) -> bool {
        let field = &self.query.columns[i];
        if i < self.query.projected {
            let Some(Output::Aggregate { keys, requests }) = self.query.aggregate() else {
                return false;
            };
            if !keys.is_empty()
                || !requests.iter().all(|req| {
                    if req.is_row_count() {
                        return true;
                    }
                    let Some(top) = req.top_field_ordinal() else {
                        return false;
                    };
                    field.path.first() != Some(&top)
                        || req.func().is::<NullCount>()
                        || req.func().is::<Count>() && !req.input_dtype().is_float()
                })
            {
                return false;
            }
        }
        self.query
            .conditions
            .iter()
            .filter(|c| c.input.columns.contains(&i))
            .all(|c| {
                let expr = c.expr();
                (expr.is::<IsNull>() || expr.is::<IsNotNull>()) && field.matches(expr.child(0))
            })
    }

    /// None if a layout is still missing. No stretch if what is at hand excludes every row.
    pub(super) fn columns_of(
        &self,
        plan: &Arc<Plan>,
        at: &Arrived<'_>,
        counts: &scheduler::records::Records,
        tables: &mut scheduler::plan::Tables,
    ) -> VortexResult<Option<Columns>> {
        let fields = &self.query.columns;
        let data = fields.len() - self.query.deletes as usize;
        let tested = |i| {
            self.query
                .conditions
                .iter()
                .any(|c| c.input.columns.contains(&i))
        };
        let row_count_ready = self.query.projected == 0
            && self.order.is_none()
            && matches!(
                self.query.aggregate(),
                Some(Output::Aggregate { keys, requests })
                    if keys.is_empty() && requests.iter().all(AggRequest::is_row_count)
            )
            && tables.accepts_non_deleted(self, plan.rows());
        let mut nodes = vec![];
        let complete = visit(
            plan,
            0,
            at,
            !row_count_ready && (data > 0 || self.order.is_some()),
            &mut nodes,
        )?;
        for (_, node) in &nodes {
            at.hold(node)
        }
        vortex_ensure!(
            nodes.len() <= 1
                || nodes[1..]
                    .iter()
                    .all(|(_, n)| n.objects().is_empty() || n.objects() == plan.objects()),
            "unsupported scan input: objects listed below a file"
        );
        let mut parts = vec![vec![]; fields.len()];
        let mut found: Found = vec![];
        for (start, node) in &nodes {
            for evidence in node.evidence() {
                if let crate::plan::Evidence::Sorted(keys) = evidence
                    && let Some(key) = keys.first()
                {
                    tables.declare(self, *start..start + node.rows(), *key);
                }
            }
            let mut cells = vec![];
            // Columns below one field share the cells of a single visit.
            let mut tops = FxHashMap::<usize, Arc<ColumnPlan>>::default();
            for (i, field) in fields[..data].iter().enumerate() {
                let mut zones: Vec<_> = node.zone_cells(&field.path, true).collect();
                if matches!(node.shape(), Shape::Struct { .. }) {
                    if row_count_ready {
                        parts[i].push(Some(ColumnPlan::resident(
                            ConstantArray::new(
                                Scalar::default_value(field.column_dtype()),
                                node.rows() as usize,
                            )
                            .into_array(),
                        )));
                    } else {
                        let (top, rest) = field.path.split_first().expect("column of the root");
                        if let std::collections::hash_map::Entry::Vacant(slot) = tops.entry(top.0) {
                            slot.insert(node.field(top.0)?);
                        }
                        let plan = &tops[&top.0];
                        // Preserve the bound input type while supplying just the mask.
                        // Struct validity already has its own column in the input.
                        let placeholder = |dtype: &DType| {
                            ColumnPlan::resident(
                                ConstantArray::new(
                                    Scalar::default_value(dtype),
                                    node.rows() as usize,
                                )
                                .into_array(),
                            )
                        };
                        let part = if rest.is_empty()
                            && let Some(answer) = self.extremum(i, plan)
                        {
                            at.reach(&answer, rest, field.column_dtype(), Some(&mut zones))?
                        } else if rest.is_empty()
                            && !tested(i)
                            && let Shape::List {
                                offsets,
                                elements,
                                sizes,
                            } = plan.shape()
                            && let Shape::Dict { codes, values } = elements.shape()
                            && !values.dtype().is_nullable()
                            && values.rows() != u64::MAX
                            && let Some((_, Output::Project(expr))) = &self.query.projection
                            && field.element_nulls_only(expr)
                        {
                            // Null codes are the only source of nulls. Keep the domain
                            // length for checking codes, without opening its values.
                            let entries = ColumnPlan::resident(
                                ConstantArray::new(
                                    Scalar::default_value(values.dtype()),
                                    values.rows() as usize,
                                )
                                .into_array(),
                            );
                            let elements = Arc::new(ColumnPlan::dict(codes.clone(), entries)?);
                            Some(Arc::new(ColumnPlan::list(
                                plan.dtype().clone(),
                                offsets.clone(),
                                elements,
                                sizes.clone(),
                            )?))
                        } else if !rest.is_empty() && !tested(i) && self.only_validity(i) {
                            Some(placeholder(field.column_dtype()))
                        } else if rest.is_empty()
                            && !field.dtype.is_struct()
                            && self.only_validity(i)
                            && let Shape::Validity { child, valid } = plan.shape()
                        {
                            // Keep evidence on the nullable column when only its mask will be read.
                            at.hold(plan);
                            zones.extend(plan.zone_cells(rest, true));
                            Some(Arc::new(ColumnPlan::nullable(
                                placeholder(child.dtype()),
                                valid.clone(),
                            )?))
                        } else if rest.is_empty()
                            && !tested(i)
                            && !self.query.conditions.is_empty()
                            && !plan.dtype().is_struct()
                            && matches!(plan.shape(), Shape::Unopened(_))
                        {
                            // The layout can require the entire payload. Only selected
                            // rows need it. Decode resolves it like any packed page.
                            at.hold(plan);
                            zones.extend(plan.zone_cells(rest, true));
                            Some(plan.clone())
                        } else {
                            at.reach(plan, rest, field.column_dtype(), Some(&mut zones))?
                        };
                        parts[i].push(part);
                    }
                }
                let membership = || {
                    self.query
                        .conditions
                        .iter()
                        .any(|c| c.input.columns.contains(&i) && c.membership().is_some())
                };
                cells.extend(
                    zones
                        .into_iter()
                        .filter(|(kind, _)| *kind != Kind::Membership || membership())
                        .map(|(kind, cell)| (i, kind, cell)),
                );
            }
            if !cells.is_empty() {
                found.push((*start..start + node.rows(), cells))
            }
        }
        if self.query.deletes {
            self.deleted(&nodes, plan.rows(), at, &mut parts[data], &mut found)?
        }
        let missing = at.missing.take();
        if !complete || !missing.is_empty() {
            for (_, cells) in &mut found {
                cells.retain(|(i, ..)| tested(*i))
            }
            if self
                .zone_inputs(plan.rows(), found, at, true, tables)?
                .is_none()
            {
                at.missing.take();
                at.cells.take();
                at.held.take();
                return Ok(Some(Default::default()));
            }
            if !missing.is_empty() {
                at.missing.replace(missing);
            }
            return Ok(None);
        }
        let plans = parts
            .into_iter()
            .zip(fields)
            .map(|(parts, field)| {
                let mut parts = parts
                    .into_iter()
                    .collect::<Option<Vec<_>>>()
                    .expect("nothing is missing");
                Ok(if parts.is_empty() {
                    ColumnPlan::resident(
                        ConstantArray::new(
                            Scalar::default_value(field.column_dtype()),
                            plan.rows() as usize,
                        )
                        .into_array(),
                    )
                } else if parts.len() == 1 {
                    parts.pop().unwrap()
                } else {
                    Arc::new(ColumnPlan::concat(field.column_dtype().clone(), parts)?)
                })
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let bound = plans[..data].iter().any(|p| !free(p));
        let own = plans
            .iter()
            .enumerate()
            .map(|(i, p)| Ok((!bound || i < data && !free(p)).then_some(ends(p, &[])?)))
            .collect::<VortexResult<Vec<_>>>()?;
        let strips = self.stretches(&own, plan.rows());
        let cols = plans
            .into_iter()
            .zip(own)
            .enumerate()
            .map(|(i, (col, own))| {
                let field = &fields[i];
                let mut start = 0;
                // Every page of these opens the same leaf.
                if let Shape::Dict { values, .. } = col.shape() {
                    at.held.borrow_mut().push(values.entries().erase());
                }
                if own.is_none() {
                    rows_of(&col, &mut at.held.borrow_mut())?
                }
                let ends = match own {
                    Some(ends) => ends,
                    None => ends(&col, &strips)?,
                };
                let pages: Arc<[Page]> = ends
                    .into_iter()
                    .map(|end| Slot::new(std::mem::replace(&mut start, end)..end))
                    .collect();
                // A resident zone can supply an entire page before any
                // subscribers exist. Never buy evidence to synthesize values.
                for (range, _, cell) in found
                    .iter()
                    .flat_map(|(range, cells)| {
                        cells
                            .iter()
                            .filter(|(_, kind, _)| *kind != Kind::Membership)
                            .map(move |(j, _, cell)| (range, j, cell))
                    })
                    .filter(|(_, j, _)| **j == i)
                {
                    let mut spans = vec![];
                    needs(cell.inputs(), at.scope, &mut spans, &mut vec![]);
                    if !spans.is_empty()
                        || field.dtype.is_struct()
                        || *range != (0..plan.rows()) && cell.ready().is_none()
                    {
                        continue;
                    }
                    let Some(table) = self.table(cell, at) else {
                        // A speculative lookup must not add a second wave to the layout.
                        at.missing.take();
                        continue;
                    };
                    if !table.dtype().eq_ignore_nullability(&field.dtype) {
                        continue;
                    }
                    let mut ctx = self.ctx.clone();
                    let mut start = range.start;
                    for (i, &end) in table.row_ends().iter().enumerate() {
                        let end = range.start + end;
                        let begin = std::mem::replace(&mut start, end);
                        let first = pages.partition_point(|p| p.rows.start < begin);
                        let mut covered = pages[first..]
                            .iter()
                            .take_while(|p| p.rows.end <= end)
                            .filter(|p| p.get().is_none())
                            .peekable();
                        if covered.peek().is_none() {
                            continue;
                        }
                        let Ok(zone) = table.claim(i, &mut ctx) else {
                            continue;
                        };
                        let Some(value) = zone.key(&field.dtype, end - begin) else {
                            continue;
                        };
                        for page in covered {
                            let rows = RowSet::from_range(page.rows.clone());
                            let array =
                                ConstantArray::new(value.clone(), rows.len() as usize).into_array();
                            page.land(decoded(rows, array), |_| unreachable!());
                        }
                    }
                }
                Ok((i, col, pages, counts.column(i)))
            })
            .collect::<VortexResult<_>>()?;
        for (_, cells) in &mut found {
            cells.retain(|(i,..)|tested(*i) || self.query.uses_zone(*i) ||
                matches!(self.query.aggregate(),Some(Output::Aggregate {keys,requests}) if !keys.is_empty()
                    && requests.iter().any(|r|r.top_field_ordinal().is_some_and(|f|*fields[*i].path==[f]))));
        }
        Ok(Some((cols, strips, found)))
    }

    /// The flags of all the delete nodes as one column. Where there is no node a zone says that nothing is
    /// gone. A node below another adds to its flags, whose own zones no longer speak for both.
    fn deleted(
        &self,
        nodes: &[(u64, Arc<Plan>)],
        rows: u64,
        at: &Arrived<'_>,
        parts: &mut Vec<Option<Arc<ColumnPlan>>>,
        found: &mut Found,
    ) -> VortexResult<()> {
        let bool = DType::Bool(Nullability::NonNullable);
        let index = self.query.columns.len() - 1;
        let mut tops: Vec<DeleteGroup> = vec![];
        for (start, node) in nodes {
            let Shape::Deletes { deleted, .. } = node.shape() else {
                continue;
            };
            match tops.last_mut() {
                Some((top, all)) if *start < top.end => {
                    all.push((start - top.start, deleted.clone()))
                }
                _ => tops.push((*start..start + node.rows(), vec![(0, deleted.clone())])),
            }
        }
        let mut through = 0;
        for (range, mut all) in tops.into_iter().chain([(rows..rows, vec![])]) {
            if through < range.start {
                let none = Zone {
                    min: Some(false.into()),
                    min_exact: true,
                    max_exact: true,
                    upper: Some(InclusiveUpper(false.into())),
                    null_count: Some(0),
                    sum: Some(0u64.into()),
                    ..Default::default()
                };
                let table = ZoneTable::from_zones(
                    bool.clone(),
                    [range.start - through].into(),
                    &[none],
                    &mut self.ctx.clone(),
                )?;
                found.push((
                    through..range.start,
                    vec![(
                        index,
                        Kind::ColumnZones,
                        crate::plan::Cell::ready(table).erase(),
                    )],
                ));
                parts.push(Some(Arc::new(ColumnPlan::flags(
                    range.start - through,
                    crate::plan::Cell::ready(RowSet::empty()),
                ))));
            }
            through = range.end;
            if all.len() > 1 {
                parts.push(Some(Arc::new(ColumnPlan::any_flag(
                    range.end - range.start,
                    all,
                )?)))
            } else if let Some((_, flags)) = all.pop() {
                let mut zones = vec![];
                parts.push(at.reach(&flags, &[], &bool, Some(&mut zones))?);
                found.push((
                    range,
                    zones
                        .into_iter()
                        .map(|(kind, cell)| (index, kind, cell))
                        .collect(),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn table(
        &self,
        cell: &Arc<dyn AnyCell>,
        at: &Arrived<'_>,
    ) -> Option<Arc<ZoneTable>> {
        at.value(cell).ok()??.downcast().ok()
    }

    pub(super) fn decode_page(
        &self,
        index: usize,
        base: u64,
        plan: &Arc<ColumnPlan>,
        selected: RowSet,
        at: &Arrived<'_>,
    ) -> VortexResult<Option<Decoded>> {
        let mut ctx = self.ctx.clone();
        let mut wanted = self.query.wanted(index, self.limit);
        let membership = self.membership.as_ref().filter(|_| index == 0);
        wanted.membership = membership.filter(|_| matches!(plan.shape(), Shape::List { .. }));
        let mut array = at.chunk(plan, base, &selected, &wanted, &mut ctx)?;
        if let Some(test) = membership
            && wanted.membership.is_none()
        {
            array = array
                .map(|a| test.whole(&self.query, a, &mut ctx))
                .transpose()?;
        }
        Ok(array.map(|array| decoded(selected, array)))
    }
}

pub(super) fn needs(
    inputs: &[Need],
    scope: &Scope,
    spans: &mut Vec<Address>,
    cells: &mut Vec<Arc<dyn AnyCell>>,
) {
    for input in inputs {
        match input {
            Need::Bytes(span) => spans.push(scope.bind(*span)),
            Need::Value(cell)
                if cell.ready().is_none() && !cells.iter().any(|c| Arc::ptr_eq(c, cell)) =>
            {
                cells.push(cell.clone());
                // A value at hand asks for nothing more.
                match scope.find(cell) {
                    Some((_, s)) if s.1.get().is_some() => (),
                    Some((owner, _)) => needs(cell.inputs(), owner, spans, cells),
                    None => needs(cell.inputs(), scope, spans, cells),
                }
            }
            Need::Value(_) => (),
        }
    }
}

/// The nodes under a page, in the coordinates of the column. A lazy child is visited here only, and
/// the later decode uses the same description.
pub(super) fn page_inputs(
    plan: &Arc<ColumnPlan>,
    rows: &RowSet,
    scope: &Scope,
    spans: &mut Vec<Address>,
    cells: &mut Vec<Arc<dyn AnyCell>>,
) -> VortexResult<Arc<ColumnPlan>> {
    let own = |cell: Arc<dyn AnyCell>, spans: &mut Vec<Address>, cells: &mut Vec<_>| {
        needs(&[Need::Value(cell)], scope, spans, cells)
    };
    Ok(match plan.shape() {
        Shape::Concat { row_ends, .. } => {
            let bounds = rows.bounds().unwrap();
            let first = row_ends.partition_point(|&e| e <= bounds.start);
            let mut parts = vec![];
            for i in first..row_ends.len() {
                let start = if i == 0 { 0 } else { row_ends[i - 1] };
                if start >= bounds.end {
                    break;
                }
                let local = rows.intersect(&RowSet::from_range(start..row_ends[i]));
                if !local.is_empty() {
                    let child = page_inputs(
                        &plan.get(i)?,
                        &local.shifted_back(start),
                        scope,
                        spans,
                        cells,
                    )?;
                    parts.push((i, child));
                }
            }
            Arc::new(ColumnPlan::lazy(
                plan.dtype().clone(),
                row_ends.clone(),
                move |i| {
                    let j = parts
                        .binary_search_by_key(&i, |p| p.0)
                        .expect("selection only shrinks");
                    Ok(parts[j].1.clone())
                },
            )?)
        }
        Shape::Dict { codes, values } => {
            let codes = page_inputs(codes, rows, scope, spans, cells)?;
            own(values.entries().erase(), spans, cells);
            Arc::new(ColumnPlan::dict(codes, values.clone())?)
        }
        Shape::Validity { child, valid } => Arc::new(ColumnPlan::nullable(
            page_inputs(child, rows, scope, spans, cells)?,
            page_inputs(valid, rows, scope, spans, cells)?,
        )?),
        Shape::Leaf(leaf) => {
            match leaf.codec().array_cell() {
                Some(cell) => own(cell.erase(), spans, cells),
                None => needs(leaf.inputs(), scope, spans, cells),
            }
            plan.clone()
        }
        Shape::Packed(cell) | Shape::Unopened(cell) => {
            own(cell.erase(), spans, cells);
            plan.clone()
        }
        // The elements are known when the offsets are here.
        Shape::List {
            offsets,
            elements,
            sizes,
        } => {
            let at = if sizes.is_some() {
                rows.clone()
            } else {
                scandal_next_list::boundaries(rows).map_err(|e| vortex_err!("offsets: {e:?}"))?
            };
            let offsets = page_inputs(offsets, &at, scope, spans, cells)?;
            let sizes = sizes
                .as_ref()
                .map(|s| page_inputs(s, rows, scope, spans, cells))
                .transpose()?;
            Arc::new(ColumnPlan::list(
                plan.dtype().clone(),
                offsets,
                elements.clone(),
                sizes,
            )?)
        }
        _ => vortex_bail!("unsupported scan input: {plan:?} in a page"),
    })
}
