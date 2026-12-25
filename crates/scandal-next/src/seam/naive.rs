//! A first frontier, naive on purpose: it reads no evidence, takes the conjuncts in the order
//! they were written, and cuts only where the plan above the columns has pieces.
//!
//! A region goes down the plan until it is one group. There it runs a round for each conjunct and
//! one for the output. A round lays out the columns that it is the first to read, of the pieces
//! that still hold a selected row, and the slot that evaluates. A column read by an earlier round
//! is narrowed to the rows that are left.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use scandal::compile::ScanProgram;
use scandal::kernel::project::execute_projected_array;
use scandal::plan::Emit;
use scandal_next_core::seam::{self, Ask, ExprId, Failure, Frontier, Generation, Layout, Made, NodeId, Region, Scope, Selection, Value, Work};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, StructArray};
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::ArrayExprExt;
use vortex_session::VortexSession;

use super::lay::{Id, Known, Lay, Object, Run, Shared, array, held, input};
use super::{Engine, Placed, Rows};
use crate::plan::{Plan, Shape};
use crate::scan::{Query, Wanted};

/// A conjunct or the output, and the fields of the root that it reads, in their order.
struct Part {
    expr: BoundExpression,
    fields: Vec<usize>,
    names: FieldNames,
}

pub struct Naive {
    root: Placed,
    shared: Shared,
    conjuncts: Vec<Part>,
    output: Part,
}

/// What a region knows. Both halves of a cut start with what the region knew.
#[derive(Clone)]
pub struct Facts {
    /// Whether the scope that brings the objects is entered.
    named: bool,
    /// The node that the region is inside.
    at: Placed,
    /// Whether the cells that `at` holds are laid out.
    held: bool,
    known: Known,
    asked: HashSet<Id>,
    /// The number of the next scope.
    scopes: u16,
    /// To ask once the scope that holds them is entered.
    then: Option<Vec<Id>>,
    wait: Vec<Id>,
    arrived: Vec<(Id, Result<Value, Failure<Engine>>)>,
    /// Cells that open the plan below a node, asked and not yet learned.
    gates: Vec<(NodeId, Id)>,
    /// Conjuncts done, once the region is one group.
    done: Option<usize>,
    selection: Rows,
    /// The fields read so far: the slot of each, and the selection it was read under.
    columns: HashMap<usize, (Id, Rows)>,
    target: Option<Id>,
}

impl Naive {
    /// `name` is the identity of the plan's root. `objects` are what the plan's spans number. The
    /// filter and the output are bound to the plan's type.
    pub fn open(name: &[u8], plan: Arc<Plan>, objects: Vec<Object>, query: Query, session: VortexSession) -> VortexResult<Self> {
        let Emit::Project(output) = query.emit else { vortex_bail!("the naive frontier only projects") };
        vortex_ensure!(matches!(query.wanted, Wanted::All), "the naive frontier returns all rows");
        let dtype = plan.dtype().clone();
        let part = |expr: BoundExpression| {
            let mut fields = vec![];
            read(&expr, &dtype, &mut fields)?;
            fields.sort_unstable();
            fields.dedup();
            let names = fields.iter().map(|&field| dtype.as_struct_fields().names()[field].clone()).collect::<Vec<_>>().into();
            Ok::<_, vortex_error::VortexError>(Part { expr, fields, names })
        };
        let conjuncts = ScanProgram::split_conjuncts(query.filter.as_ref(), None).0.into_iter().map(part).collect::<VortexResult<_>>()?;
        Ok(Self { root: Placed::root(name, plan), shared: Shared::new(objects, session), conjuncts, output: part(output)? })
    }

    /// A scope of the node that the region is inside, with the next number.
    fn lay<'a>(&'a self, facts: &'a mut Facts, region: &Region, probe: bool) -> Lay<'a> {
        Lay::new(&self.shared, &mut facts.known, Layout::new(facts.scopes, facts.at.id(), region.rows.clone()), probe)
    }

    /// Enters the scope and then asks for `targets`, or asks at once if every slot is already in
    /// a scope.
    fn enter(facts: &mut Facts, scope: Option<Scope<Engine>>, targets: Vec<Id>) -> Ask<Engine> {
        let Some(scope) = scope else { return facts.ask(targets) };
        (facts.then, facts.scopes) = ((!targets.is_empty()).then_some(targets), facts.scopes + 1);
        Ask::Enter(scope)
    }

    fn advance(&self, region: &Region, facts: &mut Facts, made: &[Made<'_, Engine>]) -> VortexResult<Ask<Engine>> {
        for made in made {
            let id = (made.scope, made.slot);
            if let Some(at) = facts.wait.iter().position(|wait| *wait == id) {
                facts.wait.swap_remove(at);
                facts.arrived.push((id, made.value.cloned().map_err(Clone::clone)));
            }
        }
        // The first scope has all rows, so every region holds it, and says what the objects are.
        if !std::mem::replace(&mut facts.named, true) {
            let mut lay = self.lay(facts, region, false);
            lay.bring();
            let (scope, _) = lay.finish();
            return Ok(Self::enter(facts, scope, vec![]));
        }
        if let Some(targets) = facts.then.take() { return Ok(facts.ask(targets)) }
        if !facts.wait.is_empty() { return Ok(Ask::Wait) }
        let arrived = std::mem::take(&mut facts.arrived);
        // What fails the region is closed in its place.
        if let Some((id, _)) = arrived.iter().find(|(_, value)| value.is_err()) {
            return Ok(Ask::Close(Rows::all(region.rows.clone()), Some(*id)));
        }
        let value = |id: Id| arrived.iter().find(|(other, _)| *other == id).and_then(|(_, value)| value.as_ref().ok());
        for (node, id) in std::mem::take(&mut facts.gates) {
            facts.known.opened.insert(node, held(value(id))?);
        }
        if facts.done.is_none() && let Some(ask) = self.descend(region, facts)? { return Ok(ask) }
        let Some(done) = facts.done.as_mut() else { vortex_bail!("a region is no group") };
        if let Some(target) = facts.target.take() {
            if *done == self.conjuncts.len() { return Ok(Ask::Close(facts.selection.clone(), Some(target))) }
            let left = value(target).and_then(|value| value.downcast_ref::<Rows>()).ok_or_else(|| vortex_err!("a conjunct gave no rows"))?;
            (facts.selection, *done) = (left.clone(), *done + 1);
            if left.count() == 0 { return Ok(Ask::Close(left.clone(), None)) }
        }
        self.round(region, facts)
    }

    /// Goes down the plan above the columns. None once the region is one group.
    fn descend(&self, region: &Region, facts: &mut Facts) -> VortexResult<Option<Ask<Engine>>> {
        loop {
            let at = facts.at.clone();
            if matches!(at.plan.shape(), Shape::Struct { .. }) { break }
            if !std::mem::replace(&mut facts.held, true) {
                let mut lay = self.lay(facts, region, false);
                for cell in at.plan.held() { let _ = lay.cell(&at, cell)?; }
                if let (Some(scope), _) = lay.finish() { return Ok(Some(Self::enter(facts, Some(scope), vec![]))) }
            }
            match at.plan.shape() {
                Shape::Unopened(cell) => {
                    if !facts.known.opened.contains_key(&at.id()) {
                        let mut lay = self.lay(facts, region, true);
                        match lay.cell(&at, &cell.erase())? {
                            Ok(value) => drop(lay.known.opened.insert(at.id(), value)),
                            Err(id) => {
                                let (scope, _) = lay.finish();
                                facts.gates.push((at.id(), id));
                                return Ok(Some(Self::enter(facts, scope, vec![id])));
                            }
                        }
                    }
                    let plan = facts.known.opened.get(&at.id()).and_then(|value| value.downcast_ref::<Arc<Plan>>());
                    let plan = plan.ok_or_else(|| vortex_err!("the cell of {:?} gave no plan", at.id()))?;
                    let below = at.opened(Arc::clone(plan))?;
                    // The addresses after the last row hold none.
                    let end = below.start + below.plan.rows();
                    if region.rows.start >= end { return Ok(Some(Ask::Close(Rows::all(0..0), None))) }
                    if region.rows.end > end { return Ok(Some(Ask::Cut(end))) }
                    (facts.at, facts.held) = (below, false);
                }
                Shape::Concat { row_ends, .. } => {
                    let local = region.rows.start - at.start..region.rows.end - at.start;
                    let first = row_ends.partition_point(|&end| end <= local.start);
                    let last = row_ends.partition_point(|&end| end < local.end);
                    if first < last { return Ok(Some(Ask::Cut(at.start + row_ends[first + (last - first - 1) / 2]))) }
                    (facts.at, facts.held) = (at.piece(first)?, false);
                }
                _ => vortex_bail!("{:?} is above the columns and is neither a concat, an unopened plan nor a struct", at.id()),
            }
        }
        let Shape::Struct { deletes, .. } = facts.at.plan.shape() else { unreachable!("left the loop at a struct") };
        vortex_ensure!(deletes.is_none(), "the naive frontier reads no deletes");
        let rows = facts.at.start..facts.at.start + facts.at.plan.rows();
        vortex_ensure!(rows == region.rows, "the region {:?} is not the group {rows:?}", region.rows);
        (facts.done, facts.selection) = (Some(0), Rows::all(rows));
        Ok(None)
    }

    /// Lays out and asks the next conjunct, or the output after the last.
    fn round(&self, region: &Region, facts: &mut Facts) -> VortexResult<Ask<Engine>> {
        let (group, selection, done) = (facts.at.clone(), facts.selection.clone(), facts.done.unwrap_or(0));
        let part = self.conjuncts.get(done).unwrap_or(&self.output);
        let first: Vec<usize> = part.fields.iter().copied().filter(|field| !facts.columns.contains_key(field)).collect();
        let column = |lay: &mut Lay<'_>, field: usize| lay.column(&group.field(field)?, 0..group.plan.rows(), Some(group.start), &selection);
        // The plans that must be opened before the columns can be laid out.
        let mut lay = self.lay(facts, region, true);
        for &field in &first { column(&mut lay, field)?; }
        if let (scope, gates) = lay.finish() && !gates.is_empty() {
            let targets = gates.iter().map(|(_, id)| *id).collect();
            facts.gates = gates;
            return Ok(Self::enter(facts, scope, targets));
        }
        let mut columns = facts.columns.clone();
        let mut lay = self.lay(facts, region, false);
        for &field in &first {
            let top = column(&mut lay, field)?.ok_or_else(|| vortex_err!("a plan below field {field} is not open"))?;
            columns.insert(field, (top, selection.clone()));
        }
        let (inputs, from): (Vec<Id>, Vec<Rows>) = part.fields.iter().map(|field| columns[field].clone()).unzip();
        let (expr, names) = (part.expr.clone(), part.names.clone());
        // The fields as a root that holds only them, of the rows that are left.
        let root = move |inputs: &seam::Inputs<'_, Engine>| {
            let mut fields = vec![];
            for (value, from) in inputs.values.iter().zip(&from) {
                let read = array(*value)?;
                fields.push(if from == inputs.under { read } else { read.filter(from.set().subset_positional_mask(inputs.under.set()))? });
            }
            let len = usize::try_from(inputs.under.count())?;
            StructArray::try_new(names.clone(), fields, len, Validity::NonNullable)?.into_array().apply_bound(&expr)
        };
        let (work, rows, recipe) = if done < self.conjuncts.len() {
            (Work::Eval(group.id(), ExprId(u32::try_from(done)?), Generation(0)), 0..group.plan.rows(), lay.make(move |inputs, ctx| {
                let keep = root(inputs)?.execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)?;
                Ok((Rows::new(inputs.under.set().try_intersect_by_rank(&keep)?), 0))
            }))
        } else {
            (Work::Emit, region.rows.clone(), lay.make(move |inputs, ctx| {
                let out: ArrayRef = execute_projected_array(root(inputs)?, ctx)?;
                let weight = usize::try_from(out.nbytes())?;
                Ok((out, weight))
            }))
        };
        let target = lay.push(work, rows, &inputs.iter().map(input).collect::<Vec<_>>(), &[], recipe, None);
        let (scope, _) = lay.finish();
        (facts.columns, facts.target) = (columns, Some(target));
        Ok(Self::enter(facts, scope, vec![target]))
    }
}

/// The fields of the root that an expression reads. All of them if it reads the root itself.
fn read(expr: &BoundExpression, root: &DType, fields: &mut Vec<usize>) -> VortexResult<()> {
    let schema = root.as_struct_fields();
    if expr.is_root() {
        fields.extend(0..schema.nfields());
    } else if let Some(name) = expr.as_opt::<GetItem>() && expr.child(0).is_root() {
        fields.push(schema.find(name).ok_or_else(|| vortex_err!("no field {name}"))?);
    } else {
        for child in expr.children().iter() { read(child, root, fields)?; }
    }
    Ok(())
}

impl Facts {
    /// Asks for `targets` and all that they need and this region has not asked, inputs first.
    fn ask(&mut self, targets: Vec<Id>) -> Ask<Engine> {
        fn visit(id: Id, facts: &mut Facts, list: &mut Vec<(u16, u32, Rows)>) {
            if !facts.asked.insert(id) { return }
            let Some(laid) = facts.known.laid.get(&id).cloned() else { return };
            for input in &laid.inputs { visit(*input, facts, list); }
            list.push((id.0, id.1, laid.whole.unwrap_or_else(|| facts.selection.clone())));
        }
        let mut list = vec![];
        for target in &targets { visit(*target, self, &mut list); }
        self.wait = targets;
        Ask::Slots(list)
    }
}

impl Frontier<Engine> for Naive {
    type Facts = Facts;

    fn open(&self) -> (std::ops::Range<u64>, Facts) {
        let facts = Facts {
            named: false, at: self.root.clone(), held: false, known: Known::default(), asked: HashSet::new(), scopes: 0, then: None, wait: vec![],
            arrived: vec![], gates: vec![], done: None, selection: Rows::all(0..0), columns: HashMap::new(), target: None,
        };
        (0..self.root.plan.rows(), facts)
    }

    fn split(&self, _: &Region, facts: Facts, _: u64) -> (Facts, Facts) { (facts.clone(), facts) }

    fn next(&self, region: &Region, facts: &mut Facts, made: &[Made<'_, Engine>]) -> Ask<Engine> {
        let error = match self.advance(region, facts, made) {
            Ok(ask) => return ask,
            Err(error) => Arc::new(error),
        };
        // An error of the frontier itself closes the region as a slot that fails.
        (facts.wait, facts.arrived, facts.gates) = (vec![], vec![], vec![]);
        let recipe: Run = Box::new(move |_| Err(Arc::clone(&error)));
        let mut lay = self.lay(facts, region, false);
        let id = lay.push(Work::Emit, region.rows.clone(), &[], &[], recipe, Some(Rows::all(0..0)));
        let (scope, _) = lay.finish();
        Self::enter(facts, scope, vec![id])
    }
}
