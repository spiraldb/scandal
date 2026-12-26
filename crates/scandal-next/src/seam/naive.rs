//! A first frontier, naive on purpose: it reads no evidence, takes the conjuncts in the order
//! they were written, and cuts only where the plan above the columns has pieces.
//!
//! A region goes down the plan until it is one group. There it runs a round for each node of
//! deletes it went through, then one for each conjunct and one for the output. A round lays out the columns that it is the first to read, of the pieces
//! that still hold a selected row, and the slot that evaluates. A column read by an earlier round
//! is narrowed to the rows that are left.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use scandal::compile::ScanProgram;
use scandal::kernel::project::execute_projected_array;
use scandal::plan::Emit;
use scandal_next_core::seam::{self, Ask, ExprId, Failure, Frontier, Generation, Layout, Made, Region, Scope, Selection, Standings, Value, Work};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, MaskedArray, StructArray};
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::validity::Validity;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::ArrayExprExt;
use vortex_functions::is_null::IsNull;
use vortex_session::VortexSession;

use super::known::{Gate, Id, Known, Of, array, input};
use super::lay::{Lay, Shared};
use super::{Engine, Placed, Rows};
use crate::plan::{Object, Plan, Shape};
use crate::scan::{Query, Wanted};

/// A conjunct or the output, and the fields of the root that it reads, in their order. A field is
/// false if all that is asked of it is whether it is null.
struct Part {
    expr: BoundExpression,
    fields: Vec<(usize, bool)>,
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
    /// Whether the scope that brings the scan's objects is entered.
    named: bool,
    /// The node that the region is inside.
    at: Placed,
    /// Whether the scope of `at` is entered: the objects it lists and the cells it holds.
    held: bool,
    known: Known,
    asked: HashSet<Id>,
    /// The number of the next scope.
    scopes: u16,
    /// To ask once the scope that holds them is entered.
    then: Option<Vec<Id>>,
    wait: Vec<Id>,
    arrived: Vec<(Id, Result<Value, Failure<Engine>>)>,
    /// What must be made before the region lays out more, asked and not yet learned.
    gates: Vec<(Gate, Id)>,
    /// The nodes of deletes that the region is below.
    deletes: Vec<Placed>,
    /// Rounds done, once the region is one group: the deletes first, then the conjuncts.
    done: Option<usize>,
    selection: Rows,
    /// The fields read so far, their values or only whether they are null: the slot of each, and
    /// the selection it was read under.
    columns: HashMap<(usize, bool), (Id, Rows)>,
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
            read(&expr, &dtype, true, &mut fields)?;
            // The values of a field are also whether it is null.
            fields.sort_unstable_by_key(|&(field, values)| (field, !values));
            fields.dedup_by_key(|(field, _)| *field);
            let names = fields.iter().map(|&(field, _)| dtype.as_struct_fields().names()[field].clone()).collect::<Vec<_>>().into();
            Ok::<_, vortex_error::VortexError>(Part { expr, fields, names })
        };
        let conjuncts = ScanProgram::split_conjuncts(query.filter.as_ref(), None).0.into_iter().map(part).collect::<VortexResult<_>>()?;
        Ok(Self { root: Placed::root(name, plan, &objects), shared: Shared { objects, session }, conjuncts, output: part(output)? })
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
            lay.bring(&self.shared.objects);
            // A scan that is given no object has no such scope: its plan lists what it reads.
            if let (Some(scope), _) = lay.finish() { return Ok(Self::enter(facts, Some(scope), vec![])) }
        }
        if let Some(targets) = facts.then.take() { return Ok(facts.ask(targets)) }
        if !facts.wait.is_empty() { return Ok(Ask::Wait) }
        let arrived = std::mem::take(&mut facts.arrived);
        // What fails the region is closed in its place.
        if let Some((id, _)) = arrived.iter().find(|(_, value)| value.is_err()) {
            return Ok(Ask::Close(Rows::all(region.rows.clone()), Some(*id)));
        }
        let value = |id: Id| arrived.iter().find(|(other, _)| *other == id).and_then(|(_, value)| value.as_ref().ok());
        for (gate, id) in std::mem::take(&mut facts.gates) {
            facts.known.learn(gate, id, value(id))?;
        }
        if facts.done.is_none() && let Some(ask) = self.descend(region, facts)? { return Ok(ask) }
        let rounds = facts.deletes.len() + self.conjuncts.len();
        let Some(done) = facts.done.as_mut() else { vortex_bail!("a region is no group") };
        if let Some(target) = facts.target.take() {
            if *done == rounds { return Ok(Ask::Close(facts.selection.clone(), Some(target))) }
            let left = value(target).and_then(|value| value.downcast_ref::<Rows>()).ok_or_else(|| vortex_err!("a round gave no rows"))?;
            (facts.selection, *done) = (left.clone(), *done + 1);
            if left.count() == 0 { return Ok(Ask::Close(left.clone(), None)) }
        }
        self.round(region, facts)
    }

    /// Goes down the plan above the columns. None once the region is one group.
    fn descend(&self, region: &Region, facts: &mut Facts) -> VortexResult<Option<Ask<Engine>>> {
        loop {
            let at = facts.at.clone();
            let group = matches!(at.plan.shape(), Shape::Struct { .. });
            if !std::mem::replace(&mut facts.held, true) {
                let mut lay = self.lay(facts, region, false);
                // Every region below reads from the objects that the node lists, so the scope
                // that brings them is entered here, before the region is cut.
                lay.bring(at.plan.objects().iter().map(|(_, object)| object));
                // A group's cells are laid out by the round that needs them.
                if !group { for cell in at.plan.held() { let _ = lay.cell(&at, cell)?; } }
                if let (Some(scope), _) = lay.finish() { return Ok(Some(Self::enter(facts, Some(scope), vec![]))) }
            }
            if group { break }
            match at.plan.shape() {
                Shape::Unopened(cell) => {
                    if !facts.known.opened.contains_key(&at.id()) {
                        let mut lay = self.lay(facts, region, true);
                        match lay.cell(&at, &cell.erase())? {
                            Ok(value) => drop(lay.known.opened.insert(at.id(), value)),
                            Err(id) => {
                                let (scope, _) = lay.finish();
                                facts.gates.push((Gate::Plan(at.id()), id));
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
                Shape::Deletes { .. } => {
                    // Every region below reads these flags, so their leaves are opened here.
                    let mut lay = self.lay(facts, region, false);
                    lay.opens(&at.deleted()?)?;
                    let (scope, _) = lay.finish();
                    facts.deletes.push(at.clone());
                    (facts.at, facts.held) = (at.kept()?, false);
                    if scope.is_some() { return Ok(Some(Self::enter(facts, scope, vec![]))) }
                }
                _ => vortex_bail!("{:?} is above the columns and is neither a concat, an unopened plan, deletes nor a struct", at.id()),
            }
        }
        let rows = facts.at.start..facts.at.start + facts.at.plan.rows();
        vortex_ensure!(rows == region.rows, "the region {:?} is not the group {rows:?}", region.rows);
        (facts.done, facts.selection) = (Some(0), Rows::all(rows));
        Ok(None)
    }

    /// Lays out and asks which rows of the group a node of deletes leaves. It is a round before
    /// any conjunct, so no condition runs on a row whose deletes are not known.
    fn gone(&self, region: &Region, facts: &mut Facts, node: &Placed) -> VortexResult<Ask<Engine>> {
        let (flags, selection) = (node.deleted()?, facts.selection.clone());
        let local = region.rows.start - node.start..region.rows.end - node.start;
        let mut lay = self.lay(facts, region, true);
        lay.column(&flags, local.clone(), Of::region(node.start, &selection))?;
        if let (scope, gates) = lay.finish() && !gates.is_empty() {
            let targets = gates.iter().map(|(_, id)| *id).collect();
            facts.gates = gates;
            return Ok(Self::enter(facts, scope, targets));
        }
        let mut lay = self.lay(facts, region, false);
        let top = lay.column(&flags, local.clone(), Of::region(node.start, &selection))?.ok_or_else(|| vortex_err!("a plan below the deletes is not open"))?;
        let recipe = lay.make(move |inputs, ctx| {
            let gone = array(inputs.values.first().copied().flatten())?.execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)?;
            Ok((Rows::new(inputs.under.set().try_intersect_by_rank(&!&gone)?), 0))
        });
        let target = lay.push(Work::Eval(node.id(), ExprId(0), Generation(0)), local, &[input(&top)], &[], recipe, None);
        let (scope, _) = lay.finish();
        facts.target = Some(target);
        Ok(Self::enter(facts, scope, vec![target]))
    }

    /// Lays out and asks the next round: deletes, then a conjunct, or the output after the last.
    fn round(&self, region: &Region, facts: &mut Facts) -> VortexResult<Ask<Engine>> {
        let done = facts.done.unwrap_or(0);
        if let Some(node) = facts.deletes.get(done).cloned() { return self.gone(region, facts, &node) }
        let (group, selection, done) = (facts.at.clone(), facts.selection.clone(), done - facts.deletes.len());
        let part = self.conjuncts.get(done).unwrap_or(&self.output);
        // What an earlier round read of a field: its values serve whoever asks if it is null.
        let read = |columns: &HashMap<(usize, bool), (Id, Rows)>, (field, values): (usize, bool)| {
            [true, values].into_iter().map(|values| (field, values)).find(|key| columns.contains_key(key))
        };
        let first: Vec<(usize, bool)> = part.fields.iter().copied().filter(|&field| read(&facts.columns, field).is_none()).collect();
        let column = |lay: &mut Lay<'_>, (field, values): (usize, bool)| {
            let (node, rows) = (group.field(field)?, 0..group.plan.rows());
            let of = Of::region(group.start, &selection);
            if values { lay.column(&node, rows, of) } else { lay.validity(&node, rows, of) }
        };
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
            let top = column(&mut lay, field)?.ok_or_else(|| vortex_err!("a plan below field {} is not open", field.0))?;
            columns.insert(field, (top, selection.clone()));
        }
        let schema = self.root.plan.dtype().as_struct_fields();
        let (mut inputs, mut from) = (vec![], vec![]);
        for &field in &part.fields {
            let key = read(&columns, field).ok_or_else(|| vortex_err!("field {} is not laid out", field.0))?;
            let (id, under) = columns[&key].clone();
            inputs.push(id);
            // Flags alone stand for the field with values that nothing reads.
            from.push((under, (!key.1).then(|| schema.field_by_index(field.0)).flatten()));
        }
        let (expr, names) = (part.expr.clone(), part.names.clone());
        // The fields as a root that holds only them, of the rows that are left.
        let root = move |inputs: &seam::Inputs<'_, Engine>, ctx: &mut ExecutionCtx| {
            let len = usize::try_from(inputs.under.count())?;
            let mut fields = vec![];
            for (value, (from, flags)) in inputs.values.iter().zip(&from) {
                let read = array(*value)?;
                let read = if from == inputs.under { read } else { read.filter(from.set().subset_positional_mask(inputs.under.set()))? };
                fields.push(match flags {
                    None => read,
                    Some(dtype) => {
                        let any = ConstantArray::new(Scalar::default_value(&dtype.as_nonnullable()), len).into_array();
                        if dtype.is_nullable() { MaskedArray::try_new(any, Validity::Array(read), ctx)?.into_array() } else { any }
                    }
                });
            }
            StructArray::try_new(names.clone(), fields, len, Validity::NonNullable)?.into_array().apply_bound(&expr)
        };
        let (work, rows, recipe) = if done < self.conjuncts.len() {
            (Work::Eval(group.id(), ExprId(u32::try_from(done)?), Generation(0)), 0..group.plan.rows(), lay.make(move |inputs, ctx| {
                let keep = root(inputs, ctx)?.execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)?;
                Ok((Rows::new(inputs.under.set().try_intersect_by_rank(&keep)?), 0))
            }))
        } else {
            (Work::Emit, region.rows.clone(), lay.make(move |inputs, ctx| {
                let out: ArrayRef = execute_projected_array(root(inputs, ctx)?, ctx)?;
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

/// The fields of the root that an expression reads, and whether it reads their values. All of them
/// if it reads the root itself.
fn read(expr: &BoundExpression, root: &DType, values: bool, fields: &mut Vec<(usize, bool)>) -> VortexResult<()> {
    let schema = root.as_struct_fields();
    if expr.is_root() {
        fields.extend((0..schema.nfields()).map(|field| (field, true)));
    } else if let Some(name) = expr.as_opt::<GetItem>() && expr.child(0).is_root() {
        fields.push((schema.find(name).ok_or_else(|| vortex_err!("no field {name}"))?, values));
    } else {
        // Whether a field is null asks nothing of its values.
        let values = !(expr.is::<IsNull>() || expr.is::<IsNotNull>());
        for child in expr.children().iter() { read(child, root, values, fields)?; }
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
            arrived: vec![], gates: vec![], deletes: vec![], done: None, selection: Rows::all(0..0), columns: HashMap::new(), target: None,
        };
        (0..self.root.plan.rows(), facts)
    }

    fn split(&self, _: &Region, facts: Facts, _: u64) -> (Facts, Facts) { (facts.clone(), facts) }

    fn next(&self, region: &Region, facts: &mut Facts, made: &[Made<'_, Engine>], _: &dyn Standings) -> Ask<Engine> {
        self.advance(region, facts, made).unwrap_or_else(|error| Ask::Fail(Arc::new(error)))
    }
}
