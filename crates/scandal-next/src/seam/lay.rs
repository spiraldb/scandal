//! Lays out slots: a cell, a leaf, and what puts a column together from what is below it.
//!
//! A slot's value is what today's recipes give: a cell's or an opened leaf's [`plan::Value`], or
//! an array for anything decoded.

use std::any::Any;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use scandal_next_core::seam::{self, Decl, Input, Layout, Name, NodeId, Recipes, Scope, Selection, Source, Step, Value, Work};
use vortex_array::arrays::{ChunkedArray, MaskedArray, StructArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use super::{Engine, Placed, Rows};
use crate::plan::{self, AnyCell, ColumnPlan, Dictionary, Leaf, Need, Piece, Shape};

/// A scope's number and a slot in it.
pub(super) type Id = (u16, u32);

/// What the frontier keeps of a slot: what is asked before it, and the selection it is asked
/// under when that is not the region's.
#[derive(Clone)]
pub(super) struct Laid {
    pub inputs: Vec<Id>,
    pub whole: Option<Rows>,
}

/// What a region knows of the scopes it holds.
#[derive(Clone, Default)]
pub(super) struct Known {
    /// Repeated dictionary pages name one values plan in the enclosing group.
    /// Keep its placement across probes and its whole-domain slot across rounds.
    dictionaries: Vec<(Placed<false>, Option<Id>)>,
    pub cells: HashMap<Decl, Id>,
    /// The slots that open leaves.
    pub opens: HashMap<Decl, Id>,
    /// The slots that decode, by what they decode, its rows and the selection they are asked under.
    pub decoded: HashMap<(Decl, Range<u64>, Rows), Id>,
    pub laid: HashMap<Id, Laid>,
    /// The plans that the cells of unopened and packed nodes gave.
    pub opened: HashMap<NodeId, plan::Value>,
}

/// An object that the spans of a plan number, as the device knows it.
pub struct Object {
    pub name: Vec<u8>,
    pub revision: Vec<u8>,
}

pub(super) struct Shared {
    objects: Vec<Object>,
    sources: Arc<[Source]>,
    pub session: VortexSession,
}

impl Shared {
    pub fn new(objects: Vec<Object>, session: VortexSession) -> Self {
        let sources = objects.iter().map(|object| Source::new(&object.name, &object.revision)).collect();
        Self { objects, sources, session }
    }
}

/// Where an input of one of today's recipes comes from.
enum From {
    Bytes,
    Slot,
    Resident(plan::Value),
}

/// The recipe of one slot.
pub(super) type Run = Box<dyn for<'a> Fn(seam::Inputs<'a, Engine>) -> Result<Step, Arc<VortexError>> + Send + Sync>;

/// The recipes of a scope, one for each slot.
struct Runs(Vec<Run>);

impl Recipes<Engine> for Runs {
    fn run(&self, slot: u32, inputs: seam::Inputs<'_, Engine>) -> Result<Step, Arc<VortexError>> {
        match self.0.get(slot as usize) {
            Some(run) => run(inputs),
            None => Err(Arc::new(vortex_err!("a scope has no slot {slot}"))),
        }
    }
}

/// One scope being laid out. With `probe`, only the cells that must be made before the plan
/// below them is known, which are then in `gates`.
pub(super) struct Lay<'a> {
    pub shared: &'a Shared,
    pub known: &'a mut Known,
    pub probe: bool,
    pub layout: Layout,
    runs: Vec<Run>,
    pub gates: Vec<(NodeId, Id)>,
}

/// An input of a node's own slot, named when the slot is laid out. The recipe takes it by this
/// name and never by where it stands among the others, so an input that a node may or may not
/// have (a validity, the sizes of a list) cannot be taken for its neighbour.
#[derive(Clone, Copy)]
struct Part(usize);

impl Part {
    fn of(self, arrays: &[ArrayRef]) -> VortexResult<ArrayRef> {
        arrays.get(self.0).cloned().ok_or_else(|| vortex_err!("input {} of a node is missing", self.0))
    }
}

/// The inputs of a node's own slot. None is a child whose plan is not open yet.
#[derive(Default)]
struct Parts(Vec<Option<Id>>);

impl Parts {
    fn add(&mut self, id: Option<Id>) -> Part {
        self.0.push(id);
        Part(self.0.len() - 1)
    }
}

pub(super) fn input(id: &Id) -> Input { Input { scope: id.0, slot: id.1, required: true } }

/// A cell's or an opened leaf's value.
pub(super) fn held(value: Option<&Value>) -> VortexResult<plan::Value> {
    value.and_then(|value| value.downcast_ref::<plan::Value>()).cloned().ok_or_else(|| vortex_err!("an input holds no value of a cell"))
}

pub(super) fn array(value: Option<&Value>) -> VortexResult<ArrayRef> {
    value.and_then(|value| value.downcast_ref::<ArrayRef>()).cloned().ok_or_else(|| vortex_err!("an input holds no array"))
}

/// One entry for each row of `rows`: those of `abs`, their addresses, that are selected. With no
/// addresses the rows are a domain of their own and all are read.
fn mask(under: &Rows, abs: &Option<Range<u64>>, rows: &Range<u64>) -> VortexResult<Mask> {
    let len = usize::try_from(rows.end - rows.start)?;
    Ok(match abs {
        Some(abs) => under.set().slice_to_mask(abs.clone()).unwrap_or_else(|| Mask::new_false(len)),
        None => Mask::new_true(len),
    })
}

impl<'a> Lay<'a> {
    pub fn new(shared: &'a Shared, known: &'a mut Known, layout: Layout, probe: bool) -> Self {
        Self { shared, known, probe, layout, runs: vec![], gates: vec![] }
    }

    /// The scope brings every object of the scan. For the scope of all rows, which every region
    /// holds to its end.
    pub fn bring(&mut self) {
        for object in &self.shared.objects {
            self.layout.source(Name { object: &object.name, revision: &object.revision });
        }
    }

    /// The scope, if it has a slot or brings a source, and the cells that open plans.
    pub fn finish(self) -> (Option<Scope<Engine>>, Vec<(NodeId, Id)>) {
        let any = !self.layout.is_empty() || self.layout.sources().next().is_some();
        (any.then(|| self.layout.with(Box::new(Runs(self.runs)))), self.gates)
    }

    /// A slot that is asked under `whole`, or under the region's selection if there is none.
    pub fn push(&mut self, work: Work, rows: Range<u64>, inputs: &[Input], spans: &[seam::Span], run: Run, whole: Option<Rows>) -> Id {
        let id = (self.layout.at(), self.layout.slot(work, rows, inputs, spans));
        self.known.laid.insert(id, Laid { inputs: inputs.iter().map(|input| (input.scope, input.slot)).collect(), whole });
        self.runs.push(run);
        id
    }

    fn span(sources: &[Source], span: plan::Span) -> VortexResult<seam::Span> {
        let source = sources.get(span.object as usize).ok_or_else(|| vortex_err!("no source for object {}", span.object))?;
        Ok(seam::Span::new(*source, span.offset..span.offset + u64::from(span.len)))
    }

    fn needs<const R: bool>(&mut self, node: &Placed<R>, needs: &[Need]) -> VortexResult<(Vec<From>, Vec<Input>, Vec<seam::Span>)> {
        let (mut from, mut inputs, mut spans) = (vec![], vec![], vec![]);
        for need in needs {
            from.push(match need {
                Need::Bytes(span) => {
                    spans.push(Self::span(&self.shared.sources, *span)?);
                    From::Bytes
                }
                Need::Value(cell) => match self.cell(node, cell)? {
                    Ok(value) => From::Resident(value),
                    Err(id) => {
                        inputs.push(input(&id));
                        From::Slot
                    }
                },
            });
        }
        Ok((from, inputs, spans))
    }

    /// One of today's recipes as one of the seam: the inputs in the order it declared them, then
    /// the bytes it asked for with `More`.
    fn parse(&self, from: Vec<From>, run: impl Fn(&plan::Inputs) -> VortexResult<plan::Step<plan::Value>> + Send + Sync + 'static) -> Run {
        let sources = Arc::clone(&self.shared.sources);
        Box::new(move |inputs: seam::Inputs<'_, Engine>| {
            let (mut values, mut bytes) = (inputs.values.iter(), inputs.bytes.iter());
            let mut bound = Vec::with_capacity(inputs.bytes.len() + inputs.values.len());
            for from in &from {
                bound.push(match from {
                    From::Bytes => plan::Input::Bytes(bytes.next().ok_or_else(|| Arc::new(vortex_err!("bytes are missing")))?.0.clone()),
                    From::Slot => plan::Input::Value(held(values.next().copied().flatten()).map_err(Arc::new)?),
                    From::Resident(value) => plan::Input::Value(Arc::clone(value)),
                });
            }
            bound.extend(bytes.map(|more| plan::Input::Bytes(more.0.clone())));
            Ok(match run(&plan::Inputs(&bound)).map_err(Arc::new)? {
                plan::Step::Ready(value, weight) => Step::Ready(Value::new(value), weight),
                plan::Step::More(needs) => Step::More(needs.iter().map(|need| match need {
                    Need::Bytes(span) => Self::span(&sources, *span),
                    Need::Value(_) => vortex_bail!("a recipe asked for a cell after it began: `More` is bytes only"),
                }).collect::<VortexResult<_>>().map_err(Arc::new)?),
            })
        })
    }

    /// A recipe of the frontier's own, with the bytes its value keeps.
    pub fn make<T: Any + Send + Sync>(
        &self, run: impl Fn(&seam::Inputs<'_, Engine>, &mut ExecutionCtx) -> VortexResult<(T, usize)> + Send + Sync + 'static,
    ) -> Run {
        let session = self.shared.session.clone();
        Box::new(move |inputs: seam::Inputs<'_, Engine>| {
            let (value, weight) = run(&inputs, &mut ExecutionCtx::new(session.clone())).map_err(Arc::new)?;
            Ok(Step::Ready(Value::new(value), weight))
        })
    }

    /// The value of a cell that is resident, or its slot, laid out here if no scope has it.
    pub fn cell<const R: bool>(&mut self, node: &Placed<R>, cell: &Arc<dyn AnyCell>) -> VortexResult<Result<plan::Value, Id>> {
        if let Some(value) = cell.ready() { return Ok(Ok(value)) }
        let decl = node.declared(cell)?;
        if let Some(id) = self.known.cells.get(&decl) { return Ok(Err(*id)) }
        let (from, inputs, spans) = self.needs(node, cell.inputs())?;
        let (parsed, session) = (Arc::clone(cell), self.shared.session.clone());
        let recipe = self.parse(from, move |inputs| parsed.parse_in(inputs, Some(&session)));
        let id = self.push(Work::Cell(decl), 0..0, &inputs, &spans, recipe, Some(Rows::all(0..0)));
        self.known.cells.insert(decl, id);
        Ok(Err(id))
    }

    /// The slot that opens a leaf, laid out here if no scope that the region holds has it.
    fn open(&mut self, node: &Placed<false>, leaf: &Leaf) -> VortexResult<Id> {
        if let Some(id) = self.known.opens.get(&node.own()) { return Ok(*id) }
        let (from, inputs, spans) = self.needs(node, leaf.inputs())?;
        let opening = leaf.clone();
        let recipe = self.parse(from, move |inputs| opening.open(inputs));
        let id = self.push(Work::Open(node.own()), 0..node.plan.rows(), &inputs, &spans, recipe, Some(Rows::all(0..0)));
        self.known.opens.insert(node.own(), id);
        Ok(id)
    }

    /// Lays out what opens the leaves below `node`, which nobody has asked yet. A key is laid out
    /// in one scope, so the leaves of a column that several regions will read, such as the flags
    /// of deleted rows over several groups, are laid out before the region is cut. A part whose
    /// plan is not open is left to the region that reads it.
    pub fn opens(&mut self, node: &Placed<false>) -> VortexResult<()> {
        match node.plan.shape() {
            Shape::Leaf(leaf) => drop(self.open(node, leaf)?),
            Shape::Concat { row_ends, .. } => for i in 0..row_ends.len() { self.opens(&node.piece(i)?)?; },
            Shape::Dict { .. } => {
                let (codes, values) = node.dictionary()?;
                self.opens(&codes)?;
                self.opens(&values)?;
            }
            Shape::Validity { .. } => {
                let (child, valid) = node.nullable()?;
                self.opens(&child)?;
                self.opens(&valid)?;
            }
            Shape::Struct { .. } | Shape::Deletes { .. } | Shape::Unopened(_) | Shape::Packed(_) => {}
        }
        Ok(())
    }

    /// The plan that the cell of an unopened or packed node gave, placed. None if the cell must be
    /// made first, which is then a gate.
    fn below(&mut self, node: &Placed<false>, cell: &Arc<dyn AnyCell>) -> VortexResult<Option<Placed<false>>> {
        if !self.known.opened.contains_key(&node.id()) {
            match self.cell(node, cell)? {
                Ok(value) => drop(self.known.opened.insert(node.id(), value)),
                Err(id) => {
                    self.gates.push((node.id(), id));
                    return Ok(None);
                }
            }
        }
        let plan = self.known.opened.get(&node.id()).and_then(|value| value.downcast_ref::<Arc<ColumnPlan>>());
        let plan = Arc::clone(plan.ok_or_else(|| vortex_err!("the cell of {:?} gave no plan", node.id()))?);
        node.opened(plan).map(Some)
    }

    /// The slot whose value says of each selected row of the node's `rows` whether it is valid, as
    /// a boolean array without nulls. Where the plan stores validity apart only that is laid out.
    /// Elsewhere it is taken from the values. The arguments and None are those of [`Self::column`].
    pub fn validity(&mut self, node: &Placed<false>, rows: Range<u64>, domain: Option<u64>, under: &Rows) -> VortexResult<Option<Id>> {
        let address = |rows: &Range<u64>| domain.map(|first| first + node.start + rows.start..first + node.start + rows.end);
        let whole = domain.is_none().then(|| Rows::all(rows.clone()));
        match node.plan.shape() {
            Shape::Validity { .. } => self.column(&node.nullable()?.1, rows, domain, under),
            Shape::Unopened(cell) | Shape::Packed(cell) => {
                let Some(below) = self.below(node, &cell.erase())? else { return Ok(None) };
                let end = below.plan.rows();
                self.validity(&below, rows.start.min(end)..rows.end.min(end), domain, under)
            }
            Shape::Concat { row_ends, .. } => {
                let (mut parts, mut pieces) = (Parts::default(), vec![]);
                for i in row_ends.partition_point(|&end| end <= rows.start)..row_ends.len() {
                    let start = if i == 0 { 0 } else { row_ends[i - 1] };
                    let part = start.max(rows.start)..row_ends[i].min(rows.end);
                    if start >= rows.end { break }
                    if part.is_empty() || address(&part).is_some_and(|abs| !under.meets(&abs)) { continue }
                    pieces.push(parts.add(self.validity(&node.piece(i)?, part.start - start..part.end - start, domain, under)?));
                }
                if let [one] = parts.0.as_slice() { return Ok(*one) }
                Ok(self.join(node.valid(), rows, parts, whole, under, move |arrays, _, _| {
                    let pieces = pieces.iter().map(|piece| piece.of(arrays)).collect::<VortexResult<Vec<_>>>()?;
                    Ok(ChunkedArray::try_new(pieces, DType::Bool(Nullability::NonNullable))?.into_array())
                }))
            }
            _ => {
                let mut parts = Parts::default();
                let values = parts.add(self.column(node, rows.clone(), domain, under)?);
                Ok(self.join(node.valid(), rows, parts, whole, under, move |arrays, _, _| {
                    let values = values.of(arrays)?;
                    Ok(values.validity()?.to_array(values.len()))
                }))
            }
        }
    }

    /// The slot whose value is the node's `rows` as an array, of the rows that `under` selects.
    /// `domain` is the address of the row that the node's `start` counts from. Without one the
    /// rows are a domain of their own, such as the values of a dictionary, and are read whole.
    /// None if a plan below must be opened first, or with `probe`.
    pub fn column(&mut self, node: &Placed<false>, rows: Range<u64>, domain: Option<u64>, under: &Rows) -> VortexResult<Option<Id>> {
        let address = |rows: &Range<u64>| domain.map(|first| first + node.start + rows.start..first + node.start + rows.end);
        let (abs, whole) = (address(&rows), domain.is_none().then(|| Rows::all(rows.clone())));
        match node.plan.shape() {
            Shape::Unopened(cell) | Shape::Packed(cell) => {
                let Some(below) = self.below(node, &cell.erase())? else { return Ok(None) };
                // A plan that did not know its rows says after it is opened how many there are.
                let end = below.plan.rows();
                self.column(&below, rows.start.min(end)..rows.end.min(end), domain, under)
            }
            Shape::Validity { .. } => {
                let (child, valid) = node.nullable()?;
                let mut parts = Parts::default();
                let values = parts.add(self.column(&child, rows.clone(), domain, under)?);
                let valid = parts.add(self.column(&valid, rows.clone(), domain, under)?);
                Ok(self.join(node.own(), rows, parts, whole, under, move |arrays, _, ctx| {
                    Ok(MaskedArray::try_new(values.of(arrays)?, Validity::Array(valid.of(arrays)?), ctx)?.into_array())
                }))
            }
            Shape::Leaf(leaf) => {
                if self.probe { return Ok(None) }
                let open = self.open(node, leaf)?;
                let (codec, local) = (Arc::clone(leaf.codec()), rows.clone());
                let recipe = self.make(move |inputs, ctx| {
                    let mask = mask(inputs.under, &abs, &local)?;
                    let piece = Piece { opened: held(inputs.values.first().copied().flatten())?, rows: local.clone(), mask: mask.clone() };
                    let array = codec.decode_erased(&[piece], ctx)?;
                    vortex_ensure!(array.len() == mask.true_count(), "a codec returned {} rows for {}", array.len(), mask.true_count());
                    let weight = usize::try_from(array.nbytes())?;
                    Ok((array, weight))
                });
                Ok(Some(self.decode(node.own(), rows, &[input(&open)], recipe, whole, under)))
            }
            Shape::Concat { row_ends, .. } => {
                let (mut parts, mut pieces) = (Parts::default(), vec![]);
                for i in row_ends.partition_point(|&end| end <= rows.start)..row_ends.len() {
                    let start = if i == 0 { 0 } else { row_ends[i - 1] };
                    let part = start.max(rows.start)..row_ends[i].min(rows.end);
                    if start >= rows.end { break }
                    // A piece with no selected row is not laid out.
                    if part.is_empty() || address(&part).is_some_and(|abs| !under.meets(&abs)) { continue }
                    pieces.push(parts.add(self.column(&node.piece(i)?, part.start - start..part.end - start, domain, under)?));
                }
                if let [one] = parts.0.as_slice() { return Ok(*one) }
                let dtype = node.plan.dtype().clone();
                Ok(self.join(node.own(), rows, parts, whole, under, move |arrays, _, _| {
                    let pieces = pieces.iter().map(|piece| piece.of(arrays)).collect::<VortexResult<Vec<_>>>()?;
                    Ok(ChunkedArray::try_new(pieces, dtype.clone())?.into_array())
                }))
            }
            Shape::Dict { .. } => {
                let (codes, values) = node.dictionary()?;
                let mut parts = Parts::default();
                let codes = parts.add(self.column(&codes, rows.clone(), domain, under)?);
                let dicts = &mut self.known.dictionaries;
                let index = dicts.iter().position(|(p,_)| Arc::ptr_eq(&p.plan,&values.plan))
                    .unwrap_or_else(|| {
                        dicts.push((values,None));
                        dicts.len()-1
                    });
                let (placed,slot) = dicts[index].clone();
                let values = if let Some(id) = slot { parts.add(Some(id)) } else {
                    let id = self.column(&placed,0..placed.plan.rows(),None,under)?;
                    self.known.dictionaries[index].1 = id;
                    parts.add(id)
                };
                Ok(self.join(node.own(), rows, parts, whole, under, move |arrays, _, ctx| {
                    let values = Dictionary::new(Arc::new(values.of(arrays)?));
                    values.select(values.checked(codes.of(arrays)?, ctx)?)
                }))
            }
            Shape::Deletes { .. } => vortex_bail!("{:?} is a column and has deletes", node.id()),
            Shape::Struct { .. } => {
                let names = node.plan.dtype().as_struct_fields().names().clone();
                let mut parts = Parts::default();
                let mut fields = vec![];
                for i in 0..names.len() { fields.push(parts.add(self.column(&node.field(i)?, rows.clone(), domain, under)?)); }
                let local = rows.clone();
                Ok(self.join(node.own(), rows, parts, whole, under, move |arrays, inputs, _| {
                    let fields = fields.iter().map(|field| field.of(arrays)).collect::<VortexResult<Vec<_>>>()?;
                    let len = mask(inputs.under, &abs, &local)?.true_count();
                    Ok(StructArray::try_new(names.clone(), fields, len, Validity::NonNullable)?.into_array())
                }))
            }
        }
    }

    /// The slot of a node's work `own`, which puts the arrays of `parts` together.
    fn join(
        &mut self, own: Decl, rows: Range<u64>, parts: Parts, whole: Option<Rows>, under: &Rows,
        run: impl Fn(&[ArrayRef], &seam::Inputs<'_, Engine>, &mut ExecutionCtx) -> VortexResult<ArrayRef> + Send + Sync + 'static,
    ) -> Option<Id> {
        let parts = parts.0.into_iter().collect::<Option<Vec<_>>>()?;
        if self.probe { return None }
        let recipe = self.make(move |inputs, ctx| {
            let arrays = inputs.values.iter().map(|value| array(*value)).collect::<VortexResult<Vec<_>>>()?;
            let joined = run(&arrays, inputs, ctx)?;
            let weight = usize::try_from(joined.nbytes())?;
            Ok((joined, weight))
        });
        let inputs: Vec<Input> = parts.iter().map(input).collect();
        Some(self.decode(own, rows, &inputs, recipe, whole, under))
    }

    /// The slot that decodes `own` for `rows`, laid out here unless the region has laid it out for
    /// the same selection: validity that was asked alone is asked again with its values.
    fn decode(&mut self, own: Decl, rows: Range<u64>, inputs: &[Input], recipe: Run, whole: Option<Rows>, under: &Rows) -> Id {
        let key = (own, rows.clone(), whole.clone().unwrap_or_else(|| under.clone()));
        if let Some(id) = self.known.decoded.get(&key) { return *id }
        let id = self.push(Work::Decode(own), rows, inputs, &[], recipe, whole);
        self.known.decoded.insert(key, id);
        id
    }
}
