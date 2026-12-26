//! Lays out slots: a cell, a leaf, and what puts a column together from what is below it.
//!
//! A slot's value is what today's recipes give: a cell's or an opened leaf's [`plan::Value`], or
//! an array for anything decoded. Lists are in `list.rs`, and what a region keeps of its slots in
//! `known.rs`.

use std::any::Any;
use std::ops::Range;
use std::sync::Arc;

use scandal_next_core::seam::{self, Decl, Input, Layout, Name, Recipes, Scope, Selection, Step, Value, Work};
use vortex_array::arrays::{ChunkedArray, ConstantArray, MaskedArray, StructArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use super::known::{Gate, Id, Known, Laid, Of, Parts, array, held, input, mask};
use super::place::Sources;
use super::{Engine, Placed, Rows};
use crate::plan::{self, AnyCell, ColumnPlan, Dictionary, Leaf, Need, Object, Piece, Shape};

pub(super) struct Shared {
    /// What the scan was opened with.
    pub objects: Vec<Object>,
    pub session: VortexSession,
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

/// One scope being laid out. With `probe`, only what must be made before the region can lay
/// out what is below a node, which is then in `gates`.
pub(super) struct Lay<'a> {
    pub shared: &'a Shared,
    pub known: &'a mut Known,
    pub probe: bool,
    pub layout: Layout,
    runs: Vec<Run>,
    pub gates: Vec<(Gate, Id)>,
}

impl<'a> Lay<'a> {
    pub fn new(shared: &'a Shared, known: &'a mut Known, layout: Layout, probe: bool) -> Self {
        Self { shared, known, probe, layout, runs: vec![], gates: vec![] }
    }

    /// The scope brings the objects: while it is held, a span may name them. For the scope of a
    /// node that lists them, which every region below holds to its end.
    pub fn bring<'o>(&mut self, objects: impl IntoIterator<Item = &'o Object>) {
        for object in objects {
            self.layout.source(Name { object: &object.name, revision: &object.revision });
        }
    }

    /// A column that lists objects brings them in the scope that reads it.
    fn listed(&mut self, node: &Placed<false>) {
        let objects = Arc::clone(node.plan.objects());
        self.bring(objects.iter().map(|(_, object)| object));
    }

    /// The scope, if it has a slot or brings a source, and the cells that open plans.
    pub fn finish(self) -> (Option<Scope<Engine>>, Vec<(Gate, Id)>) {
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

    fn span(sources: &Sources, span: plan::Span) -> VortexResult<seam::Span> {
        Ok(seam::Span::new(sources.get(span.object)?, span.offset..span.offset + u64::from(span.len)))
    }

    /// `sources` are what the spans among `needs` number.
    fn needs<const R: bool>(&mut self, node: &Placed<R>, needs: &[Need], sources: &Sources) -> VortexResult<(Vec<From>, Vec<Input>, Vec<seam::Span>)> {
        let (mut from, mut inputs, mut spans) = (vec![], vec![], vec![]);
        for need in needs {
            from.push(match need {
                Need::Bytes(span) => {
                    spans.push(Self::span(sources, *span)?);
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
    fn parse(&self, from: Vec<From>, sources: Sources, run: impl Fn(&plan::Inputs) -> VortexResult<plan::Step<plan::Value>> + Send + Sync + 'static) -> Run {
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
        let (decl, sources) = node.declared(cell)?;
        if let Some(id) = self.known.cells.get(&decl) { return Ok(Err(*id)) }
        let (from, inputs, spans) = self.needs(node, cell.inputs(), &sources)?;
        let (parsed, session) = (Arc::clone(cell), self.shared.session.clone());
        let recipe = self.parse(from, sources, move |inputs| parsed.parse_in(inputs, Some(&session)));
        let id = self.push(Work::Cell(decl), 0..0, &inputs, &spans, recipe, Some(Rows::all(0..0)));
        self.known.cells.insert(decl, id);
        Ok(Err(id))
    }

    /// The slot that opens a leaf, laid out here if no scope that the region holds has it.
    fn open(&mut self, node: &Placed<false>, leaf: &Leaf) -> VortexResult<Id> {
        if let Some(id) = self.known.opens.get(&node.own()) { return Ok(*id) }
        let sources = node.sources();
        let (from, inputs, spans) = self.needs(node, leaf.inputs(), &sources)?;
        let opening = leaf.clone();
        let recipe = self.parse(from, sources, move |inputs| opening.open(inputs));
        let id = self.push(Work::Open(node.own()), 0..node.plan.rows(), &inputs, &spans, recipe, Some(Rows::all(0..0)));
        self.known.opens.insert(node.own(), id);
        Ok(id)
    }

    /// Lays out what opens the leaves below `node`, which nobody has asked yet. A key is laid out
    /// in one scope, so the leaves of a column that several regions will read, such as the flags
    /// of deleted rows over several groups, are laid out before the region is cut. A part whose
    /// plan is not open is left to the region that reads it.
    pub fn opens(&mut self, node: &Placed<false>) -> VortexResult<()> {
        self.listed(node);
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
            Shape::Struct { .. } | Shape::List { .. } | Shape::Deletes { .. } | Shape::Unopened(_) | Shape::Packed(_) => {}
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
                    self.gates.push((Gate::Plan(node.id()), id));
                    return Ok(None);
                }
            }
        }
        let plan = self.known.opened.get(&node.id()).and_then(|value| value.downcast_ref::<Arc<ColumnPlan>>());
        let plan = Arc::clone(plan.ok_or_else(|| vortex_err!("the cell of {:?} gave no plan", node.id()))?);
        node.opened(plan).map(Some)
    }

    /// The slot whose value says of each selected row of the node's `rows` whether it is valid, as
    /// a boolean array without nulls. Where the plan stores validity apart only that is laid out,
    /// and nothing is read for lists that are never null. Elsewhere it is taken from the values.
    /// The arguments and None are those of [`Self::column`].
    pub fn validity(&mut self, node: &Placed<false>, rows: Range<u64>, of: Of<'_>) -> VortexResult<Option<Id>> {
        let (abs, whole) = (of.address(node, &rows), of.whole());
        self.reached(node)?;
        self.listed(node);
        match node.plan.shape() {
            Shape::Validity { .. } => self.column(&node.nullable()?.1, rows, of),
            Shape::Unopened(cell) | Shape::Packed(cell) => {
                let Some(below) = self.below(node, &cell.erase())? else { return Ok(None) };
                let end = below.plan.rows();
                self.validity(&below, rows.start.min(end)..rows.end.min(end), of)
            }
            Shape::List { .. } => {
                if self.probe { return Ok(None) }
                let recipe = self.make(move |inputs, _| {
                    let len = mask(inputs.under, &abs)?.true_count();
                    Ok((ConstantArray::new(Scalar::bool(true, Nullability::NonNullable), len).into_array(), 0))
                });
                Ok(Some(self.decode(node.valid(), rows, &[], recipe, whole, of.rows)))
            }
            Shape::Concat { row_ends, .. } => {
                let (mut parts, mut pieces) = (Parts::default(), vec![]);
                for i in row_ends.partition_point(|&end| end <= rows.start)..row_ends.len() {
                    let start = if i == 0 { 0 } else { row_ends[i - 1] };
                    let part = start.max(rows.start)..row_ends[i].min(rows.end);
                    if start >= rows.end { break }
                    if part.is_empty() || !of.rows.meets(&of.address(node, &part)) { continue }
                    pieces.push(parts.add(self.validity(&node.piece(i)?, part.start - start..part.end - start, of)?));
                }
                if let Some(one) = parts.only() { return Ok(one) }
                Ok(self.join(node.valid(), rows, parts, whole, of.rows, move |arrays, _, _| {
                    let pieces = pieces.iter().map(|piece| piece.of(arrays)).collect::<VortexResult<Vec<_>>>()?;
                    Ok(ChunkedArray::try_new(pieces, DType::Bool(Nullability::NonNullable))?.into_array())
                }))
            }
            _ => {
                let mut parts = Parts::default();
                let values = parts.add(self.column(node, rows.clone(), of)?);
                Ok(self.join(node.valid(), rows, parts, whole, of.rows, move |arrays, _, _| {
                    let values = values.of(arrays)?;
                    Ok(values.validity()?.to_array(values.len()))
                }))
            }
        }
    }

    /// The slot whose value is the node's `rows` as an array, of the rows that `of` selects. None
    /// if something below must be made first, which is then a gate, or with `probe`.
    pub fn column(&mut self, node: &Placed<false>, rows: Range<u64>, of: Of<'_>) -> VortexResult<Option<Id>> {
        let (abs, whole) = (of.address(node, &rows), of.whole());
        self.reached(node)?;
        self.listed(node);
        match node.plan.shape() {
            Shape::Unopened(cell) | Shape::Packed(cell) => {
                let Some(below) = self.below(node, &cell.erase())? else { return Ok(None) };
                // A plan that did not know its rows says after it is opened how many there are.
                let end = below.plan.rows();
                self.column(&below, rows.start.min(end)..rows.end.min(end), of)
            }
            Shape::List { .. } => self.list(node, rows, of),
            Shape::Validity { .. } => {
                let (child, valid) = node.nullable()?;
                let mut parts = Parts::default();
                let values = parts.add(self.column(&child, rows.clone(), of)?);
                let valid = parts.add(self.column(&valid, rows.clone(), of)?);
                Ok(self.join(node.own(), rows, parts, whole, of.rows, move |arrays, _, ctx| {
                    Ok(MaskedArray::try_new(values.of(arrays)?, Validity::Array(valid.of(arrays)?), ctx)?.into_array())
                }))
            }
            Shape::Leaf(leaf) => {
                if self.probe { return Ok(None) }
                let open = self.open(node, leaf)?;
                let (codec, local) = (Arc::clone(leaf.codec()), rows.clone());
                let recipe = self.make(move |inputs, ctx| {
                    let mask = mask(inputs.under, &abs)?;
                    let piece = Piece { opened: held(inputs.values.first().copied().flatten())?, rows: local.clone(), mask: mask.clone() };
                    let array = codec.decode_erased(&[piece], ctx)?;
                    vortex_ensure!(array.len() == mask.true_count(), "a codec returned {} rows for {}", array.len(), mask.true_count());
                    let weight = usize::try_from(array.nbytes())?;
                    Ok((array, weight))
                });
                Ok(Some(self.decode(node.own(), rows, &[input(&open)], recipe, whole, of.rows)))
            }
            Shape::Concat { row_ends, .. } => {
                let (mut parts, mut pieces) = (Parts::default(), vec![]);
                for i in row_ends.partition_point(|&end| end <= rows.start)..row_ends.len() {
                    let start = if i == 0 { 0 } else { row_ends[i - 1] };
                    let part = start.max(rows.start)..row_ends[i].min(rows.end);
                    if start >= rows.end { break }
                    // A piece with no selected row is not laid out.
                    if part.is_empty() || !of.rows.meets(&of.address(node, &part)) { continue }
                    pieces.push(parts.add(self.column(&node.piece(i)?, part.start - start..part.end - start, of)?));
                }
                if let Some(one) = parts.only() { return Ok(one) }
                let dtype = node.plan.dtype().clone();
                Ok(self.join(node.own(), rows, parts, whole, of.rows, move |arrays, _, _| {
                    let pieces = pieces.iter().map(|piece| piece.of(arrays)).collect::<VortexResult<Vec<_>>>()?;
                    Ok(ChunkedArray::try_new(pieces, dtype.clone())?.into_array())
                }))
            }
            Shape::Dict { .. } => {
                let (codes, values) = node.dictionary()?;
                let entries = values.plan.rows();
                let mut parts = Parts::default();
                let codes = parts.add(self.column(&codes, rows.clone(), of)?);
                // The values are rows of their own, read whole.
                let values = parts.add(self.column(&values, 0..entries, Of::own(&Rows::all(0..entries)))?);
                Ok(self.join(node.own(), rows, parts, whole, of.rows, move |arrays, _, ctx| {
                    let values = Dictionary::new(Arc::new(values.of(arrays)?));
                    values.select(values.checked(codes.of(arrays)?, ctx)?)
                }))
            }
            Shape::Deletes { .. } => vortex_bail!("{:?} is a column and has deletes", node.id()),
            Shape::Struct { .. } => {
                let names = node.plan.dtype().as_struct_fields().names().clone();
                let mut parts = Parts::default();
                let mut fields = vec![];
                for i in 0..names.len() { fields.push(parts.add(self.column(&node.field(i)?, rows.clone(), of)?)); }
                Ok(self.join(node.own(), rows, parts, whole, of.rows, move |arrays, inputs, _| {
                    let fields = fields.iter().map(|field| field.of(arrays)).collect::<VortexResult<Vec<_>>>()?;
                    let len = mask(inputs.under, &abs)?.true_count();
                    Ok(StructArray::try_new(names.clone(), fields, len, Validity::NonNullable)?.into_array())
                }))
            }
        }
    }

    /// A node is laid out by a region that can use it.
    fn reached(&self, node: &Placed<false>) -> VortexResult<()> {
        let (rows, reach) = (self.layout.rows(), &node.reach);
        vortex_ensure!(reach.is_empty() || reach.start < rows.end && rows.start < reach.end, "{:?} reaches the rows {reach:?} and is laid out for {rows:?}", node.id());
        Ok(())
    }

    /// The slot of a node's work `own`, which puts the arrays of `parts` together.
    pub(super) fn join(
        &mut self, own: Decl, rows: Range<u64>, parts: Parts, whole: Option<Rows>, under: &Rows,
        run: impl Fn(&[ArrayRef], &seam::Inputs<'_, Engine>, &mut ExecutionCtx) -> VortexResult<ArrayRef> + Send + Sync + 'static,
    ) -> Option<Id> {
        let parts = parts.ids()?;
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
    pub(super) fn decode(&mut self, own: Decl, rows: Range<u64>, inputs: &[Input], recipe: Run, whole: Option<Rows>, under: &Rows) -> Id {
        let key = (own, rows.clone(), whole.clone().unwrap_or_else(|| under.clone()));
        if let Some(id) = self.known.decoded.get(&key) { return *id }
        let id = self.push(Work::Decode(own), rows, inputs, &[], recipe, whole);
        self.known.decoded.insert(key, id);
        id
    }
}
