//! Assemble the dependency closure of a choice. Ordering is topological.
//! A cut retains only work whose declaring node crosses it.
use std::ops::Range;
use std::sync::Arc;

use scandal_next_core::seam::{Ask, Decl, Input, Inputs, Made, Node, Name, Selection, Source, Layout as ScopeLayout, Span, Step, Value, Work};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_array::arrays::{ChunkedArray, PrimitiveArray};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::lattice::{Engine, Lattice, Rows};
use crate::plan::{self, AnyCell, Leaf, Need, Piece};
use crate::recipes::{self, Program, Recipe};

pub(in crate::lattice) type Id = (u16, u32);

#[derive(Clone)]
pub(in crate::lattice) struct Place {
    pub node: Arc<Node>,
    pub rows: Range<u64>,
    pub own: Decl,
}

impl Place {
    pub fn new(node: Arc<Node>, rows: Range<u64>) -> Self {
        let own = node.declare();
        Self { node, rows, own }
    }

    pub fn child(&self, index: usize, rows: Range<u64>) -> VortexResult<Self> {
        Ok(Self::new(Arc::new(self.node.child(index.try_into()?)), rows))
    }
}

#[derive(Clone)]
struct Paid {
    work: Work,
    rows: Range<u64>,
    under: Rows,
    end: u64,
    id: Id,
    value: Option<Value>,
}

#[derive(Default, Clone)]
pub(in crate::lattice) struct Slots {
    sources: Arc<[Source]>,
    paid: Vec<Paid>,
    tables: Vec<(Id,Place,u64)>,
    cells: Vec<(Arc<dyn AnyCell>, Decl, u64)>,
    pub spans: Vec<(plan::Span, u64)>,
    pending: Vec<(u16,u32,Rows)>,
    waiting: usize,
    pub ns: u64,
    pub failure: Option<Id>,
}

impl Slots {
    // Failed layout never reaches Enter. Forget precisely this pending tail.
    pub fn discard_layout(&mut self) {
        self.paid.truncate(self.paid.len() - self.pending.len());
        self.pending.clear();
    }

    pub fn suffix(&mut self, at: u64) {
        if self.paid.last().is_some_and(|p| p.end <= at) { self.waiting = 0; }
        self.paid.retain(|p| p.end > at);
        self.tables.retain(|(_,_,end)| *end > at);
        self.cells.retain(|(_,_,end)| *end > at);
        self.spans.retain(|(_,end)| *end > at);
    }

    pub fn hold(&mut self, place: &Place, cells: &[Arc<dyn AnyCell>]) {
        for cell in cells { self.declare(place, cell); }
    }

    fn declare(&mut self, place: &Place, cell: &Arc<dyn AnyCell>) -> (Decl,u64) {
        if let Some((_,d,end)) = self.cells.iter().find(|(c,..)| Arc::ptr_eq(cell,c)) {
            return (*d,*end)
        }
        let decl = place.node.declare();
        self.cells.push((cell.clone(),decl,place.rows.end));
        (decl,place.rows.end)
    }

    // Several Dict nodes may refer to one ancestor's declared table. Its
    // first values child supplies the expression keys for the whole scope.
    pub fn table_domain(&mut self, id: Id, at: &Place, rows: u64) -> VortexResult<(Place,u64)> {
        if let Some((_,place,end)) = self.tables.iter().find(|(key,..)| *key == id) {
            return Ok((place.clone(),*end))
        }
        let place = at.child(1,0..rows)?;
        let end = self.paid.iter().find(|p| p.id == id).unwrap().end;
        self.tables.push((id,place.clone(),end));
        Ok((place,end))
    }

    pub fn decoded(&self, decl: &Decl) -> bool { self.paid.iter().any(|p| matches!(&p.work, Work::Decode(d) if d == decl)) }

    pub fn entries(&self, values: &plan::ColumnPlan) -> Option<u64> {
        if values.rows() != u64::MAX { return Some(values.rows()) }
        let cell = values.entries().erase();
        let (_,decl,_) = self.cells.iter().find(|(c,..)| Arc::ptr_eq(c,&cell))?;
        let p = self.paid.iter().find(|p| matches!(&p.work,Work::Cell(k) if k == decl))?;
        let value = held(p.value.as_ref()).ok()?;
        Some(value.downcast_ref::<crate::condition::Dictionary>()?.array.len() as u64)
    }

    pub fn paid(&self, cell: &Arc<dyn AnyCell>) -> bool {
        self.cells.iter().any(|(c,d,_)| Arc::ptr_eq(c,cell) && self.paid.iter().any(|p| matches!(&p.work,Work::Cell(k) if k == d)))
    }

    pub fn value(&self, id: Id) -> Option<&Value> {
        self.paid.iter().find(|p| p.id == id)?.value.as_ref()
    }

    pub fn receive(&mut self, made: &[Made<'_,Engine>]) -> Option<Ask<Engine>> {
        if !self.pending.is_empty() {
            self.waiting = self.pending.len();
            self.failure = None;
            self.ns = 0;
            return Some(Ask::Slots(std::mem::take(&mut self.pending)))
        }
        for m in made {
            self.waiting -= 1;
            self.ns = self.ns.saturating_add(m.ns);
            let id = (m.scope,m.slot);
            match m.value {
                Ok(v) => {
                    let p = self.paid.iter_mut().rev().find(|p| p.id == id).unwrap();
                    if matches!(p.work,Work::Cell(_) | Work::Eval(..) | Work::Emit) { p.value = Some(v.clone()); }
                }
                Err(_) => self.failure = Some(id),
            }
        }
        (self.waiting > 0).then_some(Ask::Wait)
    }

    pub fn layout<'a>(&'a mut self, l: &'a Lattice, start: u64) -> Layout<'a> {
        let at = (1..=u16::MAX).find(|&n| !self.paid.iter().any(|p| p.id.0 == n)).expect("scope count");
        Layout { l, book: self, at, start, args: vec![], program: Program::default() }
    }
}

pub(in crate::lattice) struct Layout<'a> {
    pub l: &'a Lattice,
    pub book: &'a mut Slots,
    at: u16,
    start: u64,
    args: Vec<(Vec<Input>, Vec<Span>)>,
    program: Program,
}

impl Layout<'_> {
    pub fn enter(self) -> Option<Ask<Engine>> {
        let count = self.args.len();
        if count == 0 { return None }
        let first = self.book.paid.len() - count;
        let slots = &mut self.book.paid[first..];
        let end = slots.iter().map(|p| p.end).max()?;
        let node = Node::root(&self.l.name).id();
        let mut layout = ScopeLayout::new(self.at,node,self.start..end);
        for (p,(inputs,spans)) in slots.iter_mut().zip(self.args) {
            p.end = end;
            layout.slot(p.work,p.rows.clone(),&inputs,&spans);
        }
        Some(Ask::Enter(layout.with(Box::new(self.program))))
    }

    pub fn find(&self, work: &Work, rows: &Range<u64>, under: &Rows) -> Option<Id> {
        self.book.paid.iter().find(|p| &p.work == work && &p.rows == rows && &p.under == under).map(|p| p.id)
    }

    pub fn push(&mut self, work: Work, rows: Range<u64>, under: Rows, end: u64, needs: Vec<Id>, recipe: Recipe) -> Id {
        if let Some(id) = self.find(&work,&rows,&under) { return id }
        let id = (self.at,self.args.len() as u32);
        let inputs = needs.into_iter().map(|(scope,slot)| Input { scope, slot, required: true }).collect();
        self.book.paid.push(Paid { work, rows, under: under.clone(), end, id, value: None });
        self.book.pending.push((id.0,id.1,under));
        self.args.push((inputs,vec![]));
        self.program.0.push(recipe);
        id
    }

    pub fn cell(&mut self, at: &Place, cell: Arc<dyn AnyCell>) -> VortexResult<Id> {
        let (decl,end) = self.book.declare(at,&cell);
        let work = Work::Cell(decl);
        if let Some(p) = self.book.paid.iter().find(|p| p.work == work) { return Ok(p.id) }
        let session = self.l.session.clone();
        self.bind(at,work,0..1,end,cell.inputs().to_vec(),move |args| cell.parse_in(args,Some(&session)))
    }

    fn bind(&mut self, at: &Place, work: Work, rows: Range<u64>, end: u64, needs: Vec<Need>,
            make: impl Fn(&plan::Inputs) -> VortexResult<plan::Step<plan::Value>> + Send + Sync + 'static) -> VortexResult<Id> {
        let mut inputs = vec![];
        let mut spans = vec![];
        let mut order = vec![];
        for need in needs {
            match need {
                Need::Value(c) if c.ready().is_some() => order.push(Some(c.ready())),
                Need::Value(c) => { inputs.push(self.cell(at,c)?); order.push(Some(None)) }
                Need::Bytes(b) => {
                    spans.push(span(&self.book.sources,b)?);
                    self.book.spans.push((b,end));
                    order.push(None);
                }
            }
        }
        let sources = self.book.sources.clone();
        let recipe = Box::new(move |input: Inputs<'_,Engine>| {
            let mut bytes = input.bytes.iter().map(|b| plan::Input::Bytes(b.0.clone()));
            let mut values = input.values.iter().copied();
            let mut args = Vec::new();
            for slot in &order {
                args.push(match slot {
                    None => bytes.next().ok_or_else(|| vortex_err!("missing span"))?,
                    Some(Some(v)) => plan::Input::Value(v.clone()),
                    Some(None) => plan::Input::Value(held(values.next().flatten())?),
                });
            }
            args.extend(bytes);
            Ok(match make(&plan::Inputs(&args))? {
                plan::Step::Ready(v,n) => Step::Ready(Value::new(v),n),
                plan::Step::More(needs) => Step::More(needs.into_iter().map(|need| {
                    let Need::Bytes(b) = need else { vortex_bail!("the seam cannot extend a recipe with a cell") };
                    span(&sources,b)
                }).collect::<VortexResult<_>>()?),
            })
        });
        let id = self.push(work,rows.clone(),Rows::all(rows),end,inputs,recipe);
        self.args[id.1 as usize].1 = spans;
        Ok(id)
    }

    pub fn leaf(&mut self, at: &Place, leaf: &Leaf, rows: Range<u64>, under: Rows) -> VortexResult<Id> {
        let work = Work::Decode(at.own);
        if let Some(id) = self.find(&work,&rows,&under) { return Ok(id) }
        if let Some(p) = self.book.paid.iter().find(|p| p.work == work && p.rows == rows &&
            under.as_set().difference(p.under.as_set()).is_empty()) {
            let recipe = recipes::narrow(self.l.session.clone(),p.under.clone());
            return Ok(self.push(Work::Narrow(at.own),rows.clone(),under,rows.end,vec![p.id],recipe))
        }
        // A proof may have skipped some rows of a projected filter column.
        // Gather the overlap from paid decodes and decode only the difference.
        if let Some(id) = self.find(&Work::Narrow(at.own),&rows,&under) { return Ok(id) }
        let mut missing = under.as_set().clone();
        let mut pieces = vec![];
        for p in &self.book.paid {
            if p.work != work || p.rows != rows { continue }
            let common = missing.intersect(p.under.as_set());
            if !common.is_empty() {
                missing = missing.difference(&common);
                pieces.push((p.id,p.under.clone()));
            }
        }
        if !pieces.is_empty() {
            if !missing.is_empty() {
                let extra = Rows::from(missing);
                pieces.push((self.leaf(at,leaf,rows.clone(),extra.clone())?,extra));
            }
            let (needs,sets): (Vec<_>,Vec<_>) = pieces.into_iter().unzip();
            let dtype = leaf.codec().output_type();
            let recipe = Box::new(move |input: Inputs<'_,Engine>| {
                let arrays = input.values.iter().map(|v| v.and_then(Value::downcast_ref::<ArrayRef>).cloned()
                    .ok_or_else(|| vortex_err!("expected decoded piece"))).collect::<VortexResult<Vec<_>>>()?;
                let chunks = ChunkedArray::try_new(arrays,dtype.clone())?.into_array();
                let mut indices = vec![0u64; input.under.count().try_into()?];
                let mut offset = 0;
                for set in &sets {
                    let common = set.as_set().intersect(input.under.as_set());
                    let from = set.as_set().subset_positional_mask(&common);
                    let to = input.under.as_set().subset_positional_mask(&common);
                    let position = |(i,keep): (usize,bool)| keep.then_some(i);
                    let src = from.iter().enumerate().filter_map(position);
                    let dst = to.iter().enumerate().filter_map(position);
                    for (i,j) in src.zip(dst) {
                        indices[j] = offset + i as u64;
                    }
                    offset += set.count();
                }
                Ok(array_step(chunks.take(PrimitiveArray::from_iter(indices).into_array())?))
            });
            return Ok(self.push(Work::Narrow(at.own),rows.clone(),under,rows.end,needs,recipe))
        }
        let open = Work::Open(at.own);
        let len = at.rows.end - at.rows.start;
        let from = if let Some(p) = self.book.paid.iter().find(|p| p.work == open) { p.id } else {
            let reader = leaf.clone();
            self.bind(at,open,0..len,at.rows.end,leaf.inputs().to_vec(),move |args| reader.open(args))?
        };
        let (base,codec,session) = (at.rows.start,leaf.codec().clone(),self.l.session.clone());
        let recipe = Box::new(move |input: Inputs<'_,Engine>| {
            let opened = held(input.values[0])?;
            let mask = input.under.as_set().slice_to_mask(input.rows.clone()).ok_or_else(|| vortex_err!("empty piece"))?;
            let piece = Piece { opened, rows: input.rows.start-base..input.rows.end-base, mask };
            let array = codec.decode_erased(&[piece],&mut ExecutionCtx::new(session.clone()))?;
            vortex_ensure!(array.len() as u64 == input.under.count(), "wrong decoded length");
            Ok(array_step(array))
        });
        Ok(self.push(work,rows.clone(),under,rows.end,vec![from],recipe))
    }
}

pub(in crate::lattice) fn held(value: Option<&Value>) -> VortexResult<plan::Value> {
    value.and_then(Value::downcast_ref).cloned().ok_or_else(|| vortex_err!("missing plan value"))
}

pub(in crate::lattice) fn array_step(array: ArrayRef) -> Step {
    let size = array.nbytes() as usize;
    Step::Ready(Value::new(array),size)
}

fn span(sources: &[Source], b: plan::Span) -> VortexResult<Span> {
    let source = sources.get(b.object as usize).ok_or_else(|| vortex_err!("missing object {}",b.object))?;
    Ok(Span::new(*source,b.offset..b.offset.checked_add(b.len.into()).ok_or_else(|| vortex_err!("span overflow"))?))
}

impl Slots {
    pub fn name(&mut self, l: &Lattice, rows: Range<u64>) -> Option<Ask<Engine>> {
        if !self.sources.is_empty() || l.sources.is_empty() { return None }
        let mut layout = ScopeLayout::new(0, Node::root(&l.name).id(), rows);
        self.sources = l.sources.iter().map(|o| layout.source(Name {
            object: &o.name, revision: &o.revision,
        })).collect();
        Some(Ask::Enter(layout.with(Box::<Program>::default())))
    }
}
