//! Assemble the dependency closure of a choice. Ordering is topological.
//! A cut retains only work whose declaring node crosses it.
use std::ops::Range;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use scandal_next_core::seam::{Ask, Buffer, Decl, Input, Inputs, Made, Node, Name, Selection, Source, Layout as ScopeLayout, Span, Step, Value, Work, Standing, Standings};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_array::arrays::{ChunkedArray, PrimitiveArray};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::lattice::{Bytes,Engine, Lattice, Rows};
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

// Addresses for wiring dependencies. Only the core knows whether an
// address has been asked and which parts of its inputs still cost bytes.
#[derive(Clone)]
struct Address {
    rows: Range<u64>,
    under: Rows,
    id: Id,
}

#[derive(Default, Clone)]
pub(in crate::lattice) struct Slots {
    sources: Arc<[Source]>,
    addresses: FxHashMap<Work,SmallVec<[Address;1]>>,
    results: FxHashMap<Id,Option<Value>>,
    ends: FxHashMap<u16,u64>,
    tables: Vec<(Id,Place,u64)>,
    cells: Vec<(Arc<dyn AnyCell>, Decl, u64)>,
    retained: Vec<(u64,Arc<plan::Retained>)>,
    pending: Vec<(u16,u32,Rows)>,
    waiting: usize,
    wait_scope: u16,
    pub ns: u64,
    pub failure: Option<Id>,
}

impl Slots {
    pub fn suffix(&mut self, at: u64) {
        self.ends.retain(|_,end| *end > at);
        if !self.ends.contains_key(&self.wait_scope) { self.waiting = 0; }
        self.addresses.retain(|_,list| {
            list.retain(|a| self.ends.contains_key(&a.id.0));
            !list.is_empty()
        });
        self.results.retain(|id,_| self.ends.contains_key(&id.0));
        self.tables.retain(|(_,_,end)| *end > at);
        self.retained.retain(|(end,_)| *end > at);
        self.cells.retain(|(_,_,end)| *end > at);
    }

    pub fn hold(&mut self, place: &Place, cells: &[Arc<dyn AnyCell>]) {
        for cell in cells {
            if let Some(range) = cell.ready().and_then(|v| v.downcast::<plan::Retained>().ok()) {
                self.retained.push((place.rows.end,range));
            } else { self.declare(place, cell); }
        }
    }

    /// The plan may already hold the last bytes of a request in a footer.
    /// Charge and ask only for the prefix, using the same revision and key.
    fn prefix(&self, b: &mut plan::Span) -> Option<Bytes> {
        let tail = self.retained.iter().filter(|(_,r)| r.object == b.object)
            .filter_map(|(_,r)| b.suffix(r.offset,&r.bytes)).max_by_key(|s| s.len())?;
        b.len -= tail.len() as u32;
        Some(Bytes(tail))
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
        let end = self.ends[&id.0];
        self.tables.push((id,place.clone(),end));
        Ok((place,end))
    }

    fn find_work(&self, work: Work) -> Option<Id> {
        self.addresses.get(&work)?.first().map(|a| a.id)
    }

    pub fn decoded(&self, decl: &Decl, view: &dyn Standings) -> bool {
        self.addresses.get(&Work::Decode(*decl)).is_some_and(|list| list.iter().any(|a|
            matches!(view.standing(a.id.0,a.id.1),Some(Standing::Asked | Standing::Made))))
    }

    pub fn entries(&self, values: &plan::ColumnPlan) -> Option<u64> {
        if values.rows() != u64::MAX { return Some(values.rows()) }
        let cell = values.entries().erase();
        let (_,decl,_) = self.cells.iter().find(|(c,..)| Arc::ptr_eq(c,&cell))?;
        let value = held(self.value(self.find_work(Work::Cell(*decl))?)).ok()?;
        Some(value.downcast_ref::<crate::condition::Dictionary>()?.array.len() as u64)
    }

    pub fn outstanding(&self, cell: &Arc<dyn AnyCell>, view: &dyn Standings) -> bool {
        let Some((_,decl,_)) = self.cells.iter().find(|(c,..)| Arc::ptr_eq(c,cell)) else { return true };
        let Some(slot) = self.find_work(Work::Cell(*decl)) else { return true };
        !matches!(view.standing(slot.0,slot.1),Some(Standing::Asked | Standing::Made))
    }

    pub fn quote(&self, mut b: plan::Span) -> Span {
        self.prefix(&mut b);
        // A probable input can be priced before its object is named.
        let source = self.sources.get(b.object as usize).copied()
            .unwrap_or_else(|| Source::new(&b.object.to_le_bytes(), &[]));
        Span::new(source,b.offset..b.offset.saturating_add(b.len.into()))
    }

    pub fn observe(&mut self, id: Id) {
        self.results.entry(id).or_default();
    }

    pub fn value(&self, id: Id) -> Option<&Value> {
        self.results.get(&id)?.as_ref()
    }

    pub fn receive(&mut self, made: &[Made<'_,Engine>]) -> Option<Ask<Engine>> {
        if !self.pending.is_empty() {
            self.wait_scope = self.pending[0].0;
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
                    if let Some(result) = self.results.get_mut(&id) { *result = Some(v.clone()); }
                }
                Err(_) => self.failure = Some(id),
            }
        }
        (self.waiting > 0).then_some(Ask::Wait)
    }

    pub fn layout<'a>(&'a mut self, l: &'a Lattice, start: u64) -> Layout<'a> {
        let at = (1..=u16::MAX).find(|&n| !self.ends.contains_key(&n)).expect("scope count");
        Layout { l, slots: self, at, start, args: vec![], program: Program::default() }
    }
}

pub(in crate::lattice) struct Layout<'a> {
    pub l: &'a Lattice,
    pub slots: &'a mut Slots,
    at: u16,
    start: u64,
    args: Vec<(Work, Range<u64>, Vec<Input>, Vec<Span>)>,
    program: Program,
}

impl Layout<'_> {
    pub fn enter(self) -> Option<Ask<Engine>> {
        if self.args.is_empty() { return None }
        let node = Node::root(&self.l.name).id();
        let mut layout = ScopeLayout::new(self.at,node,self.start..self.slots.ends[&self.at]);
        for (work,rows,inputs,spans) in self.args {
            layout.slot(work,rows,&inputs,&spans);
        }
        Some(Ask::Enter(layout.with(Box::new(self.program))))
    }

    pub fn find(&self, work: &Work, rows: &Range<u64>, under: &Rows) -> Option<Id> {
        self.slots.addresses.get(work)?.iter().find(|p| &p.rows == rows && &p.under == under).map(|p| p.id)
    }

    pub fn push(&mut self, work: Work, rows: Range<u64>, under: Rows, end: u64, needs: Vec<Id>, recipe: Recipe) -> Id {
        if let Some(id) = self.find(&work,&rows,&under) { return id }
        let id = (self.at,self.args.len() as u32);
        let inputs = needs.into_iter().map(|(scope,slot)| Input { scope, slot, required: true }).collect();
        self.slots.addresses.entry(work).or_default().push(Address { rows: rows.clone(), under: under.clone(), id });
        if matches!(work, Work::Cell(_) | Work::Eval(..) | Work::Emit) {
            self.slots.results.insert(id,None);
        }
        let through = self.slots.ends.entry(self.at).or_default();
        *through = end.max(*through);
        self.slots.pending.push((id.0,id.1,under));
        self.args.push((work,rows,inputs,vec![]));
        self.program.0.push(recipe);
        id
    }

    pub fn cell(&mut self, at: &Place, cell: Arc<dyn AnyCell>) -> VortexResult<Id> {
        let (decl,end) = self.slots.declare(at,&cell);
        let work = Work::Cell(decl);
        if let Some(id) = self.slots.find_work(work) { return Ok(id) }
        let session = self.l.session.clone();
        self.bind(at,work,0..1,end,cell.inputs().to_vec(),move |args| cell.parse_in(args,Some(&session)))
    }

    fn bind(&mut self, at: &Place, work: Work, rows: Range<u64>, end: u64, needs: Vec<Need>,
            make: impl Fn(&plan::Inputs) -> VortexResult<plan::Step<plan::Value>> + Send + Sync + 'static) -> VortexResult<Id> {
        let mut inputs = vec![];
        let mut spans = vec![];
        let mut order = vec![];
        let mut tails = vec![];
        for need in needs {
            match need {
                Need::Value(c) if c.ready().is_some() => order.push(Some(c.ready())),
                Need::Value(c) => { inputs.push(self.cell(at,c)?); order.push(Some(None)) }
                Need::Bytes(mut b) => {
                    if let Some(tail) = self.slots.prefix(&mut b).or_else(|| (b.len == 0).then(Bytes::empty)) {
                        tails.push((order.len(),b.len,tail));
                    }
                    if b.len != 0 { spans.push(span(&self.slots.sources,b)?); }
                    order.push(None);
                }
            }
        }
        let sources = self.slots.sources.clone();
        let recipe = Box::new(move |input: Inputs<'_,Engine>| {
            let mut bytes = input.bytes.iter();
            let mut tails = tails.iter().peekable();
            let mut values = input.values.iter().copied();
            let mut args = Vec::new();
            for slot in &order {
                args.push(match slot {
                    None => {
                        let mut next = || bytes.next().cloned().ok_or_else(|| vortex_err!("missing span"));
                        let b = match tails.next_if(|(i,_,_)| *i == args.len()) {
                            Some((_,0,tail)) => tail.clone(),
                            Some((_,_,tail)) => Bytes::concat(&[next()?,tail.clone()]),
                            None => next()?,
                        };
                        plan::Input::Bytes(b.0)
                    }
                    Some(Some(v)) => plan::Input::Value(v.clone()),
                    Some(None) => plan::Input::Value(held(values.next().flatten())?),
                });
            }
            args.extend(bytes.map(|b| plan::Input::Bytes(b.0.clone())));
            Ok(match make(&plan::Inputs(&args))? {
                plan::Step::Ready(v,n) => Step::Ready(Value::new(v),n),
                plan::Step::More(needs) => Step::More(needs.into_iter().map(|need| {
                    let Need::Bytes(b) = need else { vortex_bail!("the seam cannot extend a recipe with a cell") };
                    span(&sources,b)
                }).collect::<VortexResult<_>>()?),
            })
        });
        let id = self.push(work,rows.clone(),Rows::all(rows),end,inputs,recipe);
        self.args[id.1 as usize].3 = spans;
        Ok(id)
    }

    pub fn decode(&mut self, at: &Place, pages: &[(&Place,&Leaf)], rows: Range<u64>, under: Rows) -> VortexResult<Id> {
        let work = Work::Decode(at.own);
        if let Some(id) = self.find(&work,&rows,&under) { return Ok(id) }
        let previous = self.slots.addresses.get(&work).into_iter().flatten();
        if let Some(p) = previous.clone().find(|p| p.rows == rows &&
            under.as_set().difference(p.under.as_set()).is_empty()) {
            let recipe = recipes::narrow(self.l.session.clone(),p.under.clone());
            return Ok(self.push(Work::Narrow(at.own),rows.clone(),under,rows.end,vec![p.id],recipe))
        }
        // A proof may have skipped some rows of a projected filter column.
        // Gather the overlap from paid decodes and decode only the difference.
        if let Some(id) = self.find(&Work::Narrow(at.own),&rows,&under) { return Ok(id) }
        let mut missing = under.as_set().clone();
        let mut pieces = vec![];
        for p in previous {
            if p.rows != rows { continue }
            let common = missing.intersect(p.under.as_set());
            if !common.is_empty() {
                missing = missing.difference(&common);
                pieces.push((p.id,p.under.clone()));
            }
        }
        if !pieces.is_empty() {
            if !missing.is_empty() {
                let extra = Rows::from(missing);
                pieces.push((self.decode(at,pages,rows.clone(),extra.clone())?,extra));
            }
            let (needs,sets): (Vec<_>,Vec<_>) = pieces.into_iter().unzip();
            let dtype = pages[0].1.codec().output_type();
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
        // Keep the open address per leaf across cuts. A single selected
        // column is one decode slot, even across a codec boundary.
        let mut inputs = Vec::with_capacity(pages.len());
        let mut pieces = Vec::with_capacity(pages.len());
        for &(page,leaf) in pages {
            if !under.meets(&page.rows) { continue }
            let open = Work::Open(page.own);
            let id = if let Some(id) = self.slots.find_work(open) { id } else {
                let reader = leaf.clone();
                let len = page.rows.end - page.rows.start;
                self.bind(page,open,0..len,page.rows.end,leaf.inputs().to_vec(),move |args| reader.open(args))?
            };
            inputs.push(id);
            pieces.push((page.rows.clone(),leaf.codec().clone()));
        }
        let session = self.l.session.clone();
        let recipe = Box::new(move |input: Inputs<'_,Engine>| {
            let mut ctx = ExecutionCtx::new(session.clone());
            let mut values = input.values.iter();
            let mut arrays = SmallVec::<[ArrayRef;1]>::new();
            for run in pieces.chunk_by(|a,b| Arc::ptr_eq(&a.1,&b.1)) {
                let mut parts = SmallVec::<[Piece;1]>::with_capacity(run.len());
                for (page,_) in run {
                    let opened = held(values.next().copied().flatten())?;
                    let span = input.rows.start.max(page.start)..input.rows.end.min(page.end);
                    let mask = input.under.as_set().slice_to_mask(span.clone()).ok_or_else(|| vortex_err!("empty piece"))?;
                    parts.push(Piece { opened, rows: span.start-page.start..span.end-page.start, mask });
                }
                let array = run[0].1.decode_erased(&parts,&mut ctx)?;
                vortex_ensure!(array.len() == parts.iter().map(|p| p.mask.true_count()).sum::<usize>(), "wrong decoded length");
                arrays.push(array);
            }
            let array = if arrays.len() == 1 { arrays.pop().unwrap() } else {
                let dtype = arrays.first().ok_or_else(|| vortex_err!("empty run"))?.dtype().clone();
                ChunkedArray::try_new(arrays.into_vec(),dtype)?.into_array()
            };
            vortex_ensure!(array.len() as u64 == input.under.count(), "wrong decoded length");
            Ok(array_step(array))
        });
        Ok(self.push(work,rows.clone(),under,rows.end,inputs,recipe))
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
