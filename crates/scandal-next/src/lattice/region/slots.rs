//! Assemble the dependency closure of a choice. Ordering is topological.
//! A cut retains only work whose declaring node crosses it.
#[cfg(feature = "counters")]
use crate::counters::{self, Phase};
use std::ops::Range;
use std::sync::Arc;

use rustc_hash::{FxHashMap,FxHashSet};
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
    listing: Option<Arc<FxHashMap<u32,plan::Object>>>,
}

impl Place {
    pub fn new(node: Arc<Node>, rows: Range<u64>) -> Self {
        let own = node.declare();
        Self { node, rows, own, listing: None }
    }

    pub fn child(&self, index: usize, rows: Range<u64>) -> VortexResult<Self> {
        let mut child = Self::new(Arc::new(self.node.child(index.try_into()?)), rows);
        child.listing.clone_from(&self.listing);
        Ok(child)
    }

    fn source(&self, base:&[Source], object:u32) -> Option<Source> {
        self.listing.as_ref().and_then(|m| m.get(&object))
            .map(|o| Source::new(&o.name,&o.revision))
            .or_else(|| base.get(object as usize).copied())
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
    // Before an early cut the enclosing scope owns all crossing keys.
    // Each child enters only layouts within its own root interval.
    shared: FxHashMap<Decl,Range<u64>>,
    region_end: u64,
    sources: Arc<[Source]>,
    addresses: FxHashMap<Work,SmallVec<[Address;1]>>,
    results: FxHashMap<Id,Option<Value>>,
    ends: FxHashMap<u16,u64>,
    tables: Vec<(Id,Place,u64)>,
    cells: Vec<(Arc<dyn AnyCell>, Decl, Place)>,
    retained: Vec<(u64,Option<Source>,Arc<plan::Retained>)>,
    pending: Vec<(u16,u32,Rows)>,
    extra: FxHashMap<Decl,(Vec<Need>,u64)>,
    pub ns: u64,
    pub failures: FxHashSet<Id>,
}

impl Slots {
    // A completed description or a shared open is a prerequisite, not
    // work owned by this piece. Only committed row selections block it.
    pub fn started_in(&self, rows:&Range<u64>) -> bool {
        self.addresses.iter().any(|(work,list)| {
            let Work::Decode(d) = work else { return false };
            !self.tables.iter().any(|(_,p,_)| p.own == *d)
                && list.iter().any(|a| a.under.meets(rows))
        })
    }

    pub fn crossing(&mut self, place:&Place, rows:&Range<u64>) {
        self.shared.entry(place.own).or_insert_with(|| rows.clone());
    }

    pub fn divide(&mut self, rows:&Range<u64>) {
        // Pricing a gather can allocate a table domain before its first
        // purchase. Both descendants then inherit the same decode key.
        for decl in self.cells.iter().map(|(_,d,_)| *d).chain(self.tables.iter().map(|(_,p,_)| p.own)) {
            self.shared.entry(decl).or_insert_with(|| rows.clone());
        }
    }

    pub fn local_request(&self, end: u64) -> bool {
        !self.pending.is_empty() && self.pending.iter().all(|(scope,..)| self.ends[scope] <= end)
    }

    pub fn suffix(&mut self, at: u64) {
        // The prefix owns any not-yet-issued local request.
        self.pending.clear();
        self.ends.retain(|_,end| *end > at);
        self.extra.retain(|_,(_,end)| *end > at);
        self.failures.retain(|id| self.ends.contains_key(&id.0));
        self.addresses.retain(|_,list| {
            list.retain(|a| self.ends.contains_key(&a.id.0));
            !list.is_empty()
        });
        self.results.retain(|id,_| self.ends.contains_key(&id.0));
        self.tables.retain(|(_,_,end)| *end > at);
        self.retained.retain(|(end,..)| *end > at);
        self.cells.retain(|(_,_,home)| home.rows.end > at);
    }

    pub fn hold<const R:bool>(&mut self, place: &mut Place, plan: &plan::Plan<R>) {
        if !plan.objects().is_empty() {
            Arc::make_mut(place.listing.get_or_insert_with(Default::default)).extend(plan.objects().iter().cloned());
        }
        for cell in plan.held() {
            if let Some(range) = cell.ready().and_then(|v| v.downcast::<plan::Retained>().ok()) {
                self.retained.push((place.rows.end,place.source(&self.sources,range.object),range));
            } else { self.declare(place, cell); }
        }
    }

    // Quote and bind exactly the same holes, in input order. Retained
    // ranges may overlap each other and either end of the requested span.
    fn pieces(&self, at:&Place, mut b: plan::Span, mut part: impl FnMut(plan::Span,Option<Bytes>)) {
        let end = b.offset.saturating_add(u64::from(b.len));
        if b.len == 0 { part(b,Some(Bytes::empty())); }
        while b.offset < end {
            let mut stop = end;
            let mut held = None;
            for (_,source,r) in &self.retained {
                if source.or_else(|| self.sources.get(r.object as usize).copied()) != at.source(&self.sources,b.object) { continue }
                if r.offset > b.offset {
                    stop = stop.min(r.offset);
                } else if let Ok(i) = usize::try_from(b.offset - r.offset) && i < r.bytes.len() {
                    stop = end.min(r.offset.saturating_add(r.bytes.len() as u64));
                    held = Some(Bytes(r.bytes.slice_unaligned(i..i+(stop-b.offset) as usize)));
                    break
                }
            }
            b.len = (stop-b.offset) as u32;
            part(b,held);
            b.offset = stop;
        }
    }

    pub(in crate::lattice) fn declare(&mut self, place: &Place, cell: &Arc<dyn AnyCell>) -> (Decl,u64) {
        if let Some((_,d,end)) = self.cells.iter().find(|(c,..)| Arc::ptr_eq(cell,c)) {
            return (*d,end.rows.end)
        }
        let decl = place.node.declare();
        self.cells.push((cell.clone(),decl,place.clone()));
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
        if !self.shared.is_empty() {
            for (work,list) in &self.addresses {
                if let Work::Cell(decl) = work && list[0].id == id
                    && let Some(reach) = self.shared.get(decl) {
                    self.shared.insert(place.own,reach.clone());
                    break
                }
            }
        }
        self.tables.push((id,place.clone(),end));
        Ok((place,end))
    }

    fn find_work(&self, work: Work) -> Option<Id> {
        self.addresses.get(&work)?.first().map(|a| a.id)
    }

    pub fn started(&self, decl:Decl) -> bool {
        self.addresses.contains_key(&Work::Decode(decl))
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

    pub fn quote(&self, at:&Place, b: plan::Span, spans: &mut Vec<Span>) {
        self.pieces(at,b,|p,held| {
            if held.is_some() { return }
            let source = at.source(&self.sources,p.object)
                .unwrap_or_else(|| Source::new(&p.object.to_le_bytes(), &[]));
            spans.push(Span::new(source,p.offset..p.offset.saturating_add(p.len.into())));
        });
    }

    pub fn observe(&mut self, id: Id) {
        self.results.entry(id).or_default();
    }

    pub fn value(&self, id: Id) -> Option<&Value> {
        self.results.get(&id)?.as_ref()
    }

    pub fn home<'a>(&'a self, at:&'a Place, c:&Arc<dyn AnyCell>) -> &'a Place {
        self.cells.iter().find(|(cell,..)| Arc::ptr_eq(c,cell)).map_or(at,|(_,_,place)| place)
    }

    pub fn inputs<'a>(&'a self,c:&'a Arc<dyn AnyCell>) -> &'a [Need] {
        if !self.extra.is_empty() && let Some((_,d,_)) = self.cells.iter().find(|(cell,..)| Arc::ptr_eq(c,cell))
            && let Some((needs,_)) = self.extra.get(d) { return needs }
        c.inputs()
    }

    // Dynamic inputs are a result of discovery. Bind dependencies before
    // their consumer so no recipe ever receives an unfinished description.
    pub fn probe(&self,c:&Arc<dyn AnyCell>) -> Option<Arc<dyn AnyCell>> {
        if c.ready().is_some() { return None }
        if let Some((_,d,_)) = self.cells.iter().find(|(cell,..)| Arc::ptr_eq(c,cell))
            && self.find_work(Work::Cell(*d)).is_some() { return None }
        for need in self.inputs(c) {
            if let Need::Value(v) = need && let Some(dep) = self.probe(v) { return Some(dep) }
        }
        (!c.fixed_inputs()).then(|| c.clone())
    }

    pub fn extend(&mut self,id:Id,at:&Place) -> VortexResult<bool> {
        let Some(needs) = self.value(id).and_then(Value::downcast_ref::<Vec<Need>>).cloned() else {return Ok(false)};
        vortex_ensure!(!needs.is_empty(),"empty continuation");
        let (c,d,end) = self.cells.iter_mut().find(|(_,d,_)| self.addresses.get(&Work::Cell(*d))
            .is_some_and(|a| a[0].id == id)).ok_or_else(|| vortex_err!("undeclared continuation"))?;
        let mut inputs = self.extra.remove(d).map(|p| p.0).unwrap_or_else(|| c.inputs().to_vec());
        inputs.extend(needs);
        *d = at.node.declare();
        self.extra.insert(*d,(inputs,end.rows.end));
        Ok(true)
    }

    pub fn opened(&self, at:&Place) -> bool {
        self.find_work(Work::Open(at.own)).is_some()
    }

    pub fn open_inputs(&self, at:&Place) -> Option<&[Need]> {
        self.extra.get(&at.own).map(|(needs,_)| needs.as_slice())
    }

    pub fn resume_open(&mut self, at:&mut Place, leaf:&Leaf, id:Id) -> VortexResult<()> {
        let Some(needs) = self.value(id).and_then(Value::downcast_ref::<Vec<Need>>).cloned() else { return Ok(()) };
        vortex_ensure!(!needs.is_empty(),"empty open continuation");
        let mut inputs = self.extra.remove(&at.own).map_or_else(|| leaf.inputs().to_vec(),|p| p.0);
        inputs.extend(needs);
        at.own = at.node.declare();
        self.extra.insert(at.own,(inputs,at.rows.end));
        Ok(())
    }

    pub fn receive(&mut self, made: &[Made<'_,Engine>]) -> Option<Ask<Engine>> {
        for m in made {
            self.ns = self.ns.saturating_add(m.ns);
            let id = (m.scope,m.slot);
            match m.value {
                Ok(v) => {
                    if let Some(result) = self.results.get_mut(&id) { *result = Some(v.clone()); }
                }
                Err(_) => { self.failures.insert(id); }
            }
        }
        (!self.pending.is_empty()).then(|| Ask::Slots(std::mem::take(&mut self.pending)))
    }

    pub fn layout<'a>(&'a mut self, l: &'a Lattice, start: u64) -> VortexResult<Layout<'a>> {
        let at = (1..=u16::MAX).find(|&n| !self.ends.contains_key(&n)).ok_or_else(|| vortex_err!("no free scope in this region"))?;
        Ok(Layout { l, slots: self, at, start, args: vec![], names: FxHashMap::default(), program: Program::default() })
    }
}

pub(in crate::lattice) struct Layout<'a> {
    pub l: &'a Lattice,
    pub slots: &'a mut Slots,
    at: u16,
    start: u64,
    args: Vec<(Work, Range<u64>, Vec<Input>, Vec<Span>)>,
    names: FxHashMap<Source,plan::Object>,
    program: Program,
}

impl Layout<'_> {
    pub fn enter(self) -> Option<Ask<Engine>> {
        self.finish(false)
    }

    pub fn finish(self, sealed: bool) -> Option<Ask<Engine>> {
        if self.args.is_empty() { return None }
        let node = Node::root(&self.l.name).id();
        let mut layout = ScopeLayout::new(self.at,node,self.start..self.slots.ends[&self.at]);
        if sealed { layout.seal(); }
        for o in self.names.values() {
            layout.source(Name { object:&o.name, revision:&o.revision });
        }
        for (work,rows,inputs,spans) in self.args {
            let id = layout.slot(work,rows,&inputs,&spans);
            let decl = match work {
                Work::Cell(d) | Work::Open(d) => Some(d),
                Work::Decode(d) if self.slots.tables.iter().any(|(_,p,_)| p.own == d) => Some(d),
                Work::Eval(n,..) => self.slots.tables.iter().find(|(_,p,_)| p.node.id() == n).map(|(_,p,_)| p.own),
                _ => None,
            };
            if let Some(reach) = decl.and_then(|d| self.slots.shared.get(&d)) {
                layout.reach(id,reach.clone());
            }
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
        let end = if !self.slots.shared.is_empty() { end.min(self.slots.region_end) } else { end };
        *through = end.max(*through);
        self.slots.pending.push((id.0,id.1,under));
        self.args.push((work,rows,inputs,vec![]));
        #[cfg(feature = "counters")]
        let recipe: Recipe = Box::new(move |input| {
            counters::recipe();
            let _sample = counters::sample(match work {
                Work::Cell(_) | Work::Open(_) => Phase::Open,
                Work::Eval(..) => Phase::Filter,
                Work::Emit => Phase::Emit,
                Work::Narrow(_) | Work::Decode(_) => Phase::Decode,
            });
            recipe(input)
        });
        self.program.0.push(recipe);
        id
    }

    pub fn cell(&mut self, at: &Place, cell: Arc<dyn AnyCell>) -> VortexResult<Id> {
        let (decl,end) = self.slots.declare(at,&cell);
        let work = Work::Cell(decl);
        if let Some(id) = self.slots.find_work(work) { return Ok(id) }
        let session = self.l.session.clone();
        self.bind(&self.slots.home(at,&cell).clone(),work,0..1,end,self.slots.inputs(&cell).to_vec(),false,move |args| cell.parse_in(args,Some(&session)))
    }

    pub fn discover(&mut self, at:&Place, cell:Arc<dyn AnyCell>) -> VortexResult<Id> {
        let (decl,end) = self.slots.declare(at,&cell);
        let work = Work::Cell(decl);
        if let Some(id) = self.slots.find_work(work) { return Ok(id) }
        let session = self.l.session.clone();
        self.bind(&self.slots.home(at,&cell).clone(),work,0..1,end,self.slots.inputs(&cell).to_vec(),true,move |args| cell.parse_in(args,Some(&session)))
    }

    fn bind(&mut self, at: &Place, work: Work, rows: Range<u64>, end: u64, needs: Vec<Need>, discover:bool,
            make: impl Fn(&plan::Inputs) -> VortexResult<plan::Step<plan::Value>> + Send + Sync + 'static) -> VortexResult<Id> {
        let mut inputs = vec![];
        let mut spans = vec![];
        if let Some(names) = &at.listing {
            for o in names.values() {
                self.names.entry(Source::new(&o.name,&o.revision)).or_insert_with(|| o.clone());
            }
        }
        let mut order = vec![];
        let mut fragments = vec![];
        for need in needs {
            match need {
                Need::Value(c) if c.ready().is_some() => order.push(Some(c.ready())),
                Need::Value(c) => { inputs.push(self.cell(at,c)?); order.push(Some(None)) }
                Need::Bytes(b) => {
                    vortex_ensure!(b.offset.checked_add(b.len.into()).is_some(),"span overflow");
                    let mut parts = SmallVec::<[_;1]>::new();
                    self.slots.pieces(at,b,|p,held| parts.push((p,held)));
                    if parts.len() > 1 || parts[0].1.is_some() {
                        fragments.push((order.len(),parts.iter().map(|(_,v)| v.clone()).collect::<Vec<_>>()));
                    }
                    for (p,v) in parts {
                        if v.is_none() { spans.push(span(at,&self.slots.sources,p)?); }
                    }
                    order.push(None);
                }
            }
        }
        let sources = self.slots.sources.clone();
        let home = at.clone();
        let recipe = Box::new(move |input: Inputs<'_,Engine>| {
            let mut bytes = input.bytes.iter();
            let mut fragments = fragments.iter().peekable();
            let mut values = input.values.iter().copied();
            let mut args = Vec::new();
            for slot in &order {
                args.push(match slot {
                    None => {
                        let mut next = || bytes.next().cloned().ok_or_else(|| vortex_err!("missing span"));
                        let b = match fragments.next_if(|(i,_)| *i == args.len()) {
                            Some((_,parts)) => {
                                let parts = parts.iter().map(|v| v.clone().map_or_else(&mut next,Ok))
                                    .collect::<VortexResult<Vec<_>>>()?;
                                Bytes::concat(&parts)
                            }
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
                plan::Step::More(needs) if discover => Step::Ready(Value::new(needs),0),
                plan::Step::More(needs) => Step::More(needs.into_iter().map(|need| {
                    let Need::Bytes(b) = need else { vortex_bail!("the seam cannot extend a recipe with a cell") };
                    span(&home,&sources,b)
                }).collect::<VortexResult<_>>()?),
            })
        });
        let id = self.push(work,rows.clone(),Rows::all(rows),end,inputs,recipe);
        self.args[id.1 as usize].3 = spans;
        Ok(id)
    }

    pub fn open(&mut self, at:&Place, leaf:&Leaf, discover:bool) -> VortexResult<Id> {
        let work = Work::Open(at.own);
        if let Some(id) = self.slots.find_work(work) { return Ok(id) }
        let reader = leaf.clone();
        let needs = self.slots.open_inputs(at).unwrap_or(leaf.inputs()).to_vec();
        let id = self.bind(at,work,0..at.rows.end-at.rows.start,at.rows.end,needs,discover,move |args| reader.open(args))?;
        if discover { self.slots.observe(id); }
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
            inputs.push(self.open(page,leaf,false)?);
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
                #[cfg(feature = "counters")]
                let _sample = crate::counters::codec();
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

fn span(at:&Place, sources: &[Source], b: plan::Span) -> VortexResult<Span> {
    let source = at.source(sources,b.object).ok_or_else(|| vortex_err!("object {} is listed by no node",b.object))?;
    Ok(Span::new(source,b.offset..b.offset.checked_add(b.len.into()).ok_or_else(|| vortex_err!("span overflow"))?))
}

impl Slots {
    pub fn name(&mut self, l: &Lattice, rows: Range<u64>) -> Option<Ask<Engine>> {
        self.region_end = rows.end;
        if !self.sources.is_empty() || l.sources.is_empty() { return None }
        let mut layout = ScopeLayout::new(0, Node::root(&l.name).id(), rows);
        self.sources = l.sources.iter().map(|o| layout.source(Name {
            object: &o.name, revision: &o.revision,
        })).collect();
        Some(Ask::Enter(layout.with(Box::<Program>::default())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lattice::tests::{group,ints,lattice,Wanted};

    #[test]
    fn exhausted_live_scope_space_fails_the_region() {
        let l = lattice(group(vec![ints([7])]),None,&[0],Wanted::All,None);
        let mut slots = Slots::default();
        slots.ends.extend((1..=u16::MAX).map(|s|(s,1)));
        assert!(slots.layout(&l,0).is_err());
        slots.suffix(1);
        assert!(slots.layout(&l,1).is_ok());
    }

    #[test]
    fn a_table_priced_before_a_cut_can_be_bought_by_both_children() {
        let n = 1024;
        let l = lattice(group(vec![ints(0..n)]),None,&[0],Wanted::All,None);
        let mut slots = Slots::default();
        let rows = 0..n as u64;
        let field = Place::new(Arc::new(Node::root(b"field")),rows.clone());
        let mut lay = slots.layout(&l,0).unwrap();
        let cell = lay.cell(&field,plan::Cell::ready(7u32).erase()).unwrap();
        let (domain,end) = lay.slots.table_domain(cell,&field,3).unwrap();
        lay.enter().unwrap();
        slots.divide(&rows);
        for start in [0,512] {
            slots.region_end = start+512;
            let mut child = slots.clone();
            let mut lay = child.layout(&l,start).unwrap();
            lay.push(Work::Decode(domain.own),0..3,Rows::all(0..3),end,vec![cell],Box::new(|_|unreachable!()));
            let Ask::Enter(scope) = lay.enter().unwrap() else { unreachable!() };
            let slot = scope.layout().get(0).unwrap();
            assert_eq!(slot.reach,&rows);
        }
    }
}
