//! Assemble the dependency closure of a choice. Ordering is topological.
//! A cut retains only work whose declaring node crosses it.
#[cfg(feature = "counters")]
use crate::counters::{self, Phase};
use std::ops::Range;
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64,Ordering::Relaxed};

use rustc_hash::{FxHashMap,FxHashSet};
use smallvec::SmallVec;

use scandal_next_core::seam::{Ask, Buffer, Decl, Input, Inputs, Made, Node, Name, Selection, Source, Layout as ScopeLayout, Span, Step, Value, Work, Standing, Standings};
use vortex_array::dtype::FieldNames;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_array::arrays::ChunkedArray;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::seam::place::Frame;
use crate::lattice::{Book,Sample,Bytes,Engine, Lattice, Rows};
use crate::plan::{self, AnyCell, Leaf, Need, Piece};
use crate::recipes::{self, Recipe};
use crate::plan::{ColumnPlan,Shape};
use scandal_next_core::seam::Recipes;

mod program;
use program::{Program,Op};

pub(in crate::lattice) type Id = (u16, u32);

// Only the price is shared. The chosen page key and the rows of
// every recipe stay fixed regardless of the order of observations.
pub(in crate::lattice) struct CutCosts {
    group: Decl,
    prior: f64,
    cheap: AtomicU64,
    whole: AtomicU64,
}

impl CutCosts {
    pub fn whole_fraction(&self) -> f64 {
        let cheap = self.cheap.load(Relaxed);
        let whole = self.whole.load(Relaxed);
        if cheap+whole == 0 { self.prior } else { whole as f64 / (cheap+whole) as f64 }
    }

    fn observe(&self,whole:bool) {
        let count = if whole { &self.whole } else { &self.cheap };
        count.fetch_add(1,Relaxed);
    }
}

#[derive(Default, Clone)]
pub(in crate::lattice) struct Slots {
    // Before an early cut the enclosing scope owns all crossing keys.
    // Each child enters only layouts within its own root interval.
    shared: Arc<FxHashMap<Decl,Range<u64>>>,
    // For this group every interior cut crosses the same fixed leaves.
    pub fixed: Option<Decl>,
    // Shared only by descendants of the group whose cut made it.
    cuts: Option<Arc<CutCosts>>,
    region_end: u64,
    sources: Arc<[Source]>,
    // One sparse lookup for a logical key. Everything it names is dense
    // by scope and slot, in the same order as the submitted program.
    addresses: FxHashMap<Work,SmallVec<[Id;1]>>,
    scopes: Vec<(u64,Vec<(Range<u64>,Rows)>)>,
    // Only suffix retirement can free a slot below the current scope.
    next_scope: usize,
    results: FxHashMap<Id,Option<Value>>,
    tables: Vec<(Id,Arc<Frame>,u64)>,
    cells: Arc<Vec<(Arc<dyn AnyCell>, Decl, Frame)>>,
    retained: Arc<Vec<(u64,Option<Source>,Arc<plan::Retained>)>>,
    pending: Vec<(u16,u32,Rows)>,
    pub ready: SmallVec<[Id;1]>,
    extra: FxHashMap<Decl,(Vec<Need>,u64)>,
    pub ns: u64,
    pub failures: FxHashSet<Id>,
    pub elements: FxHashMap<(Id,Work),crate::lattice::elements::Walk>,
}

impl Slots {
    fn selection(&self,(scope,slot):Id) -> &(Range<u64>,Rows) {
        &self.scopes[scope as usize].1[slot as usize]
    }

    // A completed description or a shared open is a prerequisite, not
    // work owned by this piece. Only committed row selections block it.
    pub fn started_in(&self, rows:&Range<u64>) -> bool {
        self.addresses.iter().any(|(work,list)| {
            let Work::Decode(d) = work else { return false };
            !self.tables.iter().any(|(_,p,_)| p.own == *d)
                && list.iter().any(|&id| self.selection(id).1.meets(rows))
        })
    }

    pub fn cut_costs(&self, group:Decl) -> Option<&CutCosts> {
        self.cuts.as_deref().filter(|c| c.group == group)
    }

    pub fn track(&mut self, group:Decl, prior:f64) {
        if self.cut_costs(group).is_none() {
            self.cuts = Some(Arc::new(CutCosts { group,prior,cheap:0.into(),whole:0.into() }));
        }
    }

    pub fn crossing(&mut self, place:&Frame, rows:&Range<u64>) {
        Arc::make_mut(&mut self.shared).entry(place.own).or_insert_with(|| rows.clone());
    }

    pub fn divide(&mut self, rows:&Range<u64>) {
        // Pricing a gather can allocate a table domain before its first
        // purchase. Both descendants then inherit the same decode key.
        for decl in self.cells.iter().map(|(_,d,_)| *d).chain(self.tables.iter().map(|(_,p,_)| p.own)) {
            Arc::make_mut(&mut self.shared).entry(decl).or_insert_with(|| rows.clone());
        }
    }

    pub fn local_request(&self, end: u64) -> bool {
        !self.pending.is_empty() && self.pending.iter().all(|(scope,..)| self.scopes[*scope as usize].0 <= end)
    }

    // A prefix with a frozen emit already submitted its whole program.
    // Only its request and final notice remain with that region.
    pub fn emitting(&mut self, id:Id) -> Self {
        let mut prefix = Self {
            sources:self.sources.clone(), ns:std::mem::take(&mut self.ns),
            pending:std::mem::take(&mut self.pending), ..Self::default()
        };
        prefix.results.insert(id,self.results.remove(&id).flatten());
        if self.failures.remove(&id) { prefix.failures.insert(id); }
        prefix
    }

    pub fn suffix(&mut self, at: u64) {
        // The prefix owns any not-yet-issued local request.
        self.pending.clear();
        self.ready.clear();
        self.next_scope = 1;
        for (end,slots) in &mut self.scopes {
            if *end <= at { *end = 0; slots.clear(); }
        }
        let held = |id:&Id| self.scopes[id.0 as usize].0 != 0;
        self.extra.retain(|_,(_,end)| *end > at);
        self.failures.retain(|id| held(id));
        self.addresses.retain(|_,list| {
            list.retain(|a| held(a));
            !list.is_empty()
        });
        self.results.retain(|id,_| held(id));
        self.elements.retain(|(id,_),_| held(id));
        self.tables.retain(|(_,_,end)| *end > at);
        Arc::make_mut(&mut self.retained).retain(|(end,..)| *end > at);
        Arc::make_mut(&mut self.cells).retain(|(_,_,end)| end.end() > at);
    }

    pub fn hold(&mut self, place: &Frame, cells: &[Arc<dyn AnyCell>]) {
        for cell in cells {
            if let Some(range) = cell.ready().and_then(|v| v.downcast::<plan::Retained>().ok()) {
                Arc::make_mut(&mut self.retained).push((place.end(),place.sources.source(&self.sources,range.object),range));
            } else { self.declare(place, cell); }
        }
    }

    // Quote and bind exactly the same holes, in input order. Retained
    // ranges may overlap each other and either end of the requested span.
    fn pieces(&self, at:&Frame, mut b: plan::Span, mut part: impl FnMut(plan::Span,Option<Bytes>)) {
        let end = b.offset.saturating_add(u64::from(b.len));
        if b.len == 0 { part(b,Some(Bytes::empty())); }
        while b.offset < end {
            let mut stop = end;
            let mut held = None;
            for (_,source,r) in self.retained.iter() {
                if source.or_else(|| self.sources.get(r.object as usize).copied()) != at.sources.source(&self.sources,b.object) { continue }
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

    pub(in crate::lattice) fn declare(&mut self, place: &Frame, cell: &Arc<dyn AnyCell>) -> (Decl,u64) {
        if let Some((_,d,end)) = self.cells.iter().find(|(c,..)| Arc::ptr_eq(cell,c)) {
            return (*d,end.end())
        }
        let decl = place.find(cell).copied().unwrap_or_else(|| place.declare());
        Arc::make_mut(&mut self.cells).push((cell.clone(),decl,place.clone()));
        (decl,place.end())
    }

    // Several Dict nodes may refer to one ancestor's declared table. Its
    // first values child supplies the expression keys for the whole scope.
    pub fn table_domain(&mut self, id: Id, at: &Frame, values:&Arc<plan::ColumnPlan>, rows: u64) -> VortexResult<(Arc<Frame>,u64)> {
        if let Some((_,place,end)) = self.tables.iter().find(|(key,..)| *key == id) {
            return Ok((place.clone(),*end))
        }
        let mut place = crate::seam::Placed::new(at.own.node().child(1),values.clone(),0,Some(Arc::new(at.clone())),at.sources.clone()).at;
        // Deferred tables learn their length from the completed cell.
        place.rows = 0..rows;
        let place = Arc::new(place);
        let end = self.scopes[id.0 as usize].0;
        if !self.shared.is_empty() {
            for (work,list) in &self.addresses {
                if let Work::Cell(decl) = work && list[0] == id
                    && let Some(reach) = self.shared.get(decl) {
                    let reach = reach.clone();
                    Arc::make_mut(&mut self.shared).insert(place.own,reach);
                    break
                }
            }
        }
        self.tables.push((id,place.clone(),end));
        Ok((place,end))
    }

    fn find_work(&self, work: Work) -> Option<Id> {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.lookups += 1);
        self.addresses.get(&work)?.first().copied()
    }

    // A row test runs on every survivor of its span. Subsequent tests
    // can only narrow that selection, including across a live cut.
    pub fn tested(&self, work:Work, span:&Range<u64>) -> bool {
        self.addresses.get(&work).is_some_and(|list| list.iter().any(|&id| {
            let range = &self.selection(id).0;
            range.start <= span.start && span.end <= range.end
        }))
    }

    pub fn started(&self, decl:Decl) -> bool {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.lookups += 1);
        self.addresses.contains_key(&Work::Decode(decl))
    }

    // Compare repeating a full kernel with handing its result to two
    // narrow kernels, priced in rows at the same per-field rate.
    pub fn shared_page(&self, at:&Frame, plan:&ColumnPlan) -> bool {
        self.shared.contains_key(&at.own)
            && matches!(plan.shape(),Shape::Leaf(leaf) if leaf.resident_page()
                || match self.cuts(at,leaf) {
                    plan::Cuts::Unknown => true,
                    plan::Cuts::Whole => plan.rows() > 2*crate::policy::BATCH_ROWS,
                    _ => false,
                })
    }

    pub fn decoded(&self, decl: &Decl, view: &dyn Standings) -> bool {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.lookups += 1);
        self.addresses.get(&Work::Decode(*decl)).is_some_and(|list| list.iter().any(|a|
            matches!(view.standing(a.0,a.1),Some(Standing::Asked | Standing::Made))))
    }

    pub fn entries(&self, values: &plan::ColumnPlan) -> Option<u64> {
        if values.rows() != u64::MAX { return Some(values.rows()) }
        let cell = values.entries().erase();
        let (_,decl,_) = self.cells.iter().find(|(c,..)| Arc::ptr_eq(c,&cell))?;
        let value = held(self.value(self.find_work(Work::Cell(*decl))?)).ok()?;
        Some(value.downcast_ref::<crate::condition::Dictionary>()?.array.len() as u64)
    }

    pub fn cell_slot(&self, cell:&Arc<dyn AnyCell>) -> Option<Id> {
        let (_,decl,_) = self.cells.iter().find(|(c,..)| Arc::ptr_eq(c,cell))?;
        self.find_work(Work::Cell(*decl))
    }

    pub fn outstanding(&self, cell: &Arc<dyn AnyCell>, view: &dyn Standings) -> bool {
        let Some(slot) = self.cell_slot(cell) else { return true };
        !matches!(view.standing(slot.0,slot.1),Some(Standing::Asked | Standing::Made))
    }

    // A zero-byte proof can only join another zero-byte proof. Stop at
    // the first hole, before expanding a possibly large input list.
    pub fn paid(&self, at:&Frame, cell:&Arc<dyn AnyCell>, view:&dyn Standings) -> bool {
        if !self.outstanding(cell,view) { return true }
        let at = self.home(at,cell);
        self.inputs(cell).iter().all(|need| match need {
            Need::Value(c) => self.paid(at,c,view),
            Need::Bytes(b) => {
                let mut complete = true;
                self.pieces(at,*b,|_,held| complete &= held.is_some());
                complete
            }
        })
    }

    pub fn quote(&self, at:&Frame, b: plan::Span, spans: &mut Vec<Span>) {
        self.pieces(at,b,|p,held| {
            if held.is_some() { return }
            let source = at.sources.source(&self.sources,p.object)
                .unwrap_or_else(|| Source::new(&p.object.to_le_bytes(), &[]));
            spans.push(Span::new(source,p.offset..p.offset.saturating_add(p.len.into())));
        });
    }

    // A borrowed result has no future Made notification.
    pub fn subscribe(&mut self, id:Id) -> Id {
        if self.value(id).is_some() || self.failures.contains(&id) { self.ready.push(id); }
        id
    }

    pub fn observe(&mut self, id: Id) {
        self.results.entry(id).or_default();
    }

    pub fn value(&self, id: Id) -> Option<&Value> {
        self.results.get(&id)?.as_ref()
    }

    pub fn home<'a>(&'a self, at:&'a Frame, c:&Arc<dyn AnyCell>) -> &'a Frame {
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

    pub fn extend(&mut self,id:Id,at:&Frame) -> VortexResult<bool> {
        let Some(needs) = self.value(id).and_then(Value::downcast_ref::<Vec<Need>>).cloned() else {return Ok(false)};
        vortex_ensure!(!needs.is_empty(),"empty continuation");
        let (c,d,end) = Arc::make_mut(&mut self.cells).iter_mut().find(|(_,d,_)| {
            #[cfg(any(test, feature = "planner-work"))]
            crate::lattice::work::count(|t| t.lookups += 1);
            self.addresses.get(&Work::Cell(*d)).is_some_and(|a| a[0] == id)
        }).ok_or_else(|| vortex_err!("undeclared continuation"))?;
        let mut inputs = self.extra.remove(d).map(|p| p.0).unwrap_or_else(|| c.inputs().to_vec());
        inputs.extend(needs);
        *d = at.declare();
        self.extra.insert(*d,(inputs,end.end()));
        Ok(true)
    }

    pub fn cuts(&self, at:&Frame, leaf:&Leaf) -> plan::Cuts {
        let opened = self.find_work(Work::Open(at.own)).and_then(|id| self.value(id))
            .and_then(Value::downcast_ref::<plan::Opened>);
        leaf.cuts(opened)
    }

    pub fn opened(&self, at:&Frame) -> bool {
        self.find_work(Work::Open(at.own)).is_some()
    }

    // A continuation replaces the initial request for both asks and offers.
    pub fn open_inputs<'a>(&self, at:&Frame, leaf:&'a Leaf) -> Cow<'a,[Need]> {
        match self.extra.get(&at.own) {
            Some((needs,_)) => Cow::Owned(needs.clone()),
            None => Cow::Borrowed(leaf.inputs()),
        }
    }

    pub fn resume_open(&mut self, at:&mut Frame, leaf:&Leaf, id:Id) -> VortexResult<()> {
        let Some(needs) = self.value(id).and_then(Value::downcast_ref::<Vec<Need>>).cloned() else { return Ok(()) };
        vortex_ensure!(!needs.is_empty(),"empty open continuation");
        let mut inputs = self.extra.remove(&at.own).map_or_else(|| leaf.inputs().to_vec(),|p| p.0);
        inputs.extend(needs);
        at.continuation();
        self.extra.insert(at.own,(inputs,at.end()));
        Ok(())
    }

    pub fn receive(&mut self, made: &[Made<'_,Engine>]) -> Option<Ask<Engine>> {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.values += made.iter().filter(|m| m.value.is_ok()).count());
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
        if self.scopes.is_empty() { self.scopes.push((0,vec![])); }
        let index = self.scopes.iter().enumerate().skip(self.next_scope.max(1)).find(|(_,s)| s.0 == 0)
            .map_or(self.scopes.len(),|(i,_)| i);
        let at = u16::try_from(index).map_err(|_| vortex_err!("no free scope in this region"))?;
        if index == self.scopes.len() { self.scopes.push((0,vec![])); }
        self.next_scope = index;
        let mut program = Program::new(l,self.sources.clone());
        program.cuts = self.cuts.clone();
        let scope = ScopeLayout::new(at,Node::root(&l.name).id(),start..start);
        Ok(Layout { l, root_end:None, view:None, slots: self, scope, program })
    }
}

pub(in crate::lattice) struct Layout<'a> {
    pub view: Option<(&'a dyn Standings,&'a Book,&'a mut Vec<Sample>)>,
    pub root_end: Option<u64>,
    pub l: &'a Lattice,
    pub slots: &'a mut Slots,
    pub(in crate::lattice) scope: ScopeLayout,
    program: Program,
}

impl Layout<'_> {
    pub fn reserve(&mut self, slots:usize) {
        self.scope.reserve(slots);
        self.program.ops.reserve(slots);
        self.slots.addresses.reserve(slots);
        self.slots.scopes[self.scope.at() as usize].1.reserve(slots);
        self.slots.pending.reserve(slots);
    }

    pub fn enter(self) -> Option<Ask<Engine>> {
        self.finish(false)
    }

    pub fn finish(self, sealed: bool) -> Option<Ask<Engine>> {
        let mut layout = self.scope;
        if layout.is_empty() { return None }
        layout.extend_to(self.slots.scopes[layout.at() as usize].0);
        if sealed { layout.seal(); }
        for objects in self.program.listings.values() {
            for o in objects.0.iter().flat_map(|m| m.values()) {
                layout.source(Name { object:&o.name, revision:&o.revision });
            }
        }
        for (id,&(work,_)) in self.program.ops.iter().enumerate() {
            if self.slots.shared.is_empty() { break }
            let decl = match work {
                Work::Cell(d) | Work::Open(d) => Some(d),
                Work::Decode(d) if matches!(self.program.ops[id].1,Op::Page(..) | Op::Whole(_))
                    || self.slots.tables.iter().any(|(_,p,_)| p.own == d) => Some(d),
                Work::Eval(n,..) => self.slots.tables.iter().find(|(_,p,_)| p.own.node() == n).map(|(_,p,_)| p.own),
                _ => None,
            };
            if let Some(reach) = decl.and_then(|d| self.slots.shared.get(&d)) {
                layout.reach(id as u32,reach.clone());
            }
        }
        Some(Ask::Enter(layout.with(Box::new(self.program))))
    }

    pub fn find(&self, work: &Work, rows: &Range<u64>, under: &Rows) -> Option<Id> {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.lookups += 1);
        self.slots.addresses.get(work)?.iter().copied().find(|&id| {
            let (range,selection) = self.slots.selection(id);
            range == rows && selection == under
        })
    }

    pub fn push(&mut self, work: Work, rows: Range<u64>, under: Rows, end: u64, needs: Vec<Id>, recipe: Recipe) -> Id {
        if let Some(id) = self.find(&work,&rows,&under) { return id }
        self.add(work,rows,under,end,&needs,&[],Op::Eval(recipe))
    }

    // Bound tests and packs need only their input slots. The program
    // already has the session and borrows the immutable query objects.
    pub fn filter(&mut self, work:Work, rows:Range<u64>, under:Rows, needs:&[Id], test:Arc<recipes::Residual>) -> Id {
        let end = rows.end;
        self.add(work,rows,under,end,needs,&[],Op::Filter(test))
    }

    pub fn groups(&mut self, rows:Range<u64>, under:Rows, needs:&[Id]) -> Id {
        if let Some(id) = self.find(&Work::Emit,&rows,&under) { return id }
        let end = rows.end;
        let groups = self.l.groups.as_ref().expect("bound grouping keys");
        self.add(Work::Emit,rows,under,end,needs,&[],Op::Groups(groups.clone()))
    }

    pub fn pack(&mut self, work:Work, rows:Range<u64>, under:Rows, needs:&[Id], names:FieldNames) -> Id {
        if let Some(id) = self.find(&work,&rows,&under) { return id }
        let end = rows.end;
        self.add(work,rows,under,end,needs,&[],Op::Pack(names,self.l.fetch.is_some()))
    }

    fn add(&mut self, work: Work, rows: Range<u64>, under: Rows, end: u64, needs: &[Id], spans:&[Span], recipe:Op) -> Id {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| match work {
            Work::Emit => t.emits += 1,
            Work::Eval(..) => t.evals += 1,
            _ => {}
        });
        let inputs = needs.iter().map(|&(scope,slot)| Input { scope, slot, required: true });
        let id = (self.scope.at(),self.scope.slot_with_inputs(work,rows.clone(),inputs,spans));
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.lookups += 1);
        self.slots.addresses.entry(work).or_default().push(id);
        // UNNEST can consume a previously released ancestor mask while
        // choosing parents. A slot reports its value only once.
        if matches!(work, Work::Cell(_) | Work::Eval(..) | Work::Emit)
            || self.l.query.expands() && matches!(work, Work::Decode(_) | Work::Narrow(_)) {
            self.slots.results.insert(id,None);
        }
        let (through,selections) = &mut self.slots.scopes[id.0 as usize];
        selections.push((rows,under.clone()));
        let end = self.root_end.unwrap_or(end);
        let end = if !self.slots.shared.is_empty() { end.min(self.slots.region_end) } else { end };
        *through = end.max(*through);
        self.slots.pending.push((id.0,id.1,under));
        self.program.ops.push((work,recipe));
        id
    }

    pub fn ahead(&mut self, end:u64, mut spans:Vec<(Span,f64)>) {
        if self.scope.spans().is_empty() { return }
        spans.retain(|(s,_)| self.slots.sources.contains(&s.source) && !self.scope.spans().contains(s));
        if spans.is_empty() { return }
        let through = &mut self.slots.scopes[self.scope.at() as usize].0;
        *through = end.max(*through);
        self.scope.ahead = spans;
    }

    pub fn trailer(&mut self, at:&Frame, cell:Arc<dyn AnyCell>, tail:plan::Span) -> VortexResult<Id> {
        let id = self.discover(at,cell.clone())?;
        if self.slots.inputs(&cell).len() == 1 && let [s] = self.scope.spans()
            && let Some((n,p)) = self.view.as_ref().and_then(|(_,rates,_)| rates.prefix(tail.len.into())) && tail.offset != 0 {
            let prefix = Span::new(s.source,tail.offset.saturating_sub(n)..tail.offset);
            self.scope.ahead.push((prefix,p));
        }
        Ok(id)
    }

    pub fn cell(&mut self, at:&Frame, cell:Arc<dyn AnyCell>) -> VortexResult<Id> {
        self.bind_cell(at,cell,false)
    }

    pub fn discover(&mut self, at:&Frame, cell:Arc<dyn AnyCell>) -> VortexResult<Id> {
        self.bind_cell(at,cell,true)
    }

    fn bind_cell(&mut self, at:&Frame, cell:Arc<dyn AnyCell>, discover:bool) -> VortexResult<Id> {
        let (decl,end) = self.slots.declare(at,&cell);
        let work = Work::Cell(decl);
        if let Some(id) = self.slots.find_work(work) { return Ok(id) }
        let extra = self.slots.extra.get(&decl).map(|p| p.0.clone());
        let needs = extra.as_deref().unwrap_or_else(|| cell.inputs());
        self.bind(&self.slots.home(at,&cell).clone(),work,0..1,end,needs,discover,Some(cell.clone()))
    }

    fn bind(&mut self, at:&Frame, work:Work, rows:Range<u64>, end:u64, needs:&[Need],
            discover:bool, cell:Option<Arc<dyn AnyCell>>) -> VortexResult<Id> {
        let mut inputs = SmallVec::<[Id;2]>::new();
        for need in needs {
            if let Need::Value(c) = need && c.ready().is_none() { inputs.push(self.cell(at,c.clone())?); }
        }
        let mut spans = SmallVec::<[Span;2]>::new();
        let start = self.program.order.len();
        for need in needs {
            match need {
                Need::Value(c) => self.program.order.push(Some(c.ready())),
                Need::Bytes(b) => {
                    vortex_ensure!(b.offset.checked_add(b.len.into()).is_some(),"span overflow");
                    let mut parts = SmallVec::<[_;1]>::new();
                    self.slots.pieces(at,*b,|p,held| parts.push((p,held)));
                    if parts.len() > 1 || parts[0].1.is_some() {
                        self.program.fragments.insert(self.program.order.len(),parts.iter().map(|(_,v)| v.clone()).collect());
                    }
                    for (p,v) in parts {
                        if v.is_none() { spans.push(span(&at.sources,&self.slots.sources,p)?); }
                    }
                    self.program.order.push(None);
                }
            }
        }
        let args = start..self.program.order.len();
        if at.sources.0.is_some() {
            self.program.listings.insert(self.scope.len() as u32,at.sources.clone());
        }
        let op = match cell {
            Some(cell) => Op::Cell(cell,args,discover),
            None if matches!(work,Work::Decode(_)) => Op::Page(self.program.pages.len()-1,args),
            None => Op::Open(self.program.pages.len()-1,args,discover),
        };
        Ok(self.add(work,rows.clone(),Rows::all(rows),end,&inputs,&spans,op))
    }

    pub fn open(&mut self, at:&Frame, plan:&Arc<ColumnPlan>, discover:bool) -> VortexResult<Id> {
        let work = Work::Open(at.own);
        let Shape::Leaf(leaf) = plan.shape() else { vortex_bail!("expected leaf") };
        self.program.pages.push((at.rows.clone(),plan.clone()));
        if let Some(id) = self.slots.find_work(work) { return Ok(id) }
        let needs = self.slots.open_inputs(at,leaf);
        let id = self.bind(at,work,0..at.rows.end-at.rows.start,at.end(),&needs,discover,None)?;
        if discover { self.slots.observe(id); }
        Ok(id)
    }

    pub fn decode(&mut self, at: &Frame, pages: &[(&Frame,&Arc<ColumnPlan>)], rows: Range<u64>, under: Rows) -> VortexResult<Id> {
        let work = Work::Decode(at.own);
        // A whole-page decoder cannot resume in its middle. Give both
        // children the same physical selection and cut only its result.
        if let [(page,plan)] = pages && let Shape::Leaf(leaf) = plan.shape()
            && (self.slots.shared_page(page,plan) ||
                leaf.resident_page() && self.l.direct() && self.l.query.conditions.is_empty() && page.rows == rows
                && under.count() == rows.end-rows.start && !self.slots.opened(page)) {
            let all = Rows::all(page.rows.clone());
            let id = if let Some(id) = self.find(&work,&page.rows,&all) { id } else {
                let i = self.program.pages.len();
                // A fixed page with no other user of its open can parse
                // inside the shared decode, including on a device miss.
                if leaf.resident_page() || leaf.codec().fixed_inputs() && !self.slots.opened(page)
                    && leaf.cuts(None) == plan::Cuts::Unknown {
                    self.program.pages.push((page.rows.clone(),(*plan).clone()));
                    self.bind(page,work,page.rows.clone(),rows.end,leaf.inputs(),false,None)?
                } else {
                    let open = self.open(page,plan,false)?;
                    self.add(work,page.rows.clone(),all.clone(),rows.end,&[open],&[],Op::Whole(i))
                }
            };
            if under == all { return Ok(id) }
            let narrow = Work::Narrow(at.own);
            if let Some(id) = self.find(&narrow,&rows,&under) { return Ok(id) }
            let end = rows.end;
            return Ok(self.add(narrow,rows,under,end,&[id],&[],Op::Slice(page.rows.start)))
        }
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.lookups += 1);
        if let Some(previous) = self.slots.addresses.get(&work) {
            if let Some(&id) = previous.iter().find(|&&id| {
                let (range,paid) = self.slots.selection(id);
                *range == rows && *paid == under
            }) { return Ok(id) }
            if let Some(&id) = previous.iter().find(|&&id| {
                let (range,paid) = self.slots.selection(id);
                // A covered delivery may be shorter than the guard
                // that already decoded this page. Narrow by rank in
                // that original selection, including on the suffix.
                range.start <= rows.start && rows.end <= range.end
                    && under.as_set().difference(paid.as_set()).is_empty()
            }) {
                let recipe = recipes::narrow(self.l.ctx.session().clone(),self.slots.selection(id).1.clone());
                return Ok(self.push(Work::Narrow(at.own),rows.clone(),under,rows.end,vec![id],recipe))
            }
            // A proof may have skipped some rows of a projected filter column.
            // Gather the overlap from paid decodes and decode only the difference.
            if let Some(id) = self.find(&Work::Narrow(at.own),&rows,&under) { return Ok(id) }
            let mut missing = under.as_set().clone();
            let mut pieces = vec![];
            for &id in previous {
                let (range,paid) = self.slots.selection(id);
                if *range != rows { continue }
                let common = missing.intersect(paid.as_set());
                if !common.is_empty() {
                    missing = missing.difference(&common);
                    pieces.push((id,paid.clone()));
                }
            }
            if !pieces.is_empty() {
                if !missing.is_empty() {
                    let extra = Rows::from(missing);
                    pieces.push((self.decode(at,pages,rows.clone(),extra.clone())?,extra));
                }
                let (needs,sets): (Vec<_>,Vec<_>) = pieces.into_iter().unzip();
                let dtype = pages[0].1.dtype().clone();
                // A proof settles whole stretches, so the pieces take turns
                // by stretches too, however few of their rows are left.
                let recipe = Box::new(move |input: Inputs<'_,Engine>| {
                    let mut parts = vec![];
                    for (value,set) in input.values.iter().zip(&sets) {
                        let mut array = value.and_then(Value::downcast_ref::<ArrayRef>).cloned()
                            .ok_or_else(|| vortex_err!("expected decoded piece"))?;
                        let common = set.as_set().intersect(input.under.as_set());
                        if common.len() < set.count() { array = array.filter(set.as_set().subset_positional_mask(&common))?; }
                        let mask = input.under.as_set().subset_positional_mask(&common);
                        let mut taken = 0;
                        for &(from,to) in mask.slices().unwrap_or_else(|| &[(0,usize::MAX)][..],|| &[]) {
                            let to = to.min(mask.len());
                            parts.push((from,array.slice(taken..taken+to-from)?));
                            taken += to-from;
                        }
                    }
                    parts.sort_unstable_by_key(|&(from,_)| from);
                    Ok(array_step(ChunkedArray::try_new(parts.into_iter().map(|(_,a)| a).collect::<Vec<_>>(),dtype.clone())?.into_array()))
                });
                return Ok(self.push(Work::Narrow(at.own),rows.clone(),under,rows.end,needs,recipe))
            }
        }
        // Keep the open address per leaf across cuts. A single selected
        // column is one decode slot, even across a codec boundary.
        if pages.len() > 1 {
            // Page references are needed even for already open inputs.
            // A run needs at most one new open per page and one decode.
            self.reserve(pages.len()+1);
            self.program.pages.reserve(pages.len());
            self.program.order.reserve(pages.len());
        }
        let mut inputs = SmallVec::<[Id;2]>::with_capacity(pages.len());
        let start = self.program.pages.len();
        for &(page,plan) in pages {
            if under.meets(&page.rows) { inputs.push(self.open(page,plan,false)?); }
        }
        let op = Op::Decode(start..self.program.pages.len());
        Ok(self.add(work,rows.clone(),under,rows.end,&inputs,&[],op))
    }
}

pub(in crate::lattice) fn held(value: Option<&Value>) -> VortexResult<plan::Value> {
    value.and_then(Value::downcast_ref).cloned().ok_or_else(|| vortex_err!("missing plan value"))
}

pub(in crate::lattice) fn array_step(array: ArrayRef) -> Step {
    let size = array.nbytes() as usize;
    Step::Ready(Value::new(array),size)
}

fn span(at:&crate::seam::Sources, sources: &[Source], b: plan::Span) -> VortexResult<Span> {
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
        Some(Ask::Enter(layout.with(Box::new(Program::new(l,self.sources.clone())))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lattice::tests::{group,ints,lattice,Wanted};

    #[test]
    fn holding_cells_shares_the_declaration_frame() {
        let mut plan = Arc::try_unwrap(group(vec![ints([1])])).ok().unwrap();
        for n in 0..24 { plan = plan.holding(&plan::Cell::ready(n)); }
        let root = crate::seam::Placed::root(b"many",Arc::new(plan),&[]);
        let cells = root.plan.held();
        let before = Arc::strong_count(&cells[0]);
        let mut slots = Slots::default();
        slots.hold(&root.at,cells);
        let added = Arc::strong_count(&cells[0])-before;
        assert!(added <= 2,"retained each sibling {added} times");
    }

    #[test]
    fn exhausted_live_scope_space_fails_the_region() {
        let l = lattice(group(vec![ints([7])]),None,&[0],Wanted::All,None);
        let mut slots = Slots::default();
        slots.scopes.resize_with(usize::from(u16::MAX)+1,|| (1,vec![]));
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
        let field = crate::seam::Placed::root(b"field",l.plan.clone(),&[]).at;
        let mut lay = slots.layout(&l,0).unwrap();
        let cell = lay.cell(&field,plan::Cell::ready(7u32).erase()).unwrap();
        let (domain,end) = lay.slots.table_domain(cell,&field,&ints([0,1,2]),3).unwrap();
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
