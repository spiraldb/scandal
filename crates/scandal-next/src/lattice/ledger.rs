//! Compare continuations and offers on the same snapshot of the core.
use super::*;
use scandal::kernel::cost::{FIELD_NS, host_row_ns};
use std::cell::RefCell;
use std::sync::OnceLock;
use rustc_hash::FxHashMap;
use crate::fields::Path;
use crate::ledger::Kind;
use crate::plan::{AnyCell, ColumnPlan, Cuts, Need, Shape};
use crate::policy::Link;
use scandal_next_core::seam::Span;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Goal {
    Visible(usize), Test(ConditionId), Advice(ConditionId), Rank,
    Elements, Groups, Distinct(usize,bool), Reduce(usize), Emit(usize), Describe, Field(Decl), Open(Decl), Entries,
}

impl From<ConditionId> for Goal {
    fn from(id:ConditionId) -> Self { Self::Test(id) }
}

#[derive(Clone)]
pub(super) struct Candidate {
    pub goal: Goal,
    pub span: Range<u64>,
    // A purchase keeps its obligation while discovery resolves a prerequisite.
    pub prerequisite: Option<Goal>,
    pub kind: Option<Kind>,
    pub dependencies: Vec<Arc<(Frame,Path,Arc<dyn AnyCell>,OnceLock<Runs>)>>,
    pub targets: Vec<ConditionId>,
    pub dict: Option<(Arc<ColumnPlan>,Arc<ColumnPlan>)>,
    pub generation: u64,
    pub tested: u64,
    pub under: Rows,
    pub parts: Vec<Id>,
    pub spans: Vec<Span>,
    pub keys: Vec<vortex_array::scalar::Scalar>,
    pub answers: Vec<crate::recipes::Measure>,
    pub through: Vec<u64>,
    cpu: f64,
    // Portion of cpu that only an empty selection can avoid.
    whole: f64,
    reject: f64,
    empty: f64,
}

impl Candidate {
    pub fn new(goal:Goal, span:Range<u64>) -> Self {
        #[cfg(any(test, feature = "planner-work"))]
        work::count(|t| t.choices += 1);
        Self {goal,span,prerequisite:None,kind:None,dependencies:vec![],targets:vec![],dict:None,generation:0,tested:0,under:Rows::empty(),parts:vec![],
            keys:vec![],answers:vec![],through:vec![],spans:vec![],cpu:0.,whole:0.,reject:0.,empty:0.}
    }

    fn decode_cost(&mut self, rate:Option<f64>, fields:usize, selected:u64, unpacked:u64) {
        // A sample is per tested row, including any full pages. Only
        // the cold per-field estimate is per unpacked row.
        let charged = if rate.is_some() { selected } else { unpacked };
        let rate = rate.unwrap_or(FIELD_NS * fields as f64);
        let field = rate / fields as f64;
        self.whole = field * charged as f64;
        self.cpu = self.whole + (rate * self.tested as f64 - field * selected as f64).max(0.);
    }

    pub fn offer(at:&Frame,field:&Path,cell:Arc<dyn AnyCell>,kind:Kind,
                 targets:Vec<ConditionId>,dict:Option<(Arc<ColumnPlan>,Arc<ColumnPlan>)>) -> Self {
        let mut step = Self::new(Goal::Field(at.own),at.rows.clone());
        step.dependencies.push(Arc::new((at.clone(),field.clone(),cell,OnceLock::new())));
        step.kind = Some(kind);
        step.targets = targets;
        step.dict = dict;
        step
    }

    pub fn output(&self) -> bool {
        self.kind.is_none() && self.prerequisite.is_none() && matches!(self.goal,Goal::Reduce(_) | Goal::Emit(_))
    }

    fn legal(&self,l:&Lattice, exact:&[Self], paid:Option<Goal>) -> bool {
        let Goal::Test(id) = self.goal else { return true };
        let c = l.query.conditions.get(id);
        !c.can_fail() || exact.iter().all(|p| Some(p.goal) == paid || match p.goal {
            Goal::Visible(_) => false,
            Goal::Test(other) => !c.must_follow().contains(&other.0),
            _ => true,
        })
    }
}

#[cfg(test)]
thread_local! { pub(super) static QUOTES: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }

// A Standings snapshot lasts one decision. The same cell may be reached
// through multiple fields or a chain of shared prerequisites. A local object
// number only denotes the same bytes under the same source listing.
pub(super) struct Missing<'a> {
    view: &'a dyn Standings,
    // By listing and first input. Cells with equal inputs meet there.
    sets: FxHashMap<(usize,usize,u64),smallvec::SmallVec<[(Arc<dyn AnyCell>,Range<usize>);1]>>,
    spans: Vec<Span>,
}

impl<'a> Missing<'a> {
    pub(super) fn new(view:&'a dyn Standings) -> Self {
        Self { view, sets: Default::default(), spans: vec![] }
    }

    fn cell(&mut self, slots:&Slots, at:&Frame, cell:&Arc<dyn AnyCell>) -> Range<usize> {
        if !slots.outstanding(cell,self.view) { return 0..0 }
        self.inputs(slots,slots.home(at,cell),cell)
    }

    fn inputs(&mut self, slots:&Slots, at:&Frame, cell:&Arc<dyn AnyCell>) -> Range<usize> {
        let needs = slots.inputs(cell);
        let Some(first) = needs.first() else { return 0..0 };
        let listing = at.sources.0.as_ref().map_or(0,|s| Arc::as_ptr(s) as usize);
        let key = match first {
            Need::Bytes(b) => (listing,b.object as usize,b.offset),
            Need::Value(c) => (listing,usize::MAX,Arc::as_ptr(c).addr() as u64),
        };
        if let Some((_,range)) = self.sets.get(&key).into_iter().flatten().find(|(other,_)| {
            if Arc::ptr_eq(other,cell) { return true }
            let inputs = slots.inputs(other);
            inputs.len() == needs.len() && inputs.iter().zip(needs).all(|pair| match pair {
                (Need::Value(a),Need::Value(b)) => Arc::ptr_eq(a,b),
                (Need::Bytes(a),Need::Bytes(b)) => a == b,
                _ => false,
            })
        }) { return range.clone() }
        #[cfg(test)]
        work::count(|t| t.unpaid += 1);
        let start = self.spans.len();
        for need in needs {
            match need {
                Need::Value(c) => {
                    let end = self.spans.len();
                    let range = self.cell(slots,at,c);
                    if range.start < end && !range.is_empty() { self.spans.extend_from_within(range); }
                }
                Need::Bytes(b) => slots.quote(at,*b,&mut self.spans),
            }
        }
        let range = start..self.spans.len();
        self.sets.entry(key).or_default().push((cell.clone(),range.clone()));
        range
    }

    // Quote holes and count selected and unpacked rows in indivisible units.
    // Selection and tests still use the actual number of candidates.
    pub(super) fn demand(&mut self, slots:&Slots, col:&Placed<false>, take:&dyn Fn(&Placed<false>)->bool, spans:&mut Vec<Span>,
                         count:&dyn Fn(Range<u64>)->u64) -> (u64,u64) {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.visits += 1);
        if !take(col) { return (0,0) }
        if !slots.opened(&col.at) { self.inputs_at(slots,col,spans); }
        if let Shape::Leaf(leaf) = col.plan.shape() {
            let mut start = col.at.rows.start;
            let unit = |r:Range<u64>| match count(r.clone()) {
                0 => (0,0),
                n => (n,r.end-r.start),
            };
            return match slots.cuts(&col.at,leaf) {
                Cuts::Unknown | Cuts::Anywhere => (0,0),
                Cuts::Whole => unit(col.at.rows.clone()),
                Cuts::At(ends) => ends.iter().map(|end| col.at.rows.start+end)
                    .chain([col.at.rows.end]).map(|end| unit(std::mem::replace(&mut start,end)..end))
                    .fold((0,0),|(a,b),(n,m)| (a+n,b+m)),
            }
        }
        col.children.iter().map(|(_,child)| self.demand(slots,child,take,spans,count))
            .fold((0,0),|(a,b),(n,m)| (a+n,b+m))
    }

    pub(super) fn inputs_at(&mut self, slots:&Slots, col:&Placed<false>, spans:&mut Vec<Span>) {
        let (direct,shared) = col.price.get_or_init(|| {
            #[cfg(test)]
            QUOTES.set(QUOTES.get()+1);
            let mut direct = vec![];
            let mut shared = vec![];
            match col.plan.shape() {
                Shape::Dict { values,.. } => shared.push(values.entries().erase()),
                Shape::Packed(c) | Shape::Unopened(c) => shared.push(c.erase()),
                Shape::Leaf(leaf) => {
                    let inputs = slots.open_inputs(&col.at,leaf);
                    let likely = leaf.likely.iter().filter(|_| matches!(inputs,std::borrow::Cow::Borrowed(_)));
                    for need in inputs.iter().chain(likely) {
                        match need {
                            Need::Bytes(b) => slots.quote(&col.at,*b,&mut direct),
                            Need::Value(c) => shared.push(c.clone()),
                        }
                    }
                }
                _ => {}
            }
            (direct,shared)
        });
        spans.extend_from_slice(direct);
        for c in shared {
            let range = self.cell(slots,&col.at,c);
            spans.extend_from_slice(&self.spans[range]);
        }
    }
}

// The same bytes in ascending order, each once.
fn disjoint(mut spans:Vec<Span>) -> Vec<Span> {
    spans.sort_unstable_by_key(|s| (s.source,s.bytes.start));
    spans.dedup_by(|b,a| {
        let joins = a.source == b.source && b.bytes.start <= a.bytes.end;
        if joins { a.bytes.end = a.bytes.end.max(b.bytes.end); }
        joins
    });
    spans
}

// The parts of `spans` outside `base`, which is disjoint and in order.
fn beyond(spans:&[Span], base:&[Span]) -> Vec<Span> {
    let mut out = vec![];
    for s in spans {
        let mut at = s.bytes.start;
        let first = base.partition_point(|b| (b.source,b.bytes.end) <= (s.source,at));
        for b in base[first..].iter().take_while(|b| b.source == s.source && b.bytes.start < s.bytes.end) {
            if at < b.bytes.start { out.push(Span::new(s.source,at..b.bytes.start)); }
            at = b.bytes.end;
        }
        if at < s.bytes.end { out.push(Span::new(s.source,at..s.bytes.end)); }
    }
    out
}

impl Lattice {
    // The limit bounds description work only. The issuer owns admission.
    pub(super) fn ahead(&self, rates:&Book, f:&mut Facts, step:&Candidate, region:&Region, missing:&mut Missing<'_>,
                        reduction:Option<&(&Output,Candidate)>) -> Vec<(Span,f64)> {
        let stop = f.path.last().unwrap().at.rows.end.min(region.rows.end);
        let test = match step.goal {
            Goal::Test(id) if matches!(step.kind,None|Some(Kind::Dictionary)) => Some(id),
            Goal::Reduce(_) if step.output() && f.end < stop => None,
            _ => return vec![],
        };
        let mut left = missing.view.request_limit().saturating_sub(1);
        if left == 0 || self.limit != u64::MAX || !f.visible(region.rows.clone()) {
            return vec![]
        }
        // Covered inputs already leave together. Only later reduction
        // segments or the unresolved test's dependants are offers.
        let span = if test.is_none() { f.end..stop } else { region.rows.start..stop };
        // Another test can still erase the output. It cannot erase
        // the selected test's own need for codes if its table is inconclusive.
        let last = !self.query.conditions.iter().any(|c| !c.is_advice()
            && Some(c.id()) != test && f.rows.lacks(span.clone(),&c.id()));
        let projected = |p:&Path| last && self.query.columns[..self.query.projected].iter().any(|c| c.path.starts_with(p))
            && reduction.is_none_or(|(a,r)| a.needed(r,p));
        if last && f.fields(self,&self.fields).is_err() { return vec![] }
        let group = Arc::make_mut(&mut f.path).last_mut().unwrap();
        let (_,reject,empty) = rates.filter(step.goal,step.generation);
        let mut ahead = vec![];
        let mut spans = vec![];
        // Spend a bounded walk on the selected dictionary's codes
        // before projected fields, regardless of their schema order.
        let dictionary = test.and_then(|id| self.query.conditions.get(id).decided_by());
        let first = dictionary.and_then(|path| path.first())
            .map_or(0,|field| group.children.partition_point(|(i,_)| *i < field.0));
        let (before,after) = group.children.split_at_mut(first);
        for (_,col) in after.iter_mut().chain(before) {
            if left == 0 { break }
            // The current guard already asks for its own bytes. Only
            // gated codes and later segments can add new guard inputs.
            let gated = matches!(col.plan.shape(),Shape::Dict { .. } | Shape::Concat { .. });
            let needed = |p:&Path| {
                let guard = test.is_some_and(|id| f.rows.lacks(span.clone(),&id) && self.query.conditions.get(id).fields().any(|field| field.starts_with(p)));
                if guard { gated } else { projected(p) }
            };
            // Only the selected table is already required. A later
            // dictionary below a concat is still an independent offer.
            let table = (dictionary.is_some() && col.path.as_ref() == dictionary
                && matches!(col.plan.shape(),Shape::Dict { .. })).then_some(col.at.own);
            let mut page = |c:&Placed<false>,slots:&Slots,left:&mut usize| {
                if *left == 0 { return }
                if table == Some(c.at.own) || slots.opened(&c.at) { return }
                *left -= 1;
                // Exact guard pages have their own turn. Only the
                // dictionary and its gated codes can still be useful
                // here when the field is absent from the output.
                if c.path.as_ref().is_some_and(|path| !projected(path))
                    && !matches!(c.plan.shape(),Shape::Dict { .. }) { return }
                let rows = f.rows.count(c.at.rows.start.max(span.start)..c.at.rows.end.min(stop));
                if rows == 0 { return }
                let p = if test.is_none() { 1. } else {
                    empty.map_or(0.5,|e| (1.-reject.powf(rows as f64)).min(1.-e))
                };
                missing.inputs_at(slots,c,&mut spans);
                let n = ahead.len();
                for s in spans.drain(..) {
                    if ahead.len()-n > *left { break }
                    if !ahead.iter().any(|(a,_)| a == &s) { ahead.push((s,p)); }
                }
                *left -= (ahead.len()-n).saturating_sub(1);
            };
            // A missing optional description is retried on the demanded walk.
            if col.walk(self,&needed,span.clone(),&|r| f.rows.next_row(r),Arc::make_mut(&mut f.slots),
                Arc::make_mut(&mut f.sources),&mut left,&mut page).is_err() { break }
        }
        ahead
    }

    // An entry test replaces row tests but still has to look up the codes.
    pub fn share(rows: u64, entries: u64, test_ns: f64, gather_ns: f64) -> bool {
        entries <= rows && (rows-entries) as f64 * test_ns > rows as f64 * gather_ns
    }

    // A physical alternative is independent of the logical facts a
    // column can prove. In particular it survives a validity wrapper.
    pub(super) fn refinement<const R: bool>(&self, at:&Frame, plan:&Plan<R>, path:&Path, out:&mut Vec<Candidate>) {
        let Some(cell) = plan.refinement() else { return };
        if matches!(plan.shape(),Shape::Unopened(_)) || at.reach.is_some() || path.is_empty() { return }
        let targets = self.query.conditions.iter().filter(|c| !c.is_advice() && !self.flags_only(Some(c.id()),path)
            && c.fields().any(|p| p.starts_with(path))).map(|c| c.id()).collect::<Vec<_>>();
        if !targets.is_empty() || !self.flags_only(None,path)
            && self.query.columns[..self.query.projected].iter().any(|f| f.path.starts_with(path)) {
            out.push(Candidate::offer(at,path,cell.erase(),Kind::Refinement,targets,None));
        }
    }

    pub(super) fn collect<const R: bool>(&self, at: &Frame, plan: &Arc<Plan<R>>, column: Option<&Path>, out: &mut Vec<Candidate>) {
        if let Some(path) = column { self.refinement(at,plan,path,out); }
        if let Some(path) = column && at.reach.is_none() && !path.is_empty()
            && !plan.dtype().is_nullable() && (!plan.evidence().is_empty() || matches!(plan.shape(),Shape::Dict { .. }))
            && self.query.columns.iter().any(|f| f.path == *path && f.dtype.is_nullable()) {
            return
        }
        if self.paths.is_empty() && self.guards.is_empty() && self.direct()
            && column.is_none_or(|p| !p.is_empty()) { return }
        // A field below an element edge has ordinals relative to the
        // element. It cannot match a condition bound to the root schema.
        if let Some(field) = column && (field.is_empty() || at.reach.is_some()) {
            for (kind,cell) in plan.zone_cells(&[],false) {
                out.push(Candidate::offer(at,field,cell,kind,vec![],None));
            }
            return
        }
        if plan.evidence().is_empty() && !matches!(plan.shape(),Shape::Dict { .. }) { return }
        if let Shape::Dict { codes,values } = plan.shape() && let Some(field) = column
            && (values.dtype().is_nullable() || !self.flags_only(None,field)) && self.output_expr(field).is_some() {
            out.push(Candidate::offer(at,field,values.entries().erase(),Kind::Dictionary,
                vec![],Some((codes.clone(),values.clone()))));
        }
        for (field,ids) in &self.paths {
            if column.is_some_and(|p| !field.starts_with(p)) { continue }
            for (kind,cell) in plan.zone_cells(&field[column.map_or(0,|p| p.len())..],
                ids.iter().any(|&id| self.query.conditions.get(id).membership().is_some())) {
                if out.iter().any(|s| s.span == at.rows && s.dependencies.iter().any(|d| &d.1 == field && Arc::ptr_eq(&d.2,&cell))) { continue }
                out.push(Candidate::offer(at,field,cell,kind,ids.to_vec(),None));
            }
            // Values are evidence of this occurrence, even inside a
            // concat. Codes have their own domain and are never a premise.
            if let Shape::Dict { codes, values } = plan.shape() && column == Some(field) {
                for &id in ids {
                    let c = self.query.conditions.get(id);
                    if !values.dtype().is_nullable() && self.flags_only(Some(id),field) { continue }
                    if c.is_advice() || c.decided_by() != Some(field)
                        || self.entries[id.0 as usize].is_none() { continue }
                    out.push(Candidate::offer(at,field,values.entries().erase(),Kind::Dictionary,
                        vec![id],Some((codes.clone(),values.clone()))));
                }
            }
        }
    }

    pub(super) fn output_expr(&self,field:&Path) -> Option<vortex_array::expr::BoundExpression> {
        if self.query.aggregate().is_some() || self.direct() || field.len()!=1 { return None }
        let (_,Output::Project(expr)) = self.query.projection.as_ref()? else { return None };
        let (i,expr) = DictPushdownCompiler::rewrite_single_column(expr)?;
        (i == field[0] && !expr.is_root() && DictPushdownCompiler::is_infallible_expr(&expr)).then_some(expr)
    }

    pub(super) fn entry_expr(c:&crate::condition::Condition) -> Option<vortex_array::expr::BoundExpression> {
        let mut e = c.expr().clone();
        for field in c.decided_by()?.iter() {
            let (i,next) = DictPushdownCompiler::rewrite_single_column(&e)?;
            if *field != i { return None }
            e = next;
        }
        Some(e)
    }

    // Derive only the obligations that can be discharged at this node.
    pub(super) fn choose(&self, rates:&Book, f:&Facts, span:Range<u64>, reduction:Option<&(&Output,Candidate)>,
                         missing:&mut Missing<'_>) -> (Candidate,bool) {
        let view = missing.view;
        let group = f.path.last().unwrap();
        let fields = matches!(group.plan.shape(),Shape::Struct { .. });
        let mut exact = smallvec::SmallVec::<[Candidate; 2]>::new();
        let live = f.rows.selected_in(span.clone(),None).len();
        for (i,g) in f.path.iter().enumerate() {
            if !g.pending.overlaps_range(span.clone()) { continue }
            let mut step = Candidate::new(Goal::Visible(i),span.clone());
            step.tested = live;
            exact.push(step);
        }
        f.rows.guards(span.clone(),&self.query.conditions,|guards,_| {
            for &(id,n) in guards {
                let mut step = Candidate::new(Goal::Test(id),span.clone());
                step.tested = n;
                exact.push(step);
            }
        });
        let output = exact.is_empty();
        let emit = || Candidate::new(if reduction.is_some() { Goal::Reduce(0) } else { Goal::Emit(0) },span.clone());
        // Row advice competes at a covered projection. It never enters
        // the list of obligations or the coverage calculation.
        let mut options = smallvec::SmallVec::<[Candidate;1]>::new();
        if output && fields && reduction.is_none() {
            for c in self.query.conditions.iter().filter(|c| c.is_advice() && c.is_usable()) {
                let id = c.id();
                let generation = c.generation();
                let key = self.test_key(group,id,generation);
                if f.slots.tested(key,&span) { continue }
                let mut step = Candidate::new(Goal::Advice(id),span.clone());
                step.generation = generation;
                step.tested = live;
                let (rate,reject,empty) = rates.filter(step.goal,generation);
                // If every sample was empty, smoothing in half a
                // survivor charges the host for a row it never saw.
                // On small deliveries that can retire a winning probe
                // for the entire lifetime of a stable bound.
                step.reject = if empty == Some(1.) { 1. } else { reject };
                step.empty = empty.unwrap_or_else(|| reject.powf(live as f64));
                step.cpu = live as f64 * rate.unwrap_or(FIELD_NS);
                options.push(step);
            }
        }
        if f.sources.is_empty() && options.is_empty() {
            if output { return (emit(),false) }
            if exact.len() == 1 { return (exact.pop().unwrap(),false) }
        }
        if output && reduction.is_none() && self.direct() && self.order.is_none()
            && !f.sources.iter().any(|s| s.kind == Some(Kind::Refinement))
            && !self.query.conditions.iter().any(|c| c.is_advice() && c.is_usable()) {
            return (emit(),false)
        }
        if output {
            for (i,field) in self.query.columns[..self.query.projected].iter().enumerate() {
                if reduction.is_some_and(|(agg,r)| !agg.needed(r,&field.path)) { continue }
                let goal = if reduction.is_some() { Goal::Reduce(i) } else { Goal::Emit(i) };
                let mut step = Candidate::new(goal,span.clone());
                step.tested = live;
                exact.push(step);
            }
        }
        let overlap = |s:&Range<u64>| s.start.max(span.start)..s.end.min(span.end);
        // Establish actual competition before walking or quoting any exact inputs.
        let mut active = smallvec::SmallVec::<[_;4]>::new();
        for source in f.sources.iter() {
            let (at,field,cell,_) = &*source.dependencies[0];
            let rows = overlap(&source.span);
            if rows.is_empty() || (rows != span && !f.rows.overlaps(&rows)) || live == 0 { continue }
            // A dictionary competes only after its cardinality is known.
            // Avoid building and cloning a purchase just to discard it.
            let entries = if let Some((_,values)) = &source.dict {
                let Some(n) = f.slots.entries(values) else { continue };
                Some(n)
            } else { None };
            let zones = matches!(source.kind,Some(Kind::TreeZones | Kind::ColumnZones));
            let mut targets = smallvec::SmallVec::<[Goal;1]>::new();
            // A file minimum computed from its footer costs no request.
            // A directory proof can follow the cut to each group.
            if zones && self.order.as_ref().is_some_and(|(p,_)| field == p)
                && (source.goal == Goal::Rank || cell.ready().is_some() || fields && cell.resident_inputs()) {
                targets.push(Goal::Rank);
            }
            for &id in &source.targets {
                let c = self.query.conditions.get(id);
                if source.kind == Some(Kind::Membership) && c.membership().is_none() { continue }
                if !c.is_usable() || !f.rows.relevant(rows.clone(),c,field) { continue }
                if source.kind == Some(Kind::Refinement) && (f.slots.decoded(&at.own,view)
                    || f.rows.undecided(source.span.clone(),id) == source.span.end-source.span.start) { continue }
                targets.push(if c.is_advice() { Goal::Advice(id) } else { Goal::Test(id) });
            }
            if output && fields && source.kind == Some(Kind::Refinement)
                && !f.slots.decoded(&at.own,view) && !self.flags_only(None,field) {
                for s in &exact {
                    if let Goal::Emit(i) | Goal::Reduce(i) = s.goal
                        && self.query.columns[i].path.starts_with(field) {
                        targets.push(s.goal);
                    }
                }
            }
            if output && source.dict.is_some() && source.targets.is_empty()
                && let Some(i) = self.query.columns[..self.query.projected].iter().position(|f| f.path == *field) {
                targets.push(Goal::Emit(i));
            }
            if zones {
                for step in &exact {
                    match step.goal {
                        Goal::Visible(i) if field.is_empty() && f.path[i].children[0].1.contains(&at.own) => targets.push(step.goal),
                        Goal::Reduce(i) if self.query.columns[i].path == *field &&
                            reduction.is_some_and(|(agg,r)| {
                                if r.goal != Goal::Groups { return agg.uses_table(field) }
                                // Until every key is constant, a measure's zones
                                // alone cannot replace a grouped reduction.
                                let Output::Aggregate { key_fields,.. } = agg else { return false };
                                field.len() == 1 && key_fields.contains(&Some(field[0]))
                            }) => targets.push(step.goal),
                        _ => {}
                    }
                }
            }
            for goal in targets { active.push((goal,Some(source),entries)); }
        }

        // Joint evidence has its own trial and return. Group in declaration
        // order before discarding spent offers. Only a possible partner can
        // require an input walk before the return is known.
        for i in 0..active.len() {
            let (goal,Some(source),entries) = active[i] else { continue };
            let (at,field,cell,_) = &*source.dependencies[0];
            let mut kind = source.kind.unwrap();
            let mut inputs = None;
            let mut partners = smallvec::SmallVec::<[&Candidate;1]>::new();
            if matches!(kind,Kind::TreeZones | Kind::ColumnZones) {
                for (other,partner,_) in &mut active[i+1..] {
                    let Some(next) = *partner else { continue };
                    if *other != goal || at.rows != next.span ||
                        !matches!(next.kind,Some(Kind::TreeZones | Kind::ColumnZones)) { continue }
                    let range = inputs.get_or_insert_with(|| missing.cell(&f.slots,at,cell));
                    let (frame,_,value,_) = &*next.dependencies[0];
                    let same = if range.start == range.end {
                        f.slots.paid(frame,value,view)
                    } else {
                        let second = missing.cell(&f.slots,frame,value);
                        missing.spans[range.clone()] == missing.spans[second]
                    };
                    if same {
                        partners.push(next);
                        *partner = None;
                        kind = Kind::Joint;
                    }
                }
            }
            let generation = match goal {
                Goal::Advice(id) | Goal::Test(id) => self.query.conditions.get(id).generation(),
                _ => source.generation,
            };
            let (reject,empty) = if kind == Kind::Refinement {
                let range = at.rows.clone();
                let id = match goal { Goal::Test(id) => Some(id), _ => None };
                let selected = f.rows.selected_in(range.clone(),id);
                let Some(bounds) = selected.bounds() else { continue };
                // Page cuts are unknown until we buy the index. Charge the
                // extent between hits, extending by one mean gap at the edges.
                let width = bounds.end - bounds.start;
                let gap = (width-selected.len()) / selected.len().saturating_sub(1).max(1);
                let empty = 1. - width.saturating_add(gap) as f64 / (range.end-range.start) as f64;
                if empty <= 0. { continue }
                (0.,empty)
            } else {
                // Concurrent regions can all see the same cold book until
                // the first close. Spend the initial trial on the leading
                // group, then sample unpaid finer maps until one helps.
                let trial_only = kind == Kind::ColumnZones
                    && (at.rows.start != 0 || matches!(goal,Goal::Advice(_)))
                    && !cell.resident_inputs()
                    && inputs.get_or_insert_with(|| missing.cell(&f.slots,at,cell)).len() > 1;
                rates.quote(goal,generation,field,kind,at.own,trial_only)
            };
            if reject == 0. && empty == 0. && !matches!(kind,Kind::Refinement | Kind::Dictionary) { continue }
            let rows = overlap(&source.span);
            let tested = match goal {
                Goal::Advice(id) | Goal::Test(id) => f.rows.undecided(rows.clone(),id),
                _ if rows == span => live,
                _ => f.rows.count(rows.clone()),
            };
            let mut cpu = 0.;
            if let Some(entries) = entries {
                let future = match goal {
                    Goal::Test(id) => f.rows.undecided(at.rows.clone(),id),
                    Goal::Emit(_) => f.rows.count(at.rows.clone()).min(f.remaining()),
                    _ => continue,
                };
                let rate = rates.filter(goal,generation).0.unwrap_or(3.);
                if !Self::share(future,entries,rate,1.) { continue }
                cpu = (entries as f64 * rate + future as f64) * tested as f64 / future as f64;
            }
            let mut step = source.clone();
            step.goal = goal;
            step.span = rows;
            step.kind = Some(kind);
            step.generation = generation;
            step.tested = tested;
            step.reject = reject;
            step.empty = empty;
            step.cpu += cpu;
            for partner in partners {
                step.dependencies.extend_from_slice(&partner.dependencies);
                step.targets.extend_from_slice(&partner.targets);
            }
            let range = inputs.unwrap_or_else(|| missing.cell(&f.slots,at,cell));
            step.spans.extend_from_slice(&missing.spans[range]);
            options.push(step);
        }
        if options.is_empty() {
            if output { return (emit(),false) }
            let mut legal = exact.iter().enumerate().filter(|(_,s)| s.legal(self,&exact,None));
            if let Some((i,_)) = legal.next() && legal.next().is_none() { return (exact.swap_remove(i),false) }
        }
        let mut demand = |goal:Goal,omit:Option<Decl>,spans:&mut Vec<Span>| {
            let mut width = 1;
            let (mut selected,mut unpacked) = (0,0);
            let count = |r:Range<u64>| {
                let r = overlap(&r);
                if r.is_empty() { return 0 }
                match goal {
                    Goal::Test(id) => f.rows.undecided(r,id),
                    Goal::Visible(i) => f.path[i].pending.intersect(&RowSet::from_range(r)).len(),
                    _ => f.rows.count(r),
                }
            };
            match goal {
                Goal::Visible(i) => {
                    let g = &f.path[i];
                    (selected,unpacked) = missing.demand(&f.slots,&g.children[0].1,&|col| g.pending.overlaps_range(overlap(&col.at.rows)),
                        spans,&count);
                }
                Goal::Test(id) | Goal::Advice(id) => {
                    let c = self.query.conditions.get(id);
                    width = c.fields().len().max(1);
                    for path in c.fields().filter(|_| fields) {
                        let (n,m) = missing.demand(&f.slots,group.column(path[0].0),&|col| {
                            let rows = overlap(&col.at.rows);
                            Some(col.at.own) != omit && !rows.is_empty() && f.rows.lacks(rows,&id) && col.path.as_ref()
                                .is_none_or(|p| p.starts_with(path) || path.starts_with(p))
                        },spans,&count);
                        selected += n;
                        unpacked += m;
                    }
                }
                Goal::Emit(i) | Goal::Reduce(i) if fields => {
                    let path = &self.query.columns[i].path;
                    (selected,unpacked) = missing.demand(&f.slots,group.column(path[0].0),&|col| Some(col.at.own) != omit && !overlap(&col.at.rows).is_empty()
                        && col.path.as_ref().is_none_or(|p| path.starts_with(p) || p.starts_with(path)),spans,&count);
                }
                _ => {}
            }
            (width,selected,unpacked)
        };
        for step in options.iter_mut().filter(|s| s.kind.is_none()) {
            demand(step.goal,None,&mut step.spans);
        }
        for step in &mut exact {
            let (rate,reject,empty) = rates.filter(step.goal,0);
            if !output {
                step.reject = reject;
                // A singleton rejection always leaves an empty selection.
                // Until we observe a batch, assume independent rejections.
                step.empty = if step.tested == 1 { reject } else { empty.unwrap_or_else(|| reject.powf(step.tested as f64)) };
            }
            let (width,selected,unpacked) = demand(step.goal,None,&mut step.spans);
            step.decode_cost(rate,width,selected,unpacked);
        }
        let later = |id,end| if end <= group.at.rows.end && end > span.end {
            f.rows.undecided(span.end..end,id)
        } else { 0 };
        self.price(exact,options,live,output.then_some(&emit),later,|goal,omit,spans| { demand(goal,omit,spans); },view)
    }

    // Both domains use the same ordering, marginal byte quotes and
    // expected savings. Only root output has a combined emit alternative.
    fn price(&self,mut exact:smallvec::SmallVec<[Candidate;2]>,options:smallvec::SmallVec<[Candidate;1]>,live:u64,
             emit:Option<&dyn Fn()->Candidate>,later:impl Fn(ConditionId,u64)->u64,
             mut demand:impl FnMut(Goal,Option<Decl>,&mut Vec<Span>),view:&dyn Standings) -> (Candidate,bool) {
        let output = emit.is_some();
        // Positions in `exact`.
        type Set = smallvec::SmallVec<[usize;4]>;
        #[cfg(any(test, feature = "planner-work"))]
        work::count(|t| t.offers += exact.len() + options.len());
        let demands = exact.iter().chain(&options).flat_map(|s| s.spans.iter().cloned())
            .collect::<smallvec::SmallVec<[_;4]>>();
        let estimate = if demands.is_empty() {
            scandal_next_core::Estimate { latency_ns:0, bytes_per_s:0 }
        } else {
            view.prepare(&demands);
            view.link()
        };
        let link = Link {latency:estimate.latency_ns,bandwidth:estimate.bytes_per_s as f64/1e9,consumption:1.};
        // Even erasing *all* remaining work cannot repay a quote if
        // the sum of unjoined reads and exact CPU is below its cost.
        // Keep resident proofs and rank decisions independent of the link.
        if !output && options.iter().all(|s| !s.spans.is_empty()) {
            let ceiling = exact.iter().map(|s| s.cpu + s.spans.iter().map(|b| {
                link.time(b.len() as usize, b.len() as f64 * 0.5, true)
            }).sum::<f64>()).sum::<f64>();
            if ceiling < 100. && exact.iter().any(|s| !s.spans.is_empty())
                && let Some(i) = exact.iter().position(|s| s.legal(self,&exact,None)) {
                return (exact.swap_remove(i),false)
            }
        }
        // Standings is a snapshot for this call. A later Made can change
        // both paid extents and exposed delay.
        let bytes = |spans:&[Span]| {
            if spans.is_empty() { return 0 }
            #[cfg(any(test, feature = "planner-work"))]
            work::count(|t| t.prices += 1);
            view.cost(spans).max(0) as usize
        };
        let read = |n:usize| link.time(n,n as f64 * 0.5,true);
        let union = |set:&Set| {
            let spans = set.iter().flat_map(|&i| exact[i].spans.iter().cloned()).collect::<Vec<_>>();
            #[cfg(any(test, feature = "planner-work"))]
            work::count(|t| t.gathered += spans.len());
            spans
        };
        // The exact inputs stay as they are during one decision. Price each
        // set of them once, whatever the number of offers that ask for it.
        let quotes = RefCell::new(FxHashMap::<Set,usize>::default());
        let owed = |mut set:Set| {
            set.retain(|i| !exact[*i].spans.is_empty());
            set.sort_unstable();
            if let Some(&cost) = quotes.borrow().get(&set) { return cost }
            let cost = match set[..] {
                [i] => bytes(&exact[i].spans),
                _ => bytes(&union(&set)),
            };
            quotes.borrow_mut().insert(set,cost);
            cost
        };
        // Price a legal prefix against the actual union of earlier inputs.
        // An empty batch erases a later transfer. Partial rejection saves CPU.
        let cost = |i:usize, paid:&[usize]| {
            let s = &exact[i];
            let additional = owed(paid.iter().copied().chain([i]).collect()).saturating_sub(owed(Set::from_slice(paid)));
            let mut io = read(additional) + s.whole;
            let mut cpu = s.cpu - s.whole;
            for &p in paid { io *= 1.-exact[p].empty; cpu *= 1.-exact[p].reject; }
            io+cpu
        };
        let total = owed((0..exact.len()).collect());
        let mut best = f64::INFINITY;
        let mut index = 0;
        // All projected fields feed the same emit. There is no second
        // ordering decision between arguments of that recipe.
        if output { best = read(total) + exact.iter().map(|s| s.cpu).sum::<f64>(); }
        for (i,a) in exact.iter().enumerate().filter(|(_,s)| !output && s.legal(self,&exact,None)) {
            let rest = || (0..exact.len()).filter(|&j| j != i);
            let next = rest().filter(|&j| exact[j].legal(self,&exact,Some(a.goal))).map(|j| {
                cost(j,&[i]) + rest().filter(|&k| k != j).map(|k| cost(k,&[i,j])).sum::<f64>()
            }).reduce(f64::min).unwrap_or(0.);
            let price = cost(i,&[]) + next;
            if price < best || price == best && cost(i,&[]) < cost(index,&[]) { index = i; best = price; }
        }

        let mut winner = None;
        let mut gain = 0.;
        let all = OnceLock::new();
        for mut step in options {
            let kind = step.kind;
            let (mut fraction,mut full) = (step.reject,step.empty);
            let affects = |s:&Candidate| s.goal == step.goal || matches!(step.goal,Goal::Advice(_))
                || matches!(s.goal,Goal::Test(id) if step.targets.contains(&id));
            let rest = (0..exact.len()).filter(|&i| !affects(&exact[i])).collect::<Set>();
            let rest = if kind == Some(Kind::Refinement) {
                // Only the replaced occurrence can shrink. Other columns,
                // sibling chunks and shared spans still have to travel.
                let mut spans = union(&rest);
                for s in exact.iter().filter(|s| affects(s)) {
                    demand(s.goal,Some(step.dependencies[0].0.own),&mut spans);
                }
                bytes(&spans)
            } else if kind.is_none() {
                // Even a complete rejection still pays for its own inputs.
                let mut spans = union(&rest);
                spans.extend_from_slice(&step.spans);
                bytes(&spans)
            } else { owed(rest) };
            let freed = total.saturating_sub(rest);
            let added = if step.spans.is_empty() { 0 } else {
                bytes(&beyond(&step.spans,all.get_or_init(|| disjoint(union(&(0..exact.len()).collect::<Set>())))))
            };
            if kind.is_some() { step.cpu += bytes(&step.spans) as f64 / 16.; }
            if step.dict.is_some() {
                fraction = 1.;
                if matches!(step.goal,Goal::Emit(_)) { full = 0.; }
            }
            // A host still has to consume and test every survivor. Use
            // the test rate as a proxy for its probe, plus the cold
            // per-field cost for handing the values to the host.
            let mut saved = 0.;
            let mut complete = true;
            let row_test = if let (Goal::Advice(id),None) = (step.goal,kind) {
                saved += fraction * (step.cpu + (host_row_ns(self.query.projected) - FIELD_NS) * step.tested as f64);
                Some(self.query.conditions.get(id))
            } else { None };
            for s in exact.iter().filter(|s| affects(s)) {
                // Decoding the probe key itself cannot be saved.
                if let (Some(c),Goal::Emit(i)) = (row_test,s.goal)
                    && c.input.columns.contains(&i) { continue }
                if step.tested < s.tested { complete = false; }
                if kind != Some(Kind::Refinement) && step.tested >= s.tested { saved += s.whole * full; }
                saved += (s.cpu - s.whole) * fraction * (step.tested as f64/s.tested.max(1) as f64).min(1.);
            }
            // Even the finer continuation still needs a data wave.
            let io = if kind == Some(Kind::Refinement) {
                link.time(freed,freed as f64 * 0.5,false) * full
            } else if complete { read(freed) * full } else { 0. };
            // A projected key is free in bytes, but reading it alone
            // splits the projection only if other inputs remain unread.
            // CPU savings are still available
            // before decode, so only I/O savings can repay that request.
            if row_test.is_some() && added == 0 && freed > 0 && io <= link.latency as f64 && bytes(&step.spans) > 0 { continue }
            saved += io;
            // Advice purchased once can save later independent projections
            // across the same table. Estimate those at this piece's density.
            if output && complete && kind.is_some() && let Goal::Advice(id) = step.goal && step.tested > 0 {
                saved *= 1. + later(id,step.dependencies[0].0.rows.end) as f64 / step.tested as f64;
            }
            // Ordering alone can use already materialized bounds, never buy a read.
            if step.goal == Goal::Rank {
                let cost = if best.is_finite() { best } else { live as f64 * 3. };
                saved = cost * fraction * step.tested as f64 / live.max(1) as f64;
            }
            let price = link.time(added,step.cpu,true);
            // A different first obligation can erase even a profitable
            // purchase. Compare the saving with the same purchase after it.
            let deferred = exact.get(index).filter(|a| !output && !affects(a)).map_or(0.,|a| {
                (saved-io)*a.reject + io*a.empty
            });
            let net = saved - price - deferred;
            // At break-even a test on paid inputs teaches us its
            // selectivity. Once a host has supplied a heap size and
            // published a bound, that trial can also avoid handoff.
            let trial = net == 0. && winner.is_none() && row_test.is_some()
                && added == 0 && (self.order.is_none() || self.fetch.is_some());
            if net > gain || trial {
                gain = net;
                winner = Some(step);
            }
        }
        (winner.unwrap_or_else(|| if let Some(emit) = emit { emit() } else { exact.swap_remove(index) }),true)
    }
}

impl slots::Layout<'_> {
    pub(super) fn element_goal(&self,col:&Placed<false>,open:&RowSet,mut options:Vec<Candidate>) -> Option<Candidate> {
        let &(view,rates,_) = self.view.as_ref()?;
        let mut missing = Missing::new(view);
        options.retain_mut(|step| {
            step.tested = open.intersect(&RowSet::from_range(step.span.clone())).len();
            if step.tested == 0 { return false }
            let (at,_,cell,_) = &*step.dependencies[0];
            if let Some((_,values)) = &step.dict {
                let Some(entries) = self.slots.entries(values) else { return false };
                let rate = rates.filter(Goal::Elements,0).0.unwrap_or(3.);
                if !Lattice::share(step.tested,entries,rate,1.) { return false }
                step.cpu = entries as f64 * rate + step.tested as f64;
            }
            (step.reject,step.empty) = rates.quote(step.goal,step.generation,&step.dependencies[0].1,step.kind.unwrap(),at.own,false);
            let range = missing.inputs(self.slots,self.slots.home(at,cell),cell);
            step.spans.extend_from_slice(&missing.spans[range]);
            true
        });
        if options.is_empty() { return None }
        let mut exact = Candidate::new(Goal::Elements,col.at.rows.clone());
        exact.tested = open.len();
        let (selected,unpacked) = missing.demand(self.slots,col,&|p| open.overlaps_range(p.at.rows.clone()),&mut exact.spans,
            &|r| open.intersect(&RowSet::from_range(r)).len());
        exact.decode_cost(rates.filter(exact.goal,0).0,1,selected,unpacked);
        let (step,_) = self.l.price(smallvec::smallvec![exact],smallvec::SmallVec::from_vec(options),open.len(),None,|_,_| 0,|_,_,_| unreachable!(),view);
        step.kind.map(|_| step)
    }
}
