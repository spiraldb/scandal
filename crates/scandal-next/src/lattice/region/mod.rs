//! The row cursor moves only to the next surviving group. A batch can end
//! inside it. Both halves inherit only the scopes they still meet.
mod eligibility;
use eligibility::Eligibility;
pub(super) mod slots;
use super::*;
use crate::plan::AnyCell;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use crate::plan::{Children,Shape};
use crate::split::Expressions;
use crate::fields::Path;
use scandal::FieldOrdinal;
use smallvec::SmallVec;

// A result can satisfy both a decision and already-covered output fields.
// The latter need only their route and frozen selection.
pub(super) type Route = SmallVec<[usize;2]>;
pub(super) type Pending = FxHashMap<Id,(SmallVec<[Candidate;1]>,SmallVec<[(Route,Decl,Range<u64>,Rows);1]>)>;

pub struct Facts {
    pub(super) feedback: Vec<Sample>,
    pub(super) tables: Arc<Vec<(Path,Range<u64>,Arc<ZoneTable>)>>,
    pub(super) best: Vec<Option<vortex_array::scalar::Scalar>>,
    pub(super) through: Vec<u64>,
    pub(super) rows: Eligibility,
    remaining: Option<Arc<AtomicU64>>,
    pub(super) slots: Arc<Slots>,
    pub(super) pending: Pending,
    pub(super) inputs: SmallVec<[Option<(Id,Option<Id>)>;2]>,
    pub(super) waiting: FxHashMap<usize, SmallVec<[usize;1]>>,
    pub(super) sources: Arc<Vec<Candidate>>,
    pub(super) generations: Arc<Vec<Generation>>,
    pub(super) expressions: Expressions,
    pub(super) path: Arc<Vec<Placed>>,
    pub(super) end: u64,
    pub(super) closed: Option<(Rows,Option<Id>)>,
}

impl Facts {
    pub(super) fn new(l: &Lattice, span: Range<u64>) -> Self {
        let mut rows = crate::region::Rows::new(span.clone());
        if let Some(list) = &l.query.rows { rows.keep(list); }
        rows.initialize(&l.query.conditions,&mut l.ctx.clone());
        let mut facts = Self {
            feedback: vec![],
            inputs:SmallVec::new(), waiting:FxHashMap::default(), tables: Default::default(), best:vec![], through:vec![], rows: Eligibility::new(rows), remaining: (l.limit != u64::MAX).then(|| Arc::new(AtomicU64::new(l.limit))), slots: Default::default(), pending: FxHashMap::default(),
            sources: Default::default(), generations: Default::default(), expressions: l.expressions.clone(),
            path: Default::default(), end: span.end, closed: None,
        };
        facts.visit(l,Placed::root(&l.name,l.plan.clone(),&[]));
        facts
    }

    pub(super) fn emitting(&self) -> bool {
        self.pending.len() == 1 && self.pending.values().all(|(steps,fields)|
            fields.is_empty() && !steps.is_empty() && steps.iter().all(Candidate::output))
    }

    pub(super) fn remaining(&self) -> u64 {
        self.remaining.as_ref().map_or(u64::MAX,|n| n.load(Relaxed))
    }

    pub(super) fn reserve(&self, n: u64) {
        // Only a covered prefix can publish its suffix. Thus no other
        // region can reserve rows before this prefix has taken its share.
        if let Some(left) = &self.remaining { left.fetch_sub(n,Relaxed); }
    }

    pub(super) fn visit(&mut self, l: &Lattice, group: Placed) {
        Arc::make_mut(&mut self.slots).hold(&group.at,group.plan.held());
        l.collect(&group.at,&group.plan,None,Arc::make_mut(&mut self.sources));
        // A resident directory can tell us which child to open first.
        // Combine its bounds in one keyed choice, without opening a lazy
        // child or fetching optional metadata for order alone.
        if let Some((field,_)) = &l.order
            && let Shape::Concat { children:Children::Resident(nodes),row_ends } = group.plan.shape()
            && nodes.len() > 1 && self.sources.is_empty() {
            let mut rank = Candidate::new(Goal::Rank,group.at.rows.clone());
            rank.kind = Some(Kind::TreeZones);
            for (node,&end) in nodes.iter().zip(row_ends.iter()) {
                for (_,cell) in node.zone_cells(field,false) {
                    if !cell.resident_inputs() { continue }
                    let mut at = group.at.clone();
                    at.rows = group.start+end-node.rows()..group.start+end;
                    rank.dependencies.push(Arc::new((at,field.clone(),cell,std::sync::OnceLock::new())));
                }
            }
            if !rank.dependencies.is_empty() { Arc::make_mut(&mut self.sources).push(rank); }
        }
        Arc::make_mut(&mut self.path).push(group);
    }

    pub(super) fn fields(&mut self, l: &Lattice, fields: &[usize]) -> VortexResult<()> {
        if self.path.last().unwrap().children.len() >= fields.len() { return Ok(()) }
        Arc::make_mut(&mut self.path).last_mut().unwrap().fields(l,fields,
            Arc::make_mut(&mut self.slots),Arc::make_mut(&mut self.sources))
    }

    pub(super) fn visible(&self, span: Range<u64>) -> bool {
        self.path.iter().all(|g| !g.pending.overlaps_range(span.clone()))
    }

    /// One walk through every row-preserving wrapper. Place both children
    /// before any cut so the two sides keep the same open and cell keys.
    pub(super) fn unwrap_node(&mut self, l: &Lattice) -> VortexResult<bool> {
        if self.path.last().unwrap().plan.wrapper().is_none() { return Ok(false) }
        let group = Arc::make_mut(&mut self.path).last_mut().unwrap();
        let flags = group.deleted()?;
        group.insert(1,flags,Some(Path::from(&[][..])),l,Arc::make_mut(&mut self.slots),Arc::make_mut(&mut self.sources));
        group.pending = RowSet::from_range(group.at.rows.clone());
        let child = group.kept()?;
        self.visit(l,child);
        Ok(true)
    }

    pub(super) fn cut(mut self, at: u64, end: u64) -> (Self,Self) {
        let prefix = self.rows.take(at);
        let closed = self.closed.take();
        self.end = end;
        let emitting = self.emitting();
        let live = closed.is_none() && !emitting;
        // No scope has retired at a live division. Borrow all placement
        // and slot indexes. The first new declaration belongs to its side.
        let slots = if live {
            debug_assert!(self.pending.is_empty());
            self.slots.clone()
        } else if emitting {
            let id = *self.pending.keys().next().unwrap();
            Arc::new(Arc::make_mut(&mut self.slots).emitting(id))
        } else { Default::default() };
        let left = Self {
            feedback: std::mem::take(&mut self.feedback),
            rows: prefix, end: at, closed, slots,
            remaining: self.remaining.clone(), pending: std::mem::take(&mut self.pending),
            generations: self.generations.clone(),
            expressions: if live { self.expressions.clone() } else { Default::default() },
            tables: if live { self.tables.clone() } else { Default::default() },
            sources: if live { self.sources.clone() } else { Default::default() },
            path: if live { self.path.clone() } else { Default::default() },
            inputs: SmallVec::new(), waiting: FxHashMap::default(), best: vec![], through: vec![],
        };
        if live { return (left,self) }
        Arc::make_mut(&mut self.slots).suffix(at);
        Arc::make_mut(&mut self.path).retain(|g| g.at.rows.end > at);
        for group in Arc::make_mut(&mut self.path) {
            for (_,col) in &mut group.children { col.suffix(at); }
            if !group.pending.is_empty() {
                group.pending = group.pending.intersect(&RowSet::from_range(at..end));
            }
        }
        Arc::make_mut(&mut self.tables).retain(|(_,span,_)| span.end > at);
        Arc::make_mut(&mut self.sources).retain(|s| s.span.end > at);
        (left,self)
    }
}

impl<const R: bool> Placed<R> {
    fn insert(&mut self, edge:usize, mut child:Placed<false>, path:Option<Path>, l:&Lattice,
              slots:&mut Slots, sources:&mut Vec<Candidate>) -> usize {
        #[cfg(any(test, feature = "planner-work"))]
        work::count(|t| t.leaves += usize::from(matches!(child.plan.shape(),Shape::Leaf(_))));
        slots.hold(&child.at,child.plan.held());
        if path.is_some() { l.collect(&child.at,&child.plan,path.as_ref(),sources); }
        child.path = path;
        let i = if self.children.last().is_none_or(|(j,_)| *j < edge) { self.children.len() }
            else { self.children.partition_point(|(j,_)| *j < edge) };
        self.children.insert(i,(edge,child));
        i
    }

    pub(super) fn follow(&mut self, route:&[usize]) -> VortexResult<&mut Placed<false>> {
        let mut children = &mut self.children;
        for (n,&edge) in route.iter().enumerate() {
            let i = if children.get(edge).is_some_and(|(i,_)| *i == edge) { edge }
                else { children.binary_search_by_key(&edge,|(i,_)| *i).map_err(|_| vortex_err!("missing edge {edge}"))? };
            let child = &mut children[i].1;
            if n+1 == route.len() { return Ok(child) }
            children = &mut child.children;
        }
        vortex_bail!("missing field path")
    }

    pub(super) fn child(&self, edge:usize) -> VortexResult<&Placed<false>> {
        if let Some((i,child)) = self.children.get(edge) && *i == edge { return Ok(child) }
        let pos = self.children.binary_search_by_key(&edge,|(i,_)| *i).map_err(|_| vortex_err!("missing child {edge}"))?;
        Ok(&self.children[pos].1)
    }
}

impl Placed {
    pub(super) fn column(&self, field: usize) -> &Placed<false> {
        self.child(field).expect("bound field")
    }

    pub(super) fn fields(&mut self, l: &Lattice, fields:&[usize], slots: &mut Slots, sources: &mut Vec<Candidate>) -> VortexResult<()> {
        // The guard fields form a subset of the complete field list.
        if self.children.len() >= fields.len() { return Ok(()) }
        self.children.reserve(fields.len()-self.children.len());
        for &index in fields {
            if self.children.last().is_some_and(|(i,_)| *i >= index) && self.children.binary_search_by_key(&index,|(i,_)| *i).is_ok() { continue }
            self.insert(index,self.field(index)?,Some(Path::from(FieldOrdinal(index))),l,slots,sources);
        }
        Ok(())
    }

    pub(super) fn boundary(&self, l: &Lattice, rows: &crate::region::Rows, start: u64, batch: u64) -> u64 {
        let span = start..self.at.rows.end;
        let mut cut = if batch < span.end-start && rows.count(span.clone()) > batch {
            rows.split_at(batch,span.clone())
        } else { span.end };
        // Keep a grouped gather in one key domain and measure chunk
        // when every crossing peer is cheap to slice.
        if l.query.aggregate().is_some_and(|a| !a.scalar()) {
            let base = self.at.rows.start;
            let first = l.query.columns[..l.query.projected].iter().filter_map(|field| {
                // Code pages within a single dictionary share the same
                // bounds and group domain. Splitting here would load the
                // entire dictionary again for each page.
                let c = self.column(field.path[0].0);
                let Shape::Concat { row_ends: ends, .. } = c.plan.shape() else { return None };
                ends.get(ends.partition_point(|&e| base+e <= start)).map(|e| base+e)
            }).min();
            if let Some(at) = first && at < cut && self.children.iter().all(|(_,c)|
                c.ends().is_some_and(|e| e.binary_search(&(at-base)).is_ok())
                || matches!(c.physical().shape(),Shape::Leaf(leaf) if leaf.cuts(None).allows(at-base))) {
                cut = at;
            }
        }
        // A batch target cannot divide an undecided output segment. Move
        // to a common boundary, including any newly crossed segments.
        while cut < span.end && l.query.conditions.iter().any(|c| !c.is_advice() && rows.lacks(cut..span.end,&c.id())) {
            let before = cut;
            for field in &l.query.columns[..l.query.projected] {
                let col = self.column(field.path[0].0);
                let plan = match col.plan.shape() {
                    Shape::Dict { codes,.. } => codes,
                    _ => &col.plan,
                };
                let Shape::Concat { row_ends,.. } = plan.shape() else { return span.end };
                let i = row_ends.partition_point(|&e| self.at.rows.start+e < cut);
                cut = self.at.rows.start + row_ends[i];
            }
            if cut == before { break }
        }
        cut
    }
}

impl Placed<false> {
    fn suffix(&mut self, at: u64) {
        self.children.retain(|(_,child)| child.at.rows.end > at);
        for (_,child) in &mut self.children { child.suffix(at) }
    }

    pub(super) fn contains(&self,decl:&Decl) -> bool {
        &self.at.own == decl || self.children.iter().any(|(_,p)| p.contains(decl))
    }

    pub(super) fn find(&mut self, decl: &Decl) -> Option<&mut Placed<false>> {
        if &self.at.own == decl { return Some(self) }
        self.children.iter_mut().find_map(|(_,page)| page.find(decl))
    }

    pub(super) fn branch(&self) -> bool {
        matches!(self.plan.shape(),Shape::Struct { .. } | Shape::Validity { .. } |
            Shape::Concat { .. } | Shape::Dict { .. } | Shape::List { .. })
    }

    pub(super) fn flags(&self,only:&dyn Fn(&Path)->bool) -> Option<&Placed<false>> {
        if !only(self.path.as_ref()?) { return None }
        self.flag_input()
    }

    pub(super) fn flag_input(&self) -> Option<&Placed<false>> {
        match self.plan.shape() {
            Shape::Validity { .. } => self.child(1).ok(),
            Shape::Dict { values,.. } if !values.dtype().is_nullable() => self.child(0).ok(),
            _ => None,
        }
    }

    // Descriptions precede opens. Remember the first unopened leaf during
    // the same walk so a competing guard can stop at its next prerequisite.
    pub(super) fn gate<'a>(&'a self, under:&Rows, slots:&Slots, needed:&dyn Fn(&Path)->bool,
        size:bool, flags:&dyn Fn(&Path)->bool, open:&mut Option<(&'a Frame,&'a Arc<crate::plan::ColumnPlan>)>)
        -> Option<(&'a Self,Arc<dyn AnyCell>,bool)> {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.visits += 1);
        if self.path.as_ref().is_some_and(|p| !needed(p)) || !under.meets(&self.at.rows) { return None }
        if let Some(valid) = self.flags(flags) { return valid.gate(under,slots,needed,size,flags,open) }
        match self.plan.shape() {
            Shape::Leaf(_) => {
                if open.is_none() && !slots.opened(&self.at) { *open = Some((&self.at,&self.plan)); }
                None
            }
            Shape::Packed(cell) | Shape::Unopened(cell) => Some((self,cell.erase(),false)),
            Shape::Dict { values,.. } if matches!(values.shape(),Shape::Packed(_) | Shape::Unopened(_))
                && slots.probe(&values.entries().erase()).is_some() =>
                Some((self,slots.probe(&values.entries().erase()).unwrap(),true)),
            Shape::Dict { values,.. } if size
                && slots.entries(values).is_none() =>
                Some((self,values.entries().erase(),true)),
            _ => self.children.iter().find_map(|(_,page)| page.gate(under,slots,needed,size,flags,open)),
        }
    }

    /// Descend only into pieces meeting this batch. The same child serves
    /// evidence, exact tests and projection, even across a cut. Return
    /// whether the selected pieces can lower a direct field immediately.
    pub(super) fn visit(&mut self, l: &Lattice, needed:&dyn Fn(&Path)->bool, span: Range<u64>, next_row: &dyn Fn(u64) -> Option<u64>,
                 slots: &mut Slots, sources: &mut Vec<Candidate>) -> VortexResult<bool> {
        let mut all = usize::MAX;
        self.walk(l,needed,span,next_row,slots,sources,&mut all,&mut |_,_,_| {})
    }

    pub(super) fn walk(&mut self, l:&Lattice, needed:&dyn Fn(&Path)->bool, span:Range<u64>,
        next_row:&dyn Fn(u64)->Option<u64>, slots:&mut Slots, sources:&mut Vec<Candidate>,
        left:&mut usize, page:&mut dyn FnMut(&Self,&Slots,&mut usize)) -> VortexResult<bool> {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.visits += 1);
        if let Some(prefix) = &self.path && !needed(prefix) { return Ok(true) }
        if *left == 0 { return Ok(false) }
        let mut ready = true;
        let plan = self.plan.clone();
        if let Shape::Validity { child, valid } = plan.shape() {
            if self.children.is_empty() {
                // The value plan has the same field path, even through
                // concats. Its unmasked value cannot prove the logical one.
                let i = self.insert(0,self.below(0,child.clone(),self.start)?,None,l,slots,sources);
                let values = &mut self.children[i].1;
                values.path = self.path.clone();
                if let Some(path) = &values.path { l.refinement(&values.at,&values.plan,path,sources); }
                self.insert(1,self.below(1,valid.clone(),self.start)?,None,l,slots,sources);
            }
            if self.at.reach.is_some() || self.path.as_ref().is_none_or(|p| !l.all_demands_are_flags(p)) {
                ready &= self.children[0].1.walk(l,needed,span.clone(),next_row,slots,sources,left,page)?;
            }
            ready &= self.children[1].1.walk(l,needed,span,next_row,slots,sources,left,page)?;
            return Ok(ready)
        }
        if let Shape::Struct { .. } = plan.shape() {
            let prefix = self.path.as_ref().ok_or_else(|| vortex_err!("struct without field path"))?.clone();
            for i in 0..plan.dtype().as_struct_fields().nfields() {
                if *left == 0 { break }
                let mut p = prefix.to_vec();
                p.push(FieldOrdinal(i));
                let path = Path::from(p.as_slice());
                if !needed(&path) { continue }
                let index = if self.children.last().is_none_or(|(j,_)| *j < i) { self.children.len() }
                else { self.children.partition_point(|(j,_)| *j < i) };
                if self.children.get(index).is_none_or(|(j,_)| *j != i) {
                    self.insert(i,self.field(i)?,Some(path),l,slots,sources);
                }
                ready &= self.children[index].1.walk(l,needed,span.clone(),next_row,slots,sources,left,page)?;
            }
            return Ok(ready)
        }
        if let Shape::Dict { codes,values } = plan.shape() {
            if self.children.is_empty() {
                self.insert(0,self.below(0,codes.clone(),self.start)?,None,l,slots,sources);
            }
            page(self,slots,left);
            // Code statistics describe indices, never logical values.
            let ready = self.children[0].1.walk(l,needed,span,next_row,slots,sources,left,page)?;
            return Ok(ready && !matches!(values.shape(),Shape::Packed(_) | Shape::Unopened(_)))
        }
        let Shape::Concat { row_ends,.. } = plan.shape() else {
            page(self,slots,left);
            return Ok(matches!(plan.shape(),Shape::Leaf(_)))
        };
        let mut next = next_row(span.start);
        while *left != 0 && let Some(row) = next.filter(|&r| r < span.end) {
            let base = self.at.rows.start;
            let i = row_ends.partition_point(|&e| base+e <= row);
            let end = base+row_ends[i];
            let index = if self.children.last().is_none_or(|(j,_)| *j < i) { self.children.len() }
                else { self.children.partition_point(|(j,_)| *j < i) };
            if self.children.get(index).is_none_or(|(j,_)| *j != i) {
                self.insert(i,self.piece(i)?,self.path.clone(),l,slots,sources);
            }
            let child = &mut self.children[index].1;
            if matches!(child.plan.shape(),Shape::Leaf(_)) { page(child,slots,left); } else {
                ready &= child.walk(l,needed,row..end.min(span.end),next_row,slots,sources,left,page)?;
            }
            next = next_row(end);
        }
        Ok(ready)
    }
}
