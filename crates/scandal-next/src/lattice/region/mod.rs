//! The row cursor moves only to the next surviving group. A batch can end
//! inside it. Both halves inherit only the scopes they still meet.
pub(super) mod slots;
use super::*;
use std::sync::OnceLock;
use scandal_next_core::seam::Span;
use crate::plan::AnyCell;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use crate::plan::{ColumnPlan, Shape};
use crate::split::Expressions;
use crate::fields::Path;
use scandal::FieldOrdinal;

#[derive(Clone)]
pub(super) struct Column {
    pub at: Place,
    pub plan: Arc<ColumnPlan>,
    pub path: Option<Path>,
    pub pages: Vec<(usize,Column)>,
    // A cut changes which pages and shared cells remain unpaid, never
    // the physical inputs of a page. A refinement replaces this column.
    pub price: OnceLock<(Vec<Span>,Vec<Arc<dyn AnyCell>>)>,
}

#[derive(Clone)]
pub(super) struct Group {
    pub at: Place,
    pub plan: Arc<Plan>,
    pub pending: RowSet,
    pub columns: Vec<(usize,Column)>,
}

pub struct Facts {
    pub(super) tables: Vec<(Path,Range<u64>,Arc<ZoneTable>)>,
    pub(super) best: Vec<Option<vortex_array::scalar::Scalar>>,
    pub(super) through: Vec<u64>,
    pub(super) rows: crate::region::Rows,
    remaining: Option<Arc<AtomicU64>>,
    pub(super) slots: Slots,
    pub(super) pending: Vec<(Id,Candidate)>,
    pub(super) sources: Vec<Map>,
    pub(super) generations: Vec<Generation>,
    pub(super) expressions: Expressions,
    pub(super) path: Vec<Group>,
    pub(super) end: u64,
    pub(super) closed: Option<(Rows,Option<Id>)>,
}

impl Facts {
    pub(super) fn new(l: &Lattice, span: Range<u64>) -> Self {
        let mut rows = crate::region::Rows::new(span.clone());
        if let Some(list) = &l.query.rows { rows.keep(list); }
        rows.initialize(&l.query.conditions,&mut ExecutionCtx::new(l.session.clone()));
        let mut facts = Self {
            tables:vec![], best:vec![], through:vec![], rows, remaining: (l.limit != u64::MAX).then(|| Arc::new(AtomicU64::new(l.limit))), slots: Slots::default(), pending: vec![],
            sources: vec![], generations: vec![], expressions: Expressions::default(),
            path: vec![], end: span.end, closed: None,
        };
        facts.visit(l,Place::new(Arc::new(Node::root(&l.name)),span),l.plan.clone());
        facts
    }

    pub(super) fn remaining(&self) -> u64 {
        self.remaining.as_ref().map_or(u64::MAX,|n| n.load(Relaxed))
    }

    pub(super) fn reserve(&self, n: u64) {
        // Only a covered prefix can publish its suffix. Thus no other
        // region can reserve rows before this prefix has taken its share.
        if let Some(left) = &self.remaining { left.fetch_sub(n,Relaxed); }
    }

    pub(super) fn visit(&mut self, l: &Lattice, mut at: Place, plan: Arc<Plan>) {
        self.slots.hold(&mut at,&plan);
        l.collect(&at,&plan,None,&mut self.sources);
        self.path.push(Group { at, plan, pending: RowSet::empty(), columns: vec![] });
    }

    pub(super) fn covered(&self, l:&Lattice, span:Range<u64>) -> bool {
        self.visible(span.clone()) && self.path.last().is_some_and(|g| g.plan.is_dense())
            && l.query.conditions.iter().all(|c| c.is_advice() || !self.rows.lacks(span.clone(),&c.id()))
    }

    pub(super) fn visible(&self, span: Range<u64>) -> bool {
        self.path.iter().all(|g| !g.pending.overlaps_range(span.clone()))
    }

    /// One walk through every row-preserving wrapper. Place both children
    /// before any cut so the two sides keep the same open and cell keys.
    pub(super) fn unwrap_node(&mut self, l: &Lattice) -> VortexResult<bool> {
        let group = self.path.last_mut().unwrap();
        let Some((child, flags)) = group.plan.wrapper() else { return Ok(false) };
        let span = group.at.rows.clone();
        let mut at = group.at.child(1,span.clone())?;
        self.slots.hold(&mut at,&flags);
        let root = Path::from(&[][..]);
        l.collect(&at,flags,Some(&root),&mut self.sources);
        group.columns.push((1,Column::new(at,flags.clone(),Some(root))));
        group.pending = RowSet::from_range(span.clone());
        let child = child.clone();
        let place = group.at.child(0,span)?;
        self.visit(l,place,child);
        Ok(true)
    }

    pub(super) fn cut(mut self, at: u64, end: u64) -> (Self,Self) {
        let prefix = self.rows.take(at);
        let closed = self.closed.take();
        let mut left = Self {
            tables:vec![], best:vec![], through:vec![], rows: prefix, remaining: self.remaining.clone(), slots: Slots::default(), pending: std::mem::take(&mut self.pending),
            sources: vec![], generations: self.generations.clone(), expressions: Expressions::default(),
            path: vec![], end: at, closed,
        };
        if left.closed.is_none() {
            left.slots = self.slots.clone();
            left.expressions = self.expressions.clone();
            left.tables = self.tables.clone();
            left.sources = self.sources.clone();
            left.path = self.path.clone();
        }
        self.end = end;
        self.slots.suffix(at);
        self.path.retain(|g| g.at.rows.end > at);
        for group in &mut self.path {
            for (_,col) in &mut group.columns { col.suffix(at); }
            if !group.pending.is_empty() {
                group.pending = group.pending.intersect(&RowSet::from_range(at..end));
            }
        }
        self.tables.retain(|(_,span,_)| span.end > at);
        self.sources.retain(|s| s.at.rows.end > at);
        (left,self)
    }
}

impl Group {
    pub fn column(&self, field: usize) -> &Column {
        &self.columns.iter().find(|(i,_)| *i == field).unwrap().1
    }

    pub fn fields(&mut self, l: &Lattice, slots: &mut Slots, sources: &mut Vec<Map>) -> VortexResult<()> {
        if !self.columns.is_empty() { return Ok(()) }
        for field in &l.query.columns {
            let index = field.path[0].0;
            if self.columns.iter().any(|(i,_)| *i == index) { continue }
            let plan = self.plan.field(index)?;
            let mut at = self.at.child(index,self.at.rows.clone())?;
            slots.hold(&mut at,&plan);
            let path = Path::from(FieldOrdinal(index));
            l.collect(&at,&plan,Some(&path),sources);
            self.columns.push((index,Column::new(at,plan,Some(path))));
        }
        Ok(())
    }

    pub fn boundary(&self, l: &Lattice, rows: &crate::region::Rows, start: u64, batch: u64) -> u64 {
        let span = start..self.at.rows.end;
        let target = batch.min(crate::policy::BATCH_ROWS);
        let n = rows.count(span.clone());
        if n <= target { return span.end }
        let goal = rows.split_at(target,span.clone());
        let ends = self.columns.iter().map(|(_,column)| {
            let plan = match column.plan.shape() {
                Shape::Dict { codes, .. } => codes,
                _ => &column.plan,
            };
            let Shape::Concat { row_ends, .. } = plan.shape() else { return span.end };
            let i = row_ends.partition_point(|&e| e < goal-self.at.rows.start);
            self.at.rows.start+row_ends[i]
        });
        // Grouping gathers measures by key. Crossing a chunk of either
        // can lose the dictionary domain or force a cross-chunk take.
        let grouped = l.aggregate.as_ref().is_some_and(|a| !a.scalar());
        let mut cut = if grouped { ends.min() } else { ends.max() }.unwrap_or(span.end);
        if n > batch { cut = cut.min(rows.split_at(batch,span.clone())); }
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

impl Column {
    fn new(at: Place, plan: Arc<ColumnPlan>, path: Option<Path>) -> Self { Self { at, plan, path, pages: vec![], price: OnceLock::new() } }

    pub fn child(&self, index:usize) -> VortexResult<&Column> {
        let pos = self.pages.binary_search_by_key(&index,|(i,_)| *i).map_err(|_| vortex_err!("missing child {index}"))?;
        Ok(&self.pages[pos].1)
    }

    fn suffix(&mut self, at: u64) {
        self.pages.retain(|(_,child)| child.at.rows.end > at);
        for (_,child) in &mut self.pages { child.suffix(at) }
    }

    pub fn contains(&self,decl:&Decl) -> bool {
        &self.at.own == decl || self.pages.iter().any(|(_,p)| p.contains(decl))
    }

    pub fn find(&mut self, decl: &Decl) -> Option<&mut Column> {
        if &self.at.own == decl { return Some(self) }
        self.pages.iter_mut().find_map(|(_,page)| page.find(decl))
    }

    pub fn prerequisite(&self,under:&Rows,slots:&Slots,needed:&dyn Fn(&Path)->bool,flags:&dyn Fn(&Path)->bool) -> Option<(&Place,&crate::plan::Leaf,Option<Arc<dyn AnyCell>>)> {
        if self.path.as_ref().is_some_and(|p| !needed(p)) || !under.meets(&self.at.rows) { return None }
        if let Some(valid) = self.flags(flags) { return valid.prerequisite(under,slots,needed,flags) }
        if let Shape::Leaf(leaf) = self.plan.shape() {
            if slots.opened(&self.at) { return None }
            for need in slots.open_inputs(&self.at).unwrap_or(leaf.inputs()) {
                if let crate::plan::Need::Value(v) = need && let Some(dep) = slots.probe(v) {
                    return Some((&self.at,leaf,Some(dep)))
                }
            }
            return Some((&self.at,leaf,None))
        }
        self.pages.iter().find_map(|(_,p)| p.prerequisite(under,slots,needed,flags))
    }

    pub fn flags(&self,only:&dyn Fn(&Path)->bool) -> Option<&Column> {
        if let Shape::Validity {child,..} = self.plan.shape()
            && !matches!(child.shape(),Shape::Struct { .. }) && only(self.path.as_ref()?) {
            return self.child(1).ok()
        }
        None
    }

    pub fn gate(&self, under: &Rows, slots: &Slots, needed:&dyn Fn(&Path)->bool, size:bool,flags:&dyn Fn(&Path)->bool) -> Option<(&Place,Arc<dyn crate::plan::AnyCell>,bool)> {
        if self.path.as_ref().is_some_and(|p| !needed(p)) || !under.meets(&self.at.rows) { return None }
        if let Some(valid) = self.flags(flags) { return valid.gate(under,slots,needed,size,flags) }
        match self.plan.shape() {
            Shape::Packed(cell) | Shape::Unopened(cell) => Some((&self.at,cell.erase(),false)),
            Shape::Dict { values,.. } if matches!(values.shape(),Shape::Packed(_) | Shape::Unopened(_))
                && slots.probe(&values.entries().erase()).is_some() =>
                Some((&self.at,slots.probe(&values.entries().erase()).unwrap(),true)),
            Shape::Dict { values,.. } if size && slots.entries(values).is_none() =>
                Some((&self.at,values.entries().erase(),true)),
            _ => self.pages.iter().find_map(|(_,page)| page.gate(under,slots,needed,size,flags)),
        }
    }

    /// Descend only into pieces meeting this batch. The same child serves
    /// evidence, exact tests and projection, even across a cut.
    pub fn visit(&mut self, l: &Lattice, needed:&dyn Fn(&Path)->bool, span: Range<u64>, next_row: &dyn Fn(u64) -> Option<u64>,
                 slots: &mut Slots, sources: &mut Vec<Map>) -> VortexResult<()> {
        if let Some(prefix) = &self.path && !needed(prefix) { return Ok(()) }
        if matches!(self.plan.shape(),Shape::List { .. }) {
            vortex_bail!("Lattice does not yet support Plan::List")
        }
        if let Shape::Validity { child,valid,.. } = self.plan.shape()
            && !matches!(child.shape(),Shape::Struct { .. }) {
            for (i,plan) in [child,valid].into_iter().enumerate() {
                if self.pages.len() == i {
                    let mut place = self.at.child(i,self.at.rows.clone())?;
                    // Neither physical child can certify a logical value.
                    // In particular, the unmasked null count is always zero.
                    let path = (i == 0 && child.dtype().is_struct()).then(|| self.path.clone()).flatten();
                    slots.hold(&mut place,&plan);
                    self.pages.push((i,Self::new(place,plan.clone(),path)));
                }
                if i == 0 && self.path.as_ref().is_some_and(|p| l.flags_only(None,p)
                    && l.query.conditions.iter().all(|c| l.flags_only(Some(c.id()),p))) { continue }
                self.pages[i].1.visit(l,needed,span.clone(),next_row,slots,sources)?;
            }
            return Ok(())
        }
        let structure = match self.plan.shape() {
            Shape::Struct { .. } => Some((&self.plan,None)),
            Shape::Validity {child,valid,..} => Some((child,Some(valid))),
            _ => None,
        };
        if let Some((structure,validity)) = structure {
            let prefix = self.path.as_ref().unwrap();
            let n = self.plan.dtype().as_struct_fields().nfields();
            for i in 0..n+usize::from(validity.is_some()) {
                let path = if i == n { None } else {
                    let mut p = prefix.to_vec();
                    p.push(FieldOrdinal(i));
                    let path = Path::from(p.as_slice());
                    if !needed(&path) { continue }
                    Some(path)
                };
                let index = self.pages.partition_point(|(j,_)| *j < i);
                if self.pages.get(index).is_none_or(|(j,_)| *j != i) {
                    let child = if i == n { validity.unwrap().clone() } else { structure.field(i)? };
                    let mut place = if i == n { self.at.child(1,self.at.rows.clone())? }
                        else if validity.is_some() { self.at.child(0,self.at.rows.clone())?.child(i,self.at.rows.clone())? }
                        else { self.at.child(i,self.at.rows.clone())? };
                    slots.hold(&mut place,&child);
                    if path.is_some() { l.collect(&place,&child,path.as_ref(),sources); }
                    self.pages.insert(index,(i,Self::new(place,child,path)));
                }
                self.pages[index].1.visit(l,needed,span.clone(),next_row,slots,sources)?;
            }
            return Ok(())
        }
        if let Shape::Dict { codes,.. } = self.plan.shape() {
            if self.pages.is_empty() {
                let mut place = self.at.child(0,self.at.rows.clone())?;
                slots.hold(&mut place,&codes);
                self.pages.push((0,Self::new(place,codes.clone(),None)));
            }
            // Code statistics describe indices, never logical values.
            return self.pages[0].1.visit(l,needed,span,next_row,slots,sources)
        }
        let Shape::Concat { row_ends,.. } = self.plan.shape() else { return Ok(()) };
        let mut next = next_row(span.start);
        while let Some(row) = next.filter(|&r| r < span.end) {
            let base = self.at.rows.start;
            let i = row_ends.partition_point(|&e| base+e <= row);
            let end = base+row_ends[i];
            let index = self.pages.partition_point(|(j,_)| *j < i);
            if self.pages.get(index).is_none_or(|(j,_)| *j != i) {
                let child = self.plan.get(i)?;
                let mut place = self.at.child(i,end-child.rows()..end)?;
                slots.hold(&mut place,&child);
                if self.path.is_some() { l.collect(&place,&child,self.path.as_ref(),sources); }
                self.pages.insert(index,(i,Self::new(place,child,self.path.clone())));
            }
            self.pages[index].1.visit(l,needed,row..end.min(span.end),next_row,slots,sources)?;
            next = next_row(end);
        }
        Ok(())
    }
}
