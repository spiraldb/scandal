//! The row cursor moves only to the next surviving group. A batch can end
//! inside it. Both halves inherit only the scopes they still meet.
pub(super) mod slots;
use super::*;
use crate::plan::{ColumnPlan, Shape};
use crate::split::Expressions;

#[derive(Clone)]
pub(super) struct Column {
    pub at: Place,
    pub plan: Arc<ColumnPlan>,
    pub pages: Vec<(usize,Column)>,
}

#[derive(Clone)]
pub(super) struct Group {
    pub at: Place,
    pub plan: Arc<Plan>,
    pub visible: bool,
    pub columns: Vec<(usize,Column)>,
}

pub struct Facts {
    pub(super) rows: crate::region::Rows,
    pub(super) limit: u64,
    pub(super) slots: Slots,
    pub(super) round: Option<Round>,
    pub(super) sources: Vec<Evidence>,
    pub(super) generations: Vec<Generation>,
    pub(super) expressions: Expressions,
    pub(super) path: Vec<Group>,
    pub(super) end: u64,
    pub(super) closed: Option<(Rows,Option<Id>)>,
}

impl Facts {
    pub(super) fn new(l: &Lattice, span: Range<u64>) -> Self {
        let mut rows = crate::region::Rows::new(span.clone());
        if let Some(list) = &l.rows { rows.keep(list.as_set()); }
        rows.initialize(&l.query.conditions,&mut ExecutionCtx::new(l.session.clone()));
        let mut facts = Self {
            rows, limit: l.limit, slots: Slots::default(), round: None,
            sources: vec![], generations: vec![], expressions: Expressions::default(),
            path: vec![], end: span.end, closed: None,
        };
        facts.visit(l,Place::new(Arc::new(Node::root(l.root.id().root())),span),l.plan.clone());
        facts
    }

    pub(super) fn visit(&mut self, l: &Lattice, at: Place, plan: Arc<Plan>) {
        self.slots.hold(&at,plan.held());
        l.collect(&at,&plan,None,&mut self.sources);
        let visible = !matches!(plan.shape(),Shape::Struct { deletes: Some(_), .. });
        self.path.push(Group { at, plan, visible, columns: vec![] });
    }

    pub(super) fn cut(mut self, at: u64, end: u64) -> (Self,Self) {
        let prefix = self.rows.take(at);
        let closed = self.closed.take();
        if let Some((passed,_)) = &closed { self.limit = self.limit.saturating_sub(passed.count()); }
        let mut left = Self {
            rows: prefix, limit: self.limit, slots: Slots::default(), round: None,
            sources: vec![], generations: self.generations.clone(), expressions: Expressions::default(),
            path: vec![], end: at, closed,
        };
        if left.closed.is_none() {
            left.slots = self.slots.clone();
            left.sources = self.sources.clone();
            left.path = self.path.clone();
        }
        self.end = end;
        self.slots.suffix(at);
        self.path.retain(|g| g.at.rows.end > at);
        for group in &mut self.path {
            for (_,col) in &mut group.columns { col.suffix(at); }
        }
        self.sources.retain(|s| s.at.rows.end > at);
        (left,self)
    }
}

impl Group {
    pub fn column(&self, field: usize) -> &Column {
        &self.columns.iter().find(|(i,_)| *i == field).unwrap().1
    }

    pub fn fields(&mut self, l: &Lattice, slots: &mut Slots, sources: &mut Vec<Evidence>) -> VortexResult<()> {
        for field in &l.query.columns {
            let index = field.path[0].0;
            if self.columns.iter().any(|(i,_)| *i == index) { continue }
            let plan = self.plan.field(index)?;
            let at = self.at.child(index,self.at.rows.clone())?;
            slots.hold(&at,plan.held());
            l.collect(&at,&plan,Some(index),sources);
            if let Some(cell) = plan.refinement() && !matches!(plan.shape(),Shape::Unopened(_)) {
                for c in l.query.conditions.iter().filter(|c| !c.is_advice()) {
                    if let Some(field) = c.fields().find(|p| p[0].0 == index) {
                        sources.push(Evidence { at: at.clone(), field: field.clone(), cell: cell.erase(),
                            targets: vec![c.id()], kind: Kind::Refinement, dict: None });
                    }
                }
            }
            self.columns.push((index,Column::new(at,plan)));
        }
        Ok(())
    }

    pub fn boundary(&self, rows: &crate::region::Rows, start: u64, batch: u64) -> u64 {
        let span = start..self.at.rows.end;
        if rows.count(span.clone()) <= batch { return span.end }
        let goal = rows.split_at(batch,span);
        self.columns.iter().filter_map(|(_,column)| {
            let plan = match column.plan.shape() {
                Shape::Dict { codes, .. } => codes,
                _ => &column.plan,
            };
            let Shape::Concat { row_ends, .. } = plan.shape() else { return None };
            let n = row_ends.partition_point(|&e| e <= goal-self.at.rows.start);
            n.checked_sub(1).map(|i| self.at.rows.start+row_ends[i]).filter(|&e| e > start)
        }).max().unwrap_or(goal)
    }
}

impl Column {
    pub fn new(at: Place, plan: Arc<ColumnPlan>) -> Self { Self { at, plan, pages: vec![] } }

    fn suffix(&mut self, at: u64) {
        self.pages.retain(|(_,child)| child.at.rows.end > at);
        for (_,child) in &mut self.pages { child.suffix(at) }
    }

    pub fn find(&mut self, decl: &Decl) -> Option<&mut Column> {
        if &self.at.own == decl { return Some(self) }
        self.pages.iter_mut().find_map(|(_,page)| page.find(decl))
    }

    pub fn gate(&self, under: &Rows, slots: &Slots) -> Option<(&Place,Arc<dyn crate::plan::AnyCell>,bool)> {
        if !under.meets(&self.at.rows) { return None }
        match self.plan.shape() {
            Shape::Packed(cell) | Shape::Unopened(cell) => Some((&self.at,cell.erase(),false)),
            Shape::Dict { values,.. } if slots.entries(values).is_none() =>
                Some((&self.at,values.entries().erase(),true)),
            _ => self.pages.iter().find_map(|(_,page)| page.gate(under,slots)),
        }
    }

    /// Descend only into pieces meeting this batch. The same child serves
    /// evidence, exact tests and projection, even across a cut.
    pub fn visit(&mut self, l: &Lattice, field: usize, span: Range<u64>, next_row: &dyn Fn(u64) -> Option<u64>,
                 slots: &mut Slots, sources: &mut Vec<Evidence>) -> VortexResult<()> {
        let Shape::Concat { row_ends,.. } = self.plan.shape() else { return Ok(()) };
        let mut next = next_row(span.start);
        while let Some(row) = next.filter(|&r| r < span.end) {
            let base = self.at.rows.start;
            let i = row_ends.partition_point(|&e| base+e <= row);
            let end = base+row_ends[i];
            let index = self.pages.partition_point(|(j,_)| *j < i);
            if self.pages.get(index).is_none_or(|(j,_)| *j != i) {
                let child = self.plan.get(i)?;
                let place = self.at.child(i,end-child.rows()..end)?;
                slots.hold(&place,child.held());
                l.collect(&place,&child,Some(field),sources);
                self.pages.insert(index,(i,Self::new(place,child)));
            }
            self.pages[index].1.visit(l,field,row..end.min(span.end),next_row,slots,sources)?;
            next = next_row(end);
        }
        Ok(())
    }
}
