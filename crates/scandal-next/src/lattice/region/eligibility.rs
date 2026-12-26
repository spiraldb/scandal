//! Only row results and cuts change these answers. Keep the active selections
//! with the region, including negative field answers. Placement, prices and
//! decoding prerequisites do not invalidate them.
use std::cell::RefCell;
use std::ops::{Deref, Range};
use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_array::ExecutionCtx;

use crate::condition::{Condition, ConditionId, Conditions, Runs};
use crate::fields::Path;
use crate::region::Rows;
use crate::resolve::Request;

#[derive(Default)]
struct Guards {
    span: Range<u64>,
    tests: SmallVec<[(ConditionId,u64);2]>,
    blocked: RowSet,
}

pub(in crate::lattice) struct Eligibility {
    guards: RefCell<Guards>,
    rows: Rows,
    selected: RefCell<SmallVec<[(Range<u64>,Option<ConditionId>,RowSet);2]>>,
    fields: RefCell<SmallVec<[(Range<u64>,ConditionId,Path,bool);1]>>,
}

// Read-only access. All changes below retire overlapping answers first.
impl Deref for Eligibility {
    type Target = Rows;
    fn deref(&self) -> &Rows { &self.rows }
}

impl Eligibility {
    pub(super) fn new(rows: Rows) -> Self {
        Self { rows, guards: Default::default(), selected: Default::default(), fields: Default::default() }
    }

    fn changed(&mut self, span: &Range<u64>) {
        let guards = self.guards.get_mut();
        if guards.span.start < span.end && span.start < guards.span.end { *guards = Guards::default(); }
        self.selected.get_mut().retain(|(r,..)| r.end <= span.start || span.end <= r.start);
        self.fields.get_mut().retain(|(r,..)| r.end <= span.start || span.end <= r.start);
    }

    pub(super) fn take(&mut self, at: u64) -> Self {
        *self.guards.get_mut() = Guards::default();
        self.selected.get_mut().clear();
        self.fields.get_mut().clear();
        Self::new(self.rows.take(at))
    }

    pub(in crate::lattice) fn tighten(&mut self, cs:&Conditions, ctx:&mut ExecutionCtx) {
        *self.guards.get_mut() = Guards::default();
        self.selected.get_mut().clear();
        self.fields.get_mut().clear();
        self.rows.tighten(cs,ctx);
    }

    pub(in crate::lattice) fn settle(&mut self, span:Range<u64>, id:Option<ConditionId>, tested:&RowSet, pass:&RowSet) {
        self.changed(&span);
        self.rows.settle(span,id,tested,pass);
    }

    pub(in crate::lattice) fn learn(&mut self, span:Range<u64>, runs:&Runs, slot:Option<&Request>,
        cs:&Conditions, ctx:&mut ExecutionCtx) -> SmallVec<[(ConditionId,u64,u64);2]> {
        self.changed(&span);
        self.rows.learn(span,runs,slot,cs,ctx)
    }

    // Discovery, coverage and choice all ask about the same interval.
    // An advice generation can exclude rows but cannot block projection.
    pub(in crate::lattice) fn guards<T>(&self, span:Range<u64>, cs:&Conditions,
        use_guards:impl FnOnce(&[(ConditionId,u64)],&RowSet)->T) -> T {
        let mut guards = self.guards.borrow_mut();
        if guards.span != span {
            guards.span = span.clone();
            guards.tests.clear();
            guards.blocked = RowSet::empty();
            for c in cs.iter().filter(|c| !c.is_advice()) {
                #[cfg(test)]
                crate::lattice::work::count(|t| t.guard_checks += 1);
                let rows = self.selected_in(span.clone(),Some(c.id()));
                if rows.is_empty() { continue }
                guards.tests.push((c.id(),rows.len()));
                guards.blocked = if guards.blocked.is_empty() { rows } else { guards.blocked.union(&rows) };
            }
        }
        use_guards(&guards.tests,&guards.blocked)
    }

    pub(in crate::lattice) fn relevant(&self, span:Range<u64>, c:&Condition, path:&Path) -> bool {
        let mut fields = self.fields.borrow_mut();
        if let Some((..,yes)) = fields.iter().find(|(r,id,p,_)| *r == span && *id == c.id() && p == path) {
            return *yes
        }
        let yes = self.rows.relevant(span.clone(),c,path);
        fields.push((span,c.id(),path.clone(),yes));
        yes
    }

    pub(in crate::lattice) fn selected_in(&self, span:Range<u64>, id:Option<ConditionId>) -> RowSet {
        let mut sets = self.selected.borrow_mut();
        if let Some((..,rows)) = sets.iter().find(|(r,i,_)| *r == span && *i == id) {
            return rows.clone()
        }
        let rows = self.rows.selected_in(span.clone(),id);
        sets.push((span,id,rows.clone()));
        rows
    }

    pub(in crate::lattice) fn undecided(&self, span:Range<u64>, id:ConditionId) -> u64 {
        self.selected.borrow().iter().find(|(r,i,_)| *r == span && *i == Some(id))
            .map_or_else(|| self.rows.undecided(span,id),|(_,_,rows)| rows.len())
    }

    pub(in crate::lattice) fn lacks(&self, span:Range<u64>, id:&ConditionId) -> bool {
        self.selected.borrow().iter().find(|(r,i,_)| *r == span && *i == Some(*id))
            .map_or_else(|| self.rows.lacks(span,id),|(_,_,rows)| !rows.is_empty())
    }
}
