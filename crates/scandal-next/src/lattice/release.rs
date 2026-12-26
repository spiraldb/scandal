//! Eligibility is local to the projection leaf. The final pack depends on
//! these decodes, but other tests never wait for their completion.
use super::*;
use super::slots::Layout;

impl Facts {
    pub(super) fn undecided(&self,l:&Lattice,span:Range<u64>) -> RowSet {
        let mut pending = RowSet::empty();
        for g in &self.path {
            if !g.pending.is_empty() { pending = pending.union(&g.pending.intersect(&self.rows.selected_in(span.clone(),None))); }
        }
        for c in l.query.conditions.iter().filter(|c| !c.is_advice()) {
            let open = self.rows.selected_in(span.clone(),Some(c.id()));
            if pending.is_empty() { pending = open; }
            else if !open.is_empty() { pending = pending.union(&open); }
        }
        pending
    }

    pub(super) fn unlock(&mut self,l:&Lattice,span:Range<u64>) -> VortexResult<Option<Ask<Engine>>> {
        let blocked = self.undecided(l,span.clone());
        let Some((under,blocked)) = self.eligible(l,span.clone(),blocked)? else { return Ok(None) };
        let needed = |p:&Path| l.query.columns[..l.query.projected].iter().any(|f| f.path.starts_with(p));
        let mut lay = self.slots.layout(l,span.start)?;
        self.path.last().unwrap().release_ready(&mut lay,&mut self.pending,&needed,&under,&span,&blocked)?;
        Ok(lay.enter())
    }

    pub(super) fn eligible(&mut self,l:&Lattice,span:Range<u64>,undecided:RowSet) -> VortexResult<Option<(Rows,RowSet)>> {
        if l.query.projected == 0 { return Ok(None) }
        let all = self.rows.selected_in(span.clone(),None);
        if all.len() == undecided.len() { return Ok(None) }
        let mut ready = if undecided.is_empty() { all } else { all.difference(&undecided) };
        // Until earlier positions settle we cannot spend their limit.
        if self.remaining() != u64::MAX && let Some(first) = undecided.bounds() {
            ready = ready.intersect(&RowSet::from_range(span.start..first.start)).delivery_prefix(self.remaining(),false);
        }
        if ready.is_empty() { return Ok(None) }
        let needed = |p:&Path| l.query.columns[..l.query.projected].iter().any(|f| f.path.starts_with(p));
        for (_,col) in &mut self.path.last_mut().unwrap().children {
            col.visit(l,&needed,span.clone(),&|r| ready.first_at_or_after(r),&mut self.slots,&mut self.sources)?;
        }
        Ok(Some((Rows::from(ready),undecided)))
    }
}

impl Placed {
    pub(super) fn release_ready(&self,lay:&mut Layout<'_>,pending:&mut FxHashMap<Id,Vec<Candidate>>,
                                needed:&dyn Fn(&Path)->bool,under:&Rows,span:&Range<u64>,blocked:&RowSet) -> VortexResult<()> {
        let mut route = Vec::new();
        for (i,col) in &self.children {
            route.push(*i);
            col.release(lay,pending,needed,under,span,blocked,&mut route)?;
            route.pop();
        }
        Ok(())
    }
}

impl Placed<false> {
    pub(super) fn release(&self,lay:&mut Layout<'_>,pending:&mut FxHashMap<Id,Vec<Candidate>>,needed:&dyn Fn(&Path)->bool,
                          under:&Rows,span:&Range<u64>,blocked:&RowSet,route:&mut Vec<usize>) -> VortexResult<bool> {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.visits += 1);
        if self.path.as_ref().is_some_and(|p| !needed(p)) || !under.meets(&self.at.rows) { return Ok(false) }
        if let Some(valid) = self.flags(&|p| lay.l.flags_only(None,p)) {
            route.push(1);
            let ready = valid.release(lay,pending,needed,under,span,blocked,route)?;
            route.pop();
            return Ok(ready)
        }
        if !self.children.is_empty() {
            let mut ready = false;
            for (i,p) in &self.children {
                route.push(*i);
                ready |= p.release(lay,pending,needed,under,span,blocked,route)?;
                route.pop();
            }
            // Entries belong to the first covered code segment with survivors.
            if ready && let Shape::Dict { values,.. } = self.plan.shape() {
                let table = values.entries().erase();
                if let Some(cell) = lay.slots.probe(&table) {
                    let id = lay.discover(&self.at,cell)?;
                    pending.entry(id).or_insert_with(|| vec![Candidate::new(Goal::Entries,self.at.rows.clone())]);
                } else {
                    lay.cell(&self.at,table)?;
                }
            }
            return Ok(ready)
        }
        if blocked.overlaps_range(self.at.rows.clone()) { return Ok(false) }
        let range = self.at.rows.start.max(span.start)..self.at.rows.end.min(span.end);
        match self.plan.shape() {
            Shape::Leaf(leaf) => {
                lay.decode(&self.at,&[(&self.at,leaf)],range.clone(),under.clip(&range))?;
            }
            Shape::Packed(cell) | Shape::Unopened(cell) => {
                let id = lay.discover(&self.at,cell.erase())?;
                let waiting = pending.entry(id).or_default();
                if !waiting.iter().any(|p| p.goal == Goal::Field(self.at.own)) {
                    let mut step = Candidate::new(Goal::Field(self.at.own),range.clone());
                    step.route.clone_from(route);
                    step.under = under.clip(&range);
                    waiting.push(step);
                }
            }
            _ => {}
        }
        Ok(true)
    }
}
