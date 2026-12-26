//! Eligibility is local to the projection leaf. The final pack depends on
//! these decodes, but other tests never wait for their completion.
use super::*;
use super::slots::Layout;

impl Facts {
    pub(super) fn undecided(&self,l:&Lattice,span:Range<u64>) -> RowSet {
        let mut pending = self.rows.guards(span.clone(),&l.query.conditions,|_,blocked| blocked.clone());
        for g in self.path.iter() {
            if !g.pending.is_empty() { pending = pending.union(&g.pending.intersect(&self.rows.selected_in(span.clone(),None))); }
        }
        pending
    }

    pub(super) fn unlock(&mut self,l:&Lattice,span:Range<u64>) -> VortexResult<Option<Ask<Engine>>> {
        let blocked = self.undecided(l,span.clone());
        let Some((under,blocked)) = self.eligible(l,span.clone(),blocked)? else { return Ok(None) };
        let needed = |p:&Path| l.query.columns[..l.query.projected].iter().any(|f| f.path.starts_with(p));
        let mut lay = Arc::make_mut(&mut self.slots).layout(l,span.start)?;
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
        for (_,col) in &mut Arc::make_mut(&mut self.path).last_mut().unwrap().children {
            col.visit(l,&needed,span.clone(),&|r| ready.first_at_or_after(r),Arc::make_mut(&mut self.slots),Arc::make_mut(&mut self.sources))?;
        }
        Ok(Some((Rows::from(ready),undecided)))
    }
}

impl Placed {
    pub(super) fn release_ready(&self,lay:&mut Layout<'_>,pending:&mut Pending,
                                needed:&dyn Fn(&Path)->bool,under:&Rows,span:&Range<u64>,blocked:&RowSet) -> VortexResult<()> {
        let mut route = Route::new();
        for (i,col) in &self.children {
            route.push(*i);
            col.release(lay,pending,needed,under,span,blocked,&mut route)?;
            route.pop();
        }
        Ok(())
    }
}

impl Placed<false> {
    // A run has one private decode key. A crossing page or one with
    // paid selections must keep its own key in both release paths.
    pub(super) fn joins_run(&self, slots:&Slots) -> bool {
        matches!(self.plan.shape(),Shape::Leaf(_))
            && !slots.shared_page(&self.at,&self.plan) && !slots.started(self.at.own)
    }

    // A chosen guard may still lose after More. Open its independent
    // inputs together, but do not decode rows or cross an entry proof.
    pub(super) fn prepare(&self, lay:&mut Layout<'_>, pending:&mut Pending, under:&Rows,
        needed:&dyn Fn(&Path)->bool, flags:&dyn Fn(&Path)->bool,
        decides:Option<&dyn Fn(Decl)->bool>) -> VortexResult<()> {
        if self.path.as_ref().is_some_and(|p| !needed(p)) || !under.meets(&self.at.rows) { return Ok(()) }
        if let Some(valid) = self.flags(flags) {
            return valid.prepare(lay,pending,under,needed,flags,decides)
        }
        let mut step = Candidate::new(Goal::Entries,self.at.rows.clone());
        let id = match self.plan.shape() {
            Shape::Packed(cell) | Shape::Unopened(cell) => {
                step.goal = Goal::Field(self.at.own);
                lay.discover(&self.at,cell.erase())?
            }
            Shape::Leaf(leaf) if !lay.slots.opened(&self.at) => {
                let id = step.open(lay,&self.at,&self.plan)?;
                // A fixed projection open is only a chance to reprice
                // the cut. A guard or a continuation needs the answer.
                if decides.is_none() && leaf.codec().fixed_inputs()
                    && let Some(Goal::Open(decl)) = step.prerequisite {
                    step.goal = Goal::Open(decl);
                    step.prerequisite = None;
                }
                id
            }
            _ => {
                if let Shape::Dict { values,.. } = self.plan.shape() {
                    let table = values.entries().erase();
                    // A guard or a split expression needs the cardinality even when
                    // entries alone cannot decide it. In that case open codes too.
                    // A projection needs no cardinality verdict. Subscribe
                    // only for discovery: More can name another cell, which
                    // must be bound before the table can be consumed.
                    let unknown = decides.is_some() && lay.slots.entries(values).is_none();
                    if let Some(cell) = lay.slots.probe(&table).or_else(|| unknown.then(|| table.clone())) {
                        let id = lay.discover(&self.at,cell)?;
                        pending.entry(lay.slots.subscribe(id)).or_default().0.push(step);
                        if unknown && decides.is_some_and(|test| test(self.at.own)) { return Ok(()) }
                    } else {
                        lay.cell(&self.at,table)?;
                    }
                }
                for (_,child) in &self.children {
                    child.prepare(lay,pending,under,needed,flags,decides)?;
                }
                return Ok(())
            }
        };
        pending.entry(lay.slots.subscribe(id)).or_default().0.push(step);
        Ok(())
    }

    pub(super) fn release(&self,lay:&mut Layout<'_>,pending:&mut Pending,needed:&dyn Fn(&Path)->bool,
                          under:&Rows,span:&Range<u64>,blocked:&RowSet,route:&mut Route) -> VortexResult<bool> {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.visits += 1);
        if self.path.as_ref().is_some_and(|p| !needed(p)) || !under.meets(&self.at.rows) { return Ok(false) }
        if let Some(valid) = self.flags(&|p| lay.l.flags_only(None,p)) {
            route.push(if matches!(self.plan.shape(),Shape::Dict { .. }) { 0 } else { 1 });
            let ready = valid.release(lay,pending,needed,under,span,blocked,route)?;
            route.pop();
            return Ok(ready)
        }
        // A completed description can arrive before a sibling. Preserve
        // the same run and decode address as the final direct consumer.
        // Partial coverage and previously paid pieces still release by leaf.
        if blocked.is_empty() && lay.l.direct() && matches!(self.plan.shape(),Shape::Concat { .. })
            && self.children.len() > 1 && self.children.iter().all(|(_,p)| p.joins_run(lay.slots)) {
            let range = self.at.rows.start.max(span.start)..self.at.rows.end.min(span.end);
            let pages = self.children.iter().map(|(_,p)| (&p.at,&p.plan)).collect::<Vec<_>>();
            lay.decode(&self.at,&pages,range.clone(),under.clip(&range))?;
            return Ok(true)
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
                    let (steps,_) = pending.entry(lay.slots.subscribe(id)).or_default();
                    if steps.is_empty() { steps.push(Candidate::new(Goal::Entries,self.at.rows.clone())); }
                } else {
                    lay.cell(&self.at,table)?;
                }
            }
            return Ok(ready)
        }
        if blocked.overlaps_range(self.at.rows.clone()) { return Ok(false) }
        let range = self.at.rows.start.max(span.start)..self.at.rows.end.min(span.end);
        match self.plan.shape() {
            Shape::Leaf(_) => {
                lay.decode(&self.at,&[(&self.at,&self.plan)],range.clone(),under.clip(&range))?;
            }
            Shape::Packed(cell) | Shape::Unopened(cell) => {
                let id = lay.discover(&self.at,cell.erase())?;
                let (_,fields) = pending.entry(lay.slots.subscribe(id)).or_default();
                if !fields.iter().any(|(_,decl,..)| *decl == self.at.own) {
                    fields.push((route.clone(),self.at.own,range.clone(),under.clip(&range)));
                }
            }
            _ => {}
        }
        Ok(true)
    }
}
