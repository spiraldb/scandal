//! Eligibility is local to the projection leaf. The final pack depends on
//! these decodes, but other tests never wait for their completion.
use super::*;
use super::region::Column;
use super::slots::Layout;

impl Facts {
    pub(super) fn undecided(&self,l:&Lattice,span:Range<u64>) -> RowSet {
        let rows = self.rows.view(span);
        let mut pending = RowSet::empty();
        for g in &self.path {
            if !g.pending.is_empty() { pending = pending.union(&g.pending.intersect(&rows.selected(None))); }
        }
        for c in l.query.conditions.iter().filter(|c| !c.is_advice()) {
            pending = pending.union(&rows.selected(Some(c.id())));
        }
        pending
    }

    pub(super) fn unlock(&mut self,l:&Lattice,span:Range<u64>) -> VortexResult<Option<Ask<Engine>>> {
        let Some((under,blocked)) = self.eligible(l,span.clone())? else { return Ok(None) };
        let needed = |p:&Path| l.query.columns[..l.query.projected].iter().any(|f| f.path.starts_with(p));
        let mut lay = self.slots.layout(l,span.start)?;
        for (_,col) in &self.path.last().unwrap().columns {
            col.release(&mut lay,&mut self.pending,&needed,&under,&span,&blocked)?;
        }
        Ok(lay.enter())
    }

    pub(super) fn eligible(&mut self,l:&Lattice,span:Range<u64>) -> VortexResult<Option<(Rows,RowSet)>> {
        if l.query.projected == 0 { return Ok(None) }
        let undecided = self.undecided(l,span.clone());
        let all = self.rows.view(span.clone()).selected(None);
        if all.len() == undecided.len() { return Ok(None) }
        let mut ready = all.difference(&undecided);
        // Until earlier positions settle we cannot spend their limit.
        if self.remaining() != u64::MAX && let Some(first) = undecided.bounds() {
            ready = ready.intersect(&RowSet::from_range(span.start..first.start)).delivery_prefix(self.remaining(),false);
        }
        if ready.is_empty() { return Ok(None) }
        let needed = |p:&Path| l.query.columns[..l.query.projected].iter().any(|f| f.path.starts_with(p));
        for (_,col) in &mut self.path.last_mut().unwrap().columns {
            col.visit(l,&needed,span.clone(),&|r| ready.first_at_or_after(r),&mut self.slots,&mut self.sources)?;
        }
        Ok(Some((Rows::from(ready),undecided)))
    }
}

impl Column {
    pub(super) fn release(&self,lay:&mut Layout<'_>,pending:&mut Vec<(Id,Candidate)>,needed:&dyn Fn(&Path)->bool,
                          under:&Rows,span:&Range<u64>,blocked:&RowSet) -> VortexResult<()> {
        if self.path.as_ref().is_some_and(|p| !needed(p)) || !under.meets(&self.at.rows) { return Ok(()) }
        if let Shape::Dict { values,.. } = self.plan.shape() {
            // One covered code segment needs the shared entries even
            // when another segment cannot start its codes yet.
            let table = values.entries().erase();
            if let Some(cell) = lay.slots.probe(&table) {
                let id = lay.discover(&self.at,cell)?;
                if !pending.iter().any(|(other,_)| *other == id) {
                    pending.push((id,Candidate::new(Goal::Entries,self.at.rows.clone())));
                }
            } else {
                lay.cell(&self.at,table)?;
            }
        }
        if let Some(valid) = self.flags(&|p| lay.l.flags_only(None,p)) {
            return valid.release(lay,pending,needed,under,span,blocked)
        }
        if !self.pages.is_empty() {
            for (_,p) in &self.pages { p.release(lay,pending,needed,under,span,blocked)?; }
            return Ok(())
        }
        if blocked.overlaps_range(self.at.rows.clone()) { return Ok(()) }
        let range = self.at.rows.start.max(span.start)..self.at.rows.end.min(span.end);
        match self.plan.shape() {
            Shape::Leaf(leaf) => {
                lay.decode(&self.at,&[(&self.at,leaf)],range.clone(),under.clip(&range))?;
            }
            Shape::Packed(cell) | Shape::Unopened(cell) => {
                if pending.iter().any(|(_,p)| p.goal == Goal::Field(self.at.own)) { return Ok(()) }
                let id = lay.discover(&self.at,cell.erase())?;
                pending.push((id,Candidate::new(Goal::Field(self.at.own),range)));
            }
            _ => {}
        }
        Ok(())
    }
}
