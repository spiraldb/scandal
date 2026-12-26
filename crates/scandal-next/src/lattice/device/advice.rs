//! Settlement makes output eligible. A later hint may remove rows using
//! only columns that have already arrived. Nothing waits for a hint.
use super::*;

impl Lattice {
    // A stable unary test on a whole encoded page can serve both
    // neighbours. Keep the result exactly as long as the page.
    pub(super) fn filter_pages(&self,id:ConditionId,cols:&[Column],span:&Range<u64>,under:&RowSet)
        -> VortexResult<RowSet> {
        let c = self.query.conditions.get(id);
        if let [col] = c.input.columns[..] && !c.is_advice() {
            let column = &cols[col];
            let mut hits = vec![];
            for page in &column.2[covering(column,span)] {
                if !under.overlaps_range(page.rows.clone()) { continue }
                let mut value = page.value.get().unwrap().lock();
                let (rows,array,cache) = value.as_mut().unwrap();
                if cache.as_ref().is_none_or(|(key,_)| *key!=id) {
                    let batch = c.input.build(rows.len() as usize,|_|Ok(array.clone()))?;
                    let mask = c.filter(&batch,&mut self.ctx.clone())?;
                    *cache = Some((id,rows.try_intersect_by_rank(&mask)?));
                }
                hits.push(cache.as_ref().unwrap().1.intersect(under));
            }
            return Ok(RowSet::union_all(hits))
        }
        let batch = c.input.build(under.len() as usize,|col|selected(&cols[col],span,under))?;
        under.try_intersect_by_rank(&c.filter(&batch,&mut self.ctx.clone())?)
    }
}
impl Strip {
    pub(super) fn current(&self,d:&Device,cols:&[Column]) -> VortexResult<RowSet> {
        let (decision,state) = (&self.decision,&self.state);
        if decision.decided().is_none() { return Ok(state.lock().0.clone()) }
        for c in d.lattice.query.conditions.iter().filter(|c| c.is_advice()) {
            let seen = &self.applied[c.id().0 as usize];
            let version = c.generation();
            if version <= seen.load(Acquire) || !c.is_usable() { continue }
            if !c.input.columns.iter().all(|&col| {
                let column = &cols[col];
                column.2[covering(column,&decision.rows)].iter().all(|p| p.value.get().is_some())
            }) { continue }
            let under = state.lock().0.clone();
            if under.is_empty() { return Ok(under) }
            let hits = d.lattice.filter_pages(c.id(),cols,&decision.rows,&under)?;
            let mut facts = state.lock();
            let before = facts.0.len();
            facts.0 = facts.0.intersect(&hits);
            d.records.late(before-facts.0.len());
            seen.fetch_max(version,Release);
        }
        Ok(state.lock().0.clone())
    }
}
