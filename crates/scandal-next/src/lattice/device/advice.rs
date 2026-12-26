//! Settlement makes output eligible. A later hint may remove rows using
//! only columns that have already arrived. Nothing waits for a hint.
use super::*;

impl Lattice {
    pub(super) fn current(&self, strip:&Strip, cols:&[Column], applied:&[AtomicU64],
        rejected:&AtomicU64) -> VortexResult<RowSet> {
        let (decision,state,_) = strip;
        if decision.decided().is_none() { return Ok(state.lock().0.clone()) }
        for c in self.query.conditions.iter().filter(|c| c.is_advice()) {
            let seen = &applied[c.id().0 as usize];
            let version = c.generation();
            if version <= seen.load(Acquire) || !c.is_usable() { continue }
            if !c.input.columns.iter().all(|&col| {
                let column = &cols[col];
                column.2[covering(column,&decision.rows)].iter().all(|p| p.value.get().is_some())
            }) { continue }
            let under = state.lock().0.clone();
            if under.is_empty() { return Ok(under) }
            let batch = c.input.build(under.len() as usize,|col|
                selected(&cols[col],&decision.rows,&under))?;
            let mask = c.filter(&batch,&mut self.ctx.clone())?;
            let hits = under.try_intersect_by_rank(&mask)?;
            let mut facts = state.lock();
            let before = facts.0.len();
            facts.0 = facts.0.intersect(&hits);
            rejected.fetch_add(before-facts.0.len(),Relaxed);
            seen.fetch_max(version,Release);
        }
        Ok(state.lock().0.clone())
    }
}
