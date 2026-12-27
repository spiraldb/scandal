//! A prefix joins decisions in order. Each settled page then waits
//! only for its inputs. Ordered output has its own independent join.
use super::*;
impl File {
    pub(super) fn send(&self,push:&SendWork<'_>,op:Goal,r:Range<usize>) { push((self.g,op),r,1) }
    pub(super) fn signal(&self,d:&Device,push:&SendWork<'_>,i:usize,op:Goal) {
        let (bit,chain) = if op==Goal::Rank { (1,d.prefix) } else { (2,d.ordered) };
        let (file,index,gate) = if i==self.strips.len() { (self.g+1,0,&d.boundaries[self.g+1]) }
            else { (self.g,i,if i==0 {&d.boundaries[self.g]} else {&self.strip(i).gate}) };
        if !chain || self.g==0 && i==0 || gate.fetch_or(bit,AcqRel)&bit!=0 {
            push((file,op),index..index+1,1)
        }
    }
    pub(super) fn resume(&self,push:&SendWork<'_>,(id,i):User,col:usize) {
        if id.is_none() || self.strip(i).missing.fetch_sub(1,AcqRel)==1 {
            self.send(push,id.map_or(Goal::Emit(col), Goal::Test),i..i+1)
        }
    }
    // 9. Without a survival sample, look for a join that waiting would
    // lose. Every run must include a test. Never start a payload-only
    // read on this evidence. Opening still waits for the decision.
    fn together(&self,d:&Device,span:&Range<u64>,state:&Facts) -> bool {
        let mut spans = vec![];
        for (col,c) in self.cols.iter().enumerate() {
            let test = state.1.iter().any(|&id|d.lattice.query.conditions.get(id).input.columns.contains(&col));
            for j in covering(c,span) {
                if !state.0.overlaps_range(c.2[j].rows.clone()) { continue }
                let input = self.inputs[col][j].lock();
                if let Some(input) = input.as_ref() {
                    spans.extend(input.args.iter().filter(|(_,cell)|cell.value.get().is_none()).map(|(s,_)|(*s,col,test)));
                }
            }
        }
        spans.sort_unstable();
        let reach = d.reach();
        let (mut run,mut end,mut tested,mut joined) = (None,0,true,false);
        for (s,col,test) in spans {
            let to = s.offset+u64::from(s.len);
            if let Some((object,start,first)) = run
                && object==s.object && s.offset<=end && to-start<=reach {
                joined |= first!=col;
                tested |= test;
                end = end.max(to);
            } else {
                if !tested { return false }
                run = Some((s.object,s.offset,col));
                tested = test;
                end = to;
            }
        }
        joined && tested
    }

    pub(super) fn choose(&self,d:&Device,push:&SendWork<'_>,fields:&mut Fields,goal:Goal,i:usize,hits:Option<RowSet>) -> VortexResult<()> {
        let (lattice,cols) = (&d.lattice,&self.cols);
        let Strip {decision:strip,state,..} = self.strip(i);
        let mut state = state.lock();
        if strip.decided().is_some() { return Ok(()) }
        let book = lattice.rates.load();
        if matches!(goal,Goal::Visible(_)) && !state.0.is_empty() && !state.1.is_empty() {
            let mut unknown = false;
            let whole = self.cold.is_empty() && !d.speculative && state.1.iter().all(|&id| {
                let empty = book.filter(Goal::Test(id),0).2;
                unknown |= empty.is_none();
                empty.unwrap_or_default()==0.
            }) && (!unknown || self.together(d,&strip.rows,&state));
            for (col,c) in cols.iter().enumerate() {
                if !whole && !d.advice.get(col).is_some_and(Option::is_some) { continue }
                for j in covering(c,&strip.rows) {
                    if state.0.overlaps_range(c.2[j].rows.clone()) { fields.push(Want::Page(col,j,false)) }
                }
            }
        }
        if let Some(hits) = hits { state.0 = state.0.intersect(&hits); }
        if !state.0.is_empty() && !state.1.is_empty() {
            // An infallible test may spare the delete read. Price the actual blob,
            // since its decoded flags can be much smaller than its position list.
            let bytes = |id:&ConditionId| lattice.query.conditions.get(*id).input.columns.iter().map(|&col|
                covering(&cols[col],&strip.rows).map(|j| {
                    let page = &cols[col].2[j];
                    if page.value.get().is_some() { return 0. }
                    self.inputs[col][j].lock().as_ref().map_or(0.,|input|Inputs::unread(&input.args) / self.users(page).len().max(1) as f64)
                }).sum::<f64>()).sum::<f64>();
            let deletes = if lattice.query.deletes && state.1.len()>1 && state.1.contains(&ConditionId(0)) {
                bytes(&ConditionId(0))
            } else { 0. };
            let near = |id:&ConditionId| { let cost = bytes(id); cost==0. || cost<deletes };
            let (setup,each) = d.link.price().unwrap_or_default();
            let best = lattice.choose_test(strip,&state,cols,near,|col,j|self.inputs[col][j].lock().as_ref()
                .map_or(0.,|input| input.args.iter().filter(|(_,cell)|cell.value.get().is_none())
                    .map(|(s,_)|setup+each*f64::from(s.len)).sum()));
            let id = state.1.remove(best);
            let needed = state.0.difference(&self.proofs.load().as_ref().unwrap().1[id.0 as usize].1);
            drop(state);
            if let Some(index) = self.proof(d,id,&needed) {
                *self.strip(i).trial.lock() = Some((id,index));
                fields.push(Want::Proof(i,index));
                return Ok(())
            }
            let mut need = vec![];
            for &col in &lattice.query.conditions.get(id).input.columns {
                for j in covering(&cols[col],&strip.rows) {
                    if needed.overlaps_range(cols[col].2[j].rows.clone()) { need.push((col,j)) }
                }
            }
            self.strip(i).missing.store(need.len(),Release);
            if need.is_empty() { self.send(push,Goal::Test(id),i..i+1) }
            for (col,j) in need {
                cols[col].2[j].require((Some(id),i),|| fields.push(Want::Page(col,j,true)),|u| self.resume(push,u,col));
            }
            return Ok(())
        }
        if d.prefix && goal!=Goal::Rank { self.signal(d,push,i,Goal::Rank); return Ok(()) }
        self.settle(d,push,fields,i,state)
    }

    fn settle(&self,d:&Device,push:&SendWork<'_>,fields:&mut Fields,i:usize,mut state:parking_lot::MutexGuard<'_,Facts>) -> VortexResult<()> {
        let (cols,projected,strip) = (&self.cols,self.known.len(),&self.strip(i).decision);
        let first = d.advice.iter().flatten().copied().next().filter(|_|self.rows>0);
        let mut ready = vec![];
        let places = if d.prefix && !state.0.is_empty() { d.lattice.occurrences(cols,&strip.rows,&state.0)? } else { None };
        if d.rank(&mut state.0,places.as_deref(),self.base+strip.rows.end) {
            self.through.store(i+1,Release);
            self.remaining.fetch_sub(self.strips.len()-i-1,AcqRel);
            // The entire unexplored suffix is now known
            // not to contribute. Settle it in one step.
            let tail = Stretch::new(strip.rows.end..d.lattice.plan.rows()-self.base,self.known.clone());
            tail.settle((),|col,run| {
                let end = run.end.min(cols[col].2.partition_point(|p| p.rows.start < strip.rows.end));
                if run.start < end { ready.push((col,run.start..end)) }
            });
            d.scan.delivered(&tail);
        } else if let Some(cause) = state.3.take() { return Err(cause) }
        else if i+1==self.strips.len() && self.base+self.rows<self.end {
            // Unused addresses in this directory slot contain no rows.
            let gap = Stretch::<()>::new(self.base+self.rows..self.end,Arc::default());
            gap.settle((),|_,_|unreachable!());
            d.scan.delivered(&gap);
        }
        if first.is_some() {
            let n:usize = d.advice.iter().enumerate().filter(|(_,id)|id.is_some())
                .map(|(col,_)|covering(&cols[col],&strip.rows).len()).sum();
            self.strip(i).missing.store(n+1,Release);
        }
        strip.settle(state.0.clone(), |col,run| ready.push((col,run)));
        let required = cols[..projected].iter().filter_map(|c| c.2.get(page_at(c,strip.rows.end-1)))
            .map(|p|p.rows.end).max().unwrap_or(strip.rows.end);
        self.strip(i).mark.store(self.at+required,Release);
        if !state.0.is_empty() {
            for (col,c) in cols[..projected].iter().enumerate() {
                if first.is_some() && d.advice[col].is_none() { continue }
                for j in covering(c,&strip.rows) {
                    if c.2[j].rows.end>strip.rows.end && state.0.overlaps_range(c.2[j].rows.clone()) {
                        fields.push(Want::Page(col,j,false));
                    }
                }
            }
        }
        drop(state);
        if let Some(id) = first {
            let (early,late) = ready.into_iter().partition(|(col,_)|d.advice[*col].is_some());
            *self.strip(i).deferred.lock() = late;
            ready = early;
            if self.strip(i).missing.fetch_sub(1,AcqRel)==1 { self.send(push,Goal::Advice(id),i..i+1) }
        }
        for (col,run) in ready {
            for j in run {
                let page = &cols[col].2[j];
                let used = self.users(page).any(|k|self.strip(k).decision.decided().unwrap().overlaps_range(page.rows.clone()));
                self.payload(push,fields,col,j,used);
            }
        }
        if projected==0 { self.signal(d,push,i,Goal::Groups) }
        if d.prefix && d.needed.load(Acquire)>0 && (i+1<self.strips.len() || self.g+1<d.groups.len()) {
            self.signal(d,push,i+1,Goal::Rank)
        }
        Ok(())
    }
    pub(super) fn payload(&self,push:&SendWork<'_>,fields:&mut Fields,col:usize,j:usize,used:bool) {
        if used { self.cols[col].2[j].require((None,j),||fields.push(Want::Page(col,j,true)),|u|self.resume(push,u,col)) }
        else { self.send(push,Goal::Emit(col),j..j+1) }
    }
}
