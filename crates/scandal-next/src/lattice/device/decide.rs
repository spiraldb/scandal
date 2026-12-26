//! A prefix joins decisions in order. Each settled page then waits
//! only for its inputs. Ordered output has its own independent join.
use super::*;
impl File {
    pub(super) fn send(&self,push:&SendWork<'_>,op:Goal,r:Range<usize>) { push((self.g,op),r,1) }
    pub(super) fn signal(&self,d:&Device,push:&SendWork<'_>,i:usize,op:Goal) {
        let (bit,chain) = if op==Goal::Rank { (1,d.prefix) } else { (2,d.ordered) };
        let (file,index,gate) = if i==self.strips.len() { (self.g+1,0,&d.boundaries[self.g+1]) }
            else { (self.g,i,if i==0 {&d.boundaries[self.g]} else {&self.at(i).gate}) };
        if !chain || self.base==0 && i==0 || gate.fetch_or(bit,AcqRel)&bit!=0 {
            push((file,op),index..index+1,1)
        }
    }
    pub(super) fn resume(&self,push:&SendWork<'_>,(id,i):User,col:usize) {
        if id.is_none() || self.at(i).missing.fetch_sub(1,AcqRel)==1 {
            self.send(push,id.map_or(Goal::Emit(col), Goal::Test),i..i+1)
        }
    }
    pub(super) fn choose(&self,d:&Device,push:&SendWork<'_>,fields:&mut Fields,goal:Goal,i:usize,hits:Option<RowSet>) {
        let (lattice,cols) = (&d.lattice,&self.cols);
        let Strip {decision:strip,state,..} = self.at(i);
        let mut state = state.lock();
        if strip.decided().is_some() { return }
        // When every remaining test has always left survivors,
        // offer the whole handoff together. Its page counts
        // still decide when decoding may start.
        let book = lattice.ledger.rates.load();
        if matches!(goal,Goal::Visible(_)) && !state.0.is_empty() && !state.1.is_empty() {
            let whole = !d.speculative && state.1.iter().all(|&id|book.filter(Goal::Test(id),0).2==Some(0.));
            for (col,c) in cols.iter().enumerate() {
                if !whole && !d.advice.get(col).is_some_and(Option::is_some) { continue }
                for j in covering(c,&strip.rows) {
                    if state.0.overlaps_range(c.2[j].rows.clone()) { fields.push((col,j,false)) }
                }
            }
        }
        if let Some(hits) = hits { state.0 = state.0.intersect(&hits); }
        if !state.0.is_empty() && !state.1.is_empty() {
            let best = lattice.choose_test(strip,&state,cols);
            let id = state.1.remove(best);
            let needed = state.0.difference(&self.proofs.load().as_ref().unwrap().1[id.0 as usize].1);
            drop(state);
            let mut need = vec![];
            for &col in &lattice.query.conditions.get(id).input.columns {
                for j in covering(&cols[col],&strip.rows) {
                    if needed.overlaps_range(cols[col].2[j].rows.clone()) { need.push((col,j)) }
                }
            }
            self.at(i).missing.store(need.len(),Release);
            if need.is_empty() { self.send(push,Goal::Test(id),i..i+1) }
            for (col,j) in need {
                cols[col].2[j].require((Some(id),i),|| fields.push((col,j,true)),|u| self.resume(push,u,col));
            }
            return
        }
        if d.prefix && goal!=Goal::Rank { self.signal(d,push,i,Goal::Rank); return }
        self.settle(d,push,fields,i,state)
    }

    fn settle(&self,d:&Device,push:&SendWork<'_>,fields:&mut Fields,i:usize,mut state:parking_lot::MutexGuard<'_,(RowSet,Vec<ConditionId>)>) {
        let (cols,projected,strip) = (&self.cols,self.known.len(),&self.at(i).decision);
        let first = d.advice.iter().flatten().copied().next().filter(|_|self.rows>0);
        let mut ready = vec![];
        if d.prefix {
            // Decisions follow the prefix, independent of the
            // outstanding output reads of earlier intervals.
            let left = d.needed.load(Acquire);
            state.0 = state.0.delivery_prefix(left,false);
            let left = left-state.0.len();
            d.needed.store(left,Release);
            if left == 0 {
                d.until.store(self.base+strip.rows.end,Release);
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
            }
        }
        // The unused addresses in a directory slot contain no
        // rows. Rank settles them, or a finished prefix owns them.
        if i+1==self.strips.len() && self.base+self.rows<self.end && (!d.prefix || d.needed.load(Acquire)>0) {
            let gap = Stretch::<()>::new(self.base+self.rows..self.end,Arc::default());
            gap.settle((),|_,_|unreachable!());
            d.scan.delivered(&gap);
        }
        if first.is_some() {
            let n:usize = d.advice.iter().enumerate().filter(|(_,id)|id.is_some())
                .map(|(col,_)|covering(&cols[col],&strip.rows).len()).sum();
            self.at(i).missing.store(n+1,Release);
        }
        strip.settle(state.0.clone(), |col,run| ready.push((col,run)));
        let required = cols[..projected].iter().filter_map(|c| c.2.get(page_at(c,strip.rows.end-1)))
            .map(|p|p.rows.end).max().unwrap_or(strip.rows.end);
        self.at(i).mark.store(self.base+required,Release);
        if !state.0.is_empty() {
            for (col,c) in cols[..projected].iter().enumerate() {
                if first.is_some() && d.advice[col].is_none() { continue }
                for j in covering(c,&strip.rows) {
                    if c.2[j].rows.end>strip.rows.end && state.0.overlaps_range(c.2[j].rows.clone()) {
                        fields.push((col,j,false));
                    }
                }
            }
        }
        drop(state);
        if let Some(id) = first {
            let (early,late) = ready.into_iter().partition(|(col,_)|d.advice[*col].is_some());
            *self.at(i).deferred.lock() = late;
            ready = early;
            if self.at(i).missing.fetch_sub(1,AcqRel)==1 { self.send(push,Goal::Advice(id),i..i+1) }
        }
        for (col,run) in ready {
            for j in run {
                let page = &cols[col].2[j];
                let used = self.users(page).any(|k|self.at(k).decision.decided().unwrap().overlaps_range(page.rows.clone()));
                self.payload(push,fields,col,j,used);
            }
        }
        if projected==0 { self.signal(d,push,i,Goal::Groups) }
        if d.prefix && d.needed.load(Acquire)>0 && (i+1<self.strips.len() || self.g+1<d.groups.len()) {
            self.signal(d,push,i+1,Goal::Rank)
        }
    }
    pub(super) fn payload(&self,push:&SendWork<'_>,fields:&mut Fields,col:usize,j:usize,used:bool) {
        if used { self.cols[col].2[j].require((None,j),||fields.push((col,j,true)),|u|self.resume(push,u,col)) }
        else { self.send(push,Goal::Emit(col),j..j+1) }
    }
}
