//! At a cut the declaration moves into a shared scope. The first asker
//! starts a slot token. Only that token owns the list of waiting regions:
//! the scope has a weak link back so abandoning the job cannot leak a tree.
use super::*;

/// The first ask fixes the selection. Only its job can publish an answer.
/// A completed hit reads both without locking or touching the listeners.
pub(super) struct Claim<K: Kinds,F: Send,R: Send> {
    pub(super) under: K::Selection,
    listeners: Weak<List<K,F,R>>,
    pub(super) answer: OnceLock<(Stamp,Answer<K>,Option<Arc<Charge>>)>,
}

impl<K: Kinds,F: Send,R: Send> Held<K,F,R> {
    fn inherit(&self, block: Shared<K,F,R>) -> Self {
        Self { scope: self.scope.clone(), at: self.at, rows: self.rows.clone(), count: self.count,
            generation: self.generation, start: 0, shared: Some(block) }
    }
}

impl<K: Kinds,F: Send,R: Send> Block<K,F,R> {
    // Called in reverse layout order so already removed ranges cannot
    // invalidate the next scope's offsets. Move declarations, never rebuild
    // temporary lists for every field at a cut.
    fn take_scope(&mut self, h: &Held<K,F,R>, whole: bool) -> Shared<K,F,R> {
        let mut block = Self::new();
        if whole {
            mem::swap(self,&mut block);
        } else {
            block.slots = self.slots.drain(h.start..h.start+h.count).collect();
            let edges = block.slots.iter().map(|s| s.inputs.len()).sum();
            let spans = block.slots.iter().filter(|s| s.under.is_none()).map(|s| s.spans.len()).sum();
            block.edges.reserve_exact(edges);
            block.spans.reserve_exact(spans);
            for slot in &mut block.slots {
                let start = block.edges.len();
                block.edges.extend_from_slice(&self.edges[slot.inputs.clone()]);
                slot.inputs = start..block.edges.len();
                let start = block.spans.len();
                if slot.under.is_none() {
                    block.spans.extend(self.spans[slot.spans.clone()].iter().cloned());
                }
                slot.spans = start..block.spans.len();
            }
        }
        for s in &mut block.slots {
            if s.under.is_none() { s.state = State::Shared(OnceLock::new()); }
        }
        Arc::new(block)
    }
}

impl<K: Kinds,F: Send,R: Send> Token<K,F,R> {
    pub(super) fn split(self, at: u64, frontier: &impl Frontier<K,Facts=F>, sink: &mut impl Sink<K,F,R>) {
        let mut parent = self;
        let run = &mut parent.run;
        let Owner::Region { region, facts,rows } = mem::replace(&mut run.owner,Owner::Pending(vec![])) else { unreachable!() };
        let (a,b) = frontier.split(&region,facts,at);
        let (x,y) = sink.cut(rows,at);
        let mut left = Self::new(Region { rows: region.rows.start..at },a,x);
        let mut right = Self::new(Region { rows: at..region.rows.end },b,y);
        if !run.held.is_empty() {
            let epoch = run.epoch.get_or_insert_with(|| Arc::new(AtomicUsize::new(0)));
            for child in [&mut left,&mut right] {
                child.run.generation = run.generation;
                child.run.epoch = Some(epoch.clone());
                child.run.serial = run.serial;
            }
        }
        let mut targets = vec![];
        for h in run.held.iter().rev() {
            let shared = if let Some(block) = &h.shared {
                block.clone()
            } else if run.waiting == 0 {
                run.local.take_scope(h,run.held.len() == 1)
            } else {
                run.promote(h,&mut targets)
            };
            for child in [&mut left,&mut right] {
                let Owner::Region { region,.. } = &child.run.owner else { unreachable!() };
                if region.rows.start >= h.rows.end || h.rows.start >= region.rows.end || h.rows.is_empty() { continue; }
                let index = child.run.held.len();
                child.run.held.push(h.inherit(shared.clone()));
                if run.waiting != 0 {
                    for s in &run.local.slots {
                        if s.scope == h.at && matches!(s.state,State::Waiting(_) | State::Idle) && (h.shared.is_some() || s.under.is_some()) {
                            child.watch(index,s.number as usize,None,sink).unwrap();
                        }
                    }
                }
            }
        }
        run.owner = Owner::Pending(targets);
        if run.waiting != 0 { parent.park(sink); } else { parent.retire(); }
        sink.explore(left);
        sink.explore(right);
    }

    // A region supplies the selection. A job only subscribes to existing
    // inputs, checked in that region before any work is started.
    pub(super) fn watch(&mut self, h: usize, index: usize,
        selection: Option<K::Selection>, sink: &mut impl Sink<K,F,R>) -> Result<(),&'static str>
    {
        let run = &mut self.run;
        let block = run.held[h].shared.as_ref().unwrap();
        let s = &block.slots[index];
        let under = selection.as_ref().or_else(|| s.selection()).ok_or("unasked shared input")?;
        if selection.is_some() && matches!(run.owner,Owner::Region { .. }) {
            for e in &block.edges[s.inputs.clone()] { run.source(e)?; }
        }
        let i = run.local.slots.len();
        run.local.watch(h,s.scope,s.number);
        run.local.check_key(&run.held,i,under)?;
        run.waiting += 1;

        let stamp = match &s.state {
            State::Made(_) => {
                if s.under.as_ref() != Some(under) { return Err("two selections"); }
                s.stamp
            }
            State::Shared(cell) => {
                if cell.get().is_none() {
                    let listeners = Arc::new(Mutex::new(vec![Self::subscribe(&mut self.mail,i)]));
                    let claim = Claim {
                        under: under.clone(), listeners: Arc::downgrade(&listeners), answer: OnceLock::new(),
                    };
                    if cell.set(Box::new(claim)).is_ok() {
                        let block = block.clone();
                        return self.start_slot(block,index,selection.unwrap(),listeners,sink);
                    }
                }
                let claim = cell.get().unwrap();
                if &claim.under != under { return Err("two selections"); }
                // Recheck under the listener lock in case publication raced this ask.
                if claim.answer.get().is_none() && let Some(list) = claim.listeners.upgrade() {
                    let mut guard = list.lock().counted().unwrap();
                    if claim.answer.get().is_none() {
                        guard.push(Self::subscribe(&mut self.mail,i));
                        return Ok(());
                    }
                }
                claim.answer.get().ok_or("shared job abandoned")?.0
            }
            _ => unreachable!(),
        };
        run.report(i,0,stamp);
        Ok(())
    }

    fn start_slot(&self, block: Shared<K,F,R>, slot: usize, under: K::Selection,
        listeners: Arc<List<K,F,R>>, sink: &mut impl Sink<K,F,R>) -> Result<(),&'static str>
    {
        let at = block.slots[slot].scope;
        let h = self.run.held.iter().find(|h| h.at == at).unwrap();
        let spec = h.scope.layout().get(slot as u32).unwrap();
        let mut job = Self::start(self.run.first,Owner::Slot { block,slot,listeners });
        job.run.epoch = self.run.epoch.clone();
        job.run.held.extend(self.run.held.iter().filter_map(|h| Some(h.inherit(h.shared.clone()?))));
        for input in spec.inputs {
            if job.run.resolve(input.scope,input.slot).is_some() { continue; }
            let parent = job.run.held.iter().position(|p| p.at == input.scope).unwrap();
            job.watch(parent,input.slot as usize,None,sink)?;
        }
        let target = job.run.local.slots.len();
        job.run.local.push(at,slot as u32,spec,&job.run.held);
        job.bind(target,under,sink)?;
        job.park(sink);
        Ok(())
    }

    pub(super) fn complete(mut self, sink: &mut impl Sink<K,F,R>) {
        if let Owner::Pending(targets) = &mut self.run.owner {
            for (i,block,slot,listeners) in targets.iter() {
                let s = &self.run.local.slots[*i];
                let State::Made(result) = &s.state else { continue };
                let State::Shared(cell) = &block.slots[*slot].state else { unreachable!() };
                let claim = cell.get().unwrap();
                if claim.answer.get().is_some() { continue; }
                claim.answer.set((s.stamp,result.clone(),s.charge.clone())).unwrap();
                for (n,to) in mem::take(&mut *listeners.lock().counted().unwrap()).into_iter().enumerate() {
                    to.send(Message::Made(to.slot,if n == 0 { s.ns } else { 0 },s.stamp),sink);
                }
            }
            self.run.made = 0;
            if self.run.waiting != 0 { self.park(sink); } else { self.retire(); }
            return;
        }
        let target = self.run.local.slots.last().unwrap();
        let State::Made(_) = &target.state else {
            self.run.made = 0;
            return self.park(sink);
        };
        self.retire();
        let target = self.run.local.slots.pop().unwrap();
        let State::Made(result) = target.state else { unreachable!() };
        let Owner::Slot { block,slot,listeners } = self.run.owner else { unreachable!() };
        let State::Shared(cell) = &block.slots[slot].state else { unreachable!() };
        let stamp = (self.run.epoch.as_ref().unwrap().fetch_add(1,Relaxed)+1,0);
        cell.get().unwrap().answer.set((stamp,result,target.charge)).unwrap();
        let listeners = mem::take(&mut *listeners.lock().counted().unwrap());
        for (n,to) in listeners.into_iter().enumerate() {
            let ns = if n == 0 { target.ns } else { 0 };
            to.send(Message::Made(to.slot,ns,stamp),sink);
        }
    }
}

// The original mailbox already owns the outstanding reads. Leave it with
// their producer and subscribe the children to the same publications.
impl<K: Kinds,F: Send,R: Send> Run<K,F,R> {
    fn promote(&self,h: &Held<K,F,R>, targets: &mut Vec<(usize,Shared<K,F,R>,usize,Arc<List<K,F,R>>)>) -> Shared<K,F,R> {
        let mut block = Block::new();
        for i in 0..h.count {
            block.push(h.at,i as u32,h.scope.layout().get(i as u32).unwrap(),&self.held);
            let old = &self.local.slots[h.start+i];
            let new = &mut block.slots[i];
            new.state = match &old.state {
                State::Made(v) => {
                    new.under = old.under.clone();
                    new.stamp = old.stamp;
                    new.charge = old.charge.clone();
                    State::Made(v.clone())
                }
                _ => State::Shared(OnceLock::new()),
            };
        }
        let block = Arc::new(block);
        for i in 0..h.count {
            let old = &self.local.slots[h.start+i];
            if !matches!(old.state,State::Waiting(_)) { continue; }
            let listeners = Arc::new(Mutex::new(vec![]));
            let State::Shared(cell) = &block.slots[i].state else { unreachable!() };
            let claim = Claim { under: old.under.clone().unwrap(),listeners: Arc::downgrade(&listeners),answer: OnceLock::new() };
            assert!(cell.set(Box::new(claim)).is_ok());
            targets.push((h.start+i,block.clone(),i,listeners));
        }
        block
    }
}
