//! At a cut the declaration moves into a shared scope. The first asker
//! starts a slot token. Only that token owns the list of waiting regions:
//! the scope has a weak link back so abandoning the job cannot leak a tree.
use super::*;

/// The first ask fixes the selection. Only its job can publish an answer.
/// A completed hit reads both without locking or touching the listeners.
pub(super) struct Claim<K: Kinds,F: Send,R: Send> {
    under: K::Selection,
    listeners: Weak<List<K,F,R>>,
    pub(super) answer: OnceLock<(Stamp,Answer<K>)>,
}

impl<K: Kinds,F: Send,R: Send> Held<K,F,R> {
    fn inherit(&self, block: Shared<K,F,R>) -> Self {
        Self { at: self.at, rows: self.rows.clone(), count: self.count,
            generation: self.generation, start: 0, shared: Some(block) }
    }
}

impl<K: Kinds,F: Send,R: Send> Block<K,F,R> {
    fn spec(&self, i: usize, full: bool) -> SlotSpec<K> {
        let s = &self.slots[i];
        SlotSpec {
            work: s.work.clone(), rows: s.rows.clone(), recipe: s.recipe.clone(),
            inputs: if full { self.edges[s.inputs.clone()].iter().map(|e| e.input).collect() } else { vec![] },
            spans: if full && s.under.is_none() { self.spans[s.spans.clone()].to_vec() } else { vec![] },
        }
    }

    // Called in reverse layout order so already removed ranges cannot
    // invalidate the next scope's offsets. Move declarations, never rebuild
    // a temporary SlotSpec (and its Vecs) for every field at a cut.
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
        self.retire();
        let Run { owner,held,mut local,generation,epoch,serial,.. } = *self.run;
        let Owner::Region { region, facts,rows } = owner else { unreachable!() };
        let (a,b) = frontier.split(&region,facts,at);
        let (x,y) = sink.cut(rows,at);
        let mut left = Self::new(Region { rows: region.rows.start..at },a,x);
        let mut right = Self::new(Region { rows: at..region.rows.end },b,y);
        left.run.generation = generation;
        right.run.generation = generation;
        for h in held.iter().rev() {
            let shared = h.shared.clone().unwrap_or_else(|| local.take_scope(h,held.len() == 1));
            if h.rows.start < at && !h.rows.is_empty() { left.run.held.push(h.inherit(shared.clone())); }
            if h.rows.end > at && !h.rows.is_empty() { right.run.held.push(h.inherit(shared)); }
        }
        if !held.is_empty() {
            let epoch = epoch.unwrap_or_else(|| Arc::new(AtomicUsize::new(0)));
            for child in [&mut left,&mut right] {
                if !child.run.held.is_empty() {
                    child.run.epoch = Some(epoch.clone());
                    child.run.serial = serial;
                }
            }
        }
        sink.explore(left);
        sink.explore(right);
    }

    // A region supplies the selection. A job only subscribes to existing
    // inputs, checked in that region before any work is started.
    pub(super) fn watch(&mut self, block: Shared<K,F,R>, index: usize,
        selection: Option<K::Selection>, sink: &mut impl Sink<K,F,R>) -> Result<(),&'static str>
    {
        let s = &block.slots[index];
        let claimed = match &s.state {
            State::Shared(cell) => cell.get().map(|c| &c.under),
            _ => s.under.as_ref(),
        };
        let under = selection.or_else(|| claimed.cloned()).ok_or("unasked shared input")?;
        if matches!(self.run.owner,Owner::Region { .. }) {
            for e in &block.edges[s.inputs.clone()] { self.run.source(e)?; }
        }
        let i = self.run.local.slots.len();
        self.run.local.push(s.scope,s.number,block.spec(index,false),&self.run.held);
        self.run.local.check_key(i,&under)?;
        self.run.local.slots[i].under = Some(under.clone());
        self.run.waiting += 1;

        let (stamp,value) = match &s.state {
            State::Made(value) => {
                if s.under.as_ref() != Some(&under) { return Err("two selections"); }
                (s.stamp,value)
            }
            State::Shared(cell) => {
                if cell.get().is_none() {
                    let listeners = Arc::new(Mutex::new(vec![self.subscriber(i)]));
                    let claim = Claim {
                        under: under.clone(), listeners: Arc::downgrade(&listeners), answer: OnceLock::new(),
                    };
                    if cell.set(Box::new(claim)).is_ok() {
                        return self.start_slot(block,index,under,listeners,sink);
                    }
                }
                let claim = cell.get().unwrap();
                if claim.under != under { return Err("two selections"); }
                // The maker sets answer before detaching the waiting list.
                // Recheck under the same lock, including after a racing first ask.
                if claim.answer.get().is_none() && let Some(list) = claim.listeners.upgrade() {
                    let mut guard = list.lock().counted().unwrap();
                    if claim.answer.get().is_none() {
                        guard.push(self.subscriber(i));
                        return Ok(());
                    }
                }
                let (stamp,value) = claim.answer.get().ok_or("shared job abandoned")?;
                (*stamp,value)
            }
            _ => unreachable!(),
        };
        self.run.local.slots[i].stamp = stamp;
        self.run.publish(i,value.clone());
        Ok(())
    }

    fn start_slot(&self, block: Shared<K,F,R>, slot: usize, under: K::Selection,
        listeners: Arc<List<K,F,R>>, sink: &mut impl Sink<K,F,R>) -> Result<(),&'static str>
    {
        let at = block.slots[slot].scope;
        let spec = block.spec(slot,true);
        let mut job = Self::start(self.run.first,Owner::Slot { block,slot,listeners });
        job.run.epoch = self.run.epoch.clone();
        for input in &spec.inputs {
            if job.run.resolve(input.scope,input.slot).is_some() { continue; }
            let h = self.run.held.iter().find(|h| h.at == input.scope).unwrap();
            let parent = h.shared.clone().unwrap();
            if !job.run.held.iter().any(|p| p.at == h.at) {
                job.run.held.push(h.inherit(parent.clone()));
            }
            job.watch(parent,input.slot as usize,None,sink)?;
        }
        let target = job.run.local.slots.len();
        job.run.local.push(at,slot as u32,spec,&job.run.held);
        job.bind(target,under,sink)?;
        job.park(sink);
        Ok(())
    }

    pub(super) fn complete(mut self, sink: &mut impl Sink<K,F,R>) {
        let target = self.run.local.slots.last().unwrap();
        let Some(result) = target.result().cloned() else {
            self.run.made = 0;
            return self.park(sink);
        };
        self.retire();
        let Owner::Slot { block,slot,listeners } = self.run.owner else { unreachable!() };
        let State::Shared(cell) = &block.slots[slot].state else { unreachable!() };
        let stamp = (self.run.epoch.as_ref().unwrap().fetch_add(1,Relaxed)+1,0);
        cell.get().unwrap().answer.set((stamp,result.clone())).unwrap();
        let listeners = mem::take(&mut *listeners.lock().counted().unwrap());
        for (n,to) in listeners.into_iter().enumerate() {
            let ns = if n == 0 { target.ns } else { 0 };
            to.send(Message::Made(to.slot,result.clone(),ns,stamp),sink);
        }
    }
}
