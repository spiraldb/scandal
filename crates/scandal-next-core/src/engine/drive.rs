//! Bind a complete request before publishing any of its answers.
use std::sync::{Arc,OnceLock};
use smallvec::SmallVec;
use crate::seam::{Ask,Batch,Failure,Frontier,Key,Kinds,Made,Selection,Span,Step};
use super::{Asked, Binding, Bound, Edges, Entry, Id, Job, Shared, Slot, Prices, ResultSlot, Wait, lock};
use std::collections::HashMap;
use std::sync::Mutex;
use std::ops::Range;
use super::super::{Lease, State};
use super::super::io::Edge;

impl<K: Kinds, F: Frontier<K>> Lease<'_, K, F> {
    fn edges(&self, spans: &[Span]) -> Edges<K> {
        spans.iter().map(|s| self.edge(s)).collect()
    }

    #[inline]
    fn edge(&self, span: &Span) -> Edge<K> {
        match self.scan.hit(span) {
            Some(bytes) => Edge::Hit(span.clone(),bytes,self.scan.resident_charge(span)),
            None => Edge::Device(span.clone(),OnceLock::new(),usize::MAX),
        }
    }

    fn attach(&mut self, job: &mut Job<K,F::Facts>, list: Vec<(u16,u32,K::Selection)>) -> bool {
        let scan = self.scan;
        job.waiting.reserve(list.len());
        if let [Binding::Private(block)] = &mut job.scopes[..] {
            // No interning or pending publication. Write directly into
            // layout positions and pin only the new device edges.
            let layout = block.scope.layout();
            let start = job.waiting.len();
            let begin = block.edges.len();
            let mut misses = false;
            let mut blocked = start == 0 && job.pins.is_empty();
            for (at,i,under) in list {
                assert_eq!(at,layout.at());
                if let Some(slot) = &block.slots[i as usize] {
                    if slot.under != under {
                        scan.cancel(Failure::Stuck(job.region.rows.clone(),"two selections"));
                        return false;
                    }
                    if !job.waiting.iter().any(|w| matches!(w,Wait::Asked(id) if *id == (at,i))) { job.waiting.push(Wait::Asked((at,i))); }
                    blocked = false;
                    continue;
                }
                let spec = layout.get(i).unwrap();
                for input in spec.inputs {
                    assert!(input.scope == at && block.slots[input.slot as usize].is_some());
                }
                let begin = block.edges.len();
                let mut miss = false;
                for span in spec.spans {
                    let edge = self.edge(span);
                    miss |= !edge.ready();
                    block.edges.push(edge);
                }
                let bytes = begin..block.edges.len();
                misses |= miss;
                blocked &= miss && spec.inputs.is_empty();
                block.slots[i as usize] = Some(Slot::new(under,bytes,ResultSlot::Private(None)));
                job.waiting.push(Wait::Asked((at,i)));
            }
            if misses {
                let files = job.files.get_or_init(|| Job::<K,F::Facts>::names(&job.scopes));
                if !blocked {
                    let mut g = scan.gate.enter();
                    let State::Live(live) = &mut *g else { return false };
                    let Binding::Private(block) = &mut job.scopes[0] else { unreachable!() };
                    for edge in &mut block.edges[begin..] {
                        live.io.pin(edge,files,&mut job.pins);
                    }
                }
            }
            return true;
        }
        let mut prepared = Vec::with_capacity(list.len());
        let mut shared = false;
        let mut misses = false;
        for (at,i,under) in list {
            let b = job.binding(at);
            shared |= matches!(b,Binding::Public(_));
            let edges = if b.get(i).is_some() { Edges::new() }
                else { self.edges(b.scope().layout().get(i).unwrap().spans) };
            misses |= edges.iter().any(|e| !e.ready());
            prepared.push(((at,i),Some(under),edges));
        }
        if misses { job.files.get_or_init(|| Job::<K,F::Facts>::names(&job.scopes)); }
        // Only combine asks that cannot run any recipe or make a
        // publication before the whole packet reaches the gate.
        let private_wait = misses && !job.shared() && job.pins.is_empty() && job.waiting.is_empty()
            && prepared.iter().all(|(id,_,edges)| {
                let spec = job.binding(id.0).scope().layout().get(id.1).unwrap();
                edges.iter().any(|e| !e.ready()) && spec.inputs.is_empty()
                    || spec.inputs.iter().any(|input| job.binding(input.scope).get(input.slot).is_none())
            });
        let mut guard = (shared || misses && !private_wait).then(|| scan.gate.enter());
        if let Some(State::End(_)) = guard.as_deref() { return false; }
        // Leave unconsumed hits in prepared. It outlives the gate guard,
        // so a redundant hit can refund outside the gate.
        for (id,under,edges) in &mut prepared {
            let id = *id;
            let (at,i) = id;
            let under = under.take().unwrap();
            let b = job.scopes.iter().find(|b| b.scope().layout().at()==at).unwrap();
            let rows = job.region.rows.clone();
            let stuck = |guard,why| {
                drop::<Option<_>>(guard);
                scan.cancel(Failure::Stuck(rows,why));
                false
            };
            if let Some(same) = b.get(i).map(|(slot,..)| slot.under == under) {
                if !same { return stuck(guard,"two selections"); }
                if job.waits(id) { continue; }
                // Another region asked it first, perhaps with an input that this one cannot name.
                if let Binding::Public(block) = b {
                    let block = block.clone();
                    if !job.owe(&block,i) { return stuck(guard,"input left with its scope"); }
                }
                job.waiting.push(Wait::Asked(id));
                continue;
            }
            let spec = b.scope().layout().get(i).unwrap();
            let inputs = match job.bind(b,spec.inputs) {
                Ok(inputs) => inputs,
                Err(why) => return stuck(guard,why),
            };
            let pin = |edges: &mut Edges<K>, pins: &mut Vec<Span>, io: &mut super::super::Io<K>| {
                if let Some(files) = job.files.get() {
                    for edge in edges { io.pin(edge,files,pins); }
                }
            };
            match b {
                Binding::Private(_) => {
                    if let Some(State::Live(live)) = guard.as_deref_mut() {
                        pin(edges,&mut job.pins,&mut live.io);
                    }
                    let b = job.scopes.iter_mut().find(|b| b.scope().layout().at()==at).unwrap();
                    let Binding::Private(block) = b else { unreachable!() };
                    let start = block.edges.len();
                    block.edges.extend(edges.drain(..));
                    block.slots[i as usize] = Some(Slot::new(under,start..block.edges.len(),ResultSlot::Private(None)));
                }
                Binding::Public(block) => {
                    let State::Live(live) = guard.as_deref_mut().unwrap() else { unreachable!() };
                    for bound in inputs.iter().flatten() { lend(&mut live.shared,bound,spec.reach); }
                    let inputs = Mutex::new(inputs);
                    let key = Key::<K> { work: spec.work, rows: spec.rows.clone(), under };
                    // A sealed layout can mix shared opens with local
                    // decodes. Only the former have another possible maker.
                    if block.scope.layout().sealed() && !spec.aliased {
                        pin(edges,&mut job.pins,&mut live.io);
                        let slot = Slot::new(key.under.clone(),0..edges.len(),ResultSlot::Shared(OnceLock::new()));
                        let cell = Arc::new(Shared::new(key,slot,std::mem::take(edges)));
                        assert!(block.slots[i as usize].set(Asked { cell,inputs }).is_ok());
                        job.waiting.push(Wait::Asked(id));
                        continue
                    }
                    // Equal work in unrelated declarations is ambiguous unless
                    // placement supplied their common root reach.
                    if let Some(e) = live.shared.get(&key)
                        && (e.cover != *spec.reach || !spec.aliased) {
                        drop(guard);
                        scan.cancel(Failure::Stuck(job.region.rows.clone(),"duplicate key"));
                        return false;
                    }
                    let entry = live.shared.entry(key.clone()).or_insert_with(|| {
                        let mut pins = vec![];
                        pin(edges,&mut pins,&mut live.io);
                        let slot = Slot::new(key.under.clone(),0..edges.len(),ResultSlot::Shared(OnceLock::new()));
                        let cell = Arc::new(Shared::new(key,slot,std::mem::take(edges)));
                        Entry { cover: spec.reach.clone(), users: spec.reach.clone(), cell, pins, making: false, waiters: vec![] }
                    });
                    let asked = block.slots[i as usize].get_or_init(|| Asked { cell: entry.cell.clone(),inputs });
                    assert!(Arc::ptr_eq(&asked.cell,&entry.cell));
                }
            }
            job.waiting.push(Wait::Asked(id));
        }
        true
    }

    fn advance(&mut self, job: &mut Job<K,F::Facts>, now: &dyn Fn()->u64,
               scratch: &mut K::Scratch, ready: &mut SmallVec<[(Id,u64);8]>) -> bool {
        let gate = &self.scan.gate;
        ready.reserve(job.waiting.len());
        let mut kept = 0;
        for k in 0..job.waiting.len() {
            let mut ns = 0;
            loop {
                let (binding,i) = job.at(&job.waiting[k]);
                let (slot, cell, initial) = binding.get(i).unwrap();
                if slot.result.get().is_some() { break; }
                let spec = binding.scope().layout().get(i).unwrap();
                // No other lease intersects a reach contained in ours, unless
                // the slot is lent. Keep the shared result and pins for a
                // later cut, but claim and notify only when a peer can exist.
                let peers = cell.filter(|c| spec.reach.start < job.region.rows.start
                    || spec.reach.end > job.region.rows.end || c.lent());
                if let Some(c) = peers {
                    if !job.ready(binding,i,slot,initial,spec.inputs) { break; }
                    let mut g = gate.enter();
                    let State::Live(live) = &mut *g else { return false };
                    let e = live.shared.get_mut(&c.key).unwrap();
                    if e.making || slot.result.get().is_some() || !job.runnable(binding,i) { break; }
                    e.making = true;
                }
                let mut alias = None;
                let result = if let [Binding::Private(block)] = job.scopes.as_slice() {
                    slot.make(i,&block.scope,spec,initial,|_,arg| block.slots[arg.slot as usize].as_ref().unwrap(),now,scratch,&mut self.calls,&mut ns,&mut alias)
                } else {
                    let bound = binding.cells(i,spec.inputs);
                    slot.make(i,binding.scope(),spec,initial,|k,arg| match bound.get(k).and_then(Option::as_ref) {
                        Some(cell) => &cell.slot,
                        None => job.input(binding,arg),
                    },now,scratch,&mut self.calls,&mut ns,&mut alias)
                };
                let Some(result) = result else { break };
                let answer = match result {
                    Err(e) => Err(e),
                    Ok(Step::Ready(v,weight)) => Ok((v,alias.or_else(|| gate.charge(weight)))),
                    Ok(Step::More(spans)) if spans.is_empty() => {
                        Err(Box::new(Failure::EmptyMore(spec.work)))
                    }
                    Ok(Step::More(spans)) => {
                        let mut edges = self.edges(&spans);
                        let mut files = job.files.get_or_init(|| Job::<K,F::Facts>::names(&job.scopes));
                        // The scope of an owed slot can bring a source that the region no longer holds.
                        let brought;
                        if matches!(job.waiting[k],Wait::Owed(..)) {
                            let mut all = files.clone();
                            all.extend(Job::<K,F::Facts>::names(std::slice::from_ref(binding)));
                            brought = all;
                            files = &brought;
                        }
                        let mut g = gate.enter();
                        let State::Live(live) = &mut *g else { return false };
                        let mut pins = vec![];
                        for edge in &mut edges { live.io.pin(edge,files,&mut pins); }
                        slot.extend(edges);
                        if let Some(c) = cell {
                            let e = live.shared.get_mut(&c.key).unwrap();
                            e.pins.extend(pins);
                            e.making = false;
                            let users = std::mem::take(&mut e.waiters);
                            live.refresh(users);
                            gate.exit(live,None);
                        } else { job.pins.extend(pins); }
                        continue;
                    }
                };
                if let Some(c) = peers {
                    let mut g = gate.enter();
                    let State::Live(live) = &mut *g else { return false };
                    let entry = live.shared.get_mut(&c.key).unwrap();
                    entry.making = false;
                    let ResultSlot::Shared(result) = &slot.result else { unreachable!() };
                    assert!(result.set(answer).is_ok());
                    let users = std::mem::take(&mut entry.waiters);
                    live.refresh(users);
                    gate.exit(live,None);
                } else if let ResultSlot::Shared(result) = &slot.result {
                    assert!(result.set(answer).is_ok());
                } else {
                    let at = binding.scope().layout().at();
                    let b = job.scopes.iter_mut().find(|b| b.scope().layout().at()==at).unwrap();
                    let Binding::Private(block) = b else { unreachable!() };
                    block.slots[i as usize].as_mut().unwrap().result = ResultSlot::Private(Some(answer));
                }
                break;
            }
            let (binding,i) = job.at(&job.waiting[k]);
            if binding.get(i).unwrap().0.result.get().is_some() {
                binding.release(i);
                if let Wait::Asked(id) = job.waiting[k] { ready.push((id,ns)); }
            } else { job.waiting.swap(kept,k); kept += 1; }
        }
        job.waiting.truncate(kept);
        true
    }

    pub(in super::super) fn drive(&mut self, now: &dyn Fn()->u64, cpu: &dyn Fn()->u64, scratch: &mut K::Scratch) {
        let mut job = self.job.take().unwrap();
        let mut ready = SmallVec::<[_;8]>::new();
        loop {
            ready.clear();
            if !self.advance(&mut job,cpu,scratch,&mut ready) { return; }
            if ready.is_empty() && !job.fresh {
                if job.waiting.is_empty() {
                    self.scan.cancel(Failure::Stuck(job.region.rows.clone(),"wait without work"));
                    return;
                }
                let Some(next) = self.park(job,now()) else { return };
                job = next;
                continue;
            }
            let divide = if job.fresh && !job.sealed && ready.is_empty() && job.waiting.is_empty() {
                self.scan.divide(&job)
            } else { None };
            job.fresh = false;
            let ask = if let Some(at) = divide { Ask::Divide(at) } else {
                let mut made = SmallVec::<[_;8]>::with_capacity(ready.len());
                for &((at,i),ns) in &ready {
                    let b = job.scopes.iter().find(|b| b.scope().layout().at()==at).unwrap();
                    let value = b.get(i).unwrap().0.result.get().unwrap().as_ref()
                        .map(|(v,_)| v).map_err(Box::as_ref);
                    made.push(Made { scope: at, slot: i, value, ns });
                }
                let prices = Prices { scan: self.scan, scopes: &job.scopes, snapshot: Default::default() };
                self.scan.frontier.next(&job.region,&mut job.facts,&made,&prices)
            };
            match ask {
                Ask::Enter(scope) => {
                    if !job.enter(scope) { self.expose(); }
                    job.fresh = true;
                }
                Ask::Slots(list) => if !self.attach(&mut job,list) { return; },
                Ask::Wait => {}
                Ask::Cut(at) | Ask::Divide(at) => {
                    let plain = job.scopes.is_empty();
                    let divisible = match job.divisible() {
                        Ok(d) => d,
                        Err(e) => { self.scan.cancel(e); return; }
                    };
                    let mut children = divisible.split(at,&self.scan.frontier);
                    for child in &mut children { self.scan.rank(child); }
                    if matches!(ask,Ask::Divide(_)) {
                        // Return to the host before entering either child's
                        // long recipe, so its peer gets the wake immediately.
                        self.offer(children,now());
                        return;
                    }
                    let Some(next) = self.cut(children,plain) else { return };
                    job = Box::new(next);
                }
                Ask::Fail(e) => {
                    self.close(job,Some(Err(Failure::Format(e))),None,now());
                    return;
                }
                Ask::Close(rows,emit) => {
                    assert_eq!(rows.clip(&job.region.rows), rows);
                    let mut charge = None;
                    let batch = emit.map(|id| job.binding(id.0).get(id.1).unwrap().0.result.get().unwrap().clone().map_err(|e| *e)
                        .map(|(value,weight)| {
                            charge = weight;
                            Batch { rows, value }
                        }));
                    let Some(next) = self.close(job,batch,charge,now()) else { return };
                    job = next;
                }
            }
        }
    }
}

/// A slot that another is bound to is kept for the bound one's possible users too, and so
/// are the unmade inputs it is bound to itself.
fn lend<K: Kinds>(shared: &mut HashMap<Key<K>,Entry<K>>, bound: &Bound<K>, reach: &Range<u64>) {
    if let Some(e) = shared.get_mut(&bound.cell.key) && Arc::ptr_eq(&e.cell,&bound.cell) {
        e.users = e.users.start.min(reach.start)..e.users.end.max(reach.end);
    }
    if bound.cell.slot.result.get().is_some() { return; }
    let Some(home) = bound.home.upgrade() else { return };
    let Some(asked) = home.slots[bound.slot as usize].get() else { return };
    for input in lock(&asked.inputs).iter().flatten() { lend(shared,input,reach); }
}
