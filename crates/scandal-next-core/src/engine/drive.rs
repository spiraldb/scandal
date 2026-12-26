//! Bind a complete request before publishing any of its answers.
use std::sync::{Arc,OnceLock};
use smallvec::SmallVec;
use crate::seam::{Ask,Batch,Failure,Frontier,Key,Kinds,Made,Selection,Span,Step};
use super::{Asked, Binding, Edges, Entry, Id, Job, Shared, Slot, Spot, Prices, ResultSlot};
use std::sync::Mutex;
use super::super::{Lease, State};
use super::super::io::Edge;

impl<K: Kinds, F: Frontier<K>> Lease<'_, K, F> {
    fn edges(&mut self, spans: &[Span]) -> Edges<K> {
        spans.iter().map(|s| self.edge(s)).collect()
    }

    #[inline]
    fn edge(&mut self, span: &Span) -> Edge<K> {
        match self.scan.hit(span) {
            Some(bytes) => Edge::Hit(span.clone(),bytes,match &self.scan.image {
                Some(charge) => charge.upgrade(),
                None => self.grant.debit(span.len() as usize),
            }),
            None => Edge::Device(span.clone(),Default::default(),usize::MAX),
        }
    }

    fn export(&self, job:&mut Job<K,F::Facts>) -> bool {
        let entries = job.exports(&self.scan.gate.dropped);
        if entries.is_empty() { return true }
        let mut state = self.scan.gate.enter();
        let State::Live(live) = &mut *state else { return false };
        for (key,entry) in entries {
            if live.shared.contains_key(&key) {
                drop(state);
                self.scan.cancel(Failure::Stuck(job.region.rows.clone(),"duplicate key"));
                return false;
            }
            live.shared.insert(key,entry);
        }
        true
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
                    if !job.waiting.contains(&(at,i)) { job.waiting.push((at,i)); }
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
                job.waiting.push((at,i));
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
            let layout = b.scope().layout();
            let spec = layout.get(i).unwrap();
            shared |= spec.aliased || spec.reach.start < job.region.rows.start || spec.reach.end > job.region.rows.end;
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
        if shared && !job.sealed && !self.export(job) { return false }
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
                match b.asked(i).map_or(Ok(false),|asked| job.join(asked)) {
                    Ok(far) => job.far |= far,
                    Err(why) => return stuck(guard,why),
                }
                job.waiting.push(id);
                continue;
            }
            let spec = b.scope().layout().get(i).unwrap();
            let inputs = match job.bind(b,spec.inputs) {
                Ok(inputs) => inputs,
                Err(why) => return stuck(guard,why),
            };
            let pin = |edges: &mut Edges<K>, pins: &mut super::super::io::Pins<K>, io: &mut super::super::Io<K>| {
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
                    for input in inputs.iter().flatten() { input.widen(spec.reach); }
                    let asked = |cell| Arc::new(Asked { cell, home: block.home.clone(), i, inputs: Mutex::new(inputs) });
                    let key = Key::<K> { work: spec.work, rows: spec.rows.clone(), under };
                    if !shared && !block.home.scope.layout().sealed() && job.scopes.iter().any(|scope| {
                        let Binding::Public(other) = scope else { return false };
                        other.slots.iter().filter_map(OnceLock::get).any(|a| a.cell.key == key)
                    }) {
                        return stuck(guard,"duplicate key")
                    }
                    // Keep the stable handle even if a later cut can
                    // expose it. Only a crossing ask needs the directory.
                    if !shared || block.home.scope.layout().sealed() && !spec.aliased {
                        let mut pins = vec![];
                        if let Some(State::Live(live)) = guard.as_deref_mut() {
                            pin(edges,&mut pins,&mut live.io);
                        }
                        job.local.push((id,pins));
                        let slot = Slot::new(key.under.clone(),0..edges.len(),ResultSlot::Shared(OnceLock::new()));
                        let cell = Arc::new(Shared::new(key,slot,std::mem::take(edges),spec.reach,None));
                        assert!(block.slots[i as usize].set(asked(cell)).is_ok());
                        job.waiting.push(id);
                        continue
                    }
                    let State::Live(live) = guard.as_deref_mut().unwrap() else { unreachable!() };
                    // A slot that is gone and not yet forgotten leaves its place to this one.
                    if live.shared.get(&key).is_some_and(|e| e.cell.strong_count() == 0) {
                        let mut retired = vec![];
                        live.io.release(live.shared.remove(&key).unwrap().pins,&mut retired);
                        super::super::io::Backing::refund(retired);
                    }
                    // Equal work in unrelated declarations is ambiguous unless
                    // placement supplied their common root reach.
                    if let Some(e) = live.shared.get(&key)
                        && (e.cover != *spec.reach || !e.aliased || !spec.aliased) {
                        drop(guard);
                        scan.cancel(Failure::Stuck(job.region.rows.clone(),"duplicate key"));
                        return false;
                    }
                    let cell = match live.shared.get(&key).and_then(|e| e.cell.upgrade()) {
                        Some(cell) => cell,
                        None => {
                            let mut pins = vec![];
                            pin(edges,&mut pins,&mut live.io);
                            let slot = Slot::new(key.under.clone(),0..edges.len(),ResultSlot::Shared(OnceLock::new()));
                            let cell = Arc::new(Shared::new(key.clone(),slot,std::mem::take(edges),spec.reach,Some(scan.gate.dropped.clone())));
                            live.shared.insert(key,Entry { cover: spec.reach.clone(), aliased: spec.aliased, hold: Some(cell.clone()), cell: Arc::downgrade(&cell), pins, making: false, waiters: vec![] });
                            cell
                        }
                    };
                    assert!(block.slots[i as usize].set(asked(cell)).is_ok());
                }
            }
            job.waiting.push(id);
        }
        true
    }

    /// One slot as far as it goes now: its recipe, and again for each `More` whose bytes are
    /// there. False if the scan has ended.
    fn make(&mut self, job: &mut Job<K,F::Facts>, held: Option<Id>, far: Option<&Asked<K>>, now: &dyn Fn()->u64,
            scratch: &mut K::Scratch, ns: &mut u64) -> bool {
        let gate = &self.scan.gate;
        loop {
            let spot = match (held,far) {
                (Some(id),_) => job.binding(id.0).spot(id.1).unwrap(),
                (None,Some(asked)) => Spot::far(asked),
                (None,None) => unreachable!(),
            };
            let Spot { scope, i, slot, cell, edges: initial, asked } = spot;
            if slot.result.get().is_some() { break; }
            let spec = spot.spec();
            if self.grant.debt() { self.renew(); }
            // No other lease can wait for a slot whose users all lie in our rows. Keep
            // the shared result and pins for a later cut, but claim and notify only
            // when a peer can exist.
            let peers = cell.filter(|c| !c.within(&job.region.rows));
            if let Some(c) = peers {
                if !job.ready(spot) { break; }
                let mut g = gate.enter();
                let State::Live(live) = &mut *g else { return false };
                let e = live.shared.get_mut(&c.key).unwrap();
                if e.making || slot.result.get().is_some() || !job.runnable(spot) { break; }
                e.making = true;
            }
            #[cfg(feature="counts")]
            super::super::timeline::mark(match spec.work {
                crate::seam::Work::Cell(_) => "cell",
                crate::seam::Work::Open(_) => "open",
                crate::seam::Work::Decode(_) => "decode",
                crate::seam::Work::Narrow(_) => "narrow",
                crate::seam::Work::Eval(..) => "eval",
                crate::seam::Work::Emit => "emit",
            });
            let mut alias = (None,Vec::new());
            let result = if let [Binding::Private(block)] = job.scopes.as_slice() {
                slot.make(i,&block.scope,spec,initial,|_,arg| block.slots[arg.slot as usize].as_ref().unwrap(),now,scratch,&mut self.calls,ns,&mut alias)
            } else {
                let bound = asked.map(Asked::bound).unwrap_or_default();
                // A peer made it and let its inputs go.
                if asked.is_some() && bound.len() != spec.inputs.len() { break; }
                let at = scope.layout().at();
                slot.make(i,scope,spec,initial,|k,arg| match bound.get(k).and_then(Option::as_ref) {
                    Some(input) => &input.cell.slot,
                    None => job.input(at,arg),
                },now,scratch,&mut self.calls,ns,&mut alias)
            };
            #[cfg(feature="counts")]
            super::super::timeline::mark("resume");
            let Some(result) = result else { break };
            let answer = match result {
                Err(e) => Err(e),
                Ok(Step::Ready(v,weight)) => Ok((v,alias.0.or_else(|| {
                    self.weight = self.weight.saturating_add(weight);
                    self.grant.composite(weight,alias.1)
                }))),
                Ok(Step::More(spans)) if spans.is_empty() => {
                    Err(Box::new(Failure::EmptyMore(spec.work)))
                }
                Ok(Step::More(spans)) => {
                    self.grant.settle();
                    let mut edges = self.edges(&spans);
                    let mut files = job.files.get_or_init(|| Job::<K,F::Facts>::names(&job.scopes)).as_ref();
                    // The scope of a slot reached through another can bring a source that
                    // the region does not hold.
                    let brought;
                    if held.is_none() {
                        let mut all = files.clone();
                        Job::<K,F::Facts>::brought(scope,&mut all);
                        if spans.iter().any(|span| !all.contains_key(&span.source)) {
                            self.scan.cancel(Failure::Stuck(job.region.rows.clone(),"a source left with its scope"));
                            return false;
                        }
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
                    } else if asked.is_some() {
                        let id = held.unwrap();
                        job.local.iter_mut().find(|(slot,_)| *slot == id).unwrap().1.extend(pins);
                    } else { job.pins.extend(pins); }
                    continue;
                }
            };
            if let Some(c) = peers {
                if self.grant.debt() { self.grant.settle(); }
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
                let at = scope.layout().at();
                let b = job.scopes.iter_mut().find(|b| b.scope().layout().at()==at).unwrap();
                let Binding::Private(block) = b else { unreachable!() };
                block.slots[i as usize].as_mut().unwrap().result = ResultSlot::Private(Some(answer));
            }
            break;
        }
        true
    }

    /// The unmade slots that `asked` reads in scopes the region does not hold, inputs first.
    /// Whoever waits for a slot makes these with it: nobody can wait for them by number.
    fn reach(&mut self, job: &mut Job<K,F::Facts>, asked: &Asked<K>, now: &dyn Fn()->u64, scratch: &mut K::Scratch) -> bool {
        for input in job.beyond(asked) {
            if !self.reach(job,&input,now,scratch) || !self.make(job,None,Some(&input),now,scratch,&mut 0) { return false; }
            if input.made() { input.release(); }
        }
        true
    }

    fn advance(&mut self, job: &mut Job<K,F::Facts>, now: &dyn Fn()->u64,
               scratch: &mut K::Scratch, ready: &mut SmallVec<[(Id,u64);8]>) -> bool {
        ready.reserve(job.waiting.len());
        let mut kept = 0;
        for k in 0..job.waiting.len() {
            let id = job.waiting[k];
            let mut ns = 0;
            if job.far && let Some(asked) = job.binding(id.0).asked(id.1).cloned() && !self.reach(job,&asked,now,scratch) { return false; }
            if !self.make(job,Some(id),None,now,scratch,&mut ns) { return false; }
            let binding = job.binding(id.0);
            if binding.get(id.1).unwrap().0.result.get().is_some() {
                if let Some(asked) = binding.asked(id.1) { asked.release(); }
                ready.push((id,ns));
            } else { job.waiting.swap(kept,k); kept += 1; }
        }
        job.waiting.truncate(kept);
        true
    }

    pub(in super::super) fn drive(&mut self, now: &dyn Fn()->u64, cpu: &dyn Fn()->u64, scratch: &mut K::Scratch) {
        let mut job = self.job.take().unwrap();
        let mut ready = SmallVec::<[_;8]>::new();
        loop {
            if !job.fresh && !job.waiting.is_empty()
                && self.scan.frontier.excluded(&job.region,&mut job.facts) {
                let Some(next) = self.close(job,None,None,now()) else { return };
                job = next;
                continue
            }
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
            #[cfg(feature="counts")]
            super::super::timeline::mark("planner");
            let ask = if let Some(at) = divide { Ask::Divide(at) } else {
                let mut made = SmallVec::<[_;8]>::with_capacity(ready.len());
                for &((at,i),ns) in &ready {
                    let b = job.scopes.iter().find(|b| b.scope().layout().at()==at).unwrap();
                    let value = b.get(i).unwrap().0.result.get().unwrap().as_ref()
                        .map(|(v,_)| v).map_err(Box::as_ref);
                    made.push(Made { scope: at, slot: i, value, ns });
                }
                let prices = Prices { scan: self.scan, scopes: &job.scopes, snapshot: &self.prices, prepared: Default::default() };
                self.scan.frontier.next(&job.region,&mut job.facts,&made,&prices)
            };
            #[cfg(feature="counts")]
            super::super::timeline::mark("bind");
            match ask {
                Ask::Enter(scope) => {
                    if !job.enter(scope) { self.expose(); }
                    job.fresh = true;
                }
                Ask::Slots(list) => if !self.attach(&mut job,list) { return; },
                Ask::Wait => {}
                Ask::Cut(at) | Ask::Divide(at) => {
                    let plain = job.scopes.is_empty();
                    if !job.sealed && !self.export(&mut job) { return }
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
                    self.scan.frontier.closed(&mut job.facts);
                    let Some(next) = self.close(job,batch,charge,now()) else { return };
                    job = next;
                }
            }
        }
    }
}
