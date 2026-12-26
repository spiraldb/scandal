//! Bind a complete request before publishing any of its answers.
use std::sync::{Arc,OnceLock};
use smallvec::SmallVec;
use crate::seam::{Ask,Batch,Failure,Frontier,Key,Kinds,Made,Selection,Span,Step};
use super::{Binding, Edges, Entry, Id, Job, Shared, Slot, Prices};
use super::super::{Lease, State};
use super::super::io::Edge;

impl<K: Kinds, F: Frontier<K>> Lease<'_, K, F> {
    fn edges(&self, spans: &[Span]) -> Edges<K> {
        spans.iter().map(|span| match self.scan.hit(span) {
            Some(bytes) => Edge::Hit(span.clone(),bytes,self.scan.resident_charge(span)),
            None => Edge::Device(span.clone(),OnceLock::new()),
        }).collect()
    }

    fn attach(&mut self, job: &mut Job<K,F::Facts>, list: Vec<(u16,u32,K::Selection)>) -> bool {
        let scan = self.scan;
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
            if let Some((slot,_)) = b.get(i) {
                if slot.under != under {
                    drop(guard);
                    scan.cancel(Failure::Stuck(job.region.rows.clone(),"two selections"));
                    return false;
                }
                if !job.waiting.contains(&id) { job.waiting.push(id); }
                continue;
            }
            let spec = b.scope().layout().get(i).unwrap();
            for input in spec.inputs { job.slot((input.scope,input.slot)); }
            let pin = |edges: &Edges<K>, pins: &mut Vec<Span>, io: &mut super::super::Io<K>| {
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
                    block.slots[i as usize] = Some(Slot::new(under,std::mem::take(edges)));
                }
                Binding::Public(block) => {
                    let State::Live(live) = guard.as_deref_mut().unwrap() else { unreachable!() };
                    let key = Key::<K> { work: spec.work, rows: spec.rows.clone(), under };
                    // A sealed layout can mix shared opens with local
                    // decodes. Only the former have another possible maker.
                    if block.scope.layout().sealed() && !spec.aliased {
                        pin(edges,&mut job.pins,&mut live.io);
                        let slot = Slot::new(key.under.clone(),std::mem::take(edges));
                        assert!(block.slots[i as usize].set(Arc::new(Shared { key,slot })).is_ok());
                        job.waiting.push(id);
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
                        let slot = Slot::new(key.under.clone(),std::mem::take(edges));
                        let cell = Arc::new(Shared { key, slot });
                        Entry { cover: spec.reach.clone(), cell, pins, making: false, waiters: vec![] }
                    });
                    let bound = block.slots[i as usize].get_or_init(|| entry.cell.clone());
                    assert!(Arc::ptr_eq(bound,&entry.cell));
                }
            }
            job.waiting.push(id);
        }
        true
    }

    fn advance(&mut self, job: &mut Job<K,F::Facts>, now: &dyn Fn()->u64,
               scratch: &mut K::Scratch, ready: &mut SmallVec<[(Id,u64);8]>) -> bool {
        let gate = &self.scan.gate;
        let mut kept = 0;
        for k in 0..job.waiting.len() {
            let id = job.waiting[k];
            let mut ns = 0;
            while job.runnable(id) {
                let (slot, cell) = job.binding(id.0).get(id.1).unwrap();
                if slot.result.get().is_some() { break; }
                if let Some(c) = cell {
                    let mut g = gate.enter();
                    let State::Live(live) = &mut *g else { return false };
                    let e = live.shared.get_mut(&c.key).unwrap();
                    if e.making || slot.result.get().is_some() || !job.runnable(id) { break; }
                    e.making = true;
                }
                let (result,cost,called) = job.make(id,now,scratch);
                ns += cost;
                self.calls += u64::from(called);
                let answer = match result {
                    Err(e) => Err(e),
                    Ok(Step::Ready(v,weight)) => {
                        let spec = job.binding(id.0).scope().layout().get(id.1).unwrap();
                        let charge = spec.inputs.iter().find_map(|input| {
                            let source = job.slot((input.scope,input.slot));
                            let value = source.result.get()?.as_ref().ok()?;
                            if !value.same_allocation(&v) { return None; }
                            source.charge.get().cloned()
                        }).or_else(|| gate.charge(weight));
                        if let Some(charge) = charge { let _ = slot.charge.set(charge); }
                        Ok(v)
                    }
                    Ok(Step::More(spans)) if spans.is_empty() => {
                        Err(Failure::EmptyMore(job.binding(id.0).scope().layout().get(id.1).unwrap().work))
                    }
                    Ok(Step::More(spans)) => {
                        let edges = self.edges(&spans);
                        let files = job.files.get_or_init(|| Job::<K,F::Facts>::names(&job.scopes));
                        let mut g = gate.enter();
                        let State::Live(live) = &mut *g else { return false };
                        let mut pins = vec![];
                        for edge in &edges { live.io.pin(edge,files,&mut pins); }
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
                if let Some(c) = cell {
                    let mut g = gate.enter();
                    let State::Live(live) = &mut *g else { return false };
                    let entry = live.shared.get_mut(&c.key).unwrap();
                    entry.making = false;
                    assert!(slot.result.set(answer).is_ok());
                    let users = std::mem::take(&mut entry.waiters);
                    live.refresh(users);
                    gate.exit(live,None);
                } else { assert!(slot.result.set(answer).is_ok()); }
                break;
            }
            if job.slot(id).result.get().is_some() { ready.push((id,ns)); }
            else { job.waiting[kept] = id; kept += 1; }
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
                    let value = job.scopes.iter().find(|b| b.scope().layout().at()==at).unwrap().get(i).unwrap().0.result.get().unwrap().as_ref();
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
                    let charge = emit.and_then(|id| job.slot(id).charge.get().cloned());
                    let batch = emit.map(|id| job.slot(id).result.get().unwrap().clone()
                        .map(|value| Batch { rows, value }));
                    let Some(next) = self.close(job,batch,charge,now()) else { return };
                    job = next;
                }
            }
        }
    }
}
