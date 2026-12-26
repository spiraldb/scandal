//! A synchronous worker turn. No scheduler operations for private hits.
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, Ordering::{AcqRel, Release}};

use scandal_next_core::seam::{Ask, Batch, Failure, Frontier, Key, Kinds, Made,
    Selection, Span, Step};
use smallvec::SmallVec;

use super::{Binding, Edges, Entry, Id, Job, Shared, Slot};
use super::super::{Lease, State, lock};
use super::super::io::{Edge, Pins};

impl<K: Kinds, F: Frontier<K>> Lease<'_, K, F> {
    fn demand(io: &mut super::super::Io<K>, job: &Job<K, F::Facts>, id: Id, slot: &Slot<K>) {
        let rows = &job.region.rows;
        let reach = job.binding(id.0).scope().layout().rows();
        for edge in &slot.bytes { io.ask(rows, reach, edge); }
        if let Some(more) = slot.more.get() {
            for edge in lock(more).iter() { io.ask(rows, reach, edge); }
        }
    }

    fn attach(&mut self, mut job: Box<Job<K, F::Facts>>, list: Vec<(u16, u32, K::Selection)>,
              now: u64) -> Option<Box<Job<K, F::Facts>>> {
        let scan = self.scan;
        let mut guard = None;
        let mut issue = false;
        assert!(!list.is_empty());
        job.waiting.reserve(list.len());
        if scan.resident.is_none() && job.files.get().is_none() {
            job.files.get_or_init(|| Job::<K, F::Facts>::names(&job.scopes));
        }
        for (at, i, under) in list {
            let id = (at, i);
            let b = job.scopes.iter().find(|b| b.scope().layout().at() == at).unwrap();
            if let Some((slot, _)) = b.get(i) {
                assert_eq!(slot.under, under);
                if slot.result.get().is_none() && !slot.ready() {
                    let State::Live(live) = &mut **guard.get_or_insert_with(|| scan.gate.enter()) else { return None };
                    Self::demand(&mut live.io, &job, id, slot);
                    issue = true;
                }
                if !job.waiting.contains(&id) { job.waiting.push(id); }
                continue;
            }
            let spec = b.scope().layout().get(i).unwrap();
            let mut edges = Edges::new();
            for span in spec.spans {
                if let Some(hit) = scan.hit(span) { edges.push(Edge::Hit(hit)); }
                else { break; }
            }
            if matches!(b, Binding::Private(_)) && edges.len() == spec.spans.len() {
                let b = job.scopes.iter_mut().find(|b| b.scope().layout().at() == at).unwrap();
                let Binding::Private(block) = b else { unreachable!() };
                block.slots[i as usize] = Some(Slot::new(under, edges));
            } else {
                let key = Key { work: spec.work, rows: spec.rows.clone(), under };
                let State::Live(live) = &mut **guard.get_or_insert_with(|| scan.gate.enter()) else { return None };
                let mut cover = b.scope().layout().rows().clone();
                cover.start = cover.start.min(key.rows.start);
                cover.end = cover.end.max(key.rows.end);
                let shared = matches!(b, Binding::Public(_));
                if let Binding::Public(block) = b && let Some(entry) = live.shared.get_mut(&key) {
                    entry.cover.start = entry.cover.start.min(cover.start);
                    entry.cover.end = entry.cover.end.max(cover.end);
                    let bound = block.slots[i as usize].get_or_init(|| entry.cell.clone());
                    assert!(Arc::ptr_eq(bound, &entry.cell));
                    if bound.slot.result.get().is_none() {
                        Self::demand(&mut live.io, &job, id, &bound.slot);
                        issue = true;
                    }
                    job.waiting.push(id);
                    continue;
                }
                let mut pins = Pins::default();
                if edges.len() < spec.spans.len() {
                    issue = true;
                    let spans = spec.spans;
                    let sources = job.files.get().unwrap();
                    for span in &spans[edges.len()..] {
                        let edge = live.io.pin(span, &sources[&span.source],
                            if shared { &mut pins } else { &mut job.pins });
                        live.io.ask(&job.region.rows, b.scope().layout().rows(), &edge);
                        edges.push(edge);
                    }
                }
                let slot = Slot::new(key.under.clone(), edges);
                let b = job.scopes.iter_mut().find(|b| b.scope().layout().at() == at).unwrap();
                match b {
                    Binding::Private(block) => block.slots[i as usize] = Some(slot),
                    Binding::Public(block) => {
                        let cell = Arc::new(Shared { key: key.clone(), slot, busy: AtomicBool::new(false) });
                        assert!(block.slots[i as usize].set(cell.clone()).is_ok());
                        live.shared.insert(key, Entry { cover, cell, pins, weight: 0 });
                    }
                }
            }
            job.waiting.push(id);
        }
        if issue && let Some(g) = &mut guard && let State::Live(live) = &mut **g {
            // A cold device can take this worker directly at the first
            // real wait. Transfer the reads and publish the region in
            // the same section. No host or recipe runs between them.
            if live.io.pending() && live.io.flying == 0 {
                scan.issue(live, now, &mut self.reads);
            }
            if !self.reads.is_empty() || !job.enabled() {
                self.park_in(live, job, now);
                return None;
            }
        }
        Some(job)
    }

    fn extend(&mut self, job: &mut Job<K, F::Facts>, id: Id, spans: Vec<Span>) {
        let files = job.files.get_or_init(|| Job::<K, F::Facts>::names(&job.scopes));
        let mut g = self.scan.gate.enter();
        let State::Live(live) = &mut *g else { return };
        let mut edges = vec![];
        for span in &spans {
            if let Some(b) = self.scan.hit(span) { edges.push(Edge::Hit(b)); continue; }
            let pins = match job.binding(id.0).get(id.1).unwrap().1 {
                Some(cell) => {
                    let e = live.shared.get_mut(&cell.key).unwrap();
                    &mut e.pins
                }
                None => &mut job.pins,
            };
            let edge = live.io.pin(span, &files[&span.source], pins);
            live.io.ask(&job.region.rows, job.binding(id.0).scope().layout().rows(), &edge);
            edges.push(edge);
        }
        let slot = job.slot(id);
        lock(slot.more.get_or_init(Mutex::default)).extend(edges);
        self.scan.gate.signal();
    }

    // Inputs always precede their users. Keep just the outstanding notices
    // across the next call. A cut copies those notices, never a slot state.
    fn advance(&mut self, job: &mut Job<K, F::Facts>, now: &dyn Fn() -> u64,
               ready: &mut SmallVec<[(Id, u64); 8]>) {
        let mut kept = 0;
        for k in 0..job.waiting.len() {
            let id = job.waiting[k];
            let mut ns = 0;
            while job.runnable(id) {
                let (slot, cell) = job.binding(id.0).get(id.1).unwrap();
                if slot.result.get().is_some() { break; }
                if let Some(c) = cell {
                    if c.busy.swap(true, AcqRel) { break; }
                    if slot.result.get().is_some() || !slot.ready() {
                        c.busy.store(false, Release);
                        break;
                    }
                }
                let (result, cost) = job.make(id, now);
                ns += cost;
                self.calls += 1;
                let mut charge = 0;
                let answer = match result {
                    Err(e) => Err(e),
                    Ok(Step::Ready(v, weight)) => {
                        if weight > 0 {
                            self.charge(weight, cell);
                            if cell.is_none() { charge = weight; }
                        }
                        Ok(v)
                    }
                    Ok(Step::More(spans)) if spans.is_empty() => {
                        Err(Failure::EmptyMore(job.binding(id.0).scope().layout().get(id.1).unwrap().work))
                    }
                    Ok(Step::More(spans)) => {
                        self.extend(job, id, spans);
                        if let Some(c) = job.binding(id.0).get(id.1).unwrap().1 { c.busy.store(false, Release); }
                        if self.scan.gate.stopped() { return; }
                        continue;
                    }
                };
                assert!(slot.result.set(answer).is_ok());
                if cell.is_some() { self.scan.gate.publish(); }
                job.weight += charge;
                break;
            }
            if job.slot(id).result.get().is_some() {
                ready.push((id, ns));
            } else {
                job.waiting[kept] = id;
                kept += 1;
            }
        }
        job.waiting.truncate(kept);
    }

    pub(in super::super) fn drive(&mut self, now: &dyn Fn() -> u64) {
        let mut job = self.job.take().unwrap();

        let mut ready = SmallVec::<[_; 8]>::new();
        loop {
            if self.scan.gate.stopped() { return; }
            ready.clear();
            self.advance(&mut job, now, &mut ready);
            if ready.is_empty() && !job.fresh {
                assert!(!job.waiting.is_empty(), "wait without outstanding work");
                self.park(job, now());
                return;
            }
            job.fresh = false;
            let ask = {
                let mut made = SmallVec::<[_; 8]>::with_capacity(ready.len());
                for &((at, i), ns) in &ready {
                    let b = job.scopes.iter().find(|b| b.scope().layout().at() == at).unwrap();
                    let value = b.get(i).unwrap().0.result.get().unwrap().as_ref();
                    made.push(Made { scope: at, slot: i, value, ns });
                }
                self.scan.frontier.next(&job.region, &mut job.facts, &made)
            };
            match ask {
                Ask::Enter(scope) => {
                    let rows = &job.region.rows;
                    if !job.enter(scope, rows.end-rows.start <= self.scan.grain) { self.expose(); }
                    job.fresh = true;
                }
                Ask::Slots(list) => {
                    let Some(next) = self.attach(job, list, now()) else { return };
                    job = next;
                }
                Ask::Wait => {}
                Ask::Cut(at) => {
                    let plain = job.scopes.is_empty();
                    let mut children = job.children(at, &self.scan.frontier);
                    for child in &mut children { self.scan.rank(child); }
                    let Some(next) = self.cut(children, plain) else { return };
                    job = Box::new(next);
                }
                Ask::Close(rows, emit) => {
                    assert_eq!(rows.clip(&job.region.rows), rows);
                    let batch = emit.map(|id| job.slot(id).result.get().unwrap().clone()
                        .map(|value| Batch { rows, value })).transpose();
                    let Some(next) = self.close(job, batch, now()) else { return };
                    job = Box::new(next);
                }
            }
        }
    }
}
