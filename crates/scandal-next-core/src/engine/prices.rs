//! One snapshot for all marginal prices in a frontier decision.
use crate::seam::{Frontier,Kinds,Span,Standing,Standings};
use super::{Binding,Edge,Scan};
use super::super::State;

pub(super) struct Prices<'a,K: Kinds,F: Frontier<K>> {
    pub(super) scan: &'a Scan<K,F>,
    pub(super) scopes: &'a [Binding<K>],
    pub(super) snapshot: std::cell::RefCell<Option<(crate::Estimate,Vec<Span>)>>,
}

impl<K: Kinds,F: Frontier<K>> Prices<'_,K,F> {
    fn snapshot(&self) -> std::cell::Ref<'_,(crate::Estimate,Vec<Span>)> {
        if self.snapshot.borrow().is_none() {
            self.snapshot.replace(Some(self.capture(None)));
        }
        std::cell::Ref::map(self.snapshot.borrow(),|s| s.as_ref().unwrap())
    }

    fn capture(&self, asks:Option<&[Span]>) -> (crate::Estimate,Vec<Span>) {
        let mut link = self.scan.gate.config.link.estimate();
        if link.bytes_per_s == 0 { link.bytes_per_s = 3_000_000_000; }
        let g = self.scan.gate.enter();
        if let State::Live(live) = &*g {
            link.latency_ns = link.latency_ns.saturating_sub(live.rates.cover(live.ready.len(),self.scan.gate.config.workers));
            let mut spans = live.io.spans.cover(asks);
            drop(g);
            for b in self.scopes {
                for i in 0..b.scope().layout().len() {
                    if let Some((slot,_,initial)) = b.get(i as u32) {
                        for edge in slot.edges(initial) {
                            if let Edge::Hit(span,..) = edge { spans.push(span.clone()); }
                        }
                    }
                }
            }
            spans.sort_unstable_by_key(|s| (s.source,s.bytes.start));
            let mut held: Vec<Span> = vec![];
            for span in spans {
                if let Some(h) = held.last_mut() && h.source == span.source && h.bytes.end >= span.bytes.start {
                    h.bytes.end = h.bytes.end.max(span.bytes.end);
                } else { held.push(span); }
            }
            (link,held)
        } else { (link,vec![]) }
    }
}

impl<K: Kinds,F: Frontier<K>> Standings for Prices<'_,K,F> {
    fn prepare(&self, spans:&[Span]) {
        self.snapshot.replace(Some(self.capture(Some(spans))));
    }

    fn spare_reads(&self) -> usize {
        if self.scan.gate.config.link.estimate().latency_ns == 0 { return 0 }
        let g = self.scan.gate.enter();
        let State::Live(live) = &*g else { return 0 };
        let bank = super::super::lock(&self.scan.gate.bank);
        let mut free = bank.slots()-bank.taken();
        for (_,job) in &live.parked.0 {
            free = free.saturating_sub(job.reads.len());
            if free == 0 { break }
        }
        free
    }

    fn pressure(&self) -> usize { self.scan.gate.pressure.load(std::sync::atomic::Ordering::Relaxed) as usize }
    fn worker_bytes(&self) -> usize {
        super::super::lock(&self.scan.gate.bank).memory() / self.scan.gate.config.workers
    }
    fn division_cost(&self) -> Option<u64> { self.scan.division_cost() }

    fn standing(&self, at: u16, slot: u32) -> Option<Standing> {
        let b = self.scopes.iter().find(|b| b.scope().layout().at() == at)?;
        b.scope().layout().get(slot)?;
        Some(match b.get(slot) {
            None => Standing::Unasked,
            Some((s,_,_)) if s.result.get().is_some() => Standing::Made,
            _ => Standing::Asked,
        })
    }
    fn link(&self) -> crate::Estimate { self.snapshot().0 }
    fn cost(&self, asks: &[Span]) -> i128 {
        let held = &self.snapshot().1;
        let mut asks = asks.to_vec();
        asks.sort_unstable_by_key(|s| (s.source,s.bytes.start));
        let mut cost = 0;
        for group in asks.chunk_by(|a,b| a.source == b.source) {
            let mut end = 0;
            for span in group {
                if self.scan.hit(span).is_some() { continue; }
                let start = end.max(span.bytes.start);
                end = end.max(span.bytes.end);
                if start >= end { continue; }
                cost += i128::from(end-start);
                let first = held.partition_point(|h| h.source < span.source ||
                    (h.source == span.source && h.bytes.end <= start));
                for h in &held[first..] {
                    if h.source != span.source || h.bytes.start >= end { break; }
                    cost -= i128::from(end.min(h.bytes.end)-start.max(h.bytes.start));
                }
            }
        }
        cost
    }
}
