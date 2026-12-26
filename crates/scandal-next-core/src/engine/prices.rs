//! One snapshot for all marginal prices in a frontier decision.
use crate::seam::{Frontier,Kinds,Span,Standing,Standings};
use super::{Binding,Edge,Scan};
use super::super::extents::Paid;

pub(in super::super) struct Snapshot {
    pub link: crate::Estimate,
    pub flight: u64,
    pub share: usize,
    pub paid: Paid,
}

pub(super) struct Prices<'a,K: Kinds,F: Frontier<K>> {
    pub(super) scan: &'a Scan<K,F>,
    pub(super) scopes: &'a [Binding<K>],
    pub(super) snapshot: &'a Snapshot,
    pub(super) prepared: std::cell::RefCell<Option<Vec<Span>>>,
}

impl<K: Kinds,F: Frontier<K>> Prices<'_,K,F> {
    fn held(&self, asks:&[Span]) -> Vec<Span> {
        // Include asks made since dispatch, even before their first
        // park. A local span can overlap both a hit and an older flight.
        let mut held = Vec::new();
        for ask in asks { self.snapshot.paid.overlaps(ask,&mut held); }
        for b in self.scopes {
            for i in 0..b.scope().layout().len() {
                if let Some((slot,initial)) = b.get(i as u32) {
                    for edge in slot.edges(initial) {
                        let (Edge::Hit(span,..) | Edge::Device(span,..)) = edge;
                        held.push(span.clone());
                    }
                }
            }
        }
        held.sort_unstable_by_key(|s| (s.source,s.bytes.start));
        held.dedup_by(|b,a| {
            if a.source != b.source || a.bytes.end < b.bytes.start { return false }
            a.bytes.end = a.bytes.end.max(b.bytes.end);
            true
        });
        held
    }
}

impl<K: Kinds,F: Frontier<K>> Standings for Prices<'_,K,F> {
    fn prepare(&self, asks:&[Span]) {
        self.prepared.replace(Some(self.held(asks)));
    }

    fn workers(&self) -> usize { self.scan.gate.config.workers }
    fn request_limit(&self) -> usize { self.scan.request_limit }

    fn pressure(&self) -> usize { self.scan.gate.pressure.load(std::sync::atomic::Ordering::Relaxed) as usize }
    fn flight_bytes(&self) -> u64 { self.snapshot.flight }
    fn worker_bytes(&self) -> usize {
        self.snapshot.share
    }
    fn division_cost(&self) -> Option<u64> { self.scan.division_cost() }

    fn standing(&self, at: u16, slot: u32) -> Option<Standing> {
        let b = self.scopes.iter().find(|b| b.scope().layout().at() == at)?;
        b.scope().layout().get(slot)?;
        Some(match b.get(slot) {
            None => Standing::Unasked,
            Some((s,_)) if s.result.get().is_some() => Standing::Made,
            _ => Standing::Asked,
        })
    }
    fn link(&self) -> crate::Estimate { self.snapshot.link }
    fn cost(&self, asks: &[Span]) -> i128 {
        let prepared = self.prepared.borrow();
        let fallback;
        let held = if let Some(held) = prepared.as_ref() { held }
            else { fallback = self.held(asks); &fallback };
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
