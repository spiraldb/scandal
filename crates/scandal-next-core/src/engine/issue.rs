//! Only the gate mints reads. The same cursor serves a worker and a
//! returning device slot. No read crosses a region or evidence boundary.
use std::sync::Arc;
use crate::seam::{Kinds,Read,Route,Span};
use crate::Bank;
use super::{Gate,Live,Position,lock};
use super::io::Status;

impl<K: Kinds,T> Live<K,T> {
    // A peer may already have taken a shared span. Advance the region's
    // cursor over those bytes before pricing the first outstanding piece.
    pub fn front(&mut self) -> Option<Position> {
        loop {
            let mut entry = self.parked.first_entry()?;
            let pos = *entry.key();
            let reads = &mut entry.get_mut().reads;
            while let Some((_,span)) = reads.last_mut() {
                let e = &self.io.spans[&(span.source,span.bytes.start)];
                if matches!(e.status, Status::Missing(_)) { return Some(pos); }
                if e.end < span.bytes.end { span.bytes.start = e.end; }
                else { reads.pop(); }
            }
            self.blocked.insert(pos,entry.remove());
        }
    }
}

impl<K: Kinds,T: Send + 'static> Gate<K,T> {
    // A returning device and a worker use this same eligibility test.
    pub fn offer(self: &Arc<Self>, live: &mut Live<K,T>, bank: &mut Bank<K>, limit: usize) -> Option<(Position,bool)> {
        let pos = live.front()?;
        let debt = live.open.first_key_value().is_some_and(|(&head,_)| pos == head);
        if !debt && live.io.flying.len() >= limit && !live.io.flying.contains_key(&pos) { return None; }
        if bank.full() {
            bank.ask_later(&(self.clone() as Arc<dyn Route<K>>));
            return None;
        }
        let first = &live.parked[&pos].reads.last().unwrap().1;
        let end = live.io.spans[&(first.source,first.bytes.start)].end;
        (debt || (end-first.bytes.start) as usize <= bank.available()).then_some((pos,debt))
    }

    pub fn issue(self: &Arc<Self>, live: &mut Live<K,T>, now: u64) -> Vec<Read<K>> {
        let mut out = vec![];
        let mut bank = lock(&self.bank);
        let limit = live.read_limit(&self.config,self.move_ns());
        while let Some((pos,debt)) = self.offer(live,&mut bank,limit) {
            let reads = &mut live.parked.get_mut(&pos).unwrap().reads;
            let (optional,first) = reads.last().unwrap();
            let key = (first.source,first.bytes.start);
            let Status::Missing(file) = &live.io.spans[&key].status else { unreachable!() };
            let file = file.clone();
            let mut end = key.1;
            'join: for (evidence,s) in reads.iter().rev() {
                if *evidence != *optional || s.source != key.0 || s.bytes.start != end { break; }
                // A later overlapping bind can split this region's range.
                // Stop before a piece already issued for another user.
                while end < s.bytes.end {
                    let e = &live.io.spans[&(key.0,end)];
                    if !matches!(e.status,Status::Missing(_))
                        || !debt && (e.end-key.1) as usize > bank.available() { break 'join; }
                    end = e.end;
                }
            }
            debug_assert!(end > key.1);
            bank.fly((end-key.1) as usize);
            for (_,e) in live.io.spans.range_mut(key..(key.0,end)) {
                e.status = Status::Flying(pos);
            }
            *live.io.flying.entry(pos).or_default() += 1;
            live.io.issued += 1;
            out.push(Read::issue(Span::new(key.0,key.1..end),file,now,live.io.issued,self.clone()));
        }
        out
    }
}
