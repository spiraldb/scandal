//! Only the gate mints reads. The same cursor serves a worker and a
//! returning device slot. Evidence never rides on a required read.
use std::sync::Arc;
use std::ops::Range;
use crate::seam::{Kinds,Read,Route,Span};
use crate::Bank;
use super::{Gate,Live,Position,lock};
use super::io::Status;

// Index into parked is valid only during this gate visit.
pub(super) type Hole = (Span,usize,bool,usize);
pub(super) type Group = (usize,bool,Range<usize>);

impl<K: Kinds,T> Live<K,T> {
    // A peer may already have taken a shared span. Advance the region's
    // cursor over those bytes before pricing the first outstanding piece.
    pub fn front(&mut self) -> Option<Position> {
        loop {
            let (pos,job) = self.parked.0.last_mut()?;
            let reads = &mut job.reads;
            while let Some((_,span,id)) = reads.last_mut() {
                let e = &self.io.spans.entries[*id];
                if matches!(e.status, Status::Missing(_)) { return Some(*pos); }
                if e.end < span.bytes.end { span.bytes.start = e.end; *id = self.io.spans.index_of((span.source,e.end)); }
                else { reads.pop(); }
            }
            self.blocked.insert(self.parked.pop().unwrap());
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
        let (_,first,id) = live.parked.0.last().unwrap().1.reads.last().unwrap();
        let end = live.io.spans.entries[*id].end;
        (debt || (end-first.bytes.start) as usize <= bank.available()).then_some((pos,debt))
    }

    pub fn issue(self: &Arc<Self>, live: &mut Live<K,T>, now: u64) -> Vec<Read<K>> {
        let mut bank = lock(&self.bank);
        let limit = live.read_limit(&self.config,self.move_ns());
        let Some((first,debt)) = self.offer(live,&mut bank,limit) else { return vec![] };
        let trip = self.config.link.estimate().round_trip_bytes();
        let cap = if trip == 0 { u64::MAX } else { trip / bank.slots() as u64 };
        let mut room = limit.saturating_sub(live.io.flying.len());
        let mut holes = std::mem::take(&mut live.io.holes);
        holes.clear();
        let mut spare = bank.available() as u64;
        for (rank,(pos,job)) in live.parked.0.iter().rev().enumerate() {
            if !live.io.flying.contains_key(pos) {
                if room == 0 && *pos != first { break; }
                room = room.saturating_sub(1);
            }
            for (evidence,span,id) in job.reads.iter().rev() {
                let mut at = span.bytes.start;
                while at < span.bytes.end {
                    let index = if at == span.bytes.start { *id } else { live.io.spans.index_of((span.source,at)) };
                    let e = &live.io.spans.entries[index];
                    if matches!(e.status,Status::Missing(_)) {
                        holes.push((Span::new(span.source,at..e.end),rank,*evidence,index));
                    }
                    at = e.end;
                }
            }
        }
        // A shared hole goes with its earliest user. Any required user
        // makes the hole required, even when an index asked for it first.
        holes.sort_unstable_by_key(|(s,_,_,_)| (s.source,s.bytes.start));
        holes.dedup_by(|(s,p,a,_),(t,q,b,_)| {
            if s != t { return false; }
            *q = (*p).min(*q);
            *b &= *a;
            true
        });
        // Reserve wanted bytes before spending any credit on padding.
        // Only a tight budget needs a second pass in admission order.
        let wanted = holes.iter().fold(0u64,|n,h| n.saturating_add(h.0.len()));
        if wanted > spare {
            // The offer checked this piece. A later user can upgrade
            // evidence to required, but cannot displace that first piece.
            let first_id = live.parked.0.last().unwrap().1.reads.last().unwrap().2;
            holes.sort_unstable_by_key(|(s,p,e,id)| (*id != first_id,*p,*e,s.source,s.bytes.start));
            let mut take = 0;
            for (s,p,_,_) in &holes {
                if s.len() > spare && !(*p == 0 && debt) { break; }
                spare = spare.saturating_sub(s.len());
                take += 1;
            }
            holes.truncate(take);
            holes.sort_unstable_by_key(|(s,_,_,_)| (s.source,s.bytes.start));
        } else { spare -= wanted; }
        // Protect the first run of head pieces against both a shorter
        // slot and a tight byte budget. Lower addresses may use only
        // the space left over. Include intervening pieces in the price.
        let bridge = |source,from,to| from == to ||
            (to-from < trip && !live.io.spans.occupied(source,from,to));
        let mut head = None;
        if trip > 0 && live.parked.len() > 1 {
            let i = holes.iter().position(|h| h.1 == 0 && !h.2)
                .or_else(|| holes.iter().position(|h| h.1 == 0)).unwrap();
            let (first,_,kind,_) = &holes[i];
            let mut end = first.bytes.end;
            let mut padding = 0;
            for (s,rank,optional,_) in &holes[i+1..] {
                if s.source != first.source || optional != kind || s.bytes.end-first.bytes.start > cap { break; }
                let gap = s.bytes.start-end;
                if !bridge(s.source,end,s.bytes.start) { break; }
                padding += gap;
                if padding > spare { break; }
                end = s.bytes.end;
                if *rank == 0 { head = Some((i,end,padding)); }
            }
        }
        let mut groups = std::mem::take(&mut live.io.groups);
        groups.clear();
        let mut start = 0;
        while start < holes.len() {
            let (span,mut owner,optional,_) = holes[start].clone();
            let mut end = span.bytes.end;
            let mut i = start+1;
            while let Some((s,pos,kind,_)) = holes.get(i) {
                if span.source != s.source || optional != *kind { break; }
                let gap = s.bytes.start-end;
                let size = s.bytes.end-span.bytes.start;
                if size > cap || gap > spare || !bridge(s.source,end,s.bytes.start) { break; }
                if let Some((index,last,padding)) = head && i <= index
                    && (gap > spare-padding || (i == index && last-span.bytes.start > cap))
                { break; }
                spare -= gap;
                end = s.bytes.end;
                owner = owner.min(*pos);
                i += 1;
            }
            groups.push((owner,optional,start..i));
            start = i;
        }
        groups.sort_unstable_by_key(|(p,e,r)| (*p,*e,r.start));
        let mut out = Vec::with_capacity(groups.len().min(bank.slots()-bank.taken()));
        for (rank,_,range) in groups.drain(..) {
            if bank.full() {
                bank.ask_later(&(self.clone() as Arc<dyn Route<K>>));
                break;
            }
            let pieces = &holes[range];
            let mut span = pieces[0].0.clone();
            span.bytes.end = pieces.last().unwrap().0.bytes.end;
            debug_assert!((rank == 0 && debt) || span.len() <= bank.available() as u64);
            bank.fly(span.len() as usize);
            let mut file = None;
            let mut wanted = 0;
            for (i,(piece,p,_,index)) in pieces.iter().enumerate() {
                wanted += piece.len();
                let e = &mut live.io.spans.entries[*index];
                let next = pieces.get(i+1).map_or(e.end,|h| h.0.bytes.start);
                let park = live.parked.0[live.parked.len()-1-*p].0;
                let Status::Missing(name) = std::mem::replace(&mut e.status,Status::Flying(park,next))
                    else { unreachable!() };
                if i == 0 { file = Some(name); }
                *live.io.flying.entry(park).or_default() += 1;
            }
            live.io.issued += 1;
            out.push(Read::joined(span,wanted,file.unwrap(),now,live.io.issued,self.clone()));
        }
        holes.clear();
        live.io.holes = holes;
        live.io.groups = groups;
        live.front();
        out
    }
}
