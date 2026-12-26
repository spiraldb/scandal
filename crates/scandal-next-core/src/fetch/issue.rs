use std::cmp::Reverse;
use std::sync::Arc;
use super::flight::Delivery;
use std::mem;
use std::ops::Range;

use super::{Extent, Hole, Object, Reads, Request, Waiter};
use crate::{Counted, Lack, Teller, Who};
use crate::seam::{Buffer, Kinds, Read, Span};

impl<K: Kinds, W: Waiter> Reads<K,W> {
    /// Empty packets retry on a grant or a change of head. The caller supplies
    /// current head membership on memory refusal, outside the bank lock.
    pub fn issue(&mut self, packet: impl IntoIterator<Item=(Span,W)>,
                 head_waits: impl Fn(&W) -> bool, issued_ns: u64) -> Vec<Read> {
        self.issue_with_gap(packet,head_waits,issued_ns,self.link().gap_limit())
    }

    pub(crate) fn issue_with_gap(&mut self,packet: impl IntoIterator<Item=(Span,W)>,
        head_waits: impl Fn(&W) -> bool,issued_ns: u64,gap_limit: u64) -> Vec<Read> {
        self.drain_drops();
        for (span, waiter) in packet {
            if !waiter.live() { continue; }
            if span.is_empty() {
                self.ready.push_back((waiter, Ok(K::Bytes::empty())));
                continue;
            }
            let object = *self.numbers.entry(span.source).or_insert_with_key(|source| {
                self.objects.push(Object { source: *source, map: Default::default() });
                self.objects.len()-1
            });
            let id = self.free.pop().unwrap_or_else(|| {
                self.requests.push(None);
                self.requests.len()-1
            });
            self.requests[id] = Some(Request { waiter, bytes: span.bytes.clone(), missing: 0 });
            self.cover(object, id, span.bytes);
            if self.requests[id].as_ref().unwrap().missing == 0 { self.complete(object, id); }
        }

        self.trim_pending();
        let mut holes = mem::take(&mut self.holes);
        holes.sort_unstable_by_key(|h| (h.object, h.bytes.start, Reverse(h.bytes.end)));
        let mut flights = Vec::with_capacity(holes.len());
        let mut delivery = None;
        let mut left = &holes[..];
        let mut swept = false;
        while let Some(first) = left.first() {
            let map = &self.objects[first.object].map;
            let (range, gaps, count) = joined(
                left.iter().take_while(|h| h.object == first.object).map(|h| &h.bytes),
                gap_limit, |gap| map.range(gap).next().is_some(),
            );
            let (group, rest) = left.split_at(count);
            left = rest;
            let draw = self.draw(&range, false);
            if draw == Err(Lack::Memory) && !swept {
                swept = true;
                // The sweep can retire a waiter even in this packet. Discard
                // all its pending edges before its index can be reused.
                let done = holes.len() - left.len() - group.len();
                self.evict();
                holes.drain(..done);
                holes.retain(|h| self.requests[h.id].is_some());
                left = &holes;
                continue;
            }
            if draw.is_ok() {
                self.gaps += gaps;
                flights.push(self.start(first.object, range, group, issued_ns,&mut delivery));
            } else if draw == Err(Lack::Slot) {
                self.holes.extend_from_slice(group);
                self.holes.extend_from_slice(left);
                break;
            } else {
                // Never buy a gap or another row on debt. Re-cover in case
                // an earlier member of this very group just took the overlap.
                let base = self.holes.len();
                let issued = flights.len();
                for h in group {
                    let Some(q) = self.requests[h.id].as_mut() else { continue };
                    if !q.waiter.live() { continue; }
                    let debt = head_waits(&q.waiter);
                    q.missing -= 1;
                    let before = self.holes.len();
                    self.cover(h.object, h.id, h.bytes.clone());
                    for i in (before..self.holes.len()).rev() {
                        let piece = &self.holes[i];
                        if self.draw(&piece.bytes, debt).is_ok() {
                            let piece = self.holes.swap_remove(i);
                            flights.push(self.start(h.object, piece.bytes.clone(), &[piece], issued_ns,&mut delivery));
                        }
                    }
                }
                // A later, smaller draw may have filled part of an earlier
                // refusal. Subscribe now, before that flight can fail.
                if flights.len() != issued {
                    for i in (base..self.holes.len()).rev() {
                        let h = self.holes.swap_remove(i);
                        self.requests[h.id].as_mut().unwrap().missing -= 1;
                        self.cover(h.object, h.id, h.bytes);
                    }
                }
            }
        }
        if self.holes.is_empty() {
            // The sweep or the debt check can lose the last waiter while
            // the local holes are outside trim_pending's reach.
            if swept {
                self.returns.bank.lock().counted().unwrap().account(self.returns.scan).withdraw(&mut vec![]);
            }
            holes.clear();
            self.holes = holes;
        }
        flights
    }

    fn draw(&self, range: &Range<u64>, debt: bool) -> Result<usize,Lack> {
        self.returns.bank.lock().counted().unwrap().account(self.returns.scan)
            .fly((range.end-range.start) as usize, 0, debt, Who(0))
    }

    fn start(&mut self, object: usize, bytes: Range<u64>, group: &[Hole], issued_ns: u64, delivery: &mut Option<Arc<Delivery>>) -> Read {
        let file = &mut self.objects[object];
        let first = Some(group[0].id);
        let users = group[1..].iter().map(|h| h.id).collect();
        let old = file.map.insert(bytes.start, Extent { ticket: self.ticket, end: bytes.end, data: None, first, users });
        assert!(old.is_none());
        let ticket = self.ticket;
        self.ticket = ticket.checked_add(1).expect("flight number exhausted");
        let guard = delivery.get_or_insert_with(|| Arc::new(Delivery(self.returns.clone())));
        Read::guarded(Span::new(file.source,bytes),issued_ns,ticket,guard.clone())
    }

    fn cover(&mut self, object: usize, id: usize, bytes: Range<u64>) {
        let map = &mut self.objects[object].map;
        let q = self.requests[id].as_mut().unwrap();
        let mut at = bytes.start;
        if map.last_key_value().is_none_or(|(_, e)| e.end <= at) {
            self.holes.push(Hole { object, id, bytes });
            q.missing += 1;
            return;
        }
        let start = map.range(..=at).next_back().map_or(at, |(&start, _)| start);
        for (&offset, extent) in map.range_mut(start..) {
            if extent.end <= at { continue; }
            if offset > at {
                self.holes.push(Hole { object, id, bytes: at..offset.min(bytes.end) });
                q.missing += 1;
            }
            if offset >= bytes.end { return; }
            extent.users.push(id);
            q.missing += usize::from(extent.data.is_none());
            at = extent.end;
            if at >= bytes.end { return; }
        }
        self.holes.push(Hole { object, id, bytes: at..bytes.end });
        q.missing += 1;
    }
}

/// One physical read from sorted, uncovered ranges of a single revision.
/// Even an affordable gap cannot cross an existing backing or flight.
pub(super) fn joined<'a>(
    mut ranges: impl Iterator<Item = &'a Range<u64>>,
    limit: u64,
    occupied: impl Fn(Range<u64>) -> bool,
) -> (Range<u64>, u64, usize) {
    let mut read = ranges.next().unwrap().clone();
    let mut gaps = 0;
    let mut count = 1;
    for r in ranges {
        let gap = r.start.saturating_sub(read.end);
        let end = read.end.max(r.end);
        if gap > limit || gaps + gap > (end - read.start) / 2 ||
            (gap != 0 && occupied(read.end..r.start)) { break; }
        read.end = end;
        gaps += gap;
        count += 1;
    }
    (read, gaps, count)
}
