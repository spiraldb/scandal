use std::mem;
use std::ops::Range;

use super::{Extent, Flight, Hole, Object, Reads, Request, Waiter};
use crate::{Counted, Lack, Teller, Who};
use crate::seam::{Buffer, Kinds, Read, Span};

impl<K: Kinds, W: Waiter> Reads<K,W> {
    /// Empty packets retry on a grant or a change of head. The caller supplies
    /// the output watermark once per packet and submits the flights together.
    pub fn issue(&mut self, packet: impl IntoIterator<Item=(Span,u64,W)>,
                 head: Option<u64>, issued_ns: u64) -> Vec<Flight> {
        self.drain_drops();
        for (span, row, waiter) in packet {
            if !waiter.live() { continue; }
            if span.is_empty() {
                self.ready.push_back((waiter, Ok(K::Bytes::concat(&[]))));
                continue;
            }
            let object = *self.numbers.entry(span.source).or_insert_with_key(|source| {
                self.objects.push(Object { source: source.clone(), map: Default::default() });
                self.objects.len()-1
            });
            let id = self.free.pop().unwrap_or_else(|| {
                self.requests.push(None);
                self.requests.len()-1
            });
            self.requests[id] = Some(Request { waiter, row, bytes: span.bytes.clone(), missing: 0 });
            self.cover(object, id, span.bytes);
            if self.requests[id].as_ref().unwrap().missing == 0 { self.complete(object, id); }
        }

        let mut holes = mem::take(&mut self.holes);
        holes.retain(|h| self.requests[h.id].as_ref().is_some_and(|q| q.waiter.live()));
        holes.sort_unstable_by_key(|h| (h.object, h.bytes.start));
        let mut flights = Vec::with_capacity(holes.len());
        let mut left = &holes[..];
        let mut swept = false;
        while let Some(first) = left.first() {
            let mut end = first.bytes.end;
            let mut gaps = 0;
            let mut count = 1;
            for h in &left[1..] {
                let gap = h.bytes.start.saturating_sub(end);
                let next = end.max(h.bytes.end);
                if first.object != h.object ||
                    gap > self.link.trip_bytes().min(65536) ||
                    gaps + gap > (next-first.bytes.start)/2 { break; }
                // A refused hole may have lost its old neighbor to eviction.
                // Check only positive gaps and use the current map.
                if gap != 0 && self.objects[first.object].map.range(end..h.bytes.start).next().is_some() {
                    break;
                }
                gaps += gap;
                end = next;
                count += 1;
            }
            let (group, rest) = left.split_at(count);
            left = rest;
            let range = first.bytes.start..end;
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
                flights.push(self.start(first.object, range, group, issued_ns));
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
                    let debt = head == Some(q.row);
                    q.missing -= 1;
                    let before = self.holes.len();
                    self.cover(h.object, h.id, h.bytes.clone());
                    for i in (before..self.holes.len()).rev() {
                        let piece = &self.holes[i];
                        if self.draw(&piece.bytes, debt).is_ok() {
                            let piece = self.holes.swap_remove(i);
                            flights.push(self.start(h.object, piece.bytes.clone(), &[piece], issued_ns));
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
            holes.clear();
            self.holes = holes;
        }
        flights
    }

    fn draw(&self, range: &Range<u64>, debt: bool) -> Result<usize,Lack> {
        self.returns.bank.lock().counted().unwrap().account(self.returns.scan)
            .fly((range.end-range.start) as usize, 0, debt, Who(0))
    }

    fn start(&mut self, object: usize, bytes: Range<u64>, group: &[Hole], issued_ns: u64) -> Flight {
        let file = &mut self.objects[object];
        let first = Some(group[0].id);
        let users = group[1..].iter().map(|h| h.id).collect();
        let old = file.map.insert(bytes.start, Extent { end: bytes.end, data: None, first, users });
        assert!(old.is_none());
        self.returns.flight(Read { span: Span::new(&file.source, bytes), issued_ns, ticket: object as u64 })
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
