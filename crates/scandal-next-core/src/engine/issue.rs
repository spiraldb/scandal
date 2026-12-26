//! Only the gate mints reads. The same cursor serves a worker and a
//! returning device slot. Evidence never rides on a required read.
use std::sync::Arc;
use std::ops::Range;
use crate::seam::{Kinds,Read,Route,Span};
use super::schedule::Exchange;
use super::{Enqueue,Gate,Live,Position};
use super::io::Status;

#[derive(Clone,Copy,PartialEq)]
pub(super) enum Class<A = f64> {
    Required,
    Evidence,
    Ahead(A),
}

impl<A> Class<A> {
    pub fn priority(&self) -> u8 {
        match self { Self::Required => 0, Self::Evidence => 1, Self::Ahead(_) => 2 }
    }

    fn ahead(&self) -> bool { matches!(self, Self::Ahead(_)) }
}

pub(super) type Hole = (Span,usize,Class,usize);
pub(super) type Group = (usize,Class,Range<usize>);

impl<K: Kinds,T> Live<K,T> {
    // A peer may already have taken a shared span. Advance the region's
    // cursor over those bytes before pricing the first outstanding piece.
    fn front(&mut self) -> Option<(Position,usize,usize)> {
        loop {
            let (pos,park) = self.parked.last_mut()?;
            let reads = &mut park.reads;
            while let Some((class,span,id)) = reads.last_mut() {
                // Offers last only for the wave that can hide their wait.
                if class.ahead() { reads.clear(); break }
                let e = &self.io.spans.entries[*id];
                if matches!(e.status, Status::Missing(_)) { return Some((*pos,*id,(e.end-span.bytes.start) as usize)); }
                if e.end < span.bytes.end { span.bytes.start = e.end; *id = self.io.spans.index_of((span.source,e.end)); }
                else { reads.pop(); }
            }
            let (pos,park) = self.parked.pop().unwrap();
            self.blocked.enqueue(pos,park);
        }
    }
}

impl<K: Kinds,T: Send + 'static> Gate<K,T> {
    // A returning device and a worker use this same eligibility test.
    pub fn offer(self: &Arc<Self>, live: &mut Live<K,T>, exchange:&mut Exchange<'_,K>) -> Option<(usize,bool)> {
        let (pos,id,len) = live.front()?;
        let debt = live.open.first_key_value().is_some_and(|(&head,_)| pos == head);
        let (bank,available) = exchange.sample();
        if available.free == 0 {
            bank.ask_later(&(self.clone() as Arc<dyn Route<K>>));
            return None;
        }
        (debt || len <= available.bytes).then_some((id,debt))
    }

    pub fn issue(self: &Arc<Self>, live: &mut Live<K,T>, now: u64, exchange:&mut Exchange<'_,K>) -> Vec<Read<K>> {
        let Some((first_id,debt)) = self.offer(live,exchange) else { return vec![] };
        let link = exchange.estimate(&self.config);
        let (bank,available) = exchange.sample();
        let trip = link.round_trip_bytes();
        let mut holes = std::mem::take(&mut live.io.holes);
        let mut spare = available.bytes as u64;
        // Price a refill, not the whole backlog on every completion.
        // Include at least one potential neighbour per free slot and
        // finish the region so adjacent private columns can still join.
        // A shared optional hole may be upgraded by a later required user.
        let window = available.free.saturating_mul(2);
        let mut shared_evidence = false;
        let mut complete = true;
        let mut committed = 0;
        for (pos,(_,park)) in live.parked.iter().rev().enumerate() {
            if committed >= window && !shared_evidence { complete = false; break; }
            for (class,span,id) in park.reads.iter().rev() {
                // A speculative pin has no listener. Its neighbour can
                // fail and leave the directory while this job still waits.
                let class = match class {
                    Class::Ahead((_,answer)) if answer.get().is_some() => continue,
                    Class::Ahead((chance,_)) => Class::Ahead(*chance),
                    Class::Required => Class::Required,
                    Class::Evidence => Class::Evidence,
                };
                let mut at = span.bytes.start;
                while at < span.bytes.end {
                    let index = if at == span.bytes.start { *id } else { live.io.spans.index_of((span.source,at)) };
                    let e = &live.io.spans.entries[index];
                    if matches!(e.status,Status::Missing(_)) {
                        shared_evidence |= class == Class::Evidence && e.users.len() > 1;
                        committed += usize::from(!class.ahead());
                        holes.push((Span::new(span.source,at..e.end),pos,class,index));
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
            if a.ahead() == b.ahead() { *q = (*p).min(*q); }
            else if b.ahead() { *q = *p; }
            if a.priority() < b.priority() { *b = *a; }
            if let (Class::Ahead(x),Class::Ahead(y)) = (*a,*b) { *b = Class::Ahead(x.max(y)); }
            true
        });
        // Reserve wanted bytes before spending any credit on padding.
        // Only a tight budget needs a second pass in admission order.
        if !complete {
            // An unvisited park may require an offered extent. Only
            // private neighbours of the head can ride this refill.
            holes.retain(|h| !h.2.ahead() || h.1 == 0 && live.io.spans.entries[h.3].users.is_empty());
        }
        let wanted = holes.iter().filter(|h| !h.2.ahead()).fold(0u64,|n,h| n.saturating_add(h.0.len()));
        if wanted > spare {
            // The offer checked this piece. A later user can upgrade
            // evidence to required, but cannot displace that first piece.
            holes.sort_unstable_by_key(|(s,p,e,id)| (e.ahead(),*id != first_id,*p,e.priority(),s.source,s.bytes.start));
            let funded = holes.iter().take_while(|(s,p,c,_)| {
                if c.ahead() || s.len() > spare && !(*p == 0 && debt) { return false }
                spare = spare.saturating_sub(s.len());
                true
            }).count();
            holes.truncate(funded);
            holes.sort_unstable_by_key(|(s,_,_,_)| (s.source,s.bytes.start));
        } else { spare -= wanted; }
        // A burst of completions can imply a larger flight than
        // everything queued and in transit. Bound that estimate by
        // the active bytes, allowing the host flight at startup.
        // Conversely, even a short link can spread a full queue over
        // the slots. Padding still has to beat the next request.
        let prior = self.config.link.prior.round_trip_bytes();
        let active = wanted.saturating_add(bank.flying as u64);
        let ceiling = if prior == 0 { u64::MAX } else { prior.max(active) };
        let flight = if trip == 0 { ceiling } else { trip.min(ceiling) };
        let padded = flight.max(wanted) / available.slots as u64;
        let cap = if trip == 0 { u64::MAX } else { trip / available.slots as u64 };
        let crowded = committed > available.free;
        let request = crate::Estimate {
            latency_ns:live.rates.request_ns(self.config.link.mean_ns(1)), ..link
        }.round_trip_bytes();
        // A padded run gets one slot's share of a flight or one worker's
        // share of the queued bytes. A long queue wait alone cannot buy a single giant GET.
        let share = padded.max(wanted.div_ceil(self.config.workers as u64)).min(request);
        // One slot's share of the initial flight bounds total padding.
        // Spare readers per worker make a separate request cheaper.
        let budget = prior / available.slots as u64;
        let per_gap = budget / available.slots.div_ceil(self.config.workers) as u64;
        let bridge = |i: usize, smaller:u64| {
            let left = &holes[i-1].0;
            let right = &holes[i].0;
            let gap = right.bytes.start-left.bytes.end;
            gap == 0 || (gap <= smaller && gap < request
                && (crowded || holes[i-1].1 == holes[i].1 && gap < smaller)
                && !live.io.spans.occupied(left.source,left.bytes.end,right.bytes.start))
        };
        // Protect the first run of head pieces against both a shorter
        // slot and a tight byte budget. Lower addresses may use only
        // the space left over. Include intervening pieces in the price.
        let mut head = None;
        if trip > 0 && live.parked.len() > 1 {
            let i = holes.iter().position(|h| h.1 == 0 && h.2 == Class::Required)
                .or_else(|| holes.iter().position(|h| h.1 == 0 && !h.2.ahead())).unwrap();
            let (first,_,kind,_) = &holes[i];
            let mut end = first.bytes.end;
            let mut padding = 0;
            for (j,(s,pos,optional,_)) in holes.iter().enumerate().skip(i+1) {
                if s.source != first.source || optional != kind { break; }
                let limit = if padding == 0 && s.bytes.start == end { cap } else { padded };
                if s.bytes.end-first.bytes.start > limit { break; }
                let gap = s.bytes.start-end;
                if !bridge(j,s.len().min(holes[j-1].0.len())) { break; }
                padding += gap;
                if padding > spare { break; }
                end = s.bytes.end;
                if *pos == 0 { head = Some((i,end,padding)); }
            }
        }
        let mut groups = std::mem::take(&mut live.io.groups);
        let mut start = 0;
        while start < holes.len() {
            let (span,mut owner,optional,id) = holes[start].clone();
            // The slot share controls competition and padding. Adjacent
            // private inputs of one region already have credit together.
            let credit = spare;
            let mut private = live.io.spans.entries[id].users.len() == 1;
            let mut end = span.bytes.end;
            let mut i = start+1;
            while let Some((s,pos,kind,id)) = holes.get(i) {
                if span.source != s.source || optional != *kind { break; }
                let gap = s.bytes.start-end;
                let size = s.bytes.end-span.bytes.start;
                if optional.ahead() {
                    // A projected dictionary and its adjacent codes have
                    // one page price. Buying only the header splits a GET.
                    if *pos != owner || gap > 0 && (size > trip/self.config.workers as u64
                        || gap.saturating_mul(available.slots as u64) >= s.len().min(holes[i-1].0.len())
                        || live.io.spans.occupied(s.source,end,s.bytes.start)) { break }
                } else {
                    private &= *pos == owner && live.io.spans.entries[*id].users.len() == 1;
                    if gap > spare { break }
                    let contiguous = gap == 0 && spare == credit;
                    let limit = if contiguous { cap } else if private && !crowded { share } else { padded };
                    // Two funded private runs that each fill a slot pay only
                    // for padding. Count the entire next run, even when its
                    // first pin is a short header. Keep the head reservation.
                    if private && optional == Class::Required && gap > 0 && gap <= per_gap
                        && credit-spare+gap <= budget && end-span.bytes.start > budget
                        && head.is_none_or(|(index,_,_)| i > index) {
                        let mut next = i+1;
                        while let Some((tail,p,c,id)) = holes.get(next) {
                            if tail.source != span.source || tail.bytes.start != holes[next-1].0.bytes.end
                                || *p != owner || *c != optional || live.io.spans.entries[*id].users.len() != 1 { break }
                            next += 1;
                        }
                        let last = holes[next-1].0.bytes.end;
                        let smaller = (end-span.bytes.start).min(last-s.bytes.start);
                        if smaller > budget && bridge(i,smaller) {
                            spare -= gap;
                            end = last;
                            i = next;
                            continue
                        }
                    }
                    if (!contiguous || !private) && size > limit
                        || !bridge(i,s.len().min(holes[i-1].0.len())) { break }
                    if let Some((index,last,padding)) = head && i <= index
                        && (gap > spare-padding || (i == index && last-span.bytes.start > if padding == 0 && contiguous { cap } else { padded }))
                    { break; }
                    spare -= gap;
                }
                end = s.bytes.end;
                owner = owner.min(*pos);
                i += 1;
            }
            groups.push((owner,optional,start..i));
            start = i;
        }
        let mut exposed = link;
        exposed.latency_ns = exposed.latency_ns.saturating_sub(live.rates.cover(live.ready.len(),self.config.workers));
        let allowance = exposed.round_trip_bytes().min(bank.memory() as u64);
        let free = available.free;
        let park = |p:usize| &live.parked[live.parked.len()-1-p];
        if groups.iter().any(|g| g.1.ahead()) {
            // Charge risk only to reads known to leave. Even with a
            // backlog the first committed group has a slot. Its adjacent
            // offer needs no second slot, in either address order.
            let committed = || groups.iter().filter(|g| !g.1.ahead());
            let first = (committed().count() > free).then(|| committed()
                .min_by_key(|(p,c,r)| (*p,c.priority(),r.start)).unwrap().2.start);
            // Joining avoids a whole request, including its queue time.
            // Allow a wave of unconfirmed joins, but stop after a trip
            // of actual misses. Standalone offers still need exposed wait.
            let mut request = link;
            request.latency_ns = request.latency_ns.max(self.config.link.mean_ns(1));
            let saved = request.round_trip_bytes();
            let wave = saved.saturating_mul(available.slots as u64).min(bank.memory() as u64);
            groups.dedup_by(|(p,a,x),(q,b,y)| {
                if p != q || a.ahead() == b.ahead() { return false }
                if first.is_some_and(|i| !x.contains(&i) && !y.contains(&i)) { return false }
                let left = &holes[y.end-1].0;
                let right = &holes[x.start].0;
                if left.source != right.source || left.bytes.end != right.bytes.start { return false }
                let (chance,r) = match (*a,*b) {
                    (Class::Ahead(c),_) => (c,&*x),
                    (_,Class::Ahead(c)) => (c,&*y),
                    _ => unreachable!(),
                };
                let n = holes[r.end-1].0.bytes.end-holes[r.start].0.bytes.start;
                if n > spare.min(wave.saturating_sub(live.io.risk))
                    || chance * saved.saturating_sub(live.io.wasted) as f64 <= (1.-chance)*n as f64
                    || !park(*p).1.payload && live.io.risk-live.io.wasted >= n.saturating_mul(available.slots as u64) {
                    return false
                }
                spare -= n;
                live.io.risk += n;
                if b.ahead() { *b = *a }
                y.end = x.end;
                true
            });
        }
        groups.sort_unstable_by_key(|(p,e,r)| (e.ahead(),*p,e.priority(),r.start));
        let mut out = Vec::with_capacity(groups.len().min(free));
        for (owner,class,range) in groups.drain(..) {
            if available.free == 0 {
                bank.ask_later(&(self.clone() as Arc<dyn Route<K>>));
                break;
            }
            if class.ahead() && (!complete || !park(owner).1.payload) { continue }
            let pieces = &holes[range];
            let mut span = pieces[0].0.clone();
            span.bytes.end = pieces.last().unwrap().0.bytes.end;
            if let Class::Ahead(chance) = class {
                // All committed groups have left. A trip buys at most one
                // pipeful of unclaimed bytes across the scan, including
                // outstanding bets. Prior misses discount every later bet.
                let delay = allowance.saturating_sub(bank.flying as u64);
                let p = chance * (1. - live.io.wasted as f64 / allowance.max(1) as f64);
                if span.len() > allowance.saturating_sub(live.io.risk).min(available.bytes as u64)
                    || p * delay as f64 <= (1.-p) * span.len() as f64 { continue }
                live.io.risk += span.len();
            }
            debug_assert!((owner == 0 && debt) || span.len() <= available.bytes as u64);
            available.free -= 1;
            available.bytes = available.bytes.saturating_sub(span.len() as usize);
            bank.fly(span.len() as usize);
            #[cfg(feature = "counts")]
            self.peak.fetch_max(bank.drawn() as u64, super::Relaxed);
            let mut file = None;
            let mut wanted = 0;
            for (i,(piece,p,kind,index)) in pieces.iter().enumerate() {
                wanted += piece.len();
                let e = &mut live.io.spans.entries[*index];
                e.ahead = kind.ahead();
                if e.ahead {
                    let ranges = live.io.spans.by_source.source(piece.source);
                    let i = ranges.partition_point(|r| r.0 < piece.bytes.start);
                    ranges.pay(i);
                }
                let next = pieces.get(i+1).map_or(e.end,|h| h.0.bytes.start);
                // Alignment gaps between offers can never be refunded.
                if e.ahead && pieces.get(i+1).is_some_and(|h| h.2.ahead()) { live.io.wasted += next-e.end; }
                let pos = park(*p).0;
                let Status::Missing(name) = std::mem::replace(&mut e.status,Status::Flying(pos,next))
                    else { unreachable!() };
                if i == 0 { file = Some(name); }
                *live.io.flying.entry(pos).or_default() += 1;
            }
            live.io.issued += 1;
            self.issued[0].fetch_add(1,super::Relaxed);
            self.issued[1].fetch_add(span.len(),super::Relaxed);
            let (&(_,start),&end) = live.open.first_key_value().unwrap();
            out.push(Read::joined(span,wanted,start..end,file.unwrap(),now,live.io.issued,self.clone()));
        }
        holes.clear();
        live.io.holes = holes;
        live.io.groups = groups;
        live.front();
        out
    }
}

#[cfg(all(test,not(loom)))]
mod tests {
    use std::sync::{Arc,Mutex,mpsc};
    use crate::{Bank,Config,Estimate,Link,Scan,Turned,Worker};
    use crate::seam::{Ask,Frontier,Made,Node,Read,Region,Selection,Span,Standings,Work};
    use crate::toy::{Build,FILE,Rows,Toy};
    use super::Range;

    struct Columns(Vec<Range<u64>>);

    impl Frontier<Toy> for Columns {
        type Facts = bool;
        fn open(&self) -> (Range<u64>,bool) { (0..1,false) }
        fn split(&self,_:&Region,_:bool,_:u64) -> (bool,bool) { unreachable!() }
        fn next(&self,r:&Region,entered:&mut bool,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
            if *entered { return Ask::Slots(vec![(0,0,Rows::all(r.rows.clone()))]); }
            *entered = true;
            let spans = self.0.iter().cloned().map(|b| Span::new(FILE.source(),b)).collect::<Vec<_>>();
            Build::new(0,Node::root(b"columns").id(),r.rows.clone())
                .slot(Work::Emit,r.rows.clone(),&[],&spans,|_| unreachable!()).enter()
        }
    }

    fn first_wave(slots: usize, offset: u64) -> Vec<Range<u64>> {
        issue_columns(slots,vec![0..1024,offset..offset+1024])
    }

    fn issue_columns(slots:usize, spans:Vec<Range<u64>>) -> Vec<Range<u64>> {
        issue_on(slots,spans,Arc::new(Link::new(Estimate { latency_ns:30_000_000,bytes_per_s:2_000_000_000 })))
    }

    fn issue_on(slots:usize, spans:Vec<Range<u64>>, link:Arc<Link>) -> Vec<Range<u64>> {
        issue_workers(slots,spans,link,1)
    }

    fn issue_workers(slots:usize, spans:Vec<Range<u64>>, link:Arc<Link>, workers:usize) -> Vec<Range<u64>> {
        let (tx,rx) = mpsc::channel();
        let bank = Arc::new(Mutex::new(Bank::new(1<<30,slots,move |reads:Vec<Read<Toy>>| {
            tx.send(reads).unwrap();
        })));
        let scan = Scan::open(Columns(spans),bank,Config { workers,link,..Config::default() });
        let mut worker = Worker::new(0);
        for _ in 0..2 { assert!(matches!(scan.turn(&mut worker,&||0),Turned::Did)); }
        let reads = rx.try_recv().expect("first wave");
        scan.cancel(crate::seam::Failure::Lost(0..1));
        reads.iter().map(|r|r.span().bytes.clone()).collect()
    }

    #[test]
    fn pin_boundaries_do_not_change_the_cost_of_two_private_runs() {
        let local = || Arc::new(Link::new(Estimate { latency_ns:100_000,bytes_per_s:3_000_000_000 }));
        let spans = vec![0..400_000,400_000..800_000,820_000..820_100,820_100..1_620_000];
        assert_eq!(issue_workers(8,spans.clone(),local(),8),[0..1_620_000]);
        assert_eq!(issue_workers(8,spans.clone(),local(),1),[0..800_000,820_000..1_620_000]);
        let mut full = spans;
        full.extend((4..12).map(|i| i*1_000_000..(i+1)*1_000_000));
        assert_eq!(issue_workers(8,full,local(),8),[0..1_620_000,4_000_000..12_000_000]);
        assert_eq!(issue_workers(8,vec![0..800_000,900_000..1_700_000],local(),8),
            [0..800_000,900_000..1_700_000]);
        let slow = Arc::new(Link::new(Estimate {latency_ns:100_000,bytes_per_s:100_000_000}));
        assert_eq!(issue_workers(8,vec![0..800_000,820_000..1_620_000],slow,8),
            [0..800_000,820_000..1_620_000]);
    }

    #[test]
    fn private_runs_share_one_padding_budget_across_headers() {
        let link = Arc::new(Link::new(Estimate { latency_ns:100_000,bytes_per_s:3_000_000_000 }));
        // Each gap costs 16 KB. Two fit the 37,500 byte share, three do not.
        let spans = (0..4).flat_map(|i| {
            let at = i*416_000;
            [at..at+100,at+100..at+400_000]
        }).collect();
        assert_eq!(issue_workers(8,spans,link,8),[0..1_232_000,1_248_000..1_648_000]);
    }

    #[test]
    fn a_burst_of_footer_completions_cannot_collapse_the_next_wave() {
        let link = Arc::new(Link::new(Estimate { latency_ns:30_000_000,bytes_per_s:2_000_000_000 }));
        for i in 0..3 { link.land(65536,0,0,30_000_000+i*1000); }
        let spans = (0..128).map(|i| i*600_004..i*600_004+600_000).collect::<Vec<_>>();
        assert_eq!(issue_on(64,spans.clone(),link),spans[..64]);
    }

    #[test]
    fn short_link_joins_funded_columns_across_alignment_gaps() {
        let link = Arc::new(Link::new(Estimate { latency_ns:50_000,bytes_per_s:2_000_000_000 }));
        let spans = (0..6).map(|i| i*393448..i*393448+393444).collect::<Vec<_>>();
        assert_eq!(issue_on(128,spans,link),[0..6*393448-4]);
    }

    #[test]
    fn short_link_keeps_a_private_run_together_when_pieces_outnumber_slots() {
        let link = Arc::new(Link::new(Estimate { latency_ns:100_000,bytes_per_s:3_000_000_000 }));
        let spans = (0..16).map(|i| i*393448..i*393448+393444).collect::<Vec<_>>();
        assert_eq!(issue_on(8,spans,link),[0..16*393448-4]);
    }

    #[test]
    fn a_four_byte_gap_costs_less_than_a_second_request_with_spare_slots() {
        assert_eq!(first_wave(128,1028),[0..2052]);
    }

    #[test]
    fn a_padded_request_cannot_take_several_readers_shares() {
        assert_eq!(first_wave(32768,1028),[0..1024,1028..2052]);
    }

    #[test]
    fn an_adjacent_tail_cannot_extend_a_padded_read_past_its_share() {
        let reads = issue_columns(24000,vec![0..1024,1028..2052,2052..3076]);
        assert_eq!(reads,[0..2052,2052..3076]);
    }

    #[test]
    fn padding_must_fit_either_neighbour() {
        assert_eq!(first_wave(1,2049),[0..1024]);
    }

    #[test]
    fn concurrent_ranges_need_no_padding_to_save_a_round() {
        assert_eq!(first_wave(2,2048),[0..1024,2048..3072]);
        assert_eq!(first_wave(1,2048),[0..3072]);
    }

    #[test]
    fn a_burst_rate_cannot_buy_megabytes_between_kilobyte_columns() {
        assert_eq!(first_wave(1,8<<20),[0..1024]);
    }
}
