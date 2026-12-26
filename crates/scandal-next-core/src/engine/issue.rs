//! Claim the waiting set, sort and join outside the gate, commit only
//! still-missing pieces of the same parked demands. Pins never move.
use crate::{Teller,Who};
use crate::seam::{Failure,Frontier,Kinds,Read,Span};
use super::{Live,Scan,State,lock};
use super::io::Status;

// Only a byte range crosses into issue. A future ahead offer can carry
// a likelihood here without binding a slot or authorizing a recipe.
struct Hole {
    evidence: bool,
    pos: u64,
    park: u64,
    span: Span,
    debt: bool,
}

pub(super) struct Issue<'a,K: Kinds,F: Frontier<K>> {
    scan: &'a Scan<K,F>,
    holes: Vec<Hole>,
    generation: u64,
    armed: bool,
}

impl<K: Kinds,F: Frontier<K>> Drop for Issue<'_,K,F> {
    fn drop(&mut self) {
        if self.armed { self.scan.cancel(Failure::Lost(0..0)); }
    }
}

impl<'a,K: Kinds,F: Frontier<K>> Issue<'a,K,F> {
    fn head(live: &Live<K,F::Facts>, ordered: bool) -> Option<u64> {
        if ordered { live.open.first_key_value().map(|(&start,_)| start) }
        else { live.parked.iter().min_by_key(|j| j.rank).map(|j| j.region.rows.start) }
    }

    pub fn take(scan: &'a Scan<K,F>, live: &mut Live<K,F::Facts>) -> Self {
        let mut holes = vec![];
        let head = Self::head(live,scan.gate.config.ordered);
        for job in &live.parked {
            let Some(park) = job.park else { continue };
            let pos = job.region.rows.start;
            job.demands(|evidence,span| {
                let from = (span.source,span.bytes.start);
                let to = (span.source,span.bytes.end);
                for (&(_,at),e) in live.io.spans.range(from..to) {
                    if matches!(e.status,Status::Missing(_)) {
                        holes.push(Hole { evidence, pos, park, span: Span::new(span.source,at..e.end), debt: Some(pos)==head });
                    }
                }
            });
        }
        live.issuing = true;
        Self { scan, holes, generation: live.next_park, armed: true }
    }

    pub fn commit(mut self, now: &dyn Fn()->u64) -> (Vec<Read<K>>,bool) {
        let gate = &self.scan.gate;
        self.holes.sort_unstable_by_key(|h| (h.span.source,h.span.bytes.start,!h.debt,h.evidence,h.pos));
        self.holes.dedup_by_key(|h| (h.span.source,h.span.bytes.start));
        let mut groups = self.holes.chunk_by(|a,b| a.park == b.park && a.evidence == b.evidence && a.span.source == b.span.source
            && a.span.bytes.end == b.span.bytes.start).collect::<Vec<_>>();
        groups.sort_unstable_by_key(|g| g.iter().map(|h| (!h.debt,h.evidence,h.pos)).min());
        let issued = now();
        let mut reads = vec![];
        let mut state = gate.enter();
        let State::Live(live) = &mut *state else { return (reads,false) };
        live.issuing = false;
        let mut bank = lock(&gate.bank);
        let head = Self::head(live,gate.config.ordered);
        // The bank limits each physical read. The scheduler supplies a wave
        // of worker grants, each of which can need many reads to run.
        let mut capacity = live.capacity(&gate.config);
        let before = live.io.flying.len();
        let mut remaining = self.holes.len();
        'groups: for group in groups {
            let mut left = group;
            while let Some(h) = left.first() {
                let debt = Some(h.pos)==head;
                let contains_head = left.iter().any(|p| Some(p.pos)==head);
                let total = left.last().unwrap().span.bytes.end-h.span.bytes.start;
                let full = capacity == 0 && !live.io.flying.contains_key(&h.park);
                let separate = total as usize > bank.available() || full;
                if !debt && contains_head && separate { left = &left[1..]; continue; }
                if full && !debt { continue 'groups; }
                let key = |h: &Hole| (h.span.source,h.span.bytes.start);
                let mut n = 0;
                let mut len = 0;
                for part in left {
                    if separate && (Some(part.pos)==head) != debt { break; }
                    if !live.parked.iter().any(|j| j.park == Some(part.park) && j.region.rows.start == part.pos) { break; }
                    let Some(e) = live.io.spans.get(&key(part)) else { break };
                    if e.end != part.span.bytes.end || !matches!(e.status,Status::Missing(_)) { break; }
                    let next = len + part.span.len() as usize;
                    if n != 0 && !debt && next > bank.available() { break; }
                    n += 1;
                    len = next;
                }
                if n == 0 { left = &left[1..]; continue; }
                if bank.account(gate.id).fly(len,0,debt,Who(0)).is_err() { break 'groups; }
                let mut file = None;
                for part in &left[..n] {
                    let e = live.io.spans.get_mut(&key(part)).unwrap();
                    if let Status::Missing(name) = std::mem::replace(&mut e.status,Status::Flying(h.park)) {
                        file = Some(name);
                    }
                }
                let span = Span::new(h.span.source,h.span.bytes.start..left[n-1].span.bytes.end);
                live.io.missing -= n;
                remaining -= n;
                live.io.issued += 1;
                let count = live.io.flying.entry(h.park).or_default();
                if *count == 0 { capacity = capacity.saturating_sub(1); }
                *count += 1;
                reads.push(Read::issue(span,file.unwrap(),issued,live.io.issued,self.scan.gate.clone()));
                left = &left[n..];
            }
        }
        // Only a worker holding a private job can add another demand.
        // Once this snapshot drained, leave those jobs to the landing.
        // A shared maker can still append More while its peers are parked.
        if remaining == 0 {
            for job in &mut live.parked {
                if job.park.is_some_and(|g| g <= self.generation) && !job.shared() {
                    job.park = None;
                }
            }
        }
        live.rates.issue(issued,live.io.flying.len()-before);
        if live.io.missing == 0 { bank.account(gate.id).withdraw(&mut vec![]); }
        self.armed = false;
        let grants = bank.grants();
        drop(bank);
        let retry = live.next_park != self.generation;
        drop(state);
        grants.send();
        (reads,retry)
    }
}
