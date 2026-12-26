use std::panic::{catch_unwind,AssertUnwindSafe};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use crate::{Bank,Budget,Config};
use crate::seam::{Failure,Frontier,Kinds,Read};
use crate::stage::{Marks,Role};
#[cfg(all(test,not(loom)))]
use super::Enqueue;
use super::{Gate,Lease,Live,Scan,State,lock};

// Acquire lazily so an empty poll can register without touching the
// device. Issue, admission and the final wake decision use one sample.
pub(super) struct Available {
    pub bytes: usize,
    pub slots: usize,
    pub free: usize,
}

pub(super) struct Exchange<'a,K:Kinds> {
    budget: &'a Budget<K>,
    link: Option<crate::Estimate>,
    #[cfg(feature="counts")]
    report: Option<(&'a (dyn Fn(super::timeline::Wait)+Send+Sync),super::timeline::Wait)>,
    sample: Option<(super::GateGuard<'a,Bank<K>>,Available)>,
}

impl<'a,K:Kinds> Exchange<'a,K> {
    pub fn new(budget:&'a Budget<K>) -> Self { Self { budget,link:None,sample:None,#[cfg(feature="counts")] report:None } }

    pub fn estimate(&mut self,c:&Config) -> crate::Estimate {
        *self.link.get_or_insert_with(|| c.link.estimate())
    }

    pub fn sample(&mut self) -> (&mut Bank<K>,&mut Available) {
        let (bank,available) = self.sample.get_or_insert_with(|| {
            let bank = lock(self.budget);
            let available = Available { bytes:bank.available(), slots:bank.slots(), free:bank.slots()-bank.taken() };
            (bank,available)
        });
        (bank,available)
    }
}

#[cfg(feature="counts")]
impl<K:Kinds> Drop for Exchange<'_,K> {
    fn drop(&mut self) {
        drop(self.sample.take());
        if let Some((observe,wait)) = self.report.take() { observe(wait); }
    }
}

pub struct Worker<S = ()> {
    scratch: S,
    id: usize,
    role: Option<Role>,
}

impl<S: Default> Worker<S> {
    pub fn new(id: usize) -> Self { Self { id, role: None, scratch: S::default() } }
    pub fn role(&self) -> Option<Role> { self.role }
}

pub enum Turned {
    Did,
    Idle,
    Done,
}

fn denied(reason:&'static str) -> usize {
    #[cfg(feature="counts")]
    super::timeline::denied(reason);
    let _ = reason;
    0
}

struct Rate {
    gap: u64,
    last: Option<u64>,
}

impl Rate {
    fn observe(&mut self,now: u64,n: usize) {
        if n == 0 { return; }
        // Concurrent pollers may reach the gate in reverse timestamp order.
        if let Some(t) = self.last {
            if now <= t { return; }
            self.gap = (self.gap*7 + (now-t).div_ceil(n as u64)).div_ceil(8);
        }
        self.last = Some(now);
    }
}

pub(super) struct Rates {
    service: u64,
    measured: bool,
    pub weight: usize,
    issue: Rate,
    host: Rate,
}

impl Rates {
    pub fn new(c: &Config) -> Self {
        let service = c.batch_ns.max(1);
        let rate = || Rate { gap: service.div_ceil(c.workers as u64), last: None };
        Self { service, measured: false, weight:0, issue: rate(), host: rate() }
    }
    // The reader pays at most a flight per request. Overlapping
    // completions reduce its marginal time to their observed spacing.
    pub fn request_ns(&self, mean_ns:u64) -> u64 {
        self.issue.gap.min(mean_ns)
    }

    // Ready work can hide the wait for delivery. The reader still pays
    // for the extra request. Charge the larger of the overlapping costs.
    fn read_price(&self, latency:u64, mean:u64, ready:usize, workers:usize) -> u64 {
        latency.saturating_sub(self.cover(ready,workers)).max(self.request_ns(mean))
    }

    pub fn take(&mut self, now: u64,n: usize) { self.host.observe(now,n); }
    pub fn landed(&mut self, now: u64,n: usize) { self.issue.observe(now,n); }

    pub fn sample(&mut self,start: u64,now: u64,closed: usize,parked: usize) {
        if closed+parked == 0 || now <= start { return; }
        let ns = (now-start).div_ceil((closed+parked) as u64);
        self.service = if self.measured { (7*self.service + ns).div_ceil(8) } else { ns };
        self.measured = true;
    }
    pub fn cover(&self,n: usize,workers: usize) -> u64 {
        self.service.div_ceil(workers as u64).saturating_mul(n as u64)
    }
}

impl<K: Kinds,T> Live<K,T> {
    fn read_marks(&self,c: &Config,price: u64) -> Marks {
        Marks::new(self.io.flying.len() as u64,0,self.rates.issue.gap,c.link.mean_ns(1),price)
    }

    // Running turns already drew grants. Bound their combined forecast
    // by total memory, and only the unclaimed work by remaining credit.
    fn full(&self,waiting:usize,exchange:&mut Exchange<'_,K>) -> bool {
        let running = self.io.owners.count_ones() as usize;
        let weight = self.rates.weight;
        if weight == 0 || running + waiting == 0 { return false; }
        let (bank,available) = exchange.sample();
        (running + waiting).saturating_mul(weight) >= bank.memory()
            || waiting.saturating_mul(weight) >= available.bytes
    }

    fn turns(&self,c: &Config,exchange: &mut Exchange<'_,K>) -> (usize,usize) {
        #[cfg(feature="counts")]
        super::timeline::denied("");
        if self.open.is_empty() { return (0,0); }
        if self.full(0,exchange) {
            let head = |q: &super::Regions<_>| usize::from(c.ordered &&
                q.last().is_some_and(|(p,_)| p.1 == self.next));
            denied("credit");
            return (head(&self.fresh),head(&self.ready));
        }
        if (!self.closed.is_empty() || self.output.iter().any(|c| c.charge.is_some()))
            && exchange.sample().1.bytes == 0 {
            // Wait for a handoff that can release credit. A shared charge
            // may still need its sibling to close, just as an ordered gap
            // needs its head. Let that region run before growing the tail.
            let mut pinned = !self.closed.is_empty();
            for charge in self.output.iter().filter_map(|o| o.charge.as_ref()) {
                if Arc::strong_count(charge) == 1 { return (denied("handoff"),0); }
                pinned = true;
            }
            if pinned && let Some((&head,_)) = self.open.first_key_value() {
                let first = |q: &super::Regions<_>| usize::from(q.last().is_some_and(|(p,_)| *p == head));
                denied("credit");
                return (first(&self.fresh),first(&self.ready));
            }
        }
        // A lone worker has only one region of slack. A later result
        // could spend it before the ordered head lands, with no way to
        // hand that result off. Keep issuing, but decode in order.
        let ready = if c.ordered && c.workers == 1 {
            usize::from(self.ready.last().is_some_and(|(pos,_)| pos.1 == self.next))
        } else { self.ready.len().div_ceil(self.packet) };
        (self.room(c,exchange),ready)
    }

    // Flight duration includes queueing and transfer. For a new span
    // use at least the fitted latency and its own time on the wire.
    fn refill(&self,c: &Config,exchange:&mut Exchange<'_,K>) -> u64 {
        let mean = c.link.mean_ns(1);
        let Some((_,span,_)) = self.parked.last().and_then(|(_,park)| park.reads.last()) else { return mean };
        let link = exchange.estimate(c);
        if link.bytes_per_s == 0 { return mean }
        let transfer = (span.len() as f64 * 1e9 / link.bytes_per_s as f64) as u64;
        mean.max(link.latency_ns.saturating_add(transfer))
    }

    fn room(&self,c: &Config,exchange: &mut Exchange<'_,K>) -> usize {
        let Some((first,_)) = self.fresh.last() else { return 0 };
        // A stopped host must still release the preceding output. A
        // missing prefix itself never waits for a later region.
        if self.rates.host.gap.saturating_mul(self.output.len() as u64) >= self.rates.service { return denied("host") }
        // An unvisited region can share an existing charge. Stop at
        // the first unmet demand for additional memory, except for
        // the head which can always borrow.
        if self.open.first_key_value().is_some_and(|(p,_)| p == first) { return self.fresh.len() }
        // A ranked output can invalidate every later read. Leave a wave
        // for the workers, then let a completion refresh the bound. The
        // head above remains free to borrow even with no device credit.
        if self.bound_sensitive && (!self.io.flying.is_empty() || !self.ready.is_empty())
            // Count the turns already granted as well as queued
            // payloads. A queued structure read cannot tighten a bound.
            && self.io.owners.count_ones() as usize + self.output.len() + self.blocked.iter().chain(&self.parked).map(|(_,park)| park.payload)
                .chain(self.ready.iter().map(|(_,job)| job.awaiting_payload())).filter(|&payload| payload).take(c.workers).count() >= c.workers {
            return denied("bound")
        }
        // A region sharing a flight adds a future CPU turn but no device
        // work. Count the excess subscribers even while slots are free.
        // A wait without a flight may need a producer in the fresh suffix.
        let waiting = self.blocked.len().saturating_sub(self.io.flying.len());
        let shared = if self.io.flying.is_empty() { 0 } else { waiting };
        let pending = self.ready.len() + shared;
        if pending != 0 {
            let covered = if self.rates.measured {
                self.rates.cover(pending,c.workers) >= self.refill(c,exchange)
            } else {
                // Before the first decode, allow a refill wave for the device too.
                pending >= c.workers.max(exchange.sample().1.slots)
            };
            if covered { return denied("cover") }
        }
        // An issued region is a future decode. Leave room for those
        // values before spending the same credit on more input. Never
        // wait for an estimate when no delivery or ready work can pay it.
        let stock = self.ready.len() + self.parked.len() + self.blocked.len();
        if (!self.ready.is_empty() || !self.parked.is_empty() || !self.io.flying.is_empty())
            && self.full(stock,exchange) {
            return denied("credit")
        }
        // Pending grants consume memory even when they share a flight.
        // Count the waiting jobs beyond those with their own device
        // reservations, leaving the front request free to make progress.
        if waiting != 0 || !self.parked.is_empty() {
            let (_,available) = exchange.sample();
            let queued = self.parked.len().saturating_sub(usize::from(available.free != 0));
            // A full device needs a refill queue, not every future
            // region. Count only unsent cursors here. Until landings
            // give a drain rate, allow one replacement per slot.
            // Keep a worker wave for independent work even when one
            // partially issued region would fill the device by itself.
            if available.free == 0 && queued >= c.workers {
                let flight = c.link.mean_ns(1);
                if queued >= available.slots || (flight != 0 && self.rates.issue.last.is_some()
                    && self.rates.issue.gap.saturating_mul(queued as u64) >= flight) {
                    return denied("refill")
                }
            }
            if (waiting+queued)*super::Job::<K,T>::QUEUED_BYTES > available.bytes { return denied("credit") }
            if let Some((super::issue::Class::Required,span,_)) = self.parked.last().and_then(|(_,park)| park.reads.last())
                && span.len() > available.bytes as u64 { return denied("credit") }
        }
        self.fresh.len()
    }
}

impl<K: Kinds,T: Send + 'static> Gate<K,T> {
    pub fn grant(&self, weight:usize, memory:usize, free:usize) -> super::Grant<'_> {
        // A small output says little about the next step's intermediates.
        // Keep the cold estimate as a floor, subject to share and credit.
        let estimate = weight.max(64*1024);
        super::Grant::new(&self.balance,estimate.min(memory/self.config.workers).min(free),#[cfg(feature="counts")] Some(&self.peak))
    }

    pub fn move_ns(&self) -> u64 { self.move_ns.load(Relaxed) }

    // One turn drains an issue wave. CPU packets are claimed one region
    // at a time, so a running recipe cannot hide work from a peer.
    pub fn exit(self: &Arc<Self>,live: &mut Live<K,T>,sleep: Option<usize>) -> Turned {
        self.finish(live,sleep,&mut Exchange::new(&self.bank))
    }

    pub fn finish<'a>(self:&'a Arc<Self>, live:&mut Live<K,T>, sleep:Option<usize>, exchange:&mut Exchange<'a,K>) -> Turned {
        if !live.output.is_empty() { self.host.store(1,Relaxed); }
        if sleep.is_none() && live.idle == 0 && self.config.workers == 1 { return Turned::Did; }
        let io = !live.parked.is_empty() &&
            self.offer(live,exchange).is_some();
        let (fresh,ready) = live.turns(&self.config,exchange);
        let turns = fresh + ready + usize::from(io);
        let busy = live.io.owners.count_ones() as usize + turns;
        self.pressure.store(self.config.workers.saturating_sub(busy) as u64,Relaxed);
        // A different worker may already be on the way for this turn.
        // Account for it until it actually reenters, even after the host
        // has taken its permit. Never reserve a read or a job for it.
        let preferred = live.issuer.map_or(0,|id| 1u64 << id);
        let mut selected = 0;
        for _ in live.notified.count_ones() as usize..turns {
            if live.idle == 0 { break; }
            let mask = if io && selected == 0 && live.idle & preferred != 0 { preferred }
                else if live.idle & !preferred != 0 { live.idle & !preferred } else { live.idle };
            let bit = mask & mask.wrapping_neg();
            live.idle &= !bit;
            selected |= bit;
        }
        if selected != 0 {
            live.notified |= selected;
            self.selected.fetch_or(selected,Relaxed);
        }
        #[cfg(feature="counts")]
        if let Some(record) = self.observer.as_deref() {
            exchange.report = Some((record,self.snapshot(live,turns,io,exchange.sample().0)));
        }
        if let Some(id) = sleep {
            if turns > live.notified.count_ones() as usize { return Turned::Did; }
            live.idle |= 1 << id;
            return Turned::Idle;
        }
        Turned::Did
    }

    fn dispatch<'a>(self: &'a Arc<Self>,live: &mut Live<K,T>,w: &mut Worker<impl Default>,now: u64,reads: &mut Vec<Read<K>>,exchange:&mut Exchange<'a,K>)
        -> Result<Box<super::Job<K,T>>,Turned>
    {
        let bit = 1u64 << w.id;
        live.idle &= !bit;
        live.notified &= !bit;
        let c = &self.config;
        let price = self.move_ns();
        let peers = live.notified | live.idle;
        let issuer = live.issuer.map_or(0,|id| 1u64 << id);
        let mut io = !live.parked.is_empty() && peers & issuer == 0;
        loop {
            let (fresh,ready) = live.turns(c,exchange);
            let jobs = ready + fresh;
            let supplied = issuer == bit && jobs <= live.notified.count_ones() as usize;
            let explore = !supplied && fresh != 0;
            let cpu = !supplied && ready != 0;
            let service = live.rates.service;
            let current = if io && (live.issuer.is_none() || bit == issuer) { Some(Role::Io) } else { w.role };
            let role = if io && current == Some(Role::Io) { Some(Role::Io) } else { Role::choose(current,[
                (Role::Io,io.then(|| live.read_marks(c,price))),
                (Role::Cpu,cpu.then(|| Marks::new(live.output.len() as u64,0,live.rates.host.gap,service,price))),
                (Role::Explore,explore.then(|| Marks::new(live.ready.len() as u64,0,service.div_ceil(c.workers as u64),c.link.mean_ns(1).max(service),price))),
            ]) }.or_else(|| {
                if io { Some(Role::Io) } else if cpu { Some(Role::Cpu) }
                else if explore { Some(Role::Explore) } else { None }
            });
            let result = match role {
                Some(Role::Io) => {
                    #[cfg(feature="counts")]
                    super::timeline::mark("issue");
                    *reads = self.issue(live,now,exchange);
                    if reads.is_empty() { io = false; continue; }
                    live.issuer = Some(w.id);
                    Err(Turned::Did)
                }
                Some(Role::Cpu) => Ok(live.ready.pop().unwrap().1),
                Some(Role::Explore) => Ok(live.fresh.pop().unwrap().1),
                None => return Err(self.finish(live,Some(w.id),exchange)),
            };
            if result.is_ok() {
                assert_eq!(live.io.owners & bit,0);
                live.io.owners |= bit;
            }
            w.role = role;
            if result.is_err() { self.finish(live,None,exchange); }
            return result;
        }
    }
}

impl<K: Kinds,F: Frontier<K>> Scan<K,F> {
    /// Drive every worker selected by take_wakes. The host retains a
    /// permit racing with park. The bank submits reads outside both locks.
    pub fn turn(&self, worker: &mut Worker<K::Scratch>, now: &dyn Fn()->u64) -> Turned {
        self.turn_with_cpu(worker,now,now)
    }

    /// Price recipes with a host thread CPU clock, keeping elapsed time for the queues.
    pub fn turn_with_cpu(&self, worker: &mut Worker<K::Scratch>, now: &dyn Fn()->u64, cpu: &dyn Fn()->u64) -> Turned {
        catch_unwind(AssertUnwindSafe(|| self.work(worker,now,cpu))).unwrap_or_else(|_| {
            self.cancel(Failure::Lost(0..0));
            Turned::Done
        })
    }

    fn work(&self, worker: &mut Worker<K::Scratch>, now: &dyn Fn()->u64, cpu: &dyn Fn()->u64) -> Turned {
        #[cfg(feature="counts")]
        super::timeline::mark("dispatch");
        let start = now();
        let previous = worker.role;
        let mut reads = vec![];
        // Fit the rolling window before taking the gate. Dispatch,
        // issue and this lease all use the same price.
        let mut exchange = Exchange::new(&self.gate.bank);
        let mut link = exchange.estimate(&self.gate.config);
        let mean = self.gate.config.link.mean_ns(1);
        let mut state = self.gate.enter();
        let State::Live(live) = &mut *state else { return Turned::Done };
        let result = self.gate.dispatch(live,worker,start,&mut reads,&mut exchange);
        let packet = live.packet;
        let prices = result.as_ref().ok().map(|_| {
            if link.bytes_per_s == 0 { link.bytes_per_s = 3_000_000_000; }
            let workers = self.gate.config.workers;
            let flight = link.round_trip_bytes();
            link.latency_ns = live.rates.read_price(link.latency_ns,mean,live.ready.len(),workers);
            let (bank,free) = exchange.sample();
            let share = bank.memory()/workers;
            let grant = self.gate.grant(live.rates.weight,bank.memory(),free.bytes);
            free.bytes -= grant.reserved;
            self.gate.finish(live,None,&mut exchange);
            (link,flight,share,grant)
        });
        drop(exchange);
        let prices = prices.map(|(link,flight,share,grant)|
            (super::region::Snapshot { link,flight,share,paid:live.io.spans.publish() },grant));
        drop(state);
        Bank::submit(&self.gate.bank,reads);
        if previous.is_some() && previous != worker.role {
            let sample = now().saturating_sub(start);
            if sample > 0 {
                let old = self.move_ns();
                self.gate.move_ns.store(if old == 0 { sample } else { (7*old+sample).div_ceil(8) },Relaxed);
            }
        }
        let job = match result { Ok(job) => job, Err(turn) => return turn };
        if job.last.is_some_and(|previous| previous != worker.id) {
            self.gate.migrations.fetch_add(1,Relaxed);
        }
        let (prices,grant) = prices.unwrap();
        let mut lease = Lease::new(self,job,start,packet,worker.id,prices,grant);
        #[cfg(feature="counts")]
        super::timeline::mark(if worker.role == Some(Role::Explore) { "explore" } else { "resume" });
        lease.drive(now,cpu,&mut worker.scratch);
        self.gate.recipes.fetch_add(lease.calls,Relaxed);
        Turned::Did
    }
}

#[cfg(all(test,not(loom)))]
mod tests {
    use super::*;
    use crate::toy::{Build,FILE,Rows,Toy};
    use crate::{Estimate,Link};
    use crate::seam::Span;
    use crate::seam::{Ask,Made,Node,Region,Selection,Standings,Step,Value,Work};
    use std::ops::Range;
    use std::sync::Mutex;

    struct Stream;
    impl Frontier<Toy> for Stream {
        type Facts = u8;
        fn open(&self) -> (Range<u64>,u8) { (0..4,0) }
        fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { (0,0) }
        fn next(&self,r:&Region,f:&mut u8,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
            if r.rows.end-r.rows.start > 1 { return Ask::Cut(r.rows.start+1); }
            *f += 1;
            match *f {
                1 => Build::new(0,Node::root(b"stream").id(),r.rows.clone())
                    .slot(Work::Emit,r.rows.clone(),&[],&[],|_| Ok(Step::Ready(Value::new(()),1))).enter(),
                2 => Ask::Slots(vec![(0,0,Rows::all(r.rows.clone()))]),
                _ => Ask::Close(Rows::all(r.rows.clone()),Some((0,0))),
            }
        }
    }

    #[test]
    fn single_takes_sample_the_same_interval_as_drain() {
        let bank = Arc::new(Mutex::new(Bank::new(16,1,|_| unreachable!())));
        let scan = Scan::open(Stream,bank,Config::default());
        let mut worker = Worker::new(0);
        // Another poller took its timestamp earlier but reached the gate last.
        for now in [0,10_000_000,1] {
            assert!(matches!(scan.turn(&mut worker,&|| now),Turned::Did));
            assert!(scan.next(now).is_ready());
        }
        let state = scan.gate.enter();
        let State::Live(live) = &*state else { panic!() };
        assert_eq!(live.rates.host.gap,2_125_000);
        assert_eq!(live.rates.host.last,Some(10_000_000));
    }

    #[test]
    fn overlapping_deliveries_keep_a_request_price_under_cover() {
        let mut rates = Rates::new(&Config { workers:4, batch_ns:40_000, ..Default::default() });
        rates.landed(10_000,1);
        rates.landed(22_000,3);
        // A long flight is exposed on an empty queue. Four ready jobs
        // hide it, leaving only the smoothed completion spacing.
        assert_eq!(rates.read_price(30_000,35_000,0,4),30_000);
        assert_eq!(rates.read_price(30_000,35_000,4,4),9_250);
        assert_eq!(rates.read_price(0,1_500,4,4),1_500);
    }

    #[test]
    fn service_includes_decodes_that_ask_for_more() {
        let mut rates = Rates::new(&Config::default());
        rates.sample(0,4_000,0,1);
        assert_eq!(rates.cover(8,8),4_000);
        rates.sample(0,1_000_000,0,0);
        assert_eq!(rates.cover(8,8),4_000);
    }

    #[test]
    fn ready_service_must_cover_the_link_before_exploration_stops() {
        let bank = Arc::new(Mutex::new(Bank::new(1<<20,128,|_| unreachable!())));
        let scan = Scan::open(Stream,bank,Config { ordered:false, workers:8,..Config::default() });
        let mut state = scan.gate.enter();
        let State::Live(live) = &mut *state else { panic!() };
        // The last eight replies were one kilobyte each and took 1 ms.
        for i in 1..=8 {
            scan.gate.config.link.land(1000,(i-1)*1_000_000,(i-1)*1_000_000,i*1_000_000);
        }
        let c = &scan.gate.config;
        live.open.clear();
        live.fresh.pop();
        live.insert(super::super::Job::new(8..9,0));
        for i in 0..8 {
            let job = Box::new(super::super::Job::new(i..i+1,0));
            live.open.insert(job.pos(),i+1);
            live.ready.enqueue(job.pos(),job);
        }
        live.rates.sample(0,1_000_000,1,0);
        let room = || live.turns(c,&mut Exchange::new(&scan.gate.bank)).0;
        assert_eq!(room(),0,"ready work already covers the next landing");
        for i in 0..8 {
            c.link.land(1000,10_000_000+i*2_000_000,10_000_000+i*2_000_000,12_000_000+i*2_000_000);
        }
        assert_eq!(room(),1,"slower deliveries require more work");

        // Same startup latency, different time on the wire for the
        // first unsent span. Neither link has delivered a sample yet.
        let job = Box::new(super::super::Job::new(9..10,0));
        live.open.insert(job.pos(),10);
        live.parked.enqueue(job.pos(),super::super::Park::required(job,Span::new(FILE.source(),0..2000)));
        let supply = |bytes_per_s| {
            let link = Arc::new(Link::new(Estimate { latency_ns:100_000,bytes_per_s }));
            let cold = Config { link,workers:8,ordered:false,..Config::default() };
            live.turns(&cold,&mut Exchange::new(&scan.gate.bank)).0
        };
        assert_eq!(supply(10_000_000),0);
        assert_eq!(supply(1_000_000),1);
    }
}

#[cfg(all(test,not(loom)))]
#[path = "admission_tests.rs"]
mod admission_tests;

impl<S> Worker<S> {
    pub(crate) fn bound(id:usize, scratch:S) -> Self { Self { id, scratch, role:None } }
    pub(crate) fn binding(&mut self) -> (usize,&S) { (self.id,&self.scratch) }
}
