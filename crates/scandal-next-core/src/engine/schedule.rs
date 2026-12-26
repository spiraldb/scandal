use std::panic::{catch_unwind,AssertUnwindSafe};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use crate::Config;
use crate::seam::{Failure,Frontier,Kinds,Read};
use crate::stage::{Marks,Role};
use super::{Gate,Lease,Live,Scan,State,lock};

pub struct Worker<S = ()> {
    scratch: S,
    id: usize,
    role: Option<Role>,
}

impl<S: Default> Worker<S> {
    pub fn new(id: usize) -> Self { Self { id, role: None, scratch: S::default() } }
    pub fn role(&self) -> Option<Role> { self.role }
}

pub enum Turned<K: Kinds> {
    Did,
    Reads(Vec<Read<K>>),
    Idle,
    Done,
}

struct Rate {
    gap: u64,
    last: Option<u64>,
}

impl Rate {
    fn observe(&mut self,now: u64,n: usize) {
        if n == 0 { return; }
        if let Some(t) = self.last.replace(now) && now > t {
            self.gap = (self.gap*7 + (now-t).div_ceil(n as u64)).div_ceil(8);
        }
    }
}

pub(super) struct Rates {
    service: u64,
    explore: Rate,
    issue: Rate,
    host: Rate,
}

impl Rates {
    pub fn new(c: &Config) -> Self {
        let service = c.batch_ns.max(1);
        let rate = || Rate { gap: service.div_ceil(c.workers as u64), last: None };
        Self { service, explore: rate(), issue: rate(), host: rate() }
    }
    pub fn take(&mut self, now: u64,n: usize) { self.host.observe(now,n); }
    pub fn landed(&mut self, now: u64,n: usize) { self.issue.observe(now,n); }

    pub fn sample(&mut self,start: u64,now: u64,closed: usize,parked: usize) {
        self.explore.observe(now,closed+parked);
        if closed != 0 && now > start {
            self.service = (7*self.service + (now-start).div_ceil(closed as u64)).div_ceil(8);
        }
    }
    pub fn cover(&self,n: usize,workers: usize) -> u64 {
        self.service.div_ceil(workers as u64).saturating_mul(n as u64)
    }
}

impl<K: Kinds,T> Live<K,T> {
    fn read_marks(&self,c: &Config,price: u64) -> Marks {
        Marks::new(self.io.flying.len() as u64,c.workers*self.packet,self.rates.issue.gap,
            c.link.mean_ns(c.workers),price)
    }

    pub fn read_limit(&self,c: &Config,price: u64) -> usize {
        self.read_marks(c,price).high_ns.div_ceil(self.rates.issue.gap) as usize
    }

    // A late More may inherit a failure only before its last user
    // closes. While a failure is visible, keep the frontier decision
    // and its commit in one lease relative to other frontier calls.
    fn turns(&self,c: &Config,price: u64) -> (usize,usize) {
        let ready = self.ready.len().div_ceil(self.packet);
        if self.io.failed_bytes == 0 { return (self.room(c,price),ready); }
        if self.io.owners != 0 { return (0,0); }
        if ready != 0 { (0,1) } else { (self.room(c,price).min(1),0) }
    }

    fn room(&self,c: &Config,price: u64) -> usize {
        let wave = c.workers*self.packet;
        let used = self.open.len()-self.fresh.len()+self.closed.len()+self.output.len();
        let supply = Marks::new(used as u64,wave,self.rates.explore.gap,c.link.mean_ns(c.workers),price);
        let cap = (supply.high_ns.div_ceil(self.rates.explore.gap) as usize).min(2*wave);
        let cap = if self.output.len() < wave { cap.max(wave+self.output.len()) } else { cap };
        let first = self.fresh.first_key_value().map(|(&(_,row),_)| row);
        let must = self.output.is_empty() && c.ordered && first == Some(self.next);
        cap.saturating_sub(used).max(usize::from(must)).min(self.fresh.len())
    }
}

impl<K: Kinds,T: Send + 'static> Gate<K,T> {
    pub fn move_ns(&self) -> u64 { self.move_ns.load(Relaxed) }

    // One turn drains an issue wave. CPU packets are claimed one region
    // at a time, so a running recipe cannot hide work from a peer.
    pub fn exit(self: &Arc<Self>,live: &mut Live<K,T>,sleep: Option<usize>) -> Turned<K> {
        if !live.output.is_empty() { self.host.store(1,Relaxed); }
        if sleep.is_none() && live.idle == 0 && self.config.workers == 1 { return Turned::Did; }
        let price = self.move_ns();
        let io = !live.parked.is_empty() &&
            self.offer(live,&mut lock(&self.bank),live.read_limit(&self.config,price)).is_some();
        let (fresh,ready) = live.turns(&self.config,price);
        let turns = fresh + ready + usize::from(io);
        let busy = live.io.owners.count_ones() as usize + turns;
        // Parked regions do not supply turns yet, but once a wave is
        // open a read completion can feed each worker without a cut.
        self.covered.store(live.open.len() >= self.config.workers,Relaxed);
        self.pressure.store(self.config.workers.saturating_sub(busy) as u64,Relaxed);
        // A different worker may already be on the way for this turn.
        // Account for it until it actually reenters, even after the host
        // has taken its permit. Never reserve a read or a job for it.
        let mut selected = 0;
        for _ in live.notified.count_ones() as usize..turns {
            if live.idle == 0 { break; }
            let preferred = live.issuer.map_or(0,|id| 1u64 << id);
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
        if let Some(id) = sleep {
            if turns > live.notified.count_ones() as usize { return Turned::Did; }
            live.idle |= 1 << id;
            return Turned::Idle;
        }
        Turned::Did
    }

    fn dispatch(self: &Arc<Self>,live: &mut Live<K,T>,w: &mut Worker<impl Default>,now: u64)
        -> Result<Box<super::Job<K,T>>,Turned<K>>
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
            let (fresh,ready) = live.turns(c,price);
            let jobs = ready + fresh;
            let supplied = issuer == bit && jobs <= peers.count_ones() as usize;
            let explore = !supplied && fresh != 0;
            let cpu = !supplied && ready != 0;
            let wave = c.workers*live.packet;
            let used = live.open.len()-live.fresh.len()+live.closed.len()+live.output.len();
            let current = if io && live.issuer.is_none() { Some(Role::Io) } else { w.role };
            let role = Role::choose(current,[
                (Role::Io,io.then(|| live.read_marks(c,price))),
                (Role::Cpu,cpu.then(|| Marks::new(live.output.len() as u64,wave,live.rates.host.gap,0,price))),
                (Role::Explore,explore.then(|| Marks::new(used as u64,wave,live.rates.explore.gap,c.link.mean_ns(c.workers),price))),
            ]).or_else(|| {
                if cpu { Some(Role::Cpu) } else if explore { Some(Role::Explore) }
                else if io { Some(Role::Io) } else { None }
            });
            let result = match role {
                Some(Role::Io) => {
                    let reads = self.issue(live,now);
                    if reads.is_empty() { io = false; continue; }
                    live.issuer = Some(w.id);
                    Err(Turned::Reads(reads))
                }
                Some(Role::Cpu) => Ok(live.ready.pop_first().unwrap().1),
                Some(Role::Explore) => Ok(live.fresh.pop_first().unwrap().1),
                None => return Err(self.exit(live,Some(w.id))),
            };
            if result.is_ok() {
                assert_eq!(live.io.owners & bit,0);
                live.io.owners |= bit;
            }
            w.role = role;
            self.exit(live,None);
            return result;
        }
    }
}

impl<K: Kinds,F: Frontier<K>> Scan<K,F> {
    /// Drive every worker selected by take_wakes. The host retains a
    /// permit racing with park and starts every read returned by completion.
    pub fn turn(&self, worker: &mut Worker<K::Scratch>, now: &dyn Fn()->u64) -> Turned<K> {
        self.turn_with_cpu(worker,now,now)
    }

    /// Price recipes with a host thread CPU clock, keeping elapsed time for the queues.
    pub fn turn_with_cpu(&self, worker: &mut Worker<K::Scratch>, now: &dyn Fn()->u64, cpu: &dyn Fn()->u64) -> Turned<K> {
        catch_unwind(AssertUnwindSafe(|| self.work(worker,now,cpu))).unwrap_or_else(|_| {
            self.cancel(Failure::Lost(0..0));
            Turned::Done
        })
    }

    fn work(&self, worker: &mut Worker<K::Scratch>, now: &dyn Fn()->u64, cpu: &dyn Fn()->u64) -> Turned<K> {
        let start = now();
        let previous = worker.role;
        let mut state = self.gate.enter();
        let State::Live(live) = &mut *state else { return Turned::Done };
        let result = self.gate.dispatch(live,worker,start);
        let packet = live.packet;
        drop(state);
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
        let mut lease = Lease::new(self,job,start,packet,worker.id);
        lease.drive(now,cpu,&mut worker.scratch);
        self.gate.recipes.fetch_add(lease.calls,Relaxed);
        Turned::Did
    }
}
