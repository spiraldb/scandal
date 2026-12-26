use std::panic::{catch_unwind,AssertUnwindSafe};
use std::sync::atomic::Ordering::Relaxed;
use crate::{SleepKey,Config};
use crate::seam::{Failure,Frontier,Kinds,Read};
use crate::stage::{Marks,Role};
use super::{Lease,Live,Scan,State,issue::Issue};

pub struct Worker<S = ()> {
    scratch: S,
    id: usize,
    role: Option<Role>,
}

impl<S: Default> Worker<S> {
    pub fn new(id: usize) -> Self { Self { id, role: None, scratch: S::default() } }
    pub fn role(&self) -> Option<Role> { self.role }
}

pub enum Turned<'a, K: Kinds> {
    Did,
    Reads(Vec<Read<K>>),
    Idle(SleepKey<'a>),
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
    pub fn issue(&mut self, now: u64,n: usize) { self.issue.observe(now,n); }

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
    pub(super) fn needs_work(&self, c: &Config) -> bool {
        // Fresh intervals can supply another worker immediately. A parked
        // interval consumes admission but supplies no decode until enabled.
        let queued = self.ready.len() + self.fresh.len();
        let admitted = self.open.len() + self.closed.len() + self.output.len();
        let gap = self.rates.service.div_ceil(c.workers as u64);
        let decode = Marks::new(queued as u64,c.workers,gap,0,c.move_ns);
        // Finished or parked intervals still count towards the admission
        // cap. Neither feeds a consumer. Fresh work can also feed issue.
        admitted < 2*c.workers && (decode.below_low()
            || self.fresh.is_empty() && self.read_marks(c).below_low() && self.io.missing == 0)
    }

    fn read_marks(&self,c: &Config) -> Marks {
        Marks::new(self.io.flying.len() as u64,c.workers,self.rates.issue.gap,
            c.link.mean_ns(c.workers),c.move_ns)
    }

    pub fn capacity(&self,c: &Config) -> usize {
        let marks = self.read_marks(c);
        let cap = marks.high_ns.div_ceil(self.rates.issue.gap) as usize;
        cap.saturating_sub(self.io.flying.len())
    }

    fn choose(&self,c: &Config,current: Option<Role>,io: bool) -> Option<Role> {
        let used = self.open.len()-self.fresh.len()+self.closed.len()+self.output.len();
        let first = self.fresh.first_key_value().map(|(_,j)| j.region.rows.start);
        let must = self.output.is_empty() && first == Some(self.next) && c.ordered;
        let wave = c.workers*self.packet;
        let explore = first.is_some() && used < 2*wave;
        let cpu = !self.ready.is_empty();
        let issue = io && !self.issuing && self.io.missing != 0 && self.parked.iter().any(|j| j.park.is_some());
        let supply = Marks::new((used-self.closed.len()) as u64,wave,self.rates.explore.gap,c.link.mean_ns(c.workers),c.move_ns);
        let output = Marks::new(self.output.len() as u64,wave,self.rates.host.gap,0,c.move_ns);
        if issue && self.io.flying.is_empty() { return Some(Role::Io); }
        Role::choose(current,[
            (Role::Io,issue.then(|| self.read_marks(c))),
            (Role::Explore,explore.then_some(supply)),
            (Role::Cpu,cpu.then_some(output)),
        ]).or_else(|| {
            if must || explore && self.output.len() < wave && used-self.output.len() < wave {
                Some(Role::Explore)
            }
            else if cpu { Some(Role::Cpu) }
            else if issue { Some(Role::Io) }
            else { None }
        })
    }
}

impl<K: Kinds,F: Frontier<K>> Scan<K,F> {
    /// One exclusive worker identity per concurrent call. The host owns
    /// returned reads immediately and dispatches selected wake permits after
    /// every turn, landing, handover and cancellation.
    pub fn turn(&self, worker: &mut Worker<K::Scratch>, now: &dyn Fn()->u64) -> Turned<'_,K> {
        catch_unwind(AssertUnwindSafe(|| self.work(worker,now))).unwrap_or_else(|_| {
            self.cancel(Failure::Lost(0..0));
            Turned::Done
        })
    }

    fn work(&self, worker: &mut Worker<K::Scratch>, now: &dyn Fn()->u64) -> Turned<'_,K> {
        let start = now();
        let mut io = true;
        loop {
            let mut state = self.gate.enter();
            let State::Live(live) = &mut *state else { return Turned::Done };
            let Some(role) = live.choose(&self.gate.config,worker.role,io) else {
                let key = self.gate.events.register(worker.id);
                if self.gate.events.granted() { io = true; continue; }
                return Turned::Idle(key);
            };
            worker.role = Some(role);
            let mut resumed = vec![];
            let job = match role {
                Role::Io => {
                    let issue = Issue::take(self,live);
                    drop(state);
                    let (reads,retry) = issue.commit(now);
                    if !reads.is_empty() { return Turned::Reads(reads); }
                    io = retry;
                    continue;
                }
                Role::Cpu => {
                    let own = live.ready.iter().rposition(|j| j.last == Some(worker.id));
                    let job = live.ready.swap_remove(own.unwrap_or(live.ready.len()-1));
                    for _ in 1..live.packet {
                        let Some(next) = live.ready.pop() else { break };
                        resumed.push(next);
                    }
                    job
                }
                Role::Explore => live.fresh.pop_first().unwrap().1,
            };
            if job.last.is_some_and(|previous| previous != worker.id) {
                self.gate.migrations.fetch_add(1,Relaxed);
            }
            assert_eq!(live.io.owners & (1 << worker.id),0);
            live.io.owners |= 1 << worker.id;
            let mut lease = Lease::new(self,job,start,live.packet,worker.id,resumed);
            drop(state);
            lease.drive(now, &mut worker.scratch);
            self.gate.recipes.fetch_add(lease.calls,Relaxed);
            return Turned::Did;
        }
    }
}
