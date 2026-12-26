use super::*;

pub struct Config {
    pub workers: usize,
    pub ordered: bool,
    pub move_ns: u64,
    pub batch_ns: u64,
    pub link: Arc<Link>,
}

impl Default for Config {
    fn default() -> Self {
        Self { workers: 1,ordered: true,move_ns: 0,batch_ns: 1_000_000,link: Arc::default() }
    }
}

#[derive(Debug)]
pub enum Turned<'a> { Did, Idle(SleepKey<'a>), Done }

pub struct Worker { id: usize, current: Option<Role> }

impl Worker {
    pub fn new(id: usize) -> Self { Self { id,current: None } }
    pub fn role(&self) -> Option<Role> { self.current }
}

impl<K: Kinds,F: Frontier<K>> Scan<K,F> {
    fn room(&self) -> usize { (1_000_000/self.config.batch_ns.max(1)).max(1) as usize }

    fn choose(&self,w: &Worker,exact: bool) -> Option<Role> {
        let c = &self.config;
        let sample = self.cpu.sample();
        let gap = sample.gap_ns(c.workers);
        let marks = |n| Marks::new(n,c.workers,gap,0,c.move_ns);
        let cpu = if exact { self.cpu.len() as u64 } else { sample.stock() };
        let replies = if exact { self.replies.len() as u64 } else { self.replies.sample().stock() };
        let reads = if exact { self.requests.len() as u64 } else { self.requests.sample().stock() };
        let landed = if exact { self.landed.len() as u64 } else { self.landed.sample().stock() };
        let flying = self.flights.strong_count().saturating_sub(1) as u64;
        let feed = |n| Marks::new(n,c.workers,gap,c.link.mean_ns(c.workers),c.move_ns);
        let issue = feed(cpu+replies);
        let ready = self.output.ready().div_ceil(self.room()) as u64;
        let retry = self.events.retry();
        let view = View {
            explore: (self.output.waiting()>0).then(|| feed(reads+replies+cpu+flying)),
            io: if landed>0 { Some(marks(0)) }
                else if retry && (self.replies.unfinished() || self.cpu.unfinished()) { None }
                else if retry || self.releases.sample().stock()>0 { Some(marks(0)) }
                else { (reads>0).then_some(issue) },
            landing: (replies>0).then(|| marks(cpu)),
            cpu: (cpu>0).then(|| marks(ready)),
            deliverable: ready>0,
        };
        view.next(w.current).run
    }

    /// The host supplies a monotone clock, submits without blocking, and
    /// retains wake permits across registration and park.
    pub fn turn(&self,w: &mut Worker,now: &dyn Fn() -> u64,dev: &mut dyn Device) -> Turned<'_> {
        let mut key = None;
        loop {
            if self.ended() { return Turned::Done; }
            if let Some(role) = self.choose(w,key.is_some()) {
                drop(key.take());
                let start = now();
                if self.work(role,w.id,now,dev) {
                    if role == Role::Cpu { self.cpu.finish(w.id,now().saturating_sub(start)); }
                    if role == Role::Landing { self.replies.finish(w.id,0); }
                    w.current = Some(role);
                    return Turned::Did;
                }
            } else if let Some(k) = key.take() {
                w.current = None;
                return Turned::Idle(k);
            }
            key = Some(self.events.register(w.id));
        }
    }

    fn work(&self,role: Role,id: usize,now: &dyn Fn() -> u64,dev: &mut dyn Device) -> bool {
        if role == Role::Io { return self.issue(id,now,dev); }
        let mut p = Packet {
            scan: self,output: self.output.packet(),ready: vec![],finished: vec![],requests: vec![],
            now,recipes: Default::default(),
        };
        match role {
            Role::Explore => {
                if !p.output.exchange(vec![],self.room()) { return false; }
                let mut tasks = Default::default();
                p.output.start(&mut tasks);
                if tasks.is_empty() { return false; }
                for job in tasks { job.task.drive(&self.frontier,&mut p); }
            }
            Role::Landing => {
                let Some(packet) = self.replies.pop(id) else { return false };
                for (w,result) in packet { w.target.unwrap().land(result,&mut p); }
                if !p.ready.is_empty() { crate::shared_write(); self.wakes.fetch_add(p.ready.len() as u64,Relaxed); }
            }
            Role::Cpu => {
                let Some(packet) = self.cpu.pop(id) else { return false };
                for task in packet { task.drive(&self.frontier,&mut p); }
                // Broadcast from one shared opening can feed a whole wave.
                // Return to the host before running any part of a broadcast.
                // Otherwise it cannot unpark the other decoders until this
                // worker has already finished one of the expensive parts.
                while p.requests.is_empty() && p.ready.len()==1 {
                    p.ready.pop().unwrap().drive(&self.frontier,&mut p);
                }
            }
            Role::Io => unreachable!(),
        }
        if p.recipes.get()!=0 { crate::shared_write(); self.recipes.fetch_add(p.recipes.get(),Relaxed); }
        if !p.finished.is_empty() && !self.releases.is_empty() {
            p.output.flush();
            self.requests.push(id,vec![Wave { requests: p.requests,ready: p.ready,finished: p.finished }]);
            return true;
        }
        p.output.exchange(p.finished,0);
        if self.ended() {
            self.stop();
            return true;
        }
        // Register one whole ask before returning its immediately made
        // results. Otherwise a failed input can close it mid-registration.
        if !p.requests.is_empty() {
            self.requests.push(id,vec![Wave { requests: p.requests,ready: p.ready,finished: vec![] }]);
            return true;
        }
        while p.ready.len() > self.room() {
            let at = p.ready.len()-self.room();
            self.cpu.push(id,p.ready.split_off(at));
        }
        if !p.ready.is_empty() { self.cpu.push(id,p.ready); }
        true
    }
}
