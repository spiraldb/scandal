//! lattice FILE join-counts|join-time|join-profile [CASE]. Compile with
//! --features join-counts for counts and profiling only. Warm immutable files.
//! Output columns are query, workers, engine, result rows (or round), reads,
//! bytes, codec calls, recipes, batches, process CPU, wall, open, decode,
//! filter, emit, planner, peak worker CPU and summed park time, then aligned and interior divisions. Times are ns.
//! SPANS=1 writes the half-open ranges to stderr in join-counts mode.
use std::ops::Range;
#[cfg(feature = "planner-work")]
mod allocations {
    use std::alloc::{GlobalAlloc,Layout,System};
    use scandal_next::lattice::work::ALLOCS;

    struct Counting;
    #[global_allocator]
    static ALLOCATOR: Counting = Counting;
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let _ = ALLOCS.try_with(|n| n.set(n.get()+1));
            unsafe { System.alloc(layout) }
        }
        unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
            unsafe { System.dealloc(p,layout) }
        }
    }
}
use std::sync::{Arc, Mutex, mpsc};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::task::Poll;
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use rustix::time::{ClockId, clock_gettime};
use scandal_next::scan::{self, Progress};
use scandal_next_core::{Bank, Config, Estimate, Link, Scan, Turned, Worker};
use scandal_next_core::seam::{Failure, Read, Source, Span};
use scandal_tokio::device::{Local, LocalQueue, Packet};
use vortex_array::ArrayRef;
use vortex_error::{VortexError, VortexResult, vortex_err};

use super::{Bytes, Engine, File, Lattice, FieldOrdinal, Object};
use super::large::Top;

#[cfg(feature = "remote")]
#[path = "remote/mod.rs"]
pub(super) mod remote;

#[cfg(feature="join-counts")]
#[path="join/trace.rs"]
mod trace;
#[cfg(feature="join-counts")]
use scandal_next_core::timeline;

type Joined = Scan<Engine,Lattice>;
const SLOTS: usize = 128;
const READERS: usize = 2;

fn cpu() -> u64 {
    let t = clock_gettime(ClockId::ProcessCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

fn span(read: &scan::Read) -> Span {
    let s = read.span();
    Span::new(Source::new(&s.object.to_le_bytes(),&[0]),s.offset..s.offset+u64::from(s.len))
}

struct Pool {
    workers: Vec<mpsc::Sender<Arc<dyn Fn(usize) + Send + Sync>>>,
    threads: Vec<Thread>,
}

impl Pool {
    fn new(n: usize) -> Arc<Self> {
        let mut workers = Vec::new();
        let mut threads = Vec::new();
        for id in 0..n {
            let (tx,rx) = mpsc::channel::<Arc<dyn Fn(usize) + Send + Sync>>();
            let task = thread::spawn(move || {
                for task in rx { task(id); }
            });
            workers.push(tx);
            threads.push(task.thread().clone());
        }
        Arc::new(Self { workers, threads })
    }

    fn wake(&self, mut mask: u64) {
        while mask != 0 {
            self.threads[mask.trailing_zeros() as usize].unpark();
            mask &= mask-1;
        }
    }

    fn start(&self, profile: bool, work: impl Fn(usize,&mut Report) + Send + Sync + 'static) -> mpsc::Receiver<Report> {
        let (tx,rx) = mpsc::channel();
        let task = Arc::new(move |id| {
            let mut r = Report::default();
            #[cfg(feature="join-counts")]
            scandal_next::counters::start(if profile { super::cpu } else { || 0 });
            let before = if profile { super::cpu() } else { 0 };
            work(id,&mut r);
            if profile { r.peak = super::cpu()-before; }
            #[cfg(feature="join-counts")]
            {
                let counts = scandal_next::counters::take();
                r.recipes = counts.recipes;
                r.decodes = counts.decodes;
                r.cuts = counts.divisions;
                r.ns = counts.ns;
            }
            #[cfg(feature = "planner-work")]
            { r.turns = scandal_next::lattice::work::take(); }
            tx.send(r).unwrap();
        });
        for w in &self.workers { w.send(task.clone()).unwrap(); }
        rx
    }
}

#[derive(Default)]
struct Report {
    #[cfg(feature = "planner-work")]
    turns: Vec<scandal_next::lattice::work::Turn>,
    error: Option<VortexError>,
    rows: Vec<(u64,ArrayRef)>,
    total: usize,
    batches: usize,
    cuts: [u64;2],
    top: Vec<i64>,
    spans: Vec<Range<u64>>,
    recipes: u64,
    decodes: u64,
    ns: [u64;5],
    peak: u64,
    parked: u64,
    cpu: u64,
    wall: u64,
}

impl Report {
    fn receive(&mut self, seq:u64, array:&ArrayRef, top:Option<&Top>, session:&vortex_session::VortexSession, retain:bool) -> VortexResult<()> {
        self.total += array.len();
        self.batches += 1;
        if let Some(t) = top { t.add(array.clone(),session)?; }
        else if retain { self.rows.push((seq,array.clone())); }
        Ok(())
    }

    fn park(&mut self, profile: bool) {
        let start = profile.then(Instant::now);
        #[cfg(feature="join-counts")]
        timeline::mark("park");
        thread::park();
        #[cfg(feature="join-counts")]
        timeline::mark("wake");
        if let Some(start) = start { self.parked += start.elapsed().as_nanos() as u64; }
    }

    fn collect(&mut self, n: usize, rx: mpsc::Receiver<Self>) {
        for _ in 0..n {
            let r = rx.recv_timeout(Duration::from_secs(110)).expect("stalled worker");
            if r.error.is_some() { self.error = r.error; }
            self.peak = self.peak.max(r.peak);
            self.parked += r.parked;
            self.total += r.total;
            self.batches += r.batches;
            for (a,b) in self.cuts.iter_mut().zip(r.cuts) { *a += b; }
            #[cfg(feature = "planner-work")]
            self.turns.extend(r.turns);
            self.rows.extend(r.rows);
            self.spans.extend(r.spans);
            self.recipes += r.recipes;
            self.decodes += r.decodes;
            for (a,b) in self.ns.iter_mut().zip(r.ns) { *a += b; }
        }
    }

    fn arrays(&mut self) -> Vec<ArrayRef> {
        self.rows.sort_unstable_by_key(|p| p.0);
        self.rows.iter().map(|p| p.1.clone()).collect()
    }

    fn print(&self, label: &str) {
        #[cfg(feature = "planner-work")]
        for (i,t) in self.turns.iter().enumerate() {
            eprintln!("turn,{label},{i},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",t.leaves,t.visits,t.prices,t.sets,t.allocations,t.evals,t.emits,
                t.selection_clones,t.lookups,t.values,t.offers,t.splits,t.interns,t.choices);
        }
        let bytes: u64 = self.spans.iter().map(|s|s.end-s.start).sum();
        let [open,decode,filter,emit,plan] = self.ns;
        println!("{label},{},{bytes},{},{},{},{},{},{open},{decode},{filter},{emit},{plan},{},{},{},{}",
            self.spans.len(),self.decodes,self.recipes,self.batches,self.cpu,self.wall,self.peak,self.parked,self.cuts[0],self.cuts[1]);
    }
}

struct Host {
    pool: Arc<Pool>,
    count: usize,
    epoch: Instant,
    current: Arc<Mutex<Option<Arc<Joined>>>>,
    present: Arc<LocalQueue<scan::Read>>,
    joined: Arc<Local<Engine>>,
    flight: Option<Arc<AtomicU64>>,
    refill: Arc<Mutex<Vec<Range<u64>>>>,
}

impl Host {
    fn new(paths: &[String], n: usize) -> VortexResult<Self> {
        let pool = Pool::new(n);
        let epoch = Instant::now();
        let file = || paths.iter().enumerate().map(|(i,path)| {
            Ok((Source::new(&(i as u32).to_le_bytes(),&[0]),std::fs::File::open(path)?))
        }).collect::<std::io::Result<Vec<_>>>();
        let present = LocalQueue::with_span(READERS,file()?,epoch,span,|packet| {
            for (r,l) in packet {
                r.complete(l.now_ns,l.result.map(Into::into).map_err(|e| vortex_err!("{e:?}")));
            }
        })?;
        let current = Arc::new(Mutex::new(None::<Arc<Joined>>));
        let scans = current.clone();
        let wake = pool.clone();
        let refill = Arc::new(Mutex::new(Vec::new()));
        let flight = (cfg!(feature="join-counts") && std::env::var_os("JOIN_TOP_TRACE").is_some())
            .then(|| Arc::new(AtomicU64::new(0)));
        let pending = flight.clone();
        let joined = Local::new(READERS,file()?,epoch,move |packet: Packet<Read<Engine>>| {
            let scan = scans.lock().unwrap().as_ref().unwrap().clone();
            if let Some(count) = &pending { count.fetch_sub(packet.len() as u64,SeqCst); }
            packet.complete_with(|data| data.map(|d| Bytes(d.into())).map_err(|e| vortex_err!("{e:?}")));
            wake.wake(scan.take_wakes());
        })?;
        let joined = Arc::new(joined);
        Ok(Self { count:paths.len(),pool,epoch,current,present: Arc::new(present),joined,refill,flight })
    }

    fn measure(&self, file: &File, case: &str, new: bool, mode: &str) -> VortexResult<Report> {
        let n = self.pool.threads.len();
        let epoch = self.epoch;
        let now = move || epoch.elapsed().as_nanos() as u64;
        let profile = mode == "join-profile";
        let timed = mode != "join-counts";
        #[cfg(feature="join-counts")]
        let trace = std::env::var("JOIN_IDLE").ok().filter(|_|profile)
            .map(|prefix|(prefix,trace::readers(),Arc::new(trace::Log::default())));
        #[cfg(feature="join-counts")]
        let log = trace.as_ref().map(|(_,_,log)|log.clone());
        let mut out = Report::default();
        let t = if timed { cpu() } else { 0 };
        let start = now();
        let pool = self.pool.clone();
        let top = (case == "top").then(|| Arc::new(Top::default()));
        let query = if let Some(t) = &top { t.query(file)? } else { file.query(case)? };
        let retain = !timed && (case != "full" || file.plan.rows() < 10_000_000);
        if new {
            let prior = scan::LinkEstimate::LOCAL_DISK;
            let config = Config { workers:n,ordered:query.ordered,link:Arc::new(Link::new(Estimate {
                latency_ns: prior.latency_ns,bytes_per_s: prior.bytes_per_s,
            })),..Config::default() };
            let device = self.joined.clone();
            let spans = self.refill.clone();
            let pending = self.flight.clone();
            let bank = Arc::new(Mutex::new(Bank::new(1<<30,SLOTS,move |reads: Vec<Read<Engine>>| {
                if cfg!(feature="join-counts") {
                    spans.lock().unwrap().extend(reads.iter().map(|q| q.span().bytes.clone()));
                }
                if let Some(count) = &pending { count.fetch_add(reads.len() as u64,SeqCst); }
                device.submit_shared(reads,READERS);
            })));
            let mut f = Lattice::new(b"file",file.plan.clone(),query,file.session.clone())?;
            f.sources = (0..self.count as u32).map(|i| Object { name:i.to_le_bytes().into(),revision:vec![0] }).collect();
            if top.is_some() {
                let fields = file.plan.dtype().as_struct_fields();
                f.best_first(FieldOrdinal(fields.find("WatchID").or_else(||fields.find("l_orderkey")).unwrap()).into(),false);
            }
            let scan = Scan::open(f,bank,config);
            #[cfg(feature="join-counts")]
            let scan = if let Some(log) = log.clone() {
                scan.observe_waits(move |w| log.gate.lock().unwrap().push((trace::clock(),w)))
            } else { scan };
            let scan = Arc::new(scan);
            *self.current.lock().unwrap() = Some(scan.clone());
            let s = scan.clone();
            let session = file.session.clone();
            let top = top.clone();
            let flight = self.flight.clone();
            let refill = self.refill.clone();
            // Keep drains in order only for the value oracle and bound trace.
            // Timed workers discard their own output without a sequence lock.
            let sequence = (retain || flight.is_some()).then(|| Mutex::new(0u64));
            let drain = move |scan: &Joined, r: &mut Report| -> VortexResult<()> {
                let mut seq = sequence.as_ref().map(|counter| counter.lock().unwrap());
                let Poll::Ready(items) = scan.drain(now()) else { return Ok(()) };
                for item in items {
                    let b = item.map_err(|e| vortex_err!("{e:?}"))?;
                    let prior = flight.as_ref().and(top.as_ref()).map(|t| t.bound());
                    let index = seq.as_deref_mut().map_or(0, |next| {
                        let i = *next;
                        *next += 1;
                        i
                    });
                    let array = b.value.downcast_ref::<ArrayRef>().unwrap();
                    r.receive(index,array,top.as_deref(),&session,retain)?;
                    if let Some(prior) = prior && let Some(t) = &top && prior != t.bound() {
                        let spans = refill.lock().unwrap();
                        eprintln!("bound,{n},{},{},{},{},{},{}",index+1,t.bound(),spans.len(),
                            flight.as_ref().unwrap().load(SeqCst),b.rows.as_set().bounds().unwrap().start,
                            spans.iter().map(|r|r.end-r.start).sum::<u64>());
                    }
                }
                Ok(())
            };
            let rx = self.pool.start(profile,move |id,r| {
                #[cfg(feature="join-counts")]
                if log.is_some() { timeline::start(trace::clock); }
                let mut worker = Worker::new(id);
                loop {
                    // Price with the same monotonic clock as the present worker.
                    let turn = s.turn(&mut worker,&now);
                    if s.take_host_wake() && let Err(e) = drain(&s,r) {
                        // Forward terminal wakes even on a host-side error.
                        s.cancel(Failure::Format(vortex_err!("{e}")));
                        r.error = Some(e);
                    }
                    pool.wake(s.take_wakes());
                    match turn {
                        Turned::Idle => r.park(profile),
                        Turned::Did => {}
                        Turned::Done => break,
                    }
                }
                #[cfg(feature="join-counts")]
                if let Some(log) = &log { log.workers.lock().unwrap().push((id,timeline::finish())); }
            });
            out.collect(n,rx);
            if cfg!(feature="join-counts") && out.error.is_none() {
                assert_eq!(scan.recipes(),out.recipes);
                out.spans.append(&mut self.refill.lock().unwrap());
            }
            self.current.lock().unwrap().take();
            if let Some(error) = out.error { return Err(error); }
        } else {
            let waiting = Arc::new(AtomicU64::new(0));
            let notified = waiting.clone();
            let mut config = scan::Config::new(file.session.clone());
            config.notify = Arc::new(move || pool.wake(notified.swap(0,SeqCst)));
            let scan = Arc::new(scan::Scan::open(file.plan.clone(),query,config)?);
            let top = top.clone();
            let session = file.session.clone();
            let device = self.present.clone();
            let rx = self.pool.start(profile,move |id,r| {
                #[cfg(feature="join-counts")]
                if log.is_some() { timeline::start(trace::clock); }
                let mut worker = scan.worker();
                let bit = 1 << id;
                loop {
                    #[cfg(feature="join-counts")]
                    timeline::mark("step");
                    waiting.fetch_or(bit,SeqCst);
                    let step = worker.step(now,SLOTS).unwrap();
                    if matches!(step,Progress::Idle) && waiting.load(SeqCst) & bit != 0 { r.park(profile); }
                    waiting.fetch_and(!bit,SeqCst);
                    match step {
                        Progress::Output(b) => r.receive(b.sequence,&b.array,top.as_deref(),&session,retain).unwrap(),
                        Progress::Reads(reads) => {
                            if cfg!(feature="join-counts") { r.spans.extend(reads.iter().map(|q| span(q).bytes)); }
                            device.submit_shared(reads,READERS);
                        }
                        Progress::Idle | Progress::Continue => {}
                        Progress::Done => break,
                    }
                }
                #[cfg(feature="join-counts")]
                if let Some(log) = &log { log.workers.lock().unwrap().push((id,timeline::finish())); }
            });
            out.collect(n,rx);
        }
        if let Some(t) = top { out.top = t.result(); }
        if timed { out.wall = now()-start; out.cpu = cpu()-t; }
        #[cfg(feature="join-counts")]
        if let Some((prefix,prior,log)) = trace {
            let engine = if new { "joined" } else { "present" };
            log.write(&format!("{prefix}.{case}.{n}.{engine}"),prior);
        }
        Ok(out)
    }
}

pub(super) fn run(file: &File, paths: &[String], mode: &str, only: Option<&str>) -> VortexResult<()> {
    assert_eq!(cfg!(feature="join-counts"),mode != "join-time");
    if mode == "join-time" {
        assert!(scan::Scan::take_recipe_calls().is_none(), "timing build has planner counters enabled");
    }
    let workers = std::env::var("JOIN_WORKERS").unwrap_or_else(|_| "1,8,32".into());
    for n in workers.split(',').map(|n| n.parse::<usize>().unwrap()) {
        let host = Host::new(paths,n)?;
        for case in ["full","one","half","like","count","sum","top"] {
            if only.is_some_and(|s| !s.split(',').any(|v|v==case)) { continue }
            if mode == "join-counts" {
                let mut a = host.measure(file,case,false,mode)?;
                let mut b = host.measure(file,case,true,mode)?;
                for (side,r) in [("present",&a),("joined",&b)] {
                    if std::env::var_os("SPANS").is_some() {
                        for s in &r.spans { eprintln!("{case},{n},{side},{},{}",s.start,s.end); }
                    }
                }
                let values = if case == "top" {
                    assert_eq!(a.top,b.top);
                    assert_eq!(a.top.len(),100);
                    a.top.len()
                } else if case == "full" && a.rows.is_empty() {
                    assert_eq!(a.total,b.total);
                    assert_eq!(a.total as u64,file.plan.rows());
                    a.total
                } else { file.check(case,a.arrays(),b.arrays())? };
                a.print(&format!("{case},{n},present,{values}"));
                b.print(&format!("{case},{n},joined,{values}"));
            } else {
                let rounds = if mode == "join-profile" && std::env::var_os("JOIN_IDLE").is_some() { 2 } else { 4 };
                for i in usize::from(std::env::var_os("JOIN_WARM").is_some())..rounds {
                    for new in [i%2==1,i%2==0] {
                        let r = host.measure(file,case,new,mode)?;
                        let side = if new {"joined"} else {"present"};
                        if i != 0 { r.print(&format!("{case},{n},{side},{i}")); }
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "join/tests.rs"]
mod tests;
