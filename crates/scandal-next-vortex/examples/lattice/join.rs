//! lattice FILE join-counts|join-time|join-profile [CASE]. Compile with
//! --features join-counts for counts and profiling only. Warm immutable files.
//! Output columns are query, workers, engine, result rows (or round), reads,
//! bytes, codec calls, recipes, batches, process CPU, wall, open, decode,
//! filter, emit, planner, peak worker CPU and summed park time. Times are ns.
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
use scandal_next_core::seam::{Read, Source, Span};
use scandal_tokio::device::{Local, LocalQueue, Packet};
use vortex_array::ArrayRef;
use vortex_error::{VortexResult, vortex_err};

use super::{Bytes, Engine, File, Lattice};

type Joined = Scan<Engine,Lattice>;
const SLOTS: usize = 128;

fn cpu() -> u64 {
    let t = clock_gettime(ClockId::ProcessCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

fn span(read: &scan::Read) -> Span {
    let s = read.span();
    Span::new(Source::new(&[0],&[0]),s.offset..s.offset+u64::from(s.len))
}

struct Pool {
    workers: Vec<mpsc::Sender<Arc<dyn Fn(usize) + Send + Sync>>>,
    threads: Vec<Thread>,
    host: Thread,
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
        Arc::new(Self { workers, threads, host: thread::current() })
    }

    fn wake(&self, mut mask: u64) {
        while mask != 0 {
            self.threads[mask.trailing_zeros() as usize].unpark();
            mask &= mask-1;
        }
    }

    fn signal(&self, scan: &Joined) {
        self.wake(scan.events().take_wakes());
        if scan.events().take_host_wake() { self.host.unpark(); }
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
    rows: Vec<(u64,ArrayRef)>,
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
    fn park(&mut self, profile: bool) {
        let start = profile.then(Instant::now);
        thread::park();
        if let Some(start) = start { self.parked += start.elapsed().as_nanos() as u64; }
    }

    fn collect(&mut self, n: usize, rx: mpsc::Receiver<Self>) {
        for _ in 0..n {
            let r = rx.recv_timeout(Duration::from_secs(20)).expect("stalled worker");
            self.peak = self.peak.max(r.peak);
            self.parked += r.parked;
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
            eprintln!("turn,{label},{i},{},{},{},{},{},{},{}",t.leaves,t.visits,t.prices,t.sets,t.allocations,t.evals,t.emits);
        }
        let bytes: u64 = self.spans.iter().map(|s|s.end-s.start).sum();
        let [open,decode,filter,emit,plan] = self.ns;
        println!("{label},{},{bytes},{},{},{},{},{},{open},{decode},{filter},{emit},{plan},{},{}",
            self.spans.len(),self.decodes,self.recipes,self.rows.len(),self.cpu,self.wall,self.peak,self.parked);
    }
}

struct Host {
    pool: Arc<Pool>,
    epoch: Instant,
    waiting: Arc<AtomicU64>,
    current: Arc<Mutex<Option<Arc<Joined>>>>,
    present: Arc<LocalQueue<scan::Read>>,
    joined: Arc<Local<Engine>>,
}

impl Host {
    fn new(path: &str, n: usize) -> VortexResult<Self> {
        let pool = Pool::new(n);
        let epoch = Instant::now();
        let source = Source::new(&[0],&[0]);
        let file = || Ok::<_,std::io::Error>([(source,std::fs::File::open(path)?)]);
        let present = LocalQueue::with_span(2,file()?,epoch,span,|packet| {
            for (r,l) in packet {
                r.complete(l.now_ns,l.result.map(Into::into).map_err(|e| vortex_err!("{e:?}")));
            }
        })?;
        let current = Arc::new(Mutex::new(None::<Arc<Joined>>));
        let scans = current.clone();
        let wake = pool.clone();
        let joined = Local::new(2,file()?,epoch,move |packet: Packet<Read<Engine>>| {
            let scan = scans.lock().unwrap().as_ref().unwrap().clone();
            packet.complete_with(|data| data.map(|d| Bytes(d.into())).map_err(|e| vortex_err!("{e:?}")));
            wake.signal(&scan);
        })?;
        Ok(Self { pool,epoch,waiting: Arc::default(),current,present: Arc::new(present),joined: Arc::new(joined) })
    }

    fn measure(&self, file: &File, case: &str, new: bool, mode: &str) -> VortexResult<Report> {
        let n = self.pool.threads.len();
        let epoch = self.epoch;
        let now = move || epoch.elapsed().as_nanos() as u64;
        let profile = mode == "join-profile";
        let timed = mode != "join-counts";
        let mut out = Report::default();
        let t = if timed { cpu() } else { 0 };
        let start = now();
        let pool = self.pool.clone();
        if new {
            let prior = scan::LinkEstimate::LOCAL_DISK;
            let config = Config { workers:n,link:Arc::new(Link::new(Estimate {
                latency_ns: prior.latency_ns,bytes_per_s: prior.bytes_per_s,
            })),..Config::default() };
            let bank = Arc::new(Mutex::new(Bank::new(1<<30,SLOTS)));
            let scan = Arc::new(Scan::open(file.frontier(case)?,bank,config));
            *self.current.lock().unwrap() = Some(scan.clone());
            let s = scan.clone();
            let device = self.joined.clone();
            let rx = self.pool.start(profile,move |id,r| {
                let mut worker = Worker::new(id);
                loop {
                    let turn = s.turn(&mut worker,&now);
                    pool.signal(&s);
                    match turn {
                        Turned::Reads(reads) => {
                            if cfg!(feature="join-counts") { r.spans.extend(reads.iter().map(|q| q.span().bytes.clone())); }
                            device.submit_reads(reads);
                        }
                        Turned::Idle(key) => if key.waiting() { r.park(profile); },
                        Turned::Did => {}
                        Turned::Done => break,
                    }
                }
            });
            loop {
                let key = scan.events().register_host();
                let result = scan.next();
                self.pool.signal(&scan);
                match result {
                    Poll::Ready(Some(batch)) => {
                        let b = batch.map_err(|e| vortex_err!("{e:?}"))?;
                        out.rows.push((out.rows.len() as u64,b.value.downcast_ref::<ArrayRef>().unwrap().clone()));
                    }
                    Poll::Ready(None) => break,
                    Poll::Pending if key.waiting() => {
                        thread::park_timeout(Duration::from_secs(5));
                        assert!(now()-start < 20_000_000_000,"host stalled on {case} at {n}");
                    }
                    Poll::Pending => {}
                }
            }
            out.collect(n,rx);
            if cfg!(feature="join-counts") { assert_eq!(scan.recipes(),out.recipes); }
            self.current.lock().unwrap().take();
        } else {
            let waiting = self.waiting.clone();
            let mut config = scan::Config::new(file.session.clone());
            config.notify = Arc::new(move || pool.wake(waiting.swap(0,SeqCst)));
            let scan = Arc::new(scan::Scan::open(file.plan.clone(),file.query(case)?,config)?);
            let waiting = self.waiting.clone();
            let device = self.present.clone();
            let rx = self.pool.start(profile,move |id,r| {
                let mut worker = scan.worker();
                let bit = 1 << id;
                loop {
                    waiting.fetch_or(bit,SeqCst);
                    let step = worker.step(now,SLOTS).unwrap();
                    if matches!(step,Progress::Idle) && waiting.load(SeqCst) & bit != 0 { r.park(profile); }
                    waiting.fetch_and(!bit,SeqCst);
                    match step {
                        Progress::Output(b) => r.rows.push((b.sequence,b.array)),
                        Progress::Reads(reads) => {
                            if cfg!(feature="join-counts") { r.spans.extend(reads.iter().map(|q| span(q).bytes)); }
                            device.submit_reads(reads);
                        }
                        Progress::Idle | Progress::Continue => {}
                        Progress::Done => break,
                    }
                }
            });
            out.collect(n,rx);
        }
        if timed { out.wall = now()-start; out.cpu = cpu()-t; }
        Ok(out)
    }
}

pub(super) fn run(file: &File, path: &str, mode: &str, only: Option<&str>) -> VortexResult<()> {
    assert_eq!(cfg!(feature="join-counts"),mode != "join-time");
    for n in [1,8,32] {
        if std::env::var("JOIN_WORKERS").ok().is_some_and(|s| s != n.to_string()) { continue }
        let host = Host::new(path,n)?;
        for case in ["full","one","half","like","count","sum"] {
            if only.is_some_and(|s| s != case) { continue }
            if mode == "join-counts" {
                let mut a = host.measure(file,case,false,mode)?;
                let mut b = host.measure(file,case,true,mode)?;
                for (side,r) in [("present",&a),("joined",&b)] {
                    if std::env::var_os("SPANS").is_some() {
                        for s in &r.spans { eprintln!("{case},{n},{side},{},{}",s.start,s.end); }
                    }
                }
                let values = file.check(case,a.arrays(),b.arrays())?;
                a.print(&format!("{case},{n},present,{values}"));
                b.print(&format!("{case},{n},joined,{values}"));
            } else {
                for i in 0..4 {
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
