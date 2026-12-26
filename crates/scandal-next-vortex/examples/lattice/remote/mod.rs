//! Build lattice with --features remote. Supply a newline-separated file list,
//! remote-{64,256,disk,head,base} and optional comma-separated cases.
//! Default checks ordered output. REMOTE_TIME=1 alternates three pairs.
//! REMOTE_BOUNDS=375000,30000000 supplies lineitem key cutoffs for a
//! list with repeated parts. REMOTE_SEED=1 tests the true remote prior.
//! REMOTE_TRACE=1 logs range start/end times relative to scan start.
mod store;
mod wire;

use std::sync::atomic::Ordering::Relaxed;
use object_store::{GetOptions,GetRange,ObjectStore};
use scandal_next::plan::Directory;
use scandal_tokio::device::Remote;
use tokio::runtime::{Builder,Runtime};

use super::*;
use store::Store;

#[derive(Default)]
struct Samples {
    first: AtomicU64,
    parks: [AtomicU64;4],
    open: AtomicU64,
    gaps: AtomicU64,
    padding: AtomicU64,
}

impl Samples {
    fn park(&self, reason: usize) {
        let start = Instant::now();
        thread::park();
        self.parks[reason].fetch_add(start.elapsed().as_nanos() as u64,Relaxed);
    }
}

struct Trial {
    runtime: Runtime,
    pool: Arc<Pool>,
    slots: usize,
    data: Arc<Vec<bytes::Bytes>>,
    parquet: bool,
    check: bool,
    bounds: (i64,i64),
}

impl Trial {
    fn measure(&self, file: &File, profile: &str, case: &str, joined: bool, round: usize) -> VortexResult<Report> {
        let store = Store::new(self.data.clone(),self.slots,profile);
        let samples = Arc::new(Samples::default());
        samples.first.store(u64::MAX,Relaxed);
        let top = (case=="top").then(|| Arc::new(Top::default()));
        let query = if let Some(t) = &top { t.query(file)? } else { file.query_with_bounds(case,self.bounds)? };
        let session = file.session.clone();
        let open = if self.parquet { scandal_next_parquet::open } else { scandal_next_vortex::open };
        let count = self.data.len();
        let sizes: Vec<_> = self.data.iter().map(|b|b.len() as u64).collect();
        let plan = Arc::new(Directory::lazy(file.plan.dtype().clone(),count,move |i|open(i as u32,sizes[i],&session)));
        let retain = self.check && !matches!(case,"four"|"fixed");
        let mut out = Report::default();
        let handle = self.runtime.handle().clone();
        let pool = self.pool.clone();
        let n = pool.threads.len();
        let slots = self.slots;
        let peak;
        let stats = samples.clone();
        let t = cpu();
        let start = store.now();
        if joined {
            let current = Arc::new(Mutex::new(None::<Arc<Joined>>));
            let scans = current.clone();
            let wake = pool.clone();
            let host = thread::current();
            let objects = (0..count as u32).map(|i|(Source::new(&i.to_le_bytes(),&[0]),store.meta(i as usize)));
            let device = Remote::new(handle,store.clone(),objects,store.epoch,move |p:Packet<Read<Engine>>| {
                let scan = scans.lock().unwrap().as_ref().unwrap().clone();
                p.complete_with(|d|d.map(|v| Bytes(v.into())).map_err(|e|vortex_err!("{e:?}")));
                wake.wake(scan.take_wakes());
                if scan.take_host_wake() { host.unpark(); }
            });
            let tally = samples.clone();
            let bank = Arc::new(Mutex::new(Bank::new(1<<30,slots,move |reads: Vec<Read<Engine>>| {
                for r in &reads { tally.padding.fetch_add(r.span().len()-r.wanted_bytes(),Relaxed); }
                device.submit_reads(reads);
            })));
            let mut config = Config { workers:n, ordered:query.ordered, ..Config::default() };
            if std::env::var_os("REMOTE_SEED").is_some() {
                config.link = Arc::new(Link::new(Estimate { latency_ns:30_000_000, bytes_per_s:2_000_000_000 }));
            }
            let mut f = Lattice::new(b"file",plan,query,file.session.clone())?;
            f.sources = (0..count as u32).map(|i|Object { name:i.to_le_bytes().into(),revision:vec![0] }).collect();
            if top.is_some() {
                let fields = file.plan.dtype().as_struct_fields();
                f.best_first(FieldOrdinal(fields.find("WatchID").or_else(||fields.find("l_orderkey")).unwrap()).into(),false);
            }
            let scan = Arc::new(Scan::open(f,bank.clone(),config));
            *current.lock().unwrap() = Some(scan.clone());
            let s = scan.clone();
            let epoch = store.epoch;
            let host = thread::current();
            let rx = self.pool.start(false,move |id,_| {
                let mut worker = Worker::new(id);
                let now = || epoch.elapsed().as_nanos() as u64;
                loop {
                    let turn = s.turn_with_cpu(&mut worker,&now,&super::super::cpu);
                    pool.wake(s.take_wakes());
                    if s.take_host_wake() { host.unpark(); }
                    match turn {
                        Turned::Done => break,
                        Turned::Did => {}
                        Turned::Idle => {
                            let (open,_,ready,gap,output) = s.queues();
                            stats.open.fetch_max(open as u64,Relaxed);
                            stats.gaps.fetch_max(gap as u64,Relaxed);
                            let b = bank.lock().unwrap();
                            let reason = if b.drawn() >= 1<<30 { 2 }
                                else if ready+output>0 { 3 }
                                else if b.taken()==slots { 0 } else if b.taken()>0 { 1 } else { 3 };
                            drop(b);
                            stats.park(reason);
                        }
                    }
                }
            });
            loop {
                let batch = scan.next(store.now());
                self.pool.wake(scan.take_wakes());
                match batch {
                    Poll::Ready(Some(item)) => {
                        let b = item.map_err(|e|vortex_err!("{e:?}"))?;
                        samples.first.fetch_min(store.now()-start,Relaxed);
                        out.receive(out.batches as u64,b.value.downcast_ref::<ArrayRef>().unwrap(),top.as_deref(),&file.session,retain)?;
                    }
                    Poll::Ready(None) => break,
                    Poll::Pending => thread::park_timeout(Duration::from_secs(5)),
                }
            }
            out.collect(n,rx);
            peak = scan.peak_drawn();
            current.lock().unwrap().take();
        } else {
            let mut config = scan::Config::new(file.session.clone());
            let mask = Arc::new(AtomicU64::default());
            let waiting = mask.clone();
            config.notify = Arc::new(move || pool.wake(waiting.swap(0,SeqCst)));
            let scan = Arc::new(scan::Scan::open(plan,query,config)?);
            let s = scan.clone();
            let top = top.clone();
            let session = file.session.clone();
            let device = store.clone();
            let rx = self.pool.start(false,move |id,r| {
                let mut worker = s.worker();
                let bit = 1<<id;
                loop {
                    mask.fetch_or(bit,SeqCst);
                    let step = worker.step(||device.now(),slots).unwrap();
                    if matches!(step,Progress::Idle) && mask.load(SeqCst)&bit!=0 {
                        let q = s.stats();
                        let reason = if q.ready>0 || q.unread_bytes==0 { 3 }
                            else if device.full() { 0 } else { 1 };
                        stats.park(reason);
                    }
                    mask.fetch_and(!bit,SeqCst);
                    match step {
                        Progress::Done => break,
                        Progress::Idle | Progress::Continue => {}
                        Progress::Output(b) => {
                            stats.first.fetch_min(device.now()-start,Relaxed);
                            r.receive(b.sequence,&b.array,top.as_deref(),&session,retain).unwrap();
                        }
                        Progress::Reads(reads) => for read in reads {
                            let store = device.clone();
                            handle.spawn(async move {
                                let span = read.span();
                                let opts = GetOptions {
                                    range:Some(GetRange::Bounded(span.offset..span.offset+u64::from(span.len))),
                                    ..GetOptions::default()
                                };
                                let path = store.meta(span.object as usize).location;
                                let bytes = store.get_opts(&path,opts).await.unwrap().bytes().await.unwrap();
                                read.complete(store.now(),Ok(bytes.into()));
                            });
                        }
                    }
                }
            });
            out.collect(n,rx);
            let q = scan.stats();
            peak = q.peak_bytes as u64;
            samples.padding.store(q.bytes_bridged,Relaxed);
        }
        out.wall = store.now()-start;
        out.cpu = cpu()-t;
        if let Some(t) = top { out.top = t.result(); }
        let side = if joined {"J"} else {"P"};
        let key = format!("{case},{round},{side}");
        let events = store.events.lock().unwrap();
        let bytes = events.iter().map(|r|r[4]).sum::<u64>();
        if self.check {
            println!("{key},{},{bytes},{},{},{peak}",events.len(),out.total,out.cpu);
        } else {
            let [full,io,mem,other] = samples.parks.each_ref().map(|p|p.load(Relaxed));
            println!("{key},{},{bytes},{},{},{},{},{full},{io},{mem},{other},{peak},{},{},{}",
                events.len(),out.total,out.wall,out.cpu,samples.first.load(Relaxed),
                samples.open.load(Relaxed),samples.gaps.load(Relaxed),samples.padding.load(Relaxed));
            if std::env::var_os("REMOTE_TRACE").is_some() {
                for &[a,b,i,offset,n,delay] in events.iter() {
                    eprintln!("{key},{},{},{i},{offset},{n},{delay},{}",a-start,b-start,store.meta(i as usize).size);
                }
            }
        }
        Ok(out)
    }
}

pub(crate) fn run(list: &str, profile: &str, cases: Option<&str>) -> VortexResult<()> {
    let paths = std::fs::read_to_string(list)?.lines().map(str::to_owned).collect::<Vec<_>>();
    let file = File::table(&paths)?;
    let data = paths.iter().map(|p|std::fs::read(p).map(bytes::Bytes::from)).collect::<std::io::Result<Vec<_>>>()?;
    let bounds = match std::env::var("REMOTE_BOUNDS") {
        Ok(pair) => {
            let (one,half) = pair.split_once(',').expect("two key bounds");
            (one.parse().unwrap(),half.parse().unwrap())
        }
        Err(_) => File::thresholds(file.plan.rows()),
    };
    let trial = Trial {
        bounds,
        runtime: Builder::new_multi_thread().worker_threads(2).build()?,
        pool:Pool::new(8), slots:if profile=="256" {256} else {64},
        data:Arc::new(data),parquet:paths[0].ends_with(".parquet"),check:std::env::var_os("REMOTE_TIME").is_none(),
    };
    let hits = file.plan.dtype().as_struct_fields().find("WatchID").is_some();
    let default = if hits { "fixed,one,half,like,sum,top,count" } else { "four,one,half,like,sum,top,count" };
    for case in cases.unwrap_or(default).split(',') {
        if trial.check {
            let mut a = trial.measure(&file,profile,case,false,0)?;
            let mut b = trial.measure(&file,profile,case,true,0)?;
            let rows = match case {
                "top" => { assert_eq!(a.top,b.top); assert_eq!(a.top.len(),100); 100 }
                "four"|"fixed" => { assert_eq!(a.total,b.total); assert_eq!(a.total as u64,file.plan.rows()); a.total }
                _ => file.check(case,a.arrays(),b.arrays())?,
            };
            println!("{case},ok,{rows}");
        } else {
            for round in 1..=3 {
                for joined in [round%2==0,round%2==1] {
                    trial.measure(&file,profile,case,joined,round)?;
                }
            }
        }
    }
    Ok(())
}
