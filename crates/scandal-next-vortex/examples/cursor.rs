//! cursor CASE WORKERS [rounds|check|control|cursor]. The image and
//! footer are warm. Time includes plan placement, wakes and seat flush.
#[allow(dead_code)]
#[path="../../scandal-next-compare/src/queries.rs"]
mod queries;

use rustix::time::{ClockId,clock_gettime};
use scandal::plan::{AggRequest,Emit};
use scandal_next::lattice::{Lattice,Engine,Object,Bytes};
use scandal_next::plan::{Plan,Span};
use scandal_next::scan::{Query,Wanted};
use scandal_next_core::{Scan,Worker,Turned,Config,Bank};
use std::hash::{BuildHasher,RandomState};
use std::sync::{Arc,Mutex,OnceLock,Barrier};
use std::sync::atomic::{AtomicU64,Ordering::Relaxed};
use std::task::Poll;
use std::thread;
use std::time::Instant;
use vortex_array::{ArrayRef,ExecutionCtx};
use vortex_array::aggregate_fn::{AggregateFnVTableExt,fns::sum_v2::SumV2};
use vortex_array::arrays::{StructArray,struct_::StructArrayExt};
use vortex_array::scalar::{Scalar,NumericOperator};
use vortex_buffer::ByteBuffer;
use vortex_expr::{binary,col};
use vortex_session::VortexSession;

fn cpu() -> u64 {
    if std::env::var_os("CALLGRIND").is_some() { return 0 }
    let t = clock_gettime(ClockId::ProcessCPUTime);
    t.tv_sec as u64*1_000_000_000+t.tv_nsec as u64
}

fn q6(plan:&Plan, session:&VortexSession) -> (Query,AggRequest) {
    let dtype = plan.dtype();
    let filter = queries::cases().into_iter().find(|c| c.name=="q6").unwrap().filter(dtype,session).unwrap();
    let revenue = binary(NumericOperator::Mul,col("l_extendedprice"),col("l_discount")).bind(dtype).unwrap();
    let sum = AggRequest::expr(revenue,SumV2.bind(Default::default()));
    let emit = Emit::scalar_aggregate(vec![sum.clone()]);
    (Query { filter,emit,ordered:false,wanted:Wanted::All,rows:None },sum)
}

fn answer(arrays:Vec<ArrayRef>, req:&AggRequest, session:&VortexSession) -> Scalar {
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut acc = req.func().accumulator(&req.input_dtype()).unwrap();
    for array in arrays {
        let s = array.execute::<StructArray>(&mut ctx).unwrap();
        let partial = s.unmasked_field(0).execute_scalar(0,&mut ctx).unwrap();
        acc.combine_partials(&partial).unwrap();
    }
    acc.partial_scalar().unwrap()
}

#[inline(never)]
fn measure(l:Lattice, bytes:ByteBuffer, workers:usize, cursor:bool, check:bool) -> Vec<ArrayRef> {
    let bells: Arc<Vec<OnceLock<thread::Thread>>> = Arc::new((0..workers).map(|_| OnceLock::new()).collect());
    let rings = Arc::new(AtomicU64::new(0));
    let wake = {
        let (bells,rings) = (bells.clone(),rings.clone());
        move |i:usize| {
            rings.fetch_add(1,Relaxed);
            bells[i].get().unwrap().unpark();
        }
    };
    let reads = Arc::new(AtomicU64::new(0));
    let volume = Arc::new(AtomicU64::new(0));
    let fetch = {
        let (reads,volume) = (reads.clone(),volume.clone());
        move |start:usize,len:usize| {
            reads.fetch_add(1,Relaxed);
            volume.fetch_add(len as u64,Relaxed);
            bytes.slice_unaligned(start..start+len)
        }
    };
    let epoch = Instant::now();
    let now = move || epoch.elapsed().as_nanos() as u64;
    let barrier = Barrier::new(workers+1);
    let driver = OnceLock::new();
    let oracle = OnceLock::<Scan<Engine,Lattice>>::new();
    let mut arrays = Vec::new();
    let mut takes = 0;
    let mut idle = 0;
    let setup = now();
    let setup_cpu = cpu();
    let finish = if cursor {
        let (drive,end) = l.cursors(workers,wake.clone(),move |s:Span| fetch(s.offset as usize,s.len as usize));
        assert!(driver.set(drive).is_ok());
        Some(end)
    } else {
        let bank = Bank::<Engine>::new(1<<30,128,move |requests| {
            for read in requests {
                let bytes = fetch(read.span().bytes.start as usize,read.span().len() as usize);
                read.take(now()).complete(Ok(Bytes(bytes)),now());
            }
        });
        let cfg = Config { workers,ordered:false,..Config::default() };
        assert!(oracle.set(Scan::open(l,Arc::new(Mutex::new(bank)),cfg)).is_ok());
        None
    };
    let setup = now()-setup;
    let setup_cpu = cpu()-setup_cpu;
    let (start,before) = thread::scope(|scope| {
        let mut joins = vec![];
        for seat in 0..workers {
            let (bells,wake,barrier,driver,oracle) = (&bells,&wake,&barrier,&driver,&oracle);
            joins.push(scope.spawn(move || {
                let mut local = vec![];
                let mut count = 0u64;
                let mut parked = 0u64;
                let mut worker = Worker::new(seat);
                let seed = RandomState::new();
                bells[seat].set(thread::current()).unwrap();
                barrier.wait();
                barrier.wait();
                loop {
                    if check && seed.hash_one(count)%3==0 { thread::yield_now() }
                    let turn = if cursor {
                        match poll(driver.get().unwrap(),seat,&now) {
                            Poll::Ready(Ok(true)) => Turned::Did,
                            Poll::Ready(Ok(false)) => Turned::Done,
                            Poll::Pending => Turned::Idle,
                            Poll::Ready(Err(())) => panic!("cursor cancelled"),
                        }
                    } else {
                        let scan = oracle.get().unwrap();
                        let turn = scan.turn(&mut worker,&now);
                        if scan.take_host_wake() && let Poll::Ready(items) = scan.drain(now()) {
                            for b in items {
                                local.push(b.unwrap().value.downcast_ref::<ArrayRef>().unwrap().clone());
                            }
                        }
                        let mut mask = scan.take_wakes();
                        while mask!=0 {
                            wake(mask.trailing_zeros() as usize);
                            mask &= mask-1;
                        }
                        turn
                    };
                    match turn {
                        Turned::Did => count += 1,
                        Turned::Done => break,
                        Turned::Idle => {
                            let start = now();
                            thread::park();
                            parked += now()-start;
                        }
                    }
                }
                (local,count,parked)
            }));
        }
        barrier.wait();
        let start = now();
        let before = cpu();
        barrier.wait();
        for join in joins {
            let (local,count,parked) = join.join().unwrap();
            takes += count;
            idle += parked;
            arrays.extend(local);
        }
        (start,before)
    });
    let (elapsed,cost) = {
        drop(driver);
        if let Some(end) = finish { arrays = end() }
        (now()-start+setup,cpu()-before+setup_cpu)
    };
    println!("{workers} {} {elapsed} {cost} {takes} {} {idle} {} {} {}",
        if cursor {"cursor"} else {"control"},rings.load(Relaxed),arrays.len(),reads.load(Relaxed),volume.load(Relaxed));
    arrays
}

fn poll(f:&impl Fn(usize,&dyn Fn()->u64)->Poll<Result<bool,()>>,i:usize,now:&dyn Fn()->u64) -> Poll<Result<bool,()>> {
    f(i,now)
}

fn main() {
    let args = std::env::args().collect::<Vec<_>>();
    let workers = args[2].parse().unwrap();
    let mode = args.get(3).map_or("check",String::as_str);
    let session = scandal::session::new_scan_session();
    vortex_layout::initialize(&session);
    vortex_file::register_default_encodings(&session);
    let path = "/mnt/nvme/scandal-sprint.i49MJvUK/tpchgen_sf1/vortex/lineitem.vortex";
    let bytes = ByteBuffer::from(std::fs::read(path).unwrap());
    let footer = scandal_next_vortex::open(0,bytes.len() as u64,&session);
    let plan = scandal_next::seam::load(&footer,&session,|s| {
        let start = s.offset as usize;
        Ok(bytes.slice_unaligned(start..start+s.len as usize))
    }).unwrap();
    let mut expected = None;
    let check = mode=="check";
    for round in 0..mode.parse().unwrap_or(if check {3} else {1}) {
        for cursor in [round%2==1,round%2==0] {
            if (cursor && mode=="control") || (!cursor && mode=="cursor") { continue }
            let (query,req) = q6(&plan,&session);
            let mut l = Lattice::new(b"sf1",(*plan).clone(),query,session.clone()).unwrap();
            l.sources.push(Object { name:vec![0],revision:vec![0] });
            if check && cursor { l.batch = [u64::MAX,8191,3001][round] }
            let result = answer(measure(l,bytes.clone(),workers,cursor,check),&req,&session);
            if check { eprintln!("{result}") }
            assert_eq!(&result,expected.get_or_insert(result.clone()));
        }
    }
}
