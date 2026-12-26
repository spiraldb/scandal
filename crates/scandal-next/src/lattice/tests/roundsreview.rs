// Independent review probes for 7a624209. All use the production gate and bank.
use super::*;
use super::planner::data;
use crate::plan::{Directory, Span, Step};
use crate::lattice::{Bytes, Object, Engine};
use scandal_next_core::{Bank, Budget, Config, Estimate, Link, Scan, Turned, Worker};
use scandal_next_core::seam::{Failure, Read};
use std::sync::Mutex;
use std::task::Poll;
use vortex_array::arrays::{BoolArray,StructArray};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::ArrayRef;
use vortex_functions::expr::is_null;
use scandal::plan::{AggRequest, Emit};

type Reads = Arc<Mutex<Vec<Read<Engine>>>>;
type Live = Scan<Engine,Lattice>;

fn start(mut l:Lattice, files:usize, mem:usize, slots:usize, workers:usize) -> (Live, Reads, Budget<Engine>) {
    l.sources = (0..files).map(|i| Object { name:vec![i as u8],revision:vec![1] }).collect();
    let reads = Reads::default();
    let held = reads.clone();
    let bank = Arc::new(Mutex::new(Bank::new(mem,slots,move |batch| held.lock().unwrap().extend(batch))));
    let link = Arc::new(Link::new(Estimate {latency_ns:30_000_000,bytes_per_s:1_000_000_000}));
    let ordered = !l.bound_sensitive();
    (Scan::open(l,bank.clone(),Config {link,workers,ordered,..Default::default()}),reads,bank)
}

fn wave(s:&Live,q:&Reads) -> Vec<Read<Engine>> {
    let mut w = Worker::new(0);
    for _ in 0..1000 {
        if !matches!(s.turn(&mut w,&||0),Turned::Did) {
            return std::mem::take(&mut q.lock().unwrap())
        }
    }
    panic!("spin")
}

fn ok(r:Read<Engine>) {
    let n = r.span().len() as usize;
    r.take(0).complete(Ok(Bytes(vec![0;n].into())),0);
}

#[test]
fn validity_only() {
    let bits = Arc::new(Plan::array(8,DType::Bool(Nullability::NonNullable),Span {object:0,offset:8000,len:1},
        |_| Ok(BoolArray::from_iter([true;8]).into_array())));
    let a = ColumnPlan::nullable(Arc::new(data(8,0)),bits).unwrap();
    let l = lattice(group(vec![Arc::new(a),Arc::new(data(8,16384))]),Some(is_null(col("a"))),&[1],Wanted::All,None);
    let (s,q,_) = start(l,1,1<<20,8,1);
    let mut offsets = vec![];
    for r in wave(&s,&q) { offsets.push(r.span().bytes.start); ok(r); }
    assert!(wave(&s,&q).is_empty());
    assert!(matches!(s.next(0),Poll::Ready(None)));
    assert!(!offsets.contains(&0),"IS NULL cannot ever need a's values, got {offsets:?}");
}

#[test]
fn no_speculative_debt() {
    let l = lattice(group(vec![Arc::new(data(8,0)),Arc::new(data(8,8192))]),Some(lt("a",0)),&[1],Wanted::All,None);
    let (s,q,b) = start(l,1,4096,2,1);
    let reads = wave(&s,&q);
    let drawn = b.lock().unwrap().drawn();
    for r in reads { ok(r) }
    assert!(wave(&s,&q).is_empty());
    assert!(matches!(s.next(0),Poll::Ready(None)));
    assert_eq!(drawn,4096,"the guard fits, only the projection incurred debt");
}

#[test]
fn ranked_packed_payloads() {
    let dtype = ints([0]).dtype().clone();
    let decoded = Arc::new(AtomicI64::new(0));
    let groups = (0..32).map(|i| {
        let decoded = decoded.clone();
        let a = Plan::packed(100,dtype.clone(),Cell::read(Span {object:0,offset:i*8192,len:4096},
            move |_| {
                decoded.fetch_add(1,Relaxed);
                Ok(Step::Ready(ints(100*i as i64..100*i as i64+100),800))
            }));
        group(vec![Arc::new(a)])
    }).collect::<Vec<_>>();
    let plan = Arc::new(Plan::concat(groups[0].dtype().clone(),groups).unwrap());
    let z = planner::table((1..=32).map(|i|100*i).collect(),&(0..32).map(|i|
        Zone { min:Some((100*i as i64).into()), ..Default::default() }).collect::<Vec<_>>());
    let zones = Cell::ready(z);
    let plan = Arc::new(Arc::try_unwrap(plan).unwrap().with_evidence(Evidence::Zones(Arc::new(move |_| Some(zones.clone())))));
    let limit = Arc::new(AtomicI64::new(-1));
    let published = limit.clone();
    let expr = dynamic(CompareOperator::Lte,move || {
        let hi=published.load(Relaxed);
        (hi>=0).then(|| hi.into())
    },dtype,true,col("a"));
    let bound = Advice::new(expr.bind(plan.dtype()).unwrap()).unwrap();
    let mut l = lattice(plan,None,&[0],Wanted::Candidates(vec![bound]),None);
    l.best_first(FieldOrdinal(0).into(),false);
    let (s,q,_) = start(l,1,1<<30,64,4);
    let mut r = wave(&s,&q);
    let before = r.len();
    let head = r.iter().position(|v| v.span().bytes.start==0).unwrap();
    ok(r.remove(head));
    r.extend(wave(&s,&q));
    let Poll::Ready(Some(batch)) = s.next(0) else { panic!() };
    assert_eq!(batch.unwrap().rows,Rows::all(0..100));
    limit.store(99,Relaxed);
    let mut later = 0;
    for _ in 0..100 {
        for read in r.drain(..) { ok(read); }
        r = wave(&s,&q);
        while let Poll::Ready(Some(batch)) = s.next(0) { later+=batch.unwrap().rows.count(); }
        if s.ended() { break }
    }
    assert!(s.ended());
    eprintln!("payloads before first reply={before}, later candidate rows={later}, materialized={}",decoded.load(Relaxed));
    assert_eq!(before,4,"payloads before the first bound");
    assert_eq!(decoded.load(Relaxed),1,"a late bound must spare waiting payloads");
}

fn dir(counts:&'static [usize], widths:&'static [usize], bad:Option<usize>) -> Arc<Plan> {
    Arc::new(Directory::lazy(group(vec![ints([1])]).dtype().clone(),counts.len(),move |i| {
        let object = i as u32;
        Cell::trailer(object,1<<20,move |(tail,prefix)| {
            let n = widths[i];
            if tail.len()<n && prefix.is_none() {
                return Ok(Step::More(Span {object,offset:(1<<20)-n as u64,len:(n-tail.len()) as u32}))
            }
            assert!(tail.len()+prefix.map_or(0,|b| b.len())>=n);
            let a = ints(0..counts[i] as i64);
            let child = if Some(i)==bad {group(vec![a.clone(),a])} else {group(vec![a])};
            Ok(Step::Ready(child,0))
        })
    }))
}

#[test]
fn mixed_directory() {
    for fault in 0..7 {
        let p = dir(&[0,2,3,0,1],&[65536,90000,160000,65536,65536],(fault==3).then_some(2));
        let wanted = if fault==4 { Wanted::First(1) } else { Wanted::All };
        let l = lattice(p,None,&[0],wanted,None);
        let (s,q,b) = start(l,5,if fault==0 {1} else {1<<26},8,1);
        let mut rows = vec![];
        let mut err = false;
        let mut log = vec![];
        for _ in 0..50 {
            let reads = wave(&s,&q);
            for r in reads.into_iter().rev() {
                let i = r.name().object[0];
                log.push((i,r.span().len()));
                match (i,fault) {
                    (2,1) => r.take(0).complete(Ok(Bytes(vec![0;1].into())),0),
                    (2,2) => r.take(0).complete(Err(vortex_error::vortex_err!("bad trailer")),0),
                    (2,5) if r.span().bytes.end < 1<<20 => drop(r),
                    (2,6) => {s.cancel(Failure::Lost(0..1)); ok(r)}
                    _ => ok(r),
                }
            }
            while let Poll::Ready(Some(batch)) = s.next(0) {
                match batch { Ok(batch) => rows.push(batch.rows), Err(_) => err=true }
            }
            if s.ended() { break }
        }
        eprintln!("fault={fault} requests={log:?} rows={rows:?}");
        assert!(s.ended());
        assert_eq!(err,!matches!(fault,0|4));
        let t = Directory::STRIDE;
        if fault==0 { assert_eq!(rows,[Rows::all(t..t+2),Rows::all(2*t..2*t+3),Rows::all(4*t..4*t+1)]); }
        if fault==4 {
            assert_eq!(rows,[Rows::all(t..t+1)]);
            assert!(log.iter().all(|(i,_)| *i<=1));
        }
        assert_eq!(b.lock().unwrap().drawn(),0);
    }
}

#[test]
fn cold_outlier() {
    let l = lattice(dir(&[1;5],&[1048576,65536,65536,65536,65536],None),None,&[0],Wanted::All,None);
    let (s,q,_) = start(l,5,1,1,1);
    let mut log = vec![];
    for _ in 0..50 {
        for r in wave(&s,&q) {log.push((r.name().object[0],r.span().len())); ok(r);}
        while let Poll::Ready(Some(b)) = s.next(0) { b.unwrap(); }
        if s.ended() { break }
    }
    assert!(s.ended());
    assert_eq!(log.last(),Some(&(4,65536)),"outlier still buying whole files {log:?}");
}

#[test]
fn empty_directory_count() {
    let p = dir(&[0;4],&[65536;4],None);
    let scan = ScanQuery {rows:None,filter:None,ordered:true,wanted:Wanted::All,
        emit:Emit::scalar_aggregate(vec![AggRequest::row_count()])};
    let l = Lattice::new(b"empty",p,scan,SESSION.clone()).unwrap();
    let (s,q,_) = start(l,4,1<<24,8,1);
    assert_eq!(partials(&s,&q),[0]);
}

fn partials(s:&Live,q:&Reads) -> Vec<u64> {
    let mut sums=vec![];
    let mut ctx=ExecutionCtx::new(SESSION.clone());
    for _ in 0..50 {
        for r in wave(s,q).into_iter().rev() {ok(r)}
        while let Poll::Ready(Some(b)) = s.next(0) {
            let a = b.unwrap().value.downcast_ref::<ArrayRef>().unwrap().clone().execute::<StructArray>(&mut ctx).unwrap();
            sums.push(a.unmasked_field(0).execute_scalar(0,&mut ctx).unwrap().as_primitive().as_::<u64>().unwrap());
        }
        if s.ended() { break }
    }
    assert!(s.ended());
    sums
}

#[test]
fn mixed_count() {
    for cutoff in [0i64,1,2,3] {
        let p = dir(&[0,2,3,0,1,0],&[65536,90000,160000,65536,65536,65536],None);
        let scan = ScanQuery {rows:None,filter:Some(lt("a",cutoff).bind(p.dtype()).unwrap()),ordered:true,wanted:Wanted::All,
            emit:Emit::scalar_aggregate(vec![AggRequest::row_count()])};
        let l = Lattice::new(b"mixed",p,scan,SESSION.clone()).unwrap();
        let (s,q,_) = start(l,6,1<<24,8,1);
        let parts = partials(&s,&q);
        assert_eq!(parts.iter().sum::<u64>(),[0,3,5,6][cutoff as usize]);
        if cutoff==0 {assert_eq!(parts,[0]);}
    }
}

#[test]
fn refill_prefers_required_guard() {
    let groups = (0..2).map(|i| {
        let at = i*65536;
        let range = |offset| Span {object:0,offset:at+offset,len:4096};
        let guard = Plan::array(8,ints([0]).dtype().clone(),(range(16384),range(32768)),
            |_| Ok(PrimitiveArray::from_iter(0i64..8).into_array()));
        group(vec![Arc::new(data(8,at)),Arc::new(guard)])
    }).collect::<Vec<_>>();
    let p = Arc::new(Plan::concat(groups[0].dtype().clone(),groups).unwrap());
    let (s,q,_) = start(lattice(p,Some(lt("b",0)),&[0],Wanted::All,None),1,1<<26,2,1);
    let mut r = wave(&s,&q);
    assert_eq!(r.len(),2);
    assert_eq!(s.transfers(),2,"both regions must already be parked");
    ok(r.pop().unwrap());
    let next = wave(&s,&q);
    s.cancel(Failure::Lost(0..1));
    assert_eq!(next.len(),1);
    assert!(next[0].span().bytes.start>=65536,"projection ahead of queued guard {next:?}");
}

#[test]
fn bounded_nested_discovery() {
    let calls = Arc::new(AtomicI64::new(0));
    let visits = calls.clone();
    let inner = Arc::new(Plan::lazy(ints([1]).dtype().clone(),(1..=1000).collect::<Vec<_>>().into(),move |i| {
        visits.fetch_add(1,Relaxed);
        Ok(Arc::new(data(1,(i as u64+1)*8192)))
    }).unwrap());
    let outer = Arc::new(Plan::concat(inner.dtype().clone(),vec![inner]).unwrap());
    let p = group(vec![Arc::new(data(1000,0)),outer]);
    let (s,q,_) = start(lattice(p,Some(lt("a",0)),&[1],Wanted::All,None),1,1<<26,2,1);
    let r = wave(&s,&q);
    assert_eq!(r.len(),2,"the first projection page fits beside the guard");
    for read in r { ok(read) }
    assert!(wave(&s,&q).is_empty());
    assert!(matches!(s.next(0),Poll::Ready(None)));
    assert!(calls.load(Relaxed)<=2,"visited {} pages before one guard",calls.load(Relaxed));
}

#[test]
fn one_in_a_thousand() {
    let calls = Arc::new(AtomicI64::new(0));
    let pages = (0..10).map(|i| {
        let opens = calls.clone();
        Arc::new(Plan::array(100,ints([0]).dtype().clone(),Span {object:0,offset:(i+1)*8192,len:4096},
            move |_| {
                opens.fetch_add(1,Relaxed);
                Ok(PrimitiveArray::from_iter(0i64..100).into_array())
            }))
    }).collect::<Vec<_>>();
    let output = Arc::new(Plan::concat(pages[0].dtype().clone(),pages).unwrap());
    let p = group(vec![Arc::new(data(1000,0)),output]);
    let l = lattice(p,Some(lt("a",1)),&[1],Wanted::All,None);
    let (s,q,b) = start(l,1,1<<26,32,1);
    let mut r = wave(&s,&q);
    let bytes:u64 = r.iter().map(|x|x.span().len()).sum();
    eprintln!("sparse {bytes} bytes");
    let guard = r.remove(r.iter().position(|x|x.span().bytes.start==0).unwrap());
    for read in r.into_iter().rev() { ok(read); assert!(wave(&s,&q).is_empty()); }
    assert_eq!(calls.load(Relaxed),0);
    ok(guard);
    assert!(wave(&s,&q).is_empty());
    let Poll::Ready(Some(batch)) = s.next(0) else { panic!() };
    assert_eq!(batch.unwrap().rows,Rows::all(0..1));
    assert_eq!(calls.load(Relaxed),1);
    assert!(matches!(s.next(0),Poll::Ready(None)));
    assert_eq!(b.lock().unwrap().drawn(),0);
}

#[test]
fn filtered_aligned_pages() {
    let n = crate::policy::BATCH_ROWS;
    let chunks = |at:u64| Arc::new(Plan::concat(ints([1]).dtype().clone(),
        (0u64..4).map(|i| Arc::new(data(n,at+i*8192))).collect()).unwrap());
    for keep in [0,1,100] {
        let p = group(vec![chunks(0),chunks(65536)]);
        // D83 starts whole. Request the four batches this test exercises.
        let mut l = lattice(p,Some(lt("a",keep)),&[1],Wanted::All,None);
        l.batch = n;
        let (s,q,b) = start(l,1,1<<27,16,1);
        let mut rows = vec![];
        let mut offsets = vec![];
        for _ in 0..50 {
            for r in wave(&s,&q).into_iter().rev() {
                offsets.push(r.span().bytes.start);
                if keep==0 && r.span().bytes.start>=65536 { drop(r) } else { ok(r) }
            }
            while let Poll::Ready(Some(batch)) = s.next(0) { rows.push(batch.unwrap().rows); }
            if s.ended() { break }
        }
        eprintln!("keep={keep} requests={offsets:?}");
        assert!(s.ended());
        assert_eq!(rows,(0..4).filter(|_|keep>0).map(|i|Rows::all(i*n..i*n+keep as u64)).collect::<Vec<_>>());
        assert_eq!(b.lock().unwrap().drawn(),0);
    }
}

#[test]
fn dictionary_can_exclude_without_opening_codes() {
    let calls = Arc::new(AtomicI64::new(0));
    let opens = calls.clone();
    let dtype = ints([1]).dtype().clone();
    let codes = Plan::array(16,dtype.clone(),Span {object:0,offset:8192,len:4096},move |_| {
        opens.fetch_add(1,Relaxed);
        Ok(PrimitiveArray::from_iter((0..16).map(|i| i%2i64)).into_array())
    });
    let values = ColumnPlan::deferred_array(dtype,Cell::read(Span {object:0,offset:0,len:32},
        |_| Ok(Step::Ready(PrimitiveArray::from_iter([3i64,7]).into_array(),16))));
    let dict = Arc::new(ColumnPlan::dict(Arc::new(codes),values).unwrap());
    let l = lattice(group(vec![dict]),Some(lt("a",2)),&[0],Wanted::All,None);
    let (s,q,_) = start(l,1,1<<20,8,1);
    let mut r = wave(&s,&q);
    r.sort_by_key(|v|v.span().bytes.start);
    assert_eq!(r.len(),2);
    ok(r.pop().unwrap());
    assert!(wave(&s,&q).is_empty());
    let early = calls.load(Relaxed);
    ok(r.pop().unwrap());
    assert!(wave(&s,&q).is_empty());
    assert!(matches!(s.next(0),Poll::Ready(None)));
    assert_eq!(early,0,"the codes were decoded before the entry proof");
}

#[test]
fn sparse_nonempty_batches_do_not_make_every_page_certain() {
    for sample in [None,Some(0),Some(1000)] {
        let pages = (0..10).map(|i| Arc::new(Plan::array(100,ints([0]).dtype().clone(),
            Span {object:0,offset:(i+1)<<23,len:4<<20},
            |_| Ok(PrimitiveArray::from_iter(0i64..100).into_array())))).collect::<Vec<_>>();
        let output = Arc::new(Plan::concat(pages[0].dtype().clone(),pages).unwrap());
        let p = group(vec![Arc::new(data(1000,0)),output]);
        let l = lattice(p,Some(lt("a",1)),&[1],Wanted::All,None);
        if let Some(ns) = sample { l.ledger.filtered((ConditionId(0).into(),0),1000,999,ns); }
        let (s,q,_) = start(l,1,1<<28,32,1);
        let reads = wave(&s,&q);
        let projection = reads.iter().filter(|r| r.span().bytes.start!=0).map(|r| r.span().len()).sum::<u64>();
        s.cancel(Failure::Lost(0..1));
        eprintln!("sample={sample:?} projection bytes={projection}");
        // Row observations are useful even on a clockless host.
        if sample.is_some() { assert!(projection <= 2*(4<<20)); }
        // Only one of ten pages can be used. Even saving an entire round
        // trip buys fewer bytes than the nine unnecessary pages cost.
        assert!(projection.saturating_sub(4<<20) < 30_000_000);
    }
}

#[test]
fn width_lives_with_lattice() {
    let plan = dir(&[1;2],&[65536,160000],None);
    let new = || {
        let mut l = lattice(plan.clone(),None,&[0],Wanted::All,None);
        l.sources = (0..2).map(|i| Object {name:vec![i],revision:vec![]}).collect();
        l
    };
    let run = |l:&Lattice| {
        let mut requests = vec![];
        let out = crate::lattice::Serial { clock:&||0,pick:None,fetch:&mut |_,s| {
            requests.push(s.len());
            Ok(Bytes(vec![0;s.len() as usize].into()))
        }}.run_by_rank(l,1).unwrap();
        assert!(out.batches.iter().all(Result::is_ok));
        requests
    };
    let l = new();
    assert_eq!(run(&l),[65536,65536,94464]);
    assert_eq!(run(&l),[160000,160000]);
    assert_eq!(run(&new()),[65536,65536,94464]);
}

#[test]
fn rejected_pages_spend_one_scan_allowance_even_without_clock_samples() {
    let groups = (0..32).map(|i| {
        let at = i*65536;
        group(vec![Arc::new(data(8,at)),Arc::new(data(8,at+8192))])
    }).collect::<Vec<_>>();
    let p = Arc::new(Plan::concat(groups[0].dtype().clone(),groups).unwrap());
    let (s,q,b) = start(lattice(p,Some(lt("a",0)),&[1],Wanted::All,None),1,32768,2,1);
    let mut unused = 0;
    for _ in 0..100 {
        for read in wave(&s,&q) {
            if read.span().bytes.start%65536 == 8192 { unused += read.span().len(); }
            ok(read)
        }
        assert!(!matches!(s.next(0),Poll::Ready(Some(_))));
        if s.ended() { break }
    }
    assert!(s.ended());
    assert!((4096..=32768).contains(&unused));
    assert_eq!(b.lock().unwrap().drawn(),0);
}

#[test]
fn funded_trailers_recover_from_a_large_file() {
    let l = lattice(dir(&[1;8],&[160000,160000,160000,65536,65536,65536,65536,65536],None),None,&[0],Wanted::All,None);
    let (s,q,b) = start(l,8,1<<24,1,1);
    let mut reads = vec![];
    for _ in 0..50 {
        for r in wave(&s,&q) { reads.push((r.name().object[0],r.span().len())); ok(r); }
        while let Poll::Ready(Some(batch)) = s.next(0) { batch.unwrap(); }
        if s.ended() { break }
    }
    assert!(s.ended());
    assert!(reads.iter().any(|&(i,n)| i>=1 && n==160000),"{reads:?}");
    assert_eq!(reads.last(),Some(&(7,65536)),"{reads:?}");
    assert_eq!(b.lock().unwrap().drawn(),0);
}

#[test]
fn adjacent_output_can_share_a_guard_but_not_its_debt() {
    for (credit,expected) in [(1,4096),(8192,8192)] {
        let p = group(vec![Arc::new(data(8,0)),Arc::new(data(8,4096))]);
        let (s,q,b) = start(lattice(p,Some(lt("a",0)),&[1],Wanted::All,None),1,credit,2,1);
        let mut reads = wave(&s,&q);
        assert_eq!(reads.len(),1);
        let r = reads.pop().unwrap();
        assert_eq!(r.span().len(),expected);
        ok(r);
        assert!(wave(&s,&q).is_empty());
        assert!(matches!(s.next(0),Poll::Ready(None)));
        assert_eq!(b.lock().unwrap().drawn(),0);
    }
}

#[test]
fn aligned_pages_share_one_offer_and_refund_only_the_requested_slices() {
    let pages = vec![Arc::new(data(4,8192)),Arc::new(data(4,12292))];
    let output = Arc::new(Plan::concat(pages[0].dtype().clone(),pages).unwrap());
    let p = group(vec![Arc::new(data(8,0)),output]);
    let (s,q,b) = start(lattice(p,Some(lt("a",8)),&[1],Wanted::All,None),1,1<<20,4,1);
    let mut reads = wave(&s,&q);
    reads.sort_by_key(|r| r.span().bytes.start);
    assert_eq!(reads.iter().map(|r| r.span().bytes.clone()).collect::<Vec<_>>(),[0..4096,8192..16388]);
    for read in reads.into_iter().rev() { ok(read); }
    let mut rows = 0;
    for _ in 0..8 {
        assert!(wave(&s,&q).is_empty());
        while let Poll::Ready(Some(batch)) = s.next(0) { rows += batch.unwrap().rows.count(); }
        if s.ended() { break }
    }
    assert!(s.ended());
    assert_eq!(rows,8);
    assert_eq!(b.lock().unwrap().drawn(),0);
}

#[test]
fn projecting_the_guard_leaves_the_spare_slot_for_an_offer() {
    let p = group(vec![Arc::new(data(8,0)),Arc::new(data(8,8192))]);
    let (s,q,_) = start(lattice(p,Some(lt("a",0)),&[0,1],Wanted::All,None),1,1<<20,2,1);
    let reads = wave(&s,&q);
    let offsets = reads.iter().map(|r|r.span().bytes.start).collect::<Vec<_>>();
    s.cancel(Failure::Lost(0..1));
    assert_eq!(offsets,[0,8192]);
}
