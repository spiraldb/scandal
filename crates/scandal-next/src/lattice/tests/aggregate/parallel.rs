use super::*;
use std::sync::Mutex;
use std::task::Poll;
use scandal_next_core::{Bank,Config,Scan,Turned,Worker};

#[test]
fn scalar_partials_share_a_wave_across_workers() {
    check(false);
    check(true);
}

fn check(filtered:bool) {
    let groups = (0..16).map(|i| group(vec![Arc::new(data(i*131072,1))])).collect::<Vec<_>>();
    let mut p = Plan::concat(groups[0].dtype().clone(),groups).unwrap();
    let (filter,measure,expected) = if filtered {
        // The footer cannot settle a single group, but its tables remain live.
        let zones = ZoneTable::from_zones(ints([0]).dtype().clone(),
            (1..=16).map(|i| i*4).collect::<Vec<_>>().into(),&vec![claim(1);16],
            &mut ExecutionCtx::new(SESSION.clone())).unwrap();
        let cell = Cell::ready(zones);
        p = p.with_evidence(Evidence::Zones(Arc::new(move |_| Some(cell.clone()))));
        (Some(lt("a",3).bind(p.dtype()).unwrap()),AggRequest::row_count(),32)
    } else {
        let sum = AggRequest::top_field(p.dtype(),FieldOrdinal(0),Sum.bind(Default::default())).unwrap();
        (None,sum,160)
    };
    let query = ScanQuery { rows:None, filter, emit:Emit::scalar_aggregate(vec![measure]),
        ordered:false, wanted:Wanted::All };
    let (total,_,_,parallel) = drive(Arc::new(p),query);
    assert!(parallel);
    assert_eq!(total,expected);
}

#[test]
fn scalar_workers_share_one_group_at_page_ends() {
    let n = 4 * crate::policy::BATCH_ROWS;
    let pages = (0..8).map(|i| Arc::new(Plan::array(n,ints([0]).dtype().clone(),
        Span { object:0,offset:i*131072,len:4096 },
        move |_| Ok(PrimitiveArray::from_iter(std::iter::repeat_n(1i64,n as usize)).into_array())))).collect();
    let a = Plan::concat(ints([0]).dtype().clone(),pages).unwrap();
    let p = group(vec![Arc::new(a)]);
    let sum = AggRequest::top_field(p.dtype(),FieldOrdinal(0),Sum.bind(Default::default())).unwrap();
    let query = ScanQuery { rows:None,filter:None,emit:Emit::scalar_aggregate(vec![sum]),
        ordered:false,wanted:Wanted::All };
    let (total,partials,reads,parallel) = drive(p,query);
    assert!(parallel);
    assert_eq!(total,8*n as i64);
    assert!((2..=8).contains(&partials));
    assert_eq!(reads,8);
}

fn drive(p:Arc<Plan>, query:ScanQuery) -> (i64,usize,usize,bool) {
    let mut lattice = Lattice::new(b"sum",p,query,SESSION.clone()).unwrap();
    lattice.sources.push(Object { name:b"sum".to_vec(),revision:vec![] });
    let reads = Arc::new(Mutex::new(vec![]));
    let held = reads.clone();
    let bank = Bank::new(1<<30,16,move |batch| held.lock().unwrap().extend(batch));
    let config = Config { workers:4, ordered:false, ..Config::default() };
    let scan = Scan::open(lattice,Arc::new(Mutex::new(bank)),config);
    let mut workers = [0,1,2,3].map(Worker::new);
    let mut active = 0b1111;
    let mut total = 0;
    let mut partials = 0;
    let mut requests = 0;
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let mut parallel = false;
    while !scan.ended() {
        let mut makers = HashSet::new();
        // Withhold the next wave until every driven worker has parked.
        while active != 0 {
            for (i,worker) in workers.iter_mut().enumerate() {
                if active & (1<<i) == 0 { continue }
                if !matches!(scan.turn(worker,&||0),Turned::Did) { active &= !(1<<i); }
                if let Poll::Ready(Some(batch)) = scan.next(0) {
                    let batch = batch.unwrap();
                    let array = batch.value.downcast_ref::<ArrayRef>().unwrap();
                    total += crate::recipes::partial(array,0,&mut ctx).unwrap().as_primitive().as_::<i64>().unwrap();
                    makers.insert(i);
                    partials += 1;
                }
                active |= scan.take_wakes();
            }
        }
        parallel |= makers.len() > 1;
        for read in reads.lock().unwrap().drain(..) {
            requests += 1;
            let len = read.span().len() as usize;
            read.take(0).complete(Ok(Bytes(vec![0;len].into())),0);
        }
        active = scan.take_wakes();
        assert!(scan.ended() || active != 0,"no worker woke after landing");
    }
    (total,partials,requests,parallel)
}

#[test]
fn one_region_mixes_exact_and_decoded_zones_per_measure() {
    let zones = ZoneTable::from_zones(ints([0]).dtype().clone(),[4,8,12].into(),&[
        Zone { min_exact:true,..claim(5) }, claim(1), Zone { max_exact:true,..claim(9) }
    ],&mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let pages = [5,1,9].into_iter().enumerate().map(|(i,n)| Arc::new(data(i as u64*131072,n))).collect();
    let a = Plan::concat(ints([0]).dtype().clone(),pages).unwrap()
        .with_evidence(Evidence::zones(Cell::ready(zones)));
    let p = group(vec![Arc::new(a)]);
    let min = AggRequest::top_field(p.dtype(),FieldOrdinal(0),Min.bind(Default::default())).unwrap();
    let max = AggRequest::top_field(p.dtype(),FieldOrdinal(0),Max.bind(Default::default())).unwrap();
    let (rows,reads) = run(p,Emit::scalar_aggregate(vec![min,max,AggRequest::row_count()]),None,Wanted::All);
    assert_eq!(rows.len(),1);
    assert_eq!(rows[0][0].as_primitive().as_::<i64>(),Some(1));
    assert_eq!(rows[0][1].as_primitive().as_::<i64>(),Some(12));
    assert_eq!(rows[0][2].as_primitive().as_::<u64>(),Some(12));
    assert_eq!(reads,[131072]);
}

#[test]
fn rejected_constant_keys_do_not_split_one_group_pass() {
    let absent = Zone { min:Some(9i64.into()),upper:Some(InclusiveUpper(9i64.into())),null_count:Some(0),..Default::default() };
    let zones = ZoneTable::from_zones(ints([0]).dtype().clone(),[2,4,6].into(),
        &[claim(1),absent,claim(1)],&mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let key = Plan::array(6,ints([0]).dtype().clone(),Span {object:0,offset:0,len:1024},
        |_| Ok(PrimitiveArray::from_iter([1i64,2,9,9,1,2]).into_array()))
        .with_evidence(Evidence::zones(Cell::ready(zones)));
    let p = group(vec![Arc::new(key)]);
    let emit = Emit::grouped_aggregate(vec![col("a").bind(p.dtype()).unwrap()],vec![AggRequest::row_count()]).unwrap();
    let (rows,reads) = run(p,emit,Some(lt("a",5)),Wanted::All);
    assert_eq!(reads,[0]);
    assert_eq!(rows.len(),2);
    assert!(rows.iter().all(|r| r[1] == 2u64.into()));
}

#[test]
fn idle_workers_do_not_break_a_whole_group_certificate() {
    let n = 4 * crate::policy::BATCH_ROWS;
    let pages = (0..8).map(|i| Arc::new(Plan::array(n,ints([0]).dtype().clone(),
        Span { object:0,offset:i*131072,len:4096 },|_| panic!("maximum is certified")))).collect();
    let zones = ZoneTable::from_zones(ints([0]).dtype().clone(),[8*n].into(),
        &[Zone { max_exact:true,..claim(1) }],&mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let a = Plan::concat(ints([0]).dtype().clone(),pages).unwrap()
        .with_evidence(Evidence::zones(Cell::ready(zones)));
    let p = group(vec![Arc::new(a)]);
    let max = AggRequest::top_field(p.dtype(),FieldOrdinal(0),Max.bind(Default::default())).unwrap();
    let query = ScanQuery { rows:None,filter:None,emit:Emit::scalar_aggregate(vec![max]),
        ordered:false,wanted:Wanted::All };
    assert_eq!(drive(p,query),(4,1,0,false));
}

#[test]
fn scalar_division_does_not_rebuild_guards_over_later_groups() {
    let g = group(vec![ints(0..16),ints(0..16)]);
    let p = Plan::concat(g.dtype().clone(),vec![g.clone(),g]).unwrap();
    let query = ScanQuery { rows:None,filter:Some(and(lt("a",8),lt("b",4)).bind(p.dtype()).unwrap()),
        emit:Emit::scalar_aggregate(vec![AggRequest::row_count()]),ordered:false,wanted:Wanted::All };
    let mut l = Lattice::new(b"count",Arc::new(p),query,SESSION.clone()).unwrap();
    l.batch = 8;
    let (rows,mut f) = l.open();
    let region = Region { rows };
    let first = f.path[0].piece(0).unwrap();
    f.visit(&l,first);
    let all = RowSet::from_range(0..16);
    f.rows.settle(0..16,Some(ConditionId(0)),&all,&RowSet::from_range(0..8));
    // Coverage of the current group is cached. Deciding whether to
    // split must neither build masks for the suffix nor evict this one.
    f.undecided(&l,0..16);
    crate::lattice::work::take();
    assert!(matches!(l.next(&region,&mut f,&[],&Script),Ask::Enter(_)));
    assert_eq!(crate::lattice::work::take()[0].guard_checks,0);
}
