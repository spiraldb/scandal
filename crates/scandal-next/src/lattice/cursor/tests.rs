use super::*;
use crate::condition::{Zone, InclusiveUpper};
use crate::plan::{Plan, Children, Cell, Evidence, Span};
use crate::scan::{Query, Wanted};
use crate::lattice::Engine;
use scandal_next_core::{Bank, Config, Scan, Worker};
use std::sync::Mutex;
use std::hash::{BuildHasher, RandomState};
use scandal::plan::{AggRequest, Emit, FieldOrdinal, SumWidth};
use std::sync::OnceLock;
use std::thread;
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::dtype::{DType, DecimalDType, Nullability::{NonNullable,Nullable}, PType, StructFields};
use vortex_array::scalar::{Scalar, DecimalValue};

#[test]
fn cursor_zones() {
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x"].into(), vec![dtype.clone()]),NonNullable);
    let zones = (0i64..16384).map(|i| Zone {
        sum: Some(Scalar::decimal(DecimalValue::I128(i128::from(i)*64),DecimalDType::new(39,0),Nullable)),
        min: Some(i.into()), upper: Some(InclusiveUpper(i.into())),
        null_count: Some(0), min_exact: true, max_exact: true, ..Default::default()
    }).collect::<Vec<_>>();
    let table = ZoneTable::from_zones(dtype.clone(),(1..=16384).map(|i| i*64).collect(),
                                      &zones,&mut ctx).unwrap();
    let column = Plan::array(1<<20,dtype,Span { object:0,offset:0,len:1 }, |_| panic!("payload"));
    let cell = Cell::ready(table);
    let plan = Plan::group(1<<20,root.clone(),Children::resident(vec![Arc::new(column)])).unwrap()
        .with_evidence(Evidence::Zones(Arc::new(move |_| Some(cell.clone()))));
    let sum = AggRequest::top_field(&root,FieldOrdinal(0),IntegerSum.bind(SumWidth::Wide)).unwrap();
    let plan = Arc::new(plan);
    let lattice = || {
        let query = Query { rows:None, filter:None, emit:Emit::scalar_aggregate(vec![sum.clone()]),
                            ordered:false, wanted:Wanted::All };
        let mut l = Lattice::new(b"zones",plan.clone(),query,session.clone()).unwrap();
        l.sources.push(crate::lattice::Object { name:vec![0],revision:vec![0] });
        l
    };
    let mut value = |a:&ArrayRef| IntegerSum::wide_value(&crate::recipes::partial(a,0,&mut ctx).unwrap()).unwrap().unwrap();
    let rng = RandomState::new();
    for n in [1,2,8,32] {
        let bank = Bank::<Engine>::new(1<<30,16, |_| panic!("payload read"));
        let control = Scan::open(lattice(),Arc::new(Mutex::new(bank)),Config { workers:n,ordered:false,..Config::default() });
        let mut workers: Vec<_> = (0..n).map(Worker::new).collect();
        let mut expected = 0;
        for turn in 0..100_000 {
            let seat = rng.hash_one(turn) as usize % n;
            let _ = control.turn(&mut workers[seat],&|| 0);
            match control.next(0) {
                Poll::Ready(Some(batch)) => expected += value(batch.unwrap().value.downcast_ref().unwrap()),
                Poll::Ready(None) => break,
                Poll::Pending => (),
            }
        }
        assert!(control.ended());
        assert_eq!(expected, 8_589_410_304);
        let l = lattice();
        let threads: Arc<Vec<OnceLock<thread::Thread>>> = Arc::new((0..n).map(|_| OnceLock::new()).collect());
        let ring = threads.clone();
        let scan = l.zones(n,move |i| ring[i].get().unwrap().unpark(),1);
        thread::scope(|s| {
            for i in 0..n {
                let (threads,l,scan,rng) = (&threads,&l,&scan,&rng);
                s.spawn(move || {
                    threads[i].set(thread::current()).unwrap();
                    let mut turn = 0;
                    loop {
                        turn += 1;
                        if rng.hash_one((turn,i)) % 3 == 0 { thread::yield_now() }
                        match l.poll_zones(scan,i) {
                            Poll::Pending => thread::park(),
                            Poll::Ready(Ok(true)) => (),
                            Poll::Ready(Ok(false)) => break,
                            _ => panic!(),
                        }
                    }
                });
            }
        });
        let partials = Lattice::zone_partials(scan).collect::<Vec<_>>();
        assert!(partials.len() <= n);
        assert_eq!(partials.iter().map(&mut value).sum::<i128>(), expected);
    }
}
