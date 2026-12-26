use super::*;
use crate::fields::Path;
use crate::lattice::Object;
use crate::plan::Children;
use crate::scan::{self, Wanted};
use scandal::plan::FieldOrdinal;
use std::sync::mpsc;
use vortex_array::{IntoArray, arrays::PrimitiveArray, dtype::{DType, PType, StructFields, Nullability::NonNullable}};

#[test]
fn one_poller_sleeps_for_joined_read_and_shares_its_failure() {
    for fault in ["", "file unavailable", "bad payload"] {
        let dtype = DType::Primitive(PType::I64,NonNullable);
        let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
        let fields = (0..2).map(|i| Arc::new(Plan::array(4,dtype.clone(),
            Span { object:0,offset:i,len:1 },move |_| {
                if fault == "bad payload" { return Err(vortex_err!("bad payload")) }
                Ok(PrimitiveArray::from_iter(0..4i64).into_array())
            }))).collect();
        let plan = Arc::new(Plan::group(4,root.clone(),Children::resident(fields)).unwrap());
        let query = Query { rows:None, filter:None, ordered:false, wanted:Wanted::All,
            emit:Path::project(&root,vec![FieldOrdinal(0).into(),FieldOrdinal(1).into()]).unwrap() };
        let (tx,rx) = mpsc::channel();
        let bank = scan::Bank::new(1024,8,move |jobs| tx.send(jobs).unwrap());
        let bells = Arc::new(AtomicUsize::new(0));
        let ring = bells.clone();
        let config = Config { engine:scan::Engine::Cursor, bank:Some(bank), workers:128,
            objects:vec![Object { name:vec![1],revision:vec![0] }],
            notify:Arc::new(move || { ring.fetch_add(1,Relaxed); }),
            ..Config::new(scandal::session::new_scan_session()) };
        let scan = scan::Scan::open(plan,query,config).unwrap();
        let mut worker = scan.worker();
        let mut step = || loop {
            match worker.step(||0,0) {
                Ok(Progress::Continue) => (),
                other => return other,
            }
        };
        assert!(matches!(step(),Ok(Progress::Idle)));
        let mut reads = rx.try_recv().unwrap();
        assert_eq!(reads.len(),1);
        let read = reads.pop().unwrap();
        assert_eq!(read.span().bytes,0..2);
        let before = bells.load(Relaxed);
        let result = if fault == "file unavailable" { Err(vortex_err!("file unavailable")) }
            else { Ok(Bytes(vec![0,1].into())) };
        read.take(1).complete(result,2);
        assert!(bells.load(Relaxed)>before);
        if fault.is_empty() {
            assert!(matches!(step(),Ok(Progress::Output(b)) if b.rows.len()==4));
            assert!(matches!(step(),Ok(Progress::Done)));
        } else {
            assert!(matches!(step(),Err(e) if e.to_string().contains(fault)));
            assert!(matches!(scan.worker().step(||0,0),Err(e) if e.to_string().contains(fault)));
        }
    }
}
