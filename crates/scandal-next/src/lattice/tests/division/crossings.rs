//! Unopened inputs, shared page prices and work left after a cut.
use super::*;
use scandal::{AggRequest, Emit};
use scandal_next_core::seam::Work;

struct Late;

impl Codec for Late {
    type Inputs = Cell<()>;
    type Opened = ();
    fn dtype(&self) -> DType { ints([1]).dtype().clone() }
    fn cuts(&self,_:u32,opened:Option<&()>) -> Cuts {
        if opened.is_some() { Cuts::Anywhere } else { Cuts::Unknown }
    }
    fn open(&self,_:u32,_:Arc<()>) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready((),0))
    }
    fn decode(&self,run:Run<'_,()>,_:&mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let rows = run.iter().flat_map(|p| p.rows.start as i64..p.rows.end as i64);
        Ok(PrimitiveArray::from_iter(rows).into_array())
    }
}

fn late(n:u64) -> Arc<ColumnPlan> {
    Arc::new(ColumnPlan::leaf(n,Arc::new(Late).leaf(0,Cell::ready(()))))
}

fn halves(n:u64) -> Arc<ColumnPlan> {
    let mid = n as i64/2;
    Arc::new(ColumnPlan::concat(ints([1]).dtype().clone(),vec![ints(0..mid),ints(mid..n as i64)]).unwrap())
}

#[test]
fn filter_on_an_unopened_leaf_still_divides() {
    let n = 32*BATCH_ROWS;
    let l = lattice(group(vec![late(n),halves(n)]),Some(lt("a",n as i64-1)),&[1],Wanted::All,None);
    assert!(drain(&scan(l,8)).len() > 1);
}

#[test]
fn grouping_on_an_unopened_leaf_still_divides() {
    let n = 64*BATCH_ROWS;
    let p = group(vec![late(n),halves(n)]);
    let keys = ["a","b"].map(|c| col(c).bind(p.dtype()).unwrap()).to_vec();
    let emit = Emit::grouped_aggregate(keys,vec![AggRequest::row_count()]).unwrap();
    let q = ScanQuery {rows:None,filter:None,emit,ordered:false,wanted:Wanted::All};
    assert!(drain(&scan(Lattice::new(b"g",p,q,SESSION.clone()).unwrap(),8)).len() > 1);
}

#[test]
fn a_measured_rate_is_not_multiplied_by_the_page_again() {
    let page = Arc::new(ColumnPlan::leaf(1024,Arc::new(Encoded(AtomicI64::new(0))).leaf(1024,Cell::ready(()))));
    let l = lattice(group(vec![page,ints(0..1024)]),Some(and(lt("a",1),lt("b",1))),&[],Wanted::All,None);
    for (id,rejected,ns) in [(0,5,3_000),(1,10,10_000),(1,0,10_000)] {
        l.ledger.filtered((crate::lattice::Goal::Test(ConditionId(id)),0),10,rejected,ns);
    }
    let (span,mut f) = l.open();
    f.fields(&l,&l.fields).unwrap();
    f.rows.settle(span.clone(),None,&RowSet::from_range(span.clone()),&RowSet::from_range(0..10));
    assert_eq!(l.choose(&l.ledger.rates.load(),&f,span,None,&mut Missing::new(&Script)).0.goal,ConditionId(0).into());
}

#[test]
fn early_release_keeps_a_crossing_page_out_of_a_private_run() {
    let n = 32*BATCH_ROWS;
    let pages = vec![late(n/4),late(3*n/4)];
    let col = Arc::new(ColumnPlan::concat(pages[0].dtype().clone(),pages).unwrap());
    let l = lattice(group(vec![halves(n),col]),None,&[0,1],Wanted::All,None);
    let (rows,mut f) = l.open();
    let r = Region { rows };
    let Ask::Divide(at) = l.next(&r,&mut f,&[],&Starved) else { panic!() };
    assert_eq!(at,n/2);
    let (mut left,_) = l.split(&r,f,at);
    let Some(Ask::Enter(pack)) = left.unlock(&l,0..at).unwrap() else { panic!() };
    let crossing = left.path.last().unwrap().column(1).child(1).unwrap();
    let layout = pack.layout();
    assert!((0..layout.len()).any(|i| layout.get(i as u32).unwrap().work == Work::Decode(crossing.at.own)));
}

#[test]
fn a_full_queue_does_not_commit_the_entire_filter_tail() {
    struct Busy;
    impl Standings for Busy {
        fn request_limit(&self) -> usize { 16 }
        fn link(&self) -> scandal_next_core::Estimate { Script.link() }
        fn cost(&self, spans:&[scandal_next_core::seam::Span]) -> i128 { Script.cost(spans) }
        fn standing(&self, at:u16, slot:u32) -> Option<Standing> { Script.standing(at,slot) }
    }
    let page = ints(0..BATCH_ROWS as i64);
    let col = Arc::new(ColumnPlan::concat(page.dtype().clone(),vec![page;32]).unwrap());
    let l = lattice(group(vec![col.clone(),col]),Some(lt("a",1)),&[1],Wanted::All,None);
    let (rows,mut f) = l.open();
    let r = Region { rows };
    let Ask::Cut(at) = l.next(&r,&mut f,&[],&Busy) else { panic!("no unstarted remainder") };
    let (_,mut tail) = l.split(&r,f,at);
    let rest = Region { rows:at..r.rows.end };
    assert!(matches!(l.next(&rest,&mut tail,&[],&Starved),Ask::Divide(_)));
}

#[test]
fn a_slow_projection_read_does_not_hold_up_a_ready_decode() {
    let n = 32*BATCH_ROWS;
    let columns = [0,1<<20].map(|offset| {
        let input = crate::plan::Span { object:0,offset,len:1 };
        let read = Cell::read(input,|_| Ok(Step::Ready((),0)));
        Arc::new(ColumnPlan::leaf(n,Arc::new(Late).leaf(0,read)))
    });
    let mut l = lattice(group(columns.into()),None,&[0,1],Wanted::All,None);
    l.sources.push(crate::lattice::Object {name:vec![0],revision:vec![]});
    let (tx,rx) = std::sync::mpsc::channel();
    let bank = Bank::new(1<<30,16,move |batch| tx.send(batch).unwrap());
    let s = Scan::open(l,Arc::new(Mutex::new(bank)),Config { workers:4,..Default::default() });
    let mut w = Worker::new(0);
    while matches!(s.turn(&mut w,&||0),Turned::Did) {}
    let mut reads = rx.try_iter().flatten().collect::<Vec<_>>();
    assert_eq!(reads.len(),2);
    reads.pop().unwrap().take(0).complete(Ok(crate::lattice::Bytes(vec![0].into())),0);
    while matches!(s.turn(&mut w,&||0),Turned::Did) {}
    assert!(s.recipes() > 2,"ran only the input cell and open");
    assert!(matches!(s.next(0),Poll::Pending));
    reads.pop().unwrap().take(0).complete(Ok(crate::lattice::Bytes(vec![0].into())),0);
    let batches = drain(&s);
    assert!(batches.len() > 1);
    assert_eq!(batches.iter().map(Selection::count).sum::<u64>(),n);
    assert!(rx.try_recv().is_err(),"requested a second copy");
}
