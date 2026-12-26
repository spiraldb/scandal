use super::*;
use crate::lattice::ledger::Goal;
use crate::lattice::work::ALLOCS;
use scandal::plan::{AggRequest,Emit};
use vortex_array::aggregate_fn::{AggregateFnVTableExt,fns::sum::Sum};

#[test]
fn closing_a_reserved_prefix_does_not_rebuild_the_kernel_registry() {
    let l = lattice(group(vec![ints([1,2])]),None,&[0],Wanted::All,None);
    let (rows,mut f) = l.open();
    f.closed = Some((Rows::all(0..1),None));
    f.end = 1;
    let before = ALLOCS.get();
    assert!(matches!(l.advance(&l.ledger.rates.load(),&Region {rows},&mut f,&Script,&[]).unwrap(),Ask::Cut(1)));
    assert_eq!(ALLOCS.get()-before,0);
}

fn grouped(key:usize) -> Lattice {
    let p = group(vec![ints([1,2,1]),ints([2,2,3]),ints([1,3,5])]);
    let req = AggRequest::top_field(p.dtype(),FieldOrdinal(2),Sum.bind(Default::default())).unwrap();
    let key = col(["a","b"][key]).bind(p.dtype()).unwrap();
    let emit = Emit::grouped_aggregate(vec![key],vec![req]).unwrap();
    let scan = ScanQuery { rows:None,filter:None,emit,ordered:true,wanted:Wanted::All };
    Lattice::new(b"groups",p,scan,SESSION.clone()).unwrap()
}

#[test]
fn table_paths_are_bound_for_the_actual_key_and_measure() {
    for key in [0,1] {
        let l = grouped(key);
        let agg = l.query.aggregate().unwrap();
        let paths = [0,1,2].map(|i| Path::from(FieldOrdinal(i)));
        let before = ALLOCS.get();
        assert_eq!(paths.each_ref().map(|p| agg.uses_table(p)),[key==0,key==1,true]);
        assert_eq!(ALLOCS.get()-before,0);
    }
}

#[test]
fn varying_keys_need_no_new_field_lookups_to_check_coverage() {
    for key in [0,1] {
        let l = grouped(key);
        let (span,mut f) = l.open();
        f.fields(&l,&l.fields).unwrap();
        let mut ctx = ExecutionCtx::new(SESSION.clone());
        let before = ALLOCS.get();
        let (end,step) = l.query.aggregate().unwrap().cover(&l.ledger.rates.load(),&l,&f,span,&mut ctx);
        assert_eq!((end,step.goal),(3,Goal::Groups));
        assert_eq!(ALLOCS.get()-before,0);
    }
}

#[test]
fn only_an_explicit_batch_cut_needs_a_survivor_rank() {
    let n = crate::policy::BATCH_ROWS as i64 * 3;
    let pages = |cut| Arc::new(Plan::concat(ints([0]).dtype().clone(),
        vec![ints(0..cut),ints(cut..n)]).unwrap());
    for (a,b,batch,end) in [
        (1,2,u64::MAX,n as u64),
        (70000,1,u64::MAX,n as u64),
        (70000,80000,u64::MAX,n as u64),
        (70000,1,100,199),
    ] {
        let live = RowSet::from_indices((0..n as u64).step_by(2).collect()).unwrap();
        let l = lattice(group(vec![pages(a),pages(b)]),None,&[0,1],Wanted::All,Some(live.into()));
        let (_,mut f) = l.open();
        f.fields(&l,&l.fields).unwrap();
        let before = ALLOCS.get();
        assert_eq!(f.path[0].boundary(&l,&f.rows,0,batch),end);
        if end == n as u64 { assert_eq!(ALLOCS.get()-before,0); }
    }
}

#[test]
fn selected_rows_must_avoid_every_gap_without_building_ranks() {
    let page = ints(0..1024);
    let pages = Arc::new(Plan::concat(page.dtype().clone(),vec![page;5]).unwrap());
    let l = lattice(group(vec![pages]),None,&[0],Wanted::All,None);
    let (span,mut f) = l.open();
    f.fields(&l,&l.fields).unwrap();
    let col = Arc::make_mut(&mut f.path)[0].follow(&[0]).unwrap();
    let live = RowSet::from_indices((1024..2048).chain(3072..4096).step_by(2).collect()).unwrap();
    col.visit(&l,&|_| true,span.clone(),&|i| live.first_at_or_after(i),
        Arc::make_mut(&mut f.slots),Arc::make_mut(&mut f.sources)).unwrap();
    let under = Rows::from(live);
    for row in [1023,2048,3071,4096] {
        assert!(col.check_coverage(&span,&Rows::all(row..row+1)).is_err());
    }
    assert!(col.check_coverage(&(1025..4096),&under).is_err());
    let before = ALLOCS.get();
    col.check_coverage(&span,&under).unwrap();
    assert_eq!(ALLOCS.get()-before,0);
}
