use super::*;

/// Nothing is known of the first pages but their bytes. The next is charged what the first one grew to.
#[test]
fn a_page_is_charged_what_its_column_grew_by() {
    let scan = small(1024,2,Arc::default(),&[4,4,4]);
    let mut worker = scan.worker();
    for (charge,files) in [(2,2),(1+4*8,1)] {
        assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
        assert_eq!(scan.drawn(),charge);
        for read in reads(&scan) { read.complete(3,Ok(vec![0].into())); }
        for _ in 0..files { assert!(matches!(advance(&mut worker),Ok(Progress::Output(_)))); }
    }
    assert!(matches!(advance(&mut worker),Ok(Progress::Done)));
}

#[test]
fn grouped_takes_never_publish_an_empty_tail() {
    // Nine survivors shared eight ways. Rounding each take up to two
    // would exhaust the input before the last three takers arrived.
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x"].into(),vec![dtype]),NonNullable);
    let column = ColumnPlan::resident(PrimitiveArray::from_iter(0..17i64).into_array());
    let plan = Plan::group(17,root.clone(),Children::resident(vec![column])).unwrap();
    let key = vortex_expr::col("x").bind(&root).unwrap();
    let emit = Emit::grouped_aggregate(vec![key],vec![AggRequest::row_count()]).unwrap();
    let query = Query { rows:Some(RowSet::from_range(3..12)), filter:None, ordered:false, wanted:Wanted::All, emit };
    let config = Config { engine:scan::Engine::Cursor,workers:8,
        memory:1024,reads:1,
        ..Config::new(scandal::session::new_scan_session()) };
    let scan = scan::Scan::open(Arc::new(plan),query,config).unwrap();
    let mut worker = scan.worker();
    let mut groups = 0;
    loop {
        match advance(&mut worker).unwrap() {
            Progress::Output(batch) => {
                assert!(!batch.array.is_empty());
                groups += batch.array.len();
            }
            Progress::Done => break,
            _ => panic!("resident keys stalled"),
        }
    }
    assert_eq!(groups,9);
}

#[test]
fn correlated_filters_cannot_end_a_prefix_early() {
    // Both tests admit one row in ten. Their intersection can be either
    // of them, or empty until the last page.
    for common_from in [0,9] {
        let ty = DType::Primitive(PType::I64,NonNullable);
        let root = DType::Struct(StructFields::new(["x","y"].into(),vec![ty.clone();2]),NonNullable);
        let field = |y| {
            let pages = (0..10).map(|i| {
                let shift = i64::from(y && i<common_from);
                ColumnPlan::resident(PrimitiveArray::from_iter((0..10i64).map(|j|(j+shift)%10)).into_array())
            }).collect();
            Arc::new(ColumnPlan::concat(ty.clone(),pages).unwrap())
        };
        let plan = Plan::group(100,root.clone(),Children::resident(vec![field(false),field(true)])).unwrap();
        let test = |name| vortex_expr::lt(vortex_expr::col(name),vortex_expr::lit(1i64));
        let filter = vortex_expr::and(test("x"),test("y")).bind(&root).unwrap();
        let query = Query { rows:None, ordered:true, wanted:Wanted::First(1), filter:Some(filter),
            emit:Path::project(&root,vec![FieldOrdinal(0).into()]).unwrap() };
        let config = Config { engine:scan::Engine::Cursor, workers:8,
            memory:4096,reads:8,
            ..Config::new(scandal::session::new_scan_session()) };
        let scan = scan::Scan::open(Arc::new(plan),query,config).unwrap();
        let mut worker = scan.worker();
        let mut out = vec![];
        loop {
            match worker.step(||0,0).unwrap() {
                Progress::Continue => (),
                Progress::Output(batch) => out.extend(batch.positions()),
                Progress::Done => break,
                _ => panic!("resident prefix stalled"),
            }
        }
        assert_eq!(out,[common_from*10]);
    }
}

#[test]
fn a_cold_offer_may_extend_a_read_but_never_open_the_rejected_payload() {
    for (offset,bytes) in [(1,2),(2,1)] {
        let dtype = DType::Primitive(PType::I64,NonNullable);
        let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
        let x = Arc::new(ColumnPlan::array(4,dtype.clone(),Span {object:0,offset:0,len:1},|_| {
            Ok(PrimitiveArray::from_iter(0..4i64).into_array())
        }));
        let y = Arc::new(ColumnPlan::array(4,dtype,Span {object:0,offset,len:1},|_|panic!("unused payload")));
        let plan = Plan::group(4,root.clone(),Children::resident(vec![x,y])).unwrap();
        let query = Query { rows:None,ordered:false,wanted:Wanted::All,
            filter:Some(vortex_expr::lt(vortex_expr::col("x"),vortex_expr::lit(0i64)).bind(&root).unwrap()),
            emit:Path::project(&root,vec![FieldOrdinal(1).into()]).unwrap() };
        let config = Config { engine:scan::Engine::Cursor,workers:1,
            objects:vec![Object { name:vec![1],revision:vec![] }],
            ..Config::new(scandal::session::new_scan_session()) };
        let scan = scan::Scan::open(Arc::new(plan),query,config).unwrap();
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
        let read = scan.next_read(1).unwrap();
        assert_eq!((read.span().offset,read.span().len),(0,bytes));
        read.complete(2,Ok(vec![0;bytes as usize].into()));
        assert!(matches!(advance(&mut worker),Ok(Progress::Done)));
        assert_eq!(scan.stats().reads,1);
    }
}
