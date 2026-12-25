use super::*;
use vortex_functions::expr::is_null;

fn array(a: ArrayRef) -> Arc<ColumnPlan> {
    Arc::new(Plan::array(a.len() as u64, a.dtype().clone(), Cell::ready(a), |a| Ok(a.as_ref().clone())))
}

fn codes(c: &[u32]) -> Arc<ColumnPlan> { array(PrimitiveArray::from_iter(c.iter().copied()).into_array()) }

#[test]
fn shared_across_plain_pages_and_nested_dictionary() {
    let count = Arc::new(AtomicUsize::new(0));
    let loads = count.clone();
    let values = Arc::new(Plan::array(3, int(), span(0, 10, 3), move |_| {
        loads.fetch_add(1, SeqCst);
        Ok(PrimitiveArray::from_iter([10i64, 11, 12]).into_array())
    }));
    let dict = |c| ColumnPlan::dict(c, values.clone()).unwrap();
    let first = dict(codes(&[1, 2, 0]));
    let Shape::Dict { codes: c, values: v } = first.shape() else { panic!() };
    assert!(Arc::ptr_eq(&values, v));
    assert_eq!((c.rows(), v.rows()), (3, 3));
    let nested = ColumnPlan::dict(codes(&[0, 1, 1]), Arc::new(dict(codes(&[2, 1])))).unwrap();
    let a = concat(vec![first, leaf(&plain(), 0, 0, 2), dict(codes(&[0, 0, 2])), nested]);
    let scan = open(structure(vec![a]), Setup { projection: vec![0], filter: Some(lt(col("a"), 12)), ..Default::default() });
    same(run(&scan), [11,10,0,1,10,10,11,11].map(|a| vec![a]).to_vec());
    assert_eq!(count.load(SeqCst), 1);
    assert_eq!(scan.stats().bytes_read, 40);
}

#[test]
fn null_codes_and_null_entries() {
    for (v, c, expected) in [
        (vec![], vec![None, None], vec![0, 1]),
        (vec![Some(7i64), None], vec![None, Some(0u8), Some(1)], vec![0, 2]),
    ] {
        let values = array(PrimitiveArray::from_option_iter(v).into_array());
        let codes = array(PrimitiveArray::from_option_iter(c).into_array());
        let a = ColumnPlan::dict(codes, values).unwrap();
        let b = leaf(&plain(), 1, 0, a.rows());
        let scan = open(structure(vec![a, b]), Setup { projection: vec![1], filter: Some(is_null(col("a"))), ..Default::default() });
        same(run(&scan), expected.into_iter().map(|i| vec![i]).collect());
    }
}

#[test]
fn invalid_codes_are_errors() {
    let integers = array(PrimitiveArray::from_iter([0i64]).into_array());
    assert!(ColumnPlan::dict(integers.clone(), integers).is_err());
    let nested = Arc::new(structure(vec![leaf(&plain(), 0, 0, 1)]));
    assert!(ColumnPlan::dict(codes(&[0]), nested).is_err());
    for n in [0, 2] {
        let a = ColumnPlan::dict(codes(&[n]), array(PrimitiveArray::from_iter(0..i64::from(n)).into_array())).unwrap();
        let scan = open(structure(vec![a]), Setup { projection: vec![0], ..Default::default() });
        assert!(drain(&scan, |_| false).is_err());
    }
}

#[test]
fn impossible_filter_never_reads_codes() {
    let dictionary = array(PrimitiveArray::from_iter([4i64, 9]).into_array());
    let keys = Plan::array(100, codes(&[1]).dtype().clone(), span(0, 0, 100), |_| panic!("codes opened"));
    let a = ColumnPlan::dict(Arc::new(keys), dictionary).unwrap();
    let scan = open(structure(vec![a]), Setup { projection: vec![], filter: Some(lt(col("a"), 1)), ..Default::default() });
    assert!(drain(&scan, |_| true).unwrap().is_empty());
}

#[test]
fn packed_selection_skips_unneeded_opens() {
    let parts = Cell::read(span(2, 0, 200), |_| {
        let plans = (0..2).map(|part| Plan::array(100, int(), Vec::<Span>::new(), move |_| {
            assert_eq!(part, 0, "decompressed an unused page");
            Ok(PrimitiveArray::from_iter(0..100i64).into_array())
        })).collect();
        Ok(Step::Ready(Arc::new(concat(plans)), 1600))
    });
    let b = ColumnPlan::packed(200, int(), parts);
    let scan = open(structure(vec![leaf(&plain(), 0, 0, 200), b]), Setup {
        projection: vec![1], filter: Some(lt(col("a"), 2)), ..Default::default()
    });
    same(run(&scan), vec![vec![0],vec![1]]);
    assert_eq!(scan.stats().bytes_read, 3200);
}

#[test]
fn packed_output_is_not_a_free_read() {
    let parts = Cell::read(span(2, 0, 100_000), |_| unreachable!());
    let b = ColumnPlan::packed(100_000, int(), parts);
    let scan = open(structure(vec![leaf(&plain(), 0, 0, 100_000), b]), Setup {
        projection: vec![1], filter: Some(lt(col("a"), 0)), ..Default::default()
    });
    scan.until_idle();
    assert_eq!(scan.reads(8).len(), 1);
}

#[test]
fn dictionary_codes_are_themselves_logical_unsigned_columns() {
    let keys = ColumnPlan::dict(codes(&[0,1,0]), codes(&[1,0])).unwrap();
    let a = ColumnPlan::dict(Arc::new(keys), array(PrimitiveArray::from_iter([11i64,12]).into_array())).unwrap();
    let scan = open(structure(vec![a]), Setup { projection: vec![0], ..Default::default() });
    same(run(&scan), vec![vec![12],vec![11],vec![12]]);
}

#[test]
fn entries_refine_to_their_independent_length() {
    let a = PrimitiveArray::from_iter([4i64, 5]).into_array();
    let values = ColumnPlan::deferred_array(int(), Cell::ready(a.clone()));
    let entries = values.refined(ColumnPlan::resident(a)).unwrap();
    assert_eq!(entries.rows(), 2);
}

#[test]
fn adjacent_small_dictionary_and_codes_share_one_read() {
    let values = Cell::read(span(0, 0, 2), |_| {
        Ok(Step::Ready(PrimitiveArray::from_iter([1i64, 2]).into_array(), 16))
    });
    let a = indexed(0, 2, 100, 2, values, int());
    let scan = open(structure(vec![a]), Setup { projection: vec![0], filter: Some(lt(col("a"), 2)), ..Default::default() });
    same(run(&scan), vec![vec![1]; 50]);
    assert_eq!(scan.stats().reads, 1);
}

#[test]
fn filtering_keeps_the_projected_dictionary() {
    let entries = array(PrimitiveArray::from_iter([2i64, 8, 5]).into_array());
    let a = ColumnPlan::dict(codes(&[1,0,2,1,2]), entries).unwrap();
    let scan = open(structure(vec![a]), Setup { projection: vec![0], filter: Some(lt(col("a"), 6)), ..Default::default() });
    loop {
        match scan.step().unwrap() {
            Progress::Output(batch) => {
                same(values(&batch), vec![vec![2], vec![5], vec![5]]);
                let out = batch.array.execute::<StructArray>(&mut ExecutionCtx::new(session())).unwrap();
                assert!(out.iter_unmasked_fields().next().unwrap().is::<vortex_array::arrays::Dict>());
                break;
            }
            Progress::Done | Progress::Idle => panic!("missing filtered dictionary"),
            _ => {}
        }
    }
}
