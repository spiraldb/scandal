mod world;
use world::*;

#[test]
fn a_maker_that_no_want_names_any_more_is_kept_and_harms_nobody() {
    orders(2, |order| {
        let maker = Cell::new([Bytes(span(2))], |args| {
            if args.bytes.len() == 1 { Ok(Step::More(vec![span(3)])) } else { ready(2) }
        });
        let mut w = World::new(Plan::batch(1, read(1)).offering(maker));
        w.drain();
        for &id in order { w.land(id,None); w.drain(); }
        w.finish();
        assert_eq!(w.values, [1]);
        if order[0] == 1 { assert!(!w.disk.issued.contains(&span(3))); }
    });
}

#[test]
fn failure_is_optional_for_one_reader_and_required_for_another() {
    let made = read(1);
    let look = Cell::new([Optional(made.clone())], |args| {
        assert!(args.values[0].is_none());
        ready(2)
    });
    let must = Cell::new([Required(made.clone())], |_| panic!());
    let mut w = World::limited(Plan::pair(Plan::batch(1,look), Plan::batch(2,must)).holding(made), budget(8,1), Some(2));
    w.drain();
    w.land(1, Some(37));
    w.finish();
    assert_eq!(w.values,[2]);
    assert_eq!(w.error,Some(37));
}

#[test]
fn debt_reaches_the_first_position_past_a_maker_that_only_later_rows_need() {
    let mut w = World::limited(Plan::pair(Plan::batch(1,value(1,8)),Plan::batch(2,value(2,8))),budget(0,1),None);
    w.drain();
    assert_eq!(w.bank.lock().unwrap().drawn(),0);
    assert!(w.rows.is_empty());
    w.finish();
    assert_eq!(w.values,[1,2]);
}
