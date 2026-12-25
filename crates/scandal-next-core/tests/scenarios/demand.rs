use super::*;

#[test]
fn a_ready_or_out_owner_cannot_issue_even_as_a_neighbour() {
    let head = Plan::batch(1, empty(read(1))).offering(Cell::new([Bytes(Span::new(2,8,16))], |_| panic!()));
    let mut w = World::limited(Plan::pair(head, batch(2,2)), budget(64,1), None);
    w.finish();
    assert_eq!(w.disk.issued, [span(1), span(2)]);
    assert_eq!(w.rows, [(1,1)]);
}

#[test]
fn narrowing_a_launched_read_keeps_the_original_backing() {
    let extent = Span::new(2,0,16);
    orders(2, |order| {
        let header = Cell::new([Bytes(span(1))], |args| {
            if args.bytes.len() == 1 { return Ok(Step::More(vec![span(2)])); }
            assert_eq!(args.bytes[1], &[0,1,2,3,4,5,6,7]);
            ready(1)
        });
        let mut w = World::new(Plan::batch(1, header).offering(Cell::new([Bytes(extent)], |_| ready(2))));
        w.drain();
        for &id in order { w.land(id, None); w.drain(); }
        w.finish();
        assert_eq!(w.disk.issued, [span(1), extent]);
        assert_eq!(w.rows, [(0,1)]);
    });
}

#[test]
fn withdrawn_dictionary_has_no_live_path_to_its_children() {
    let maker = Cell::new([Bytes(span(2)), Bytes(span(3))], |_| panic!());
    let head = Plan::batch(1, empty(read(1))).offering(maker);
    let mut w = World::limited(head, budget(16, 2), None);
    w.drain();
    w.land(1, None);
    w.drain();
    assert!(w.done);
    w.finish();
    assert_eq!(w.disk.issued, [span(1), span(2)]);
}

#[test]
fn a_second_consumer_finds_the_same_attempt() {
    orders(2, |order| {
        let maker = Cell::new([Bytes(span(2))], |_| ready(77));
        let head = Plan::batch(1, empty(read(1))).offering(maker.clone());
        let tail = Plan::batch(2, maker).after(read(1));
        let mut w = World::new(Plan::pair(head, tail));
        w.drain();
        for &id in order { w.land(id, None); w.drain(); }
        w.finish();
        assert_eq!(w.disk.issued, [span(1), span(2)]);
        assert_eq!(w.values, [77]);
    });
}

#[test]
fn tightening_cannot_starve_a_survivor() {
    let root = Cell::new([], |args| match args.bytes.len() {
        3 => ready(1),
        n => Ok(Step::More(vec![span(n as u32 + 1)])),
    });
    let mut w = World::new(Plan::batch(4, root));
    for i in 1..=3 {
        w.scan.tighten(Selection::new([0..5-u64::from(i)]));
        w.drain();
        assert_eq!(w.disk.issued.last(), Some(&span(i)));
        w.land(i, None);
    }
    w.finish();
    assert_eq!(w.disk.issued.len(), 3);
}

#[test]
fn stale_advice_blocks_the_makers_runs_too() {
    let root = Cell::new([Required(read(2))], |_| panic!());
    let mut w = World::new(Plan::pair(Plan::batch(1, root), batch(2,3)));
    w.scan.tighten(Selection::new([1..2]));
    w.finish();
    assert_eq!(w.disk.issued, [span(3)]);
    assert_eq!(w.rows, [(1,1)]);
}

#[test]
fn a_replaced_group_issues_only_its_last_member() {
    for n in [2,128] {
        let mut head = Plan::batch(1, empty(read(1)));
        for i in 0..n-1 {
            head = head.offering(Cell::new([Bytes(Span::new(2,i,i+1))], |_| panic!()));
        }
        let last = Span::new(2,n-1,n);
        let tail = Cell::new([Bytes(last)], |_| ready(1));
        let mut w = World::limited(Plan::pair(head, Plan::batch(2,tail)), budget(64,1), None);
        w.finish();
        assert_eq!(w.disk.issued, [span(1), last]);
    }
}

#[test]
fn ownership_of_a_scope_does_not_request_its_bytes() {
    let unused = Cell::new([Bytes(span(99))], |_| panic!("no consumer"));
    let shared = read(2);
    let later = Plan::batch(2,shared.clone()).after(read(1));
    let mut w = World::new(Plan::pair(Plan::batch(1,value(1,0)),later).holding(unused).holding(shared));
    w.drain();
    assert_eq!(w.disk.issued,[span(1)]);
    w.finish();
    assert_eq!(w.disk.issued,[span(1),span(2)]);
    assert_eq!(w.values,[1,2]);
}
