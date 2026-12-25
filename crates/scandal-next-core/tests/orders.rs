mod world;
use world::*;

#[test]
fn an_explorer_a_dictionary_and_evidence() {
    orders(3, |order| {
        let page = read(3);
        let batch = |i| Cell::new([Required(page.clone()), Bytes(span(i))], |args| {
            ready(*args.values[0].unwrap().downcast_ref::<u64>().unwrap())
        });
        let first = Plan::batch(10, batch(1));
        let second = Plan::batch(20, batch(2).under(Selection::new([10..15])));
        let mut w = World::new(Plan::pair(first,second).holding(page));
        w.drain();
        for &i in order { w.land(i,None); w.drain(); }
        w.finish();
        assert_eq!(w.values,[3,3]);
        assert_eq!(w.disk.issued.len(),3);
        assert_eq!(w.rows,[(0,10),(10,5)]);
    });
}

#[test]
fn an_ordered_limit_cuts_the_last_batch_and_forgets_a_later_failure() {
    orders(3, |order| {
        let root = Plan::pair(Plan::pair(batch(4,1),batch(8,2)),batch(12,3));
        let mut w = World::configured(root,budget(24,3),Some(6),3);
        w.drain();
        for &id in order { w.land(id,(id == 3).then_some(32)); w.drain(); }
        w.finish();
        assert_eq!(w.rows,[(0,4),(4,2)]);
        assert_eq!(w.error,None);
    });
}
