mod world;
use world::*;

#[test]
fn only_the_uncovered_intervals_travel() {
    let mut first = Plan::batch(1, read(1));
    let ranges = [(1,3),(5,7),(9,11)];
    let prefix = Cell::new(ranges.map(|(a,b)| Bytes(Span::new(2,a,b))), |_| ready(0));
    first = first.after(prefix);
    let later = Cell::new([Bytes(Span::new(2,0,12))], |args| {
        assert_eq!(args.bytes[0], (0..12).collect::<Vec<u8>>());
        ready(2)
    });
    let mut w = World::new(Plan::pair(first, Plan::batch(2,later).after(read(1))));
    w.finish();
    assert_eq!(w.disk.issued.iter().filter(|s| s.object == 2).map(Span::len).sum::<u64>(),12);
    assert_eq!(w.rows,[(0,1),(1,1)]);
}

#[test]
fn the_first_end_stands() {
    let mut w = World::new(batch(1,1));
    w.finish();
    w.scan.cancel(99);
    w.finish();
    assert_eq!(w.rows,[(0,1)]);
    assert!(w.error.is_none());
}

#[test]
fn a_failed_value_that_no_want_names_is_not_kept() {
    let root = Plan::batch(1,read(1)).after(Cell::new([Optional(read(1))], |args| {
        assert!(args.values[0].is_none());
        ready(1)
    }));
    let mut w = World::new(root);
    w.drain();
    w.land(1,Some(5));
    w.finish();
    assert_eq!(w.values,[1]);
    assert_eq!(w.disk.issued,[span(1),span(1)]);
}
