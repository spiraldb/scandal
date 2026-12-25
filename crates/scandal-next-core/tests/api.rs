mod world;
use world::*;

#[test]
fn one_batch_reads_its_bytes_and_hands_out_its_rows() {
    let extent = Span::new(0, 0, 100);
    let cell = Cell::new([Bytes(extent)], |input| {
        assert_eq!(input.bytes[0], (0..100).collect::<Vec<u8>>());
        ready(10)
    });
    let mut w = World::new(Plan::batch(10, cell));
    w.finish();
    assert_eq!(w.disk.issued, [extent]);
    assert_eq!(w.rows, [(0,10)]);
}

#[test]
fn a_dropped_or_short_read_fails_and_returns_its_slot() {
    for short in [true, false] {
        let mut w = World::new(batch(1,1));
        w.drain();
        let r = w.disk.air.pop_front().unwrap();
        if short { w.scan.land(r,Ok(Arc::from([0u8;7])),0); } else { drop(r); }
        w.finish();
        assert!(w.error.is_some());
        assert!(w.rows.is_empty());
    }
}
