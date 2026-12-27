use super::*;
use crate::plan::{Children, ColumnPlan};
use std::sync::atomic::AtomicUsize;
use vortex_array::arrays::{PrimitiveArray, StructArray, struct_::StructArrayExt};
use vortex_array::dtype::{Nullability::NonNullable, PType, StructFields};
use vortex_array::IntoArray;

fn fixture(limit: usize) -> (Arc<Gather>, Arc<AtomicUsize>) {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let schema = DType::Struct(StructFields::new(["n"].into(), vec![dtype.clone()]), NonNullable);
    let pages = (0..4).map(|i| Arc::new(ColumnPlan::array(
        3, dtype.clone(), Span { object: 0, offset: i * 1_000_000, len: 3 },
        |bytes| Ok(PrimitiveArray::from_iter(bytes.iter().copied().map(i64::from)).into_array()),
    ))).collect();
    let col = ColumnPlan::concat(dtype, pages).unwrap();
    let plan = Plan::group(12, schema, Children::resident(vec![Arc::new(col)])).unwrap();
    let calls = Arc::new(AtomicUsize::default());
    let mut config = Config::new(scandal::session::new_scan_session());
    config.memory = limit;
    let bell = calls.clone();
    config.notify = Arc::new(move || { bell.fetch_add(1, Relaxed); });
    config.reader = config.notify.clone();
    (Gather::open(Arc::new(plan), vec![0], config).unwrap(), calls)
}

fn land(read: Read) {
    let r = read.span().offset / 1_000_000 * 3;
    read.complete(1, Ok(vec![r as u8, r as u8 + 1, r as u8 + 2].into()))
}

fn values(batch: &Delivery, g: &Gather) -> Vec<i64> {
    let ctx = &mut g.ctx.clone();
    batch.array.clone().execute::<StructArray>(ctx).unwrap()
        .unmasked_field(0).clone().execute::<PrimitiveArray>(ctx).unwrap()
        .as_slice::<i64>().to_vec()
}

#[test]
fn overlapping_batches_reverse_landings_and_cancel() {
    let (g, bell) = fixture(1 << 20);
    g.announce(7, Arc::from([2, 8])).unwrap();
    g.announce(3, Arc::from([5, 1, 5, 6, 0])).unwrap();
    g.announce(2, Arc::from([0, 8, 1])).unwrap();
    g.announce(1, Arc::from([10])).unwrap();
    while g.turn().unwrap() {}
    g.cancel(1);
    let mut reads = Vec::from_iter(std::iter::from_fn(|| g.next_read(0)));
    assert_eq!(reads.len(), 3);
    g.cancel(7);
    g.end();
    let previous = bell.load(Relaxed);
    land(reads.pop().unwrap());
    assert!(previous < bell.load(Relaxed));
    while g.turn().unwrap() {}
    assert!(g.pop().unwrap().is_pending());
    while let Some(read) = reads.pop() { land(read) }
    while g.turn().unwrap() {}
    for (id, want) in [(3, vec![5, 1, 5, 6, 0]), (2, vec![0, 8, 1])] {
        let Poll::Ready(Some(got)) = g.pop().unwrap() else { panic!() };
        assert_eq!(got.id, id);
        assert_eq!(values(&got, &g), want);
    }
    assert!(matches!(g.pop().unwrap(), Poll::Ready(None)));
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn borrowed_head_returns_a_read_and_accepts_late_work() {
    let (g, _) = fixture(1);
    g.announce(9, Arc::from([11, 0, 11])).unwrap();
    let mut returned = false;
    let mut ids = vec![];
    for _ in 0..100 {
        if let Poll::Ready(batch) = g.pop().unwrap() {
            let Some(batch) = batch else { break };
            ids.push(batch.id);
            assert_eq!(values(&batch, &g), [11, 0, 11]);
            assert!(g.io.memory.drawn() > 0);
            if ids.len() == 1 {
                g.announce(10, Arc::from([11, 0, 11])).unwrap();
                g.end()
            }
        }
        g.turn().unwrap();
        if let Some(read) = g.next_read(0) {
            if !std::mem::replace(&mut returned, true) { drop(read) } else { land(read) }
        }
    }
    assert_eq!(ids, [9, 10]);
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn cancelled_flight_does_not_feed_a_later_batch() {
    let (g, _) = fixture(4096);
    g.announce(1, Arc::from([0])).unwrap();
    while g.turn().unwrap() {}
    let old = g.next_read(0).unwrap();
    g.cancel(1);
    g.announce(2, Arc::from([0])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    old.complete(1, Err(VortexError::external("obsolete read")));
    land(g.next_read(1).unwrap());
    while g.turn().unwrap() {}
    let Poll::Ready(Some(batch)) = g.pop().unwrap() else { panic!() };
    assert_eq!(values(&batch, &g), [0]);
}
