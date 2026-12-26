use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

// 41. Z never arrives. K fails in its second wave.
#[test]
fn a41_failure_reaches_a_consumer_even_while_it_runs() {
    for early in [false, true] {
        let k = Cell::new([Bytes(span(1))], |_| Ok(Step::More(vec![span(2)])));
        let root = Cell::new([Required(k), Bytes(span(9)), Optional(read(8))], |_| panic!());
        let mut w = World::new(Plan::batch(1, root));
        w.drain();
        if early { w.land(8, None); }
        w.land(1, None);
        w.drain();
        w.land(2, Some(41));
        w.drain();
        assert_eq!(w.error, Some(41));
        assert!(w.done && !w.disk.air.is_empty());
        w.finish();
    }
}

// 52. Tightening while read is refused, before registration or while flying.
#[test]
fn b52_only_current_wants_can_leave() {
    for memory in [0, 8] {
        for steps in 0..=4 {
            let mut w = World::limited(batch(1, 1), budget(memory, 1), None);
            for _ in 0..steps { w.turn(0, false); }
            let before = w.disk.issued.clone();
            w.scan.tighten(Selection::new([]));
            w.bank.lock().unwrap().set_memory(8, &mut vec![]);
            w.finish();
            assert_eq!(w.disk.issued, before);
            assert!(w.rows.is_empty());
        }
    }
}

// 81. A held backing spans the gaps. Slices borrow at the true offset.
#[test]
fn c81_one_charge_for_the_gap_and_all_slices() {
    let bank = budget(64, 1);
    let b = bank.clone();
    let bytes = [0, 31, 63].map(|i| Bytes(Span::new(1, i, i+1)));
    let root = Cell::new(bytes, move |args| {
        assert_eq!(b.lock().unwrap().drawn(), 64);
        assert_eq!(args.bytes, [&[0], &[31], &[63]]);
        ready(1)
    });
    let plan = Plan::batch(3, root).after(Cell::new([Bytes(Span::new(1, 0, 64))], |_| ready(1)));
    let mut w = World::limited(plan, bank, None);
    w.finish();
    assert_eq!(w.disk.issued, [Span::new(1, 0, 64)]);
    assert_eq!(w.rows, [(0,3)]);
}

// 114. Cut at physical 4, not at the next candidate, 7.
#[test]
fn d114_both_halves_see_the_same_crossing_leaf() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let page = Cell::new([Bytes(span(1))], move |_| { counter.fetch_add(1, Relaxed); ready(44) });
    let survivors = Selection::new([0..1, 2..3, 7..10]);
    let side = |end| Plan::batch(end, Cell::new([Required(page.clone())], |args| {
        ready(*args.values[0].unwrap().downcast_ref::<u64>().unwrap())
    }).under(survivors.clone()));
    let mut w = World::new(Plan::pair(side(4), side(10)).holding(page));
    w.finish();
    assert_eq!(w.rows, [(0,2), (4,3)]);
    assert_eq!(w.values, [44,44]);
    assert_eq!(calls.load(Relaxed), 1);
    assert_eq!(w.disk.issued, [span(1)]);
}

// 152. Fourth input may be outstanding when the three needed facts are known.
#[test]
fn e152_late_facts_replace_the_whole_wait() {
    orders(4, |order| {
        let root = Cell::new((1..=3).map(|i| Bytes(span(i))), |_| ready(2))
            .under(Selection::new([0..2]));
        let mut w = World::new(Plan::batch(4, root).offering(read(4)));
        w.drain();
        for (i, &id) in order.iter().enumerate() {
            w.land(id, None);
            w.drain();
            assert_eq!(w.done, (1..=3).all(|c| order[..=i].contains(&c)));
        }
        w.finish();
        assert_eq!(w.rows, [(0,2)]);
    });
}
