use super::*;
use scandal_next_core::{Lack, Teller, Who};

#[test]
fn withdrawal_does_not_free_the_device() {
    let mut w = World::limited(Plan::batch(1,read(1)).offering(read(2)),budget(16,2),None);
    w.drain();
    w.land(1,None);
    w.drain();
    assert!(w.done);
    {
        let b = w.bank.lock().unwrap();
        assert_eq!((b.taken(), b.drawn()), (1,8));
    }
    w.land(2,Some(91));
    w.finish();
    assert_eq!(w.rows, [(0,1)]);
}

#[test]
fn finished_rows_remain_charged_until_delivery() {
    let mut w = World::limited(Plan::pair(batch(1,1), Plan::batch(2,value(2,12))),budget(20,2),None);
    w.drain();
    assert_eq!(w.bank.lock().unwrap().drawn(), 20);
    assert!(w.rows.is_empty());
    w.finish();
    assert_eq!(w.values, [1,2]);
}

#[test]
fn a_peer_cannot_take_the_same_slot_or_memory() {
    for (bytes, slots) in [(8,2),(16,1)] {
        for cancel in [true,false] {
            let bank = budget(bytes, slots);
            let mut a = World::limited(batch(1,1),bank.clone(),None);
            let mut b = World::limited(batch(1,2),bank.clone(),None);
            a.drain();
            b.drain();
            assert!(b.disk.air.is_empty());
            let Turned::Idle(key) = b.scan.turn(&mut Worker::new(1),0,&mut b.disk) else { panic!() };
            if cancel { a.scan.cancel(8); }
            assert_eq!(bank.lock().unwrap().taken(), 1);
            a.finish();
            assert!(!key.waiting());
            drop(key);
            b.finish();
            assert_eq!(a.error, cancel.then_some(8));
            assert_eq!(b.rows, [(0,1)]);
        }
    }
}

#[test]
fn the_head_can_fund_a_shared_openers_more() {
    for grant in [true,false] {
        let k = Cell::new([Bytes(span(1))], |args| {
            if args.bytes.len() == 1 { Ok(Step::More(vec![span(2)])) } else { ready(7) }
        });
        let side = |end| Plan::batch(end,Cell::new([Required(k.clone())], |_| ready(1)));
        let mut w = World::limited(Plan::pair(side(1),side(2)).holding(k),budget(8,1),None);
        w.drain();
        w.land(1,None);
        w.drain();
        assert_eq!(w.scan.refused(), 1);
        if grant { w.bank.lock().unwrap().set_memory(16,&mut vec![]); }
        assert!(w.turn(1,!grant));
        assert_eq!(w.bank.lock().unwrap().drawn(), 16);
        w.finish();
        assert_eq!(w.disk.issued, [span(1),span(2)]);
        assert_eq!(w.rows, [(0,1),(1,1)]);
    }
}

#[test]
fn a_retired_maker_releases_its_grant_outside_the_transition() {
    let head = Cell::new([Required(value(1,8))], |_| ready(1));
    let mut w = World::limited(Plan::pair(Plan::batch(1,head),batch(2,2)),budget(8,1),None);
    w.drain();
    assert_eq!(w.values,[1]);
    assert_eq!(w.disk.issued,[span(2)]);
    w.finish();
}

#[test]
fn idle_bytes_give_way_under_pressure() {
    let mut w = World::limited(Plan::batch(1,read(2)).after(read(1)),budget(8,1),None);
    w.drain();
    w.land(1,None);
    w.drain();
    assert_eq!(w.disk.issued, [span(1),span(2)]);
    assert_eq!(w.bank.lock().unwrap().drawn(),8);
    w.finish();
}

#[test]
fn a_value_exported_by_the_host_keeps_its_charge() {
    let b = budget(8,1);
    let cell = value(21,8);
    let plan = Plan::pair(Plan::batch(1,cell.clone()),Plan::batch(2,cell.clone())).holding(cell);
    let scan = Scan::configured(plan,b.clone(),None,true,Config { workers: 2, ..Config::default() });
    while scan.turn(&mut Worker::new(0),0,&mut Disk::default()) == Turned::Did {}
    let first = scan.next().unwrap().unwrap().value;
    let second = scan.next().unwrap().unwrap().value;
    assert_eq!(b.lock().unwrap().drawn(),8);
    drop(first);
    drop(scan);
    assert_eq!(b.lock().unwrap().drawn(),8);
    drop(second);
    assert_eq!(b.lock().unwrap().drawn(),0);
}

#[test]
fn a_decoded_value_can_replace_an_idle_read_without_debt() {
    let root = Cell::new([Bytes(span(1))], |args| {
        assert_eq!(args.bytes[0].len(),8);
        Ok(Step::Ready(Arc::new(9u64),8))
    });
    let mut w = World::limited(Plan::batch(1,root),budget(8,1),None);
    w.drain();
    w.land(1,None);
    w.drain();
    assert!(w.done);
    assert_eq!(w.values,[9]);
    assert_eq!(w.bank.lock().unwrap().drawn(),0);
}

// A draw racing a notified scan cannot steal its slot. Ending that scan passes it on.
#[test]
fn returned_slots_belong_to_the_oldest_waiting_scans() {
    let mut bank = Bank::new(0, 2);
    let [a, b, c, d] = std::array::from_fn(|_| bank.open());
    let mut wake = Vec::new();
    let fly = |bank: &mut Bank, scan, who| bank.account(scan).fly(0, 0, false, Who(who));
    assert_eq!(fly(&mut bank, a, 0), Ok(0));
    assert_eq!(fly(&mut bank, a, 0), Ok(0));
    for (scan, who) in [(b, 1), (c, 2), (b, 3), (d, 4)] {
        assert_eq!(fly(&mut bank, scan, who), Err(Lack::Slot));
    }
    bank.account(a).landed(&mut wake);
    assert_eq!(wake, [Who(1), Who(3)]);
    assert_eq!(fly(&mut bank, a, 0), Err(Lack::Slot));
    bank.account(a).landed(&mut wake);
    assert_eq!(wake.pop(), Some(Who(2)));
    assert_eq!(fly(&mut bank, c, 2), Ok(0));
    assert_eq!(fly(&mut bank, d, 4), Err(Lack::Slot));
    bank.account(b).end(&mut wake);
    assert_eq!(wake.pop(), Some(Who(4)));
    assert_eq!(fly(&mut bank, d, 4), Ok(0));
    bank.account(c).landed(&mut wake);
    assert_eq!(wake.pop(), Some(Who(0)));
    bank.account(d).landed(&mut wake);
    assert_eq!(bank.taken(), 0);
    bank.audit().unwrap();
}
