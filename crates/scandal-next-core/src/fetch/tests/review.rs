use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn distinct_tickets_on_one_object() {
    let (mut t, _) = setup(16, 0);
    let s = Arc::new(());
    let f = t.issue([ask(&s, 1, 0, 0..4), ask(&s, 2, 0, 8..12)], |_| false, 0);
    assert_ne!(f[0].ticket(), f[1].ticket());
}

#[test]
fn last_waiter_passes_slot_to_next_scan() {
    let mut bank = Bank::new(16, 1);
    let ids = [bank.open(), bank.open(), bank.open()];
    let bank = Arc::new(Mutex::new(bank));
    let [mut a, mut b, mut c] = ids.map(|id| Table::new(bank.clone(), id, Link::default()));
    let live = Arc::new(());
    let dead = Arc::new(());
    let f = a.issue([ask(&live, 0, 0, 0..4)], |_| false, 0);
    assert!(b.issue([ask(&dead, 1, 0, 0..4)], |_| false, 0).is_empty());
    assert!(c.issue([ask(&live, 2, 0, 0..4)], |_| false, 0).is_empty());
    let sleep = bank.lock().unwrap().sleep(ids[2]);
    let key = sleep.register(0);
    drop(f);
    drop(dead);
    assert!(b.issue([], |_| false, 1).is_empty());
    assert!(!key.waiting());
    assert_eq!(c.issue([], |_| false, 2).len(), 1);
}

#[test]
fn end_discards_landing_and_returns_credit() {
    let (mut t, bank) = setup(8, 0);
    let s = Arc::new(());
    let f = t.issue([ask(&s, 1, 0, 0..4)], |_| false, 0).pop().unwrap();
    bank.lock().unwrap().account(t.returns.scan).end(&mut vec![]);
    t.land(f, Ok(Data(vec![0;4], 0)), 10);
    let answers = t.ready().count();
    let b = bank.lock().unwrap();
    let usage = (answers, b.drawn(), b.taken());
    drop(b);
    assert_eq!(usage, (0, 0, 0));
}

#[test]
fn overlap_updates_rate_latency_and_join() {
    let (mut t, _) = setup(1<<22, 0);
    let s = Arc::new(());
    let flights = t.issue((0..4).map(|i| ask(&s, i, i as u8, 0..262144)), |_| false, 0);
    for (i, f) in flights.into_iter().enumerate() {
        t.land(f, Ok(Data(vec![0;262144], 0)), 524288 + (i as u64 + 1)*262144);
    }
    let link = t.link();
    assert_eq!(t.mean_ns(), 1_179_648);
    let prices = t.snapshot(2_000_000);
    assert_eq!(prices.link, link);
    assert_eq!(prices.cost(&[ask(&s, 4, 4, 0..4).0, ask(&s, 5, 4, 6..10).0]), 10);
    assert!(link.bytes_per_s.abs_diff(1_000_000_000) < 5_000_000, "{}", link.bytes_per_s);
    assert!(link.latency_ns.abs_diff(524288) < 5000);
    assert_eq!(t.issue([ask(&s, 4, 4, 0..4), ask(&s, 5, 4, 6..10)], |_| false, 2_000_000).len(), 1);
}

#[test]
fn later_head_waits_on_shared_slot() {
    let (mut t, _) = setup(0, 0);
    let s = Arc::new(());
    assert!(t.issue([ask(&s, 1, 0, 0..4)], |_| false, 0).is_empty());
    // Region 9 now waits on slot 1. No new byte request.
    let head_slots = [1];
    assert_eq!(t.issue([], |u| head_slots.contains(&u.0), 1).len(), 1);
}

#[test]
fn quote_counts_only_extra_joined_bytes() {
    let (mut t, bank) = setup(8, 3);
    let s = Arc::new(());
    let span = |rev, r| ask(&s, 0, rev, r).0;
    let mut f = t.issue([ask(&s, 0, 0, 4..8), ask(&s, 1, 0, 12..16)], |_| false, 1);
    t.land(f.remove(0), Ok(Data(vec![0;4], 0)), 2);
    assert!(t.issue([ask(&s, 2, 0, 20..24)], |_| false, 3).is_empty());
    let expired = Arc::new(());
    assert!(t.issue([ask(&expired, 5, 1, 4..8)], |_| false, 3).is_empty());
    drop(expired);
    let prices = t.snapshot(3);
    assert_eq!(prices.cost(&[span(0, 2..14), span(0, 2..6)]), 6);
    assert_eq!(prices.cost(&[span(0, 18..22)]), 2);
    assert_eq!(prices.cost(&[span(0, 26..30)]), 6);
    assert_eq!(prices.cost(&[span(1, 4..8), span(1, 10..14)]), 10);
    bank.lock().unwrap().set_memory(100, &mut vec![]);
    let flights = t.issue([ask(&s, 3, 0, 26..30)], |_| false, 4);
    assert_eq!(flights[0].span.bytes, 20..30);
    assert_eq!(prices.at_ns, 3);
    assert_eq!(t.snapshot(4).cost(&[span(0, 26..30)]), 0);
}

#[test]
fn failure_retires_the_last_pending_piece() {
    let mut bank = Bank::new(16, 1);
    let ids = [bank.open(), bank.open()];
    let bank = Arc::new(Mutex::new(bank));
    let [mut a, mut b] = ids.map(|id| Table::new(bank.clone(), id, Link::default()));
    let s = Arc::new(());
    let f = a.issue([ask(&s, 0, 0, 0..4)], |_| false, 0);
    assert!(a.issue([ask(&s, 1, 0, 0..8)], |_| false, 1).is_empty());
    assert!(b.issue([ask(&s, 2, 0, 0..4)], |_| false, 1).is_empty());
    drop(f);
    assert_eq!(a.ready().count(), 2);
    assert_eq!(b.issue([], |_| false, 2).len(), 1);
}

#[test]
fn silent_drop_after_end_is_discarded() {
    let (mut t, bank) = setup(8, 0);
    let s = Arc::new(());
    let f = t.issue([ask(&s, 1, 0, 0..4)], |_| false, 0);
    bank.lock().unwrap().account(t.returns.scan).end(&mut vec![]);
    drop(f);
    assert_eq!(t.ready().count(), 0);
    assert_eq!(bank.lock().unwrap().drawn(), 0);
}

#[test]
fn quotes_match_two_physical_waves() {
    for seed in 1..=2000u64 {
        let mut state = seed;
        let mut rand = |n| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) % n
        };
        let gap = rand(12);
        let s = Arc::new(());
        let mut spans = || (0..8).map(|_| {
            let start = rand(80);
            ask(&s, 0, rand(2) as u8, start..start+rand(12)).0
        }).collect::<Vec<_>>();
        let held = spans();
        let pending = spans();
        let extra = spans();
        let run = |add: &[Span]| {
            let (mut t, bank) = setup(512, gap);
            let packet = |v: &[Span]| v.iter().cloned().map(|span| (span, User(0, Arc::downgrade(&s)))).collect::<Vec<_>>();
            let _flying = t.issue(packet(&held), |_| false, 1);
            bank.lock().unwrap().set_memory(0, &mut vec![]);
            assert!(t.issue(packet(&pending), |_| false, 2).is_empty());
            let price = t.snapshot(3).cost(&extra);
            bank.lock().unwrap().set_memory(512, &mut vec![]);
            let flights = t.issue(packet(add), |_| false, 4);
            (price, flights.iter().map(|f| i128::from(f.span.len())).sum::<i128>())
        };
        let (price, before) = run(&[]);
        let (_, after) = run(&extra);
        assert_eq!(price, after - before, "seed {seed}");
    }
}

// The scope dies between the retry's liveness check and its memory sweep.
#[derive(Clone)]
struct Retiring(Arc<AtomicUsize>);

impl Waiter for Retiring {
    fn live(&self) -> bool {
        self.0.fetch_add(1, Ordering::Relaxed) < 3
    }
}

#[test]
fn retirement_during_sweep_releases_reserved_slot() {
    let mut bank = Bank::new(4, 1);
    let ids = [bank.open(), bank.open()];
    let bank = Arc::new(Mutex::new(bank));
    let mut a = Table::new(bank.clone(), ids[0], Link::default());
    let mut b = Reads::<Test, Retiring>::new(bank.clone(), ids[1], Link::default());
    let s = Arc::new(());
    let f = a.issue([ask(&s, 0, 0, 0..4)], |_| false, 0);
    let request = (ask(&s, 1, 0, 0..8).0, Retiring(Arc::default()));
    assert!(b.issue([request], |_| false, 0).is_empty());
    drop(f);
    assert!(b.issue([], |_| false, 1).is_empty());
    assert!(!b.refused());
    assert_eq!(a.issue([ask(&s, 2, 0, 0..4)], |_| false, 2).len(), 1);
}
