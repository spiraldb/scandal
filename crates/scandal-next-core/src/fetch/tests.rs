use crate::seam::Span;
use crate::Bank;
use std::sync::Mutex;
use super::*;
use crate::seam::Selection;
use std::sync::Weak;

#[derive(Clone, Debug, Eq, Hash, PartialEq, Copy)]
struct Test;
impl Kinds for Test {
    type Bytes = Data;
    type Selection = Test;
    type Error = u8;
}
impl Selection for Test {
    fn all(_: Range<u64>) -> Self { unreachable!() }
    fn count(&self) -> u64 { unreachable!() }
    fn first(&self, _: u64) -> Self { unreachable!() }
    fn clip(&self, _: &Range<u64>) -> Self { unreachable!() }
    fn meets(&self, _: &Range<u64>) -> bool { unreachable!() }
    fn and(&self, _: &Self) -> Self { unreachable!() }
}

#[derive(Debug, Clone)]
struct Data(Vec<u8>, usize);
impl Buffer for Data {
    fn len(&self) -> usize { self.0.len() }
    fn slice(&self, r: Range<usize>) -> Self { Self(self.0[r].to_vec(), 1) }
    fn concat(parts: &[Self]) -> Self {
        assert_ne!(parts.len(), 1);
        Self(parts.iter().flat_map(|p| p.0.iter().copied()).collect(), parts.len())
    }
}

#[derive(Debug, Clone)]
struct User(usize, Weak<()>);
impl Waiter for User {
    fn live(&self) -> bool { self.1.strong_count() > 0 }
}

fn ask(scope: &Arc<()>, id: usize, rev: u8, bytes: Range<u64>) -> (Span, User) {
    (Span::new(Source::new(&[42], &[rev]), bytes), User(id, Arc::downgrade(scope)))
}

fn revision(source: Source) -> u8 {
    (0..=255).find(|&r| source == Source::new(&[42], &[r])).unwrap()
}

#[test]
fn seam_drop_and_explicit_landing_share_a_packet() {
    let (mut t, bank) = setup(20,0);
    let live = Arc::new(());
    let mut packet: Vec<Read> = t.issue([ask(&live,1,1,1..4),ask(&live,2,2,1..4)], |_| false,0);
    let read = packet.pop().unwrap();
    drop(packet);
    t.land(read,Ok(Data(vec![3;3],0)),10);
    let answers: Vec<_> = t.ready().collect();
    assert_eq!(answers.len(),2);
    assert_eq!(answers.iter().filter(|(_,v)| matches!(v,Err(Failure::Dropped(_)))).count(),1);
    assert_eq!(bank.lock().unwrap().taken(),0);
}

fn data(s: &Span) -> Data {
    Data(s.bytes.clone().map(|i| (i as u8) ^ revision(s.source)).collect(), 0)
}

type Table = Reads<Test, User>;
fn setup(memory: usize, gap: u64) -> (Table, Budget) {
    let mut bank = Bank::new(memory, 128);
    let id = bank.open();
    let bank = Arc::new(Mutex::new(bank));
    (Reads::new(bank.clone(), id, Link::new(Estimate { latency_ns: gap, bytes_per_s: 1_000_000_000 })), bank)
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn gap_is_charged_sliced_and_timed() {
    let (mut t, b) = setup(32, 2);
    let s = Arc::new(());
    let mut f = t.issue([ask(&s, 0, 1, 6..10), ask(&s, 1, 1, 0..4), ask(&s, 2, 1, 13..17)], |_| false, 90);
    assert_eq!((f.len(), t.gap_bytes(), b.lock().unwrap().drawn()), (2, 2, 14));
    let i = f.iter().position(|x| x.span.bytes == (0..10)).unwrap();
    let x = f.remove(i);
    assert_eq!(x.issued_ns, 90);
    assert!(t.issue([ask(&s, 3, 1, 4..6)], |_| false, 100).is_empty());
    t.land(x, Ok(Data((0..10).collect(), 0)), 1_000_090);
    assert_eq!(t.link().bytes_per_s, 1_000_000_000);
    assert!(t.mean_ns().abs_diff(1_000_000) < 1024);
    for (u, r) in t.ready() {
        let range = match u.0 { 0 => 6..10, 1 => 0..4, 3 => 4..6, _ => unreachable!() };
        assert_eq!(r.unwrap().0, range.collect::<Vec<_>>());
    }
    t.land(f.pop().unwrap(), Ok(Data(vec![0;4],0)), 110);
    assert!(t.mean_ns().abs_diff(500_010) < 512);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn pressure_pins_live_and_retries_only_on_credit_or_head() {
    let (mut t, b) = setup(4, 0);
    let a = Arc::new(());
    let s = Arc::new(());
    let f = t.issue([ask(&a, 5, 0, 0..4)], |_| false, 0).pop().unwrap();
    t.land(f, Ok(Data(vec![0;4],0)), 1);
    assert_eq!(t.ready().count(), 1);
    assert!(t.issue([ask(&s, 8, 0, 8..12)], |u| u.0 == 7, 0).is_empty());
    assert!(t.issue([ask(&s, 6, 0, 1..3)], |u| u.0 == 7, 0).is_empty());
    assert_eq!(t.ready().count(), 1);
    drop(a);
    assert!(t.issue([], |u| u.0 == 7, 0).is_empty());
    let f = t.issue([], |u| u.0 == 8, 0).pop().unwrap();
    assert_eq!(b.lock().unwrap().drawn(), 8);
    drop(s);
    let z = Arc::new(());
    assert!(t.issue([ask(&z, 9, 1, 0..4)], |_| false, 0).is_empty());
    assert_eq!(b.lock().unwrap().drawn(), 4);
    t.land(f, Ok(Data(vec![0;4],0)), 1);
    assert_eq!(t.ready().count(), 0);
    assert_eq!(t.issue([], |_| false, 0).len(), 1);
    drop(t);
    assert_eq!(b.lock().unwrap().drawn(), 0);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn crossing_fails_once_before_other_parts_and_retries() {
    for how in 0..4 {
        let (mut t, b) = setup(32, 0);
        let s = Arc::new(());
        let f = t.issue([ask(&s, 1, 0, 2..4)], |_| false, 1).pop().unwrap();
        let rest = t.issue([ask(&s, 2, 0, 0..6)], |_| false, 1);
        assert_eq!(rest.len(), 2);
        match how {
            0 => drop(f),
            1 => t.land(f, Err(42), 2),
            _ => t.land(f, Ok(Data(vec![0; if how == 2 {1} else {3}], 0)), 2),
        }
        let mut seen = vec![];
        for (u, r) in t.ready() {
            seen.push(u.0);
            assert!(matches!((how, r), (0, Err(Failure::Dropped(_))) |
                (1, Err(Failure::Format(42))) | (2.., Err(Failure::Short(_)))));
        }
        seen.sort();
        assert_eq!(seen, [1,2]);
        assert_eq!(b.lock().unwrap().drawn(), 4);
        for x in rest { drop(x); }
        assert_eq!(t.ready().count(), 0);
        assert_eq!(t.issue([ask(&s, 3, 0, 0..6)], |_| false, 3).len(), 1);
    }
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn random_against_bytes() {
    for seed in 1..=20_000u64 {
        let mut state = seed;
        let mut rand = |n| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) % n
        };
        let (mut t, bank) = setup(0, 0);
        let mut owners = (0..32).map(|_| Some(Arc::new(()))).collect::<Vec<_>>();
        let mut expected = vec![];
        let mut read = [[false; 40]; 2];
        let mut air = vec![];
        let mut seen = [false; 32];
        for wave in 0..8 {
            let mut asks = vec![];
            for id in wave*4..wave*4+4 {
                let lo = rand(32);
                let q = ask(owners[id].as_ref().unwrap(), id, rand(2) as u8, lo..lo+rand(9));
                expected.push(data(&q.0).0);
                asks.push(q);
                if rand(5)==0 { owners[id] = None; }
            }
            air.extend(t.issue(asks, |_| false, 1));
            if wave == 0 {
                assert!(air.is_empty());
                for i in 0..4 { if rand(2)==0 { owners[i] = None; } }
                bank.lock().unwrap().set_memory(100, &mut vec![]);
                air.extend(t.issue([], |_| false, 2));
            }
            while !air.is_empty() && (wave == 7 || rand(2)==0) {
                let x = air.swap_remove(rand(air.len() as u64) as usize);
                for i in x.span.bytes.clone() {
                    let bit = &mut read[revision(x.span.source) as usize][i as usize];
                    assert!(!*bit, "duplicate seed {seed}");
                    *bit = true;
                }
                let bytes = data(&x.span);
                t.land(x, Ok(bytes), 3);
            }
            for (u, r) in t.ready() {
                assert!(!seen[u.0] && owners[u.0].is_some());
                seen[u.0] = true;
                assert_eq!(r.unwrap().0, expected[u.0], "seed {seed}");
            }
        }
        assert_eq!(seen, std::array::from_fn(|i| owners[i].is_some()));
    }
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn refusal_cannot_expand_head_debt_or_keep_dead_ranges() {
    let (mut t, b) = setup(0, 4);
    let dead = Arc::new(());
    let s = Arc::new(());
    assert!(t.issue([ask(&dead, 0, 0, 0..8), ask(&s, 4, 0, 5..9),
        ask(&s, 7, 0, 10..14)], |_| false, 0).is_empty());
    drop(dead);
    assert!(t.issue([], |u| u.0 == 0, 1).is_empty());
    let f = t.issue([], |u| u.0 == 4, 2);
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].span.bytes, 5..9);
    assert_eq!(b.lock().unwrap().drawn(), 4);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn live_flight_outlasts_owner() {
    let (mut t, b) = setup(4, 0);
    let s = Arc::new(());
    let f = t.issue([ask(&s, 0, 0, 0..4)], |_| false, 0);
    drop(t);
    assert_eq!(b.lock().unwrap().drawn(), 4);
    drop(f);
    let bank = b.lock().unwrap();
    assert_eq!((bank.drawn(), bank.taken()), (0,0));
}

#[cfg(all(loom, feature = "loom"))]
#[test]
fn loom_drop_races_drain() {
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = n.clone();
    loom::model(move || {
        count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (mut t, b) = setup(8, 0);
        let s = Arc::new(());
        let mut f = t.issue([ask(&s, 0, 0, 0..4), ask(&s, 1, 0, 8..12)], |_| false, 0);
        let other = f.pop().unwrap();
        let worker = loom::thread::spawn(move || drop(f));
        let bytes = data(&other.span);
        t.land(other, Ok(bytes), 1);
        let mut got = t.ready().collect::<Vec<_>>();
        worker.join().unwrap();
        got.extend(t.ready());
        got.sort_by_key(|(user,_)| user.0);
        assert_eq!(got.len(), 2);
        assert!(matches!(got[0].1, Err(Failure::Dropped(_))));
        let answer = got[1].1.as_ref().unwrap();
        assert_eq!(answer.1, 1);
        assert_eq!(answer.0, [8,9,10,11]);
        assert_eq!(b.lock().unwrap().drawn(), 4);
    });
    assert!(n.load(std::sync::atomic::Ordering::Relaxed) > 1);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn a_smaller_grant_inside_a_refused_span_binds_both() {
    let (mut t, b) = setup(2, 0);
    let s = Arc::new(());
    let mut f = t.issue([ask(&s, 1, 0, 0..8), ask(&s, 2, 0, 2..4)], |_| false, 0);
    assert_eq!(f.len(), 1);
    t.land(f.pop().unwrap(), Ok(Data(vec![2,3],0)), 1);
    b.lock().unwrap().set_memory(12, &mut vec![]);
    let rest = t.issue([], |_| false, 2);
    assert_eq!(rest.len(), 2);
    for x in rest {
        let d = data(&x.span);
        t.land(x, Ok(d), 3);
    }
    let answers = t.ready().collect::<Vec<_>>();
    assert_eq!(answers.len(), 2);
    let d = answers[1].1.as_ref().unwrap();
    assert_eq!(d.1, 3);
    assert_eq!(d.0, (0..8).collect::<Vec<_>>());
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn a_dead_refusal_leaves_no_waiter() {
    let (mut t, _) = setup(0, 0);
    let s = Arc::new(());
    let live = Arc::new(());
    let weak = Arc::downgrade(&s);
    assert!(t.issue([ask(&s, 1, 0, 0..8)], |_| false, 0).is_empty());
    assert_eq!(Arc::strong_count(&s), 1);
    drop(s);
    assert!(t.issue([ask(&live, 2, 0, 0..1)], |u| u.0 == 2, 0).len() == 1);
    assert!(weak.upgrade().is_none());
    assert!(!t.refused());
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn each_drop_returns_credit_even_after_owner() {
    let (mut t, b) = setup(8, 0);
    let s = Arc::new(());
    let mut f = t.issue([ask(&s, 1, 0, 0..4), ask(&s, 2, 0, 8..12)], |_| false, 0);
    drop(t);
    drop(f.pop());
    assert_eq!(b.lock().unwrap().drawn(), 4);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn partial_drain_does_not_discard_an_answer() {
    let (mut t, _) = setup(16, 0);
    let s = Arc::new(());
    let f = t.issue([ask(&s, 1, 1, 0..4), ask(&s, 2, 1, 0..4)], |_| false, 0).pop().unwrap();
    let d = data(&f.span);
    t.land(f, Ok(d), 1);
    let first = t.ready().next().unwrap().0.0;
    let second = t.ready().next().unwrap().0.0;
    assert_ne!(first, second);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn random_refusal_and_abandonment() {
    for seed in 1..=20_000u64 {
        let mut state = seed;
        let mut rand = |n| {
            state = state.wrapping_mul(2862933555777941757).wrapping_add(3037000493);
            (state >> 32) % n
        };
        let mut bank = Bank::new(rand(16) as usize, 1 + rand(4) as usize);
        let id = bank.open();
        let bank = Arc::new(Mutex::new(bank));
        let mut t = Table::new(bank.clone(), id, Link::new(Estimate { latency_ns: rand(5), bytes_per_s: 1_000_000_000 }));
        let mut owners = (0..16).map(|_| Some(Arc::new(()))).collect::<Vec<_>>();
        let mut expected = vec![];
        let mut air = vec![];
        let mut seen = [false; 16];
        for round in 0..128 {
            let mut asks = vec![];
            if round < 8 {
                for i in 2*round..2*round+2 {
                    let lo = rand(20);
                    let a = ask(owners[i].as_ref().unwrap(), i, rand(2) as u8, lo..lo+1+rand(10));
                    expected.push(data(&a.0).0);
                    asks.push(a);
                }
            }
            if round < 12 && rand(2)==0 {
                let i = rand(expected.len() as u64) as usize;
                if !seen[i] { owners[i] = None; }
            }
            if round == 12 { bank.lock().unwrap().set_memory(128, &mut vec![]); }
            let head = (0..expected.len()).find(|&i| !seen[i] && owners[i].is_some());
            air.extend(t.issue(asks, |u| Some(u.0) == head, 1));
            if !air.is_empty() && (round >= 8 || rand(2)==0) {
                let f = air.swap_remove(rand(air.len() as u64) as usize);
                let bytes = data(&f.span);
                t.land(f, Ok(bytes), 2);
            }
            for (u, r) in t.ready() {
                assert!(owners[u.0].is_some() && !seen[u.0], "seed {seed}");
                assert_eq!(r.unwrap().0, expected[u.0], "seed {seed}");
                seen[u.0] = true;
            }
            if rand(3)==0 { t.evict(); }
            if round >= 12 && air.is_empty() && !t.refused() { break; }
        }
        assert_eq!(seen, std::array::from_fn(|i| owners[i].is_some()), "seed {seed}");
        drop(owners);
        t.evict();
        let b = bank.lock().unwrap();
        assert_eq!((b.drawn(), b.taken()), (0,0), "seed {seed}");
    }
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn one_extent_needs_no_heap_list_for_a_single_ask() {
    let (mut t, _) = setup(8, 0);
    let s = Arc::new(());
    let f = t.issue([ask(&s, 0, 1, 0..4)], |_| false, 0);
    assert_eq!(t.objects[0].map[&0].users.capacity(), 0);
    drop(f);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn eviction_changes_the_neighbor_of_a_refused_hole() {
    let mut bank = Bank::new(32, 1);
    let id = bank.open();
    let mut t = Table::new(Arc::new(Mutex::new(bank)), id, Link::default());
    let a = Arc::new(());
    let s = Arc::new(());
    let f = t.issue([ask(&a, 1, 0, 4..6)], |_| false, 0).pop().unwrap();
    assert!(t.issue([ask(&s, 2, 0, 0..4)], |_| false, 0).is_empty());
    t.land(f, Ok(Data(vec![4,5],0)), 1);
    drop(a);
    t.evict();
    let f = t.issue([ask(&s, 3, 0, 2..8)], |_| false, 2);
    assert_eq!(f[0].span.bytes, 0..8);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn scope_release_during_packet_cannot_rebind_a_recycled_number() {
    let (mut t, _) = setup(4, 0);
    let idle = Arc::new(());
    let old = t.issue([ask(&idle, 0, 1, 8..12)], |_| false, 0).pop().unwrap();
    t.land(old, Ok(Data(vec![0;4],0)), 1);
    drop(idle);
    let s = Arc::new(());
    let mut a = Some(Arc::new(()));
    let asks = [ask(&s, 1, 1, 0..2), ask(a.as_ref().unwrap(), 2, 1, 4..6)];
    let packet = asks.into_iter().chain(std::iter::from_fn(|| {
        drop(a.take());
        None
    }));
    let f = t.issue(packet, |u| u.0 == 1, 0);
    assert_eq!(f.len(), 1);
    assert!(!t.refused());
}

#[cfg(not(loom))]
mod review;

#[test]
fn release_only_the_returned_spans_and_keep_the_other_pin() {
    let (mut t, bank) = setup(200,0);
    let (a,b) = (Arc::new(()),Arc::new(()));
    let x = ask(&a,1,0,0..4);
    let y = ask(&b,2,0,2..4);
    let z = ask(&a,3,0,8..12);
    let spans = [x.0.clone(),y.0.clone(),z.0.clone()];
    for r in t.issue([x,y,z], |_| false,0) {
        let bytes = data(&r.span);
        t.land(r,Ok(bytes),1);
    }
    assert_eq!(t.ready().count(),3);
    drop(a);
    t.release(&spans[0]);
    assert_eq!(bank.lock().unwrap().drawn(),8);
    drop(b);
    t.release(&spans[1]);
    assert_eq!(bank.lock().unwrap().drawn(),4);
    t.release(&spans[2]);
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

#[cfg(not(loom))]
#[test]
fn returning_slices_recycles_their_request_storage() {
    let (mut t,bank) = setup(16,0);
    for i in 0..128 {
        let pin = Arc::new(());
        let asks = [ask(&pin,0,1,0..3),ask(&pin,1,1,2..6)];
        let spans = asks.clone().map(|(s,_)| s);
        for r in t.issue(asks,|_| false,i) {
            let b = data(&r.span);
            t.land(r,Ok(b),i+1);
        }
        assert_eq!(t.ready().count(),2);
        drop(pin);
        for span in spans { t.release(&span); }
        assert_eq!(bank.lock().unwrap().drawn(),0);
    }
    assert_eq!(t.requests.len(),2);
}
