use super::*;
use crate::gather::{Delivery, Gather};
use arrow_array::Int64Array;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

fn fixture(bytes: usize) -> (Gather, Arc<Memory>, Arc<AtomicUsize>) {
    let bank = Memory::new(bytes);
    let bells = Arc::new(AtomicUsize::new(0));
    let config = Config {
        workers: 2,
        bank: Some(bank.clone()),
        memory: bytes,
        notify: Arc::new({
            let bells = bells.clone();
            move || { bells.fetch_add(1, Relaxed); }
        }),
        ..Config::new(session())
    };
    let plan = concat(vec![
        flat(0, 47, [5, 11, 13], false),
        flat(47, 55, [11, 7, 5], false),
    ]);
    let g = Gather::open(Arc::new(plan), &[2, 0], config, Arc::new(now)).unwrap();
    (g, bank, bells)
}

fn pending_read(g: &Gather) -> Read {
    for i in 0..1000 {
        g.turn(i % 2).unwrap();
        if let Some(r) = g.next_read(now()) {
            return r;
        }
    }
    panic!("never offered a read")
}

#[test]
fn shuffled_oracle_late_announcements_cancellation_and_refunds() {
    for budget in [8192, 1 << 20] {
        let (g, bank, bells) = fixture(budget);
        let mut expected = std::collections::VecDeque::new();
        // Cancel an entire running union, reuse its ID, then land its obsolete read.
        g.announce(9, Arc::from([0, 3, 81])).unwrap();
        let old = pending_read(&g);
        g.cancel(9);
        let mut seed = 27u64;
        let mut submit = |id, expected: &mut std::collections::VecDeque<(u64, Vec<u64>)>| {
            let rows = (0..25).map(|_| {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                (seed >> 32) % 102
            }).chain([101, 0, 101, 47, 46]).collect::<Vec<_>>();
            g.announce(id, Arc::from(rows.clone())).unwrap();
            expected.push_back((id, rows));
        };
        submit(9, &mut expected);
        serve(old, now());
        // A dropped ticket returns the demand. Additional arrivals wait for the next union.
        drop(pending_read(&g));
        for id in 10..16 {
            submit(id, &mut expected);
        }
        g.cancel(12);
        expected.retain(|(id, _)| *id != 12);
        let mut ended = false;
        let mut turns = 0;
        let mut reads = vec![];
        loop {
            turns += 1;
            assert!(turns < 100_000, "stuck with {} bytes", bank.drawn());
            let progress = g.turn(turns % 2).unwrap();
            while let Some(read) = g.next_read(now()) {
                reads.push(read);
            }
            if !progress || turns % 3 == 0 {
                if let Some(read) = reads.pop() {
                    serve(read, now());
                }
            }
            if turns % 7 != 0 {
                continue;
            }
            match g.pop().unwrap() {
                Delivery::Pending => (),
                Delivery::Done => break,
                Delivery::Batch(id, batch, charge) => {
                    let (want, rows) = expected.pop_front().unwrap();
                    assert_eq!(want, id);
                    for (column, field) in [2, 0].into_iter().enumerate() {
                        let col = batch.column(column).as_any().downcast_ref::<Int64Array>().unwrap();
                        assert_eq!(col.values().as_ref(), rows.iter().map(|&r| value(field, r)).collect::<Vec<_>>());
                    }
                    drop((batch, charge));
                    if !ended {
                        submit(1, &mut expected);
                        g.end();
                        ended = true;
                    }
                }
            }
        }
        assert!(expected.is_empty());
        assert!(bells.load(Relaxed) > 0);
        assert!(g.announce(2, Arc::from([0])).is_err());
        drop((g, reads));
        assert_eq!(bank.drawn(), 0);
    }
}

#[test]
fn required_read_failure_is_terminal_and_wakes_the_consumer() {
    let (g, bank, bells) = fixture(8192);
    assert!(g.announce(0, Arc::from([102])).is_err());
    g.announce(1, Arc::from([2, 3, 2])).unwrap();
    g.end();
    let r = pending_read(&g);
    let before = bells.load(Relaxed);
    r.complete(now(), Err(vortex_err!("broken payload")));
    let mut failure = None;
    for i in 0..1000 {
        if let Err(e) = g.turn(i % 2) {
            failure = Some(e);
            break;
        }
        while let Some(r) = g.next_read(now()) {
            serve(r, now());
        }
    }
    assert!(failure.unwrap().to_string().contains("broken payload"));
    assert!(g.pop().is_err());
    assert!(g.turn(1).is_err());
    assert_eq!(g.more_reads(), 0);
    assert!(g.next_read(now()).is_none());
    assert_eq!(bank.drawn(), 0);
    assert!(bells.load(Relaxed) > before);
    drop(g);
    assert_eq!(bank.drawn(), 0);
}

#[test]
fn late_reuse_cancel_sealed_member_and_wait_for_credit() {
    let (g, bank, bells) = fixture(1 << 20);
    let mut other = bank.empty();
    g.announce(31, Arc::from([1, 1, 2, 3])).unwrap();
    assert!(other.extend(bank.available()));
    assert!(!g.turn(0).unwrap());
    let before = bells.load(Relaxed);
    drop(other);
    assert!(bells.load(Relaxed) > before);

    let drain = |id| {
        let mut count = 0;
        for t in 0..1000 {
            g.turn(t % 2).unwrap();
            while let Some(r) = g.next_read(now()) {
                count += 1;
                serve(r, now());
            }
            if let Delivery::Batch(got, rows, _credit) = g.pop().unwrap() {
                assert_eq!(got, id);
                assert_eq!(rows.num_rows(), 4);
                return count;
            }
        }
        panic!("failed to drain")
    };
    assert!(drain(31) > 0);
    for id in [42, 11, 7] {
        g.announce(id, Arc::from([3, 2, 1, 1])).unwrap();
    }
    assert!(g.turn(1).unwrap());
    g.cancel(11);
    assert_eq!(drain(42), 0);
    g.end();
    g.cancel(7);
    assert!(matches!(g.pop().unwrap(), Delivery::Done));
    assert_eq!(bank.drawn(), 0);
}

#[test]
fn oversized_request_cannot_wait_for_an_impossible_refund() {
    let bank = Memory::new(1024);
    let config = Config { bank: Some(bank.clone()), ..Config::new(session()) };
    let plan = Arc::new(flat(0, 64, [3, 5, 7], false));
    let g = Gather::open(plan, &[0], config, Arc::new(now)).unwrap();
    g.announce(0, Arc::from([1; 64])).unwrap();
    assert!(g.turn(0).unwrap_err().to_string().contains("budget"));
    assert!(g.announce(1, Arc::from([0])).is_err());
    assert!(g.pop().is_err());
    assert_eq!(bank.drawn(), 0);
}

#[test]
fn generated_host_actions_preserve_surviving_ordinals() {
    for seed in 1..=32 {
        let (g, bank, _) = fixture(64 << 10);
        let mut state = seed as u64;
        let mut draw = |bound: usize| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) as usize % bound
        };
        let mut waiting = std::collections::VecDeque::new();
        let mut reads = vec![];
        let mut held = None;
        let mut announced = 0;
        let mut ended = false;
        let mut done = false;
        for _ in 0..10_000 {
            if announced < 24 && (waiting.is_empty() || draw(4) == 0) {
                let count = 1 + draw(40);
                let rows: Arc<[u64]> = (0..count).map(|_| draw(102) as u64).collect();
                g.announce(announced, rows.clone()).unwrap();
                waiting.push_back((announced, rows));
                announced += 1;
            }
            if !ended && announced == 24 {
                g.end();
                ended = true;
            }
            if !waiting.is_empty() && draw(12) == 0 {
                let (id, _) = waiting.remove(draw(waiting.len())).unwrap();
                g.cancel(id);
            }
            g.turn(draw(2)).unwrap();
            if let Some(ticket) = g.next_read(now()) {
                reads.push(ticket);
            }
            if !reads.is_empty() && draw(3) != 0 {
                let ticket = reads.swap_remove(draw(reads.len()));
                if draw(8) != 0 {
                    serve(ticket, now());
                }
            }
            if draw(3) == 0 {
                held.take();
                match g.pop().unwrap() {
                    Delivery::Pending => (),
                    Delivery::Done => {
                        assert!(ended && waiting.is_empty());
                        done = true;
                        break;
                    }
                    Delivery::Batch(id, batch, credit) => {
                        let (expected, rows) = waiting.pop_front().unwrap();
                        assert_eq!(id, expected, "seed {seed}");
                        assert_eq!(batch.num_rows(), rows.len());
                        for (j, field) in [2, 0].into_iter().enumerate() {
                            let col = batch.column(j).as_any().downcast_ref::<Int64Array>().unwrap();
                            for (i, &row) in rows.iter().enumerate() {
                                assert_eq!(col.value(i), value(field, row), "seed {seed}");
                            }
                        }
                        held = Some((batch, credit));
                    }
                }
            }
        }
        assert!(done, "seed {seed} stalled");
        drop((reads, held));
        assert_eq!(bank.drawn(), 0, "seed {seed}");
        assert!(bank.peak() <= bank.capacity(), "seed {seed}");
    }
}

#[test]
fn replacing_a_consumed_announcement_needs_no_new_credit() {
    let (g, bank, _) = fixture(8192);
    g.announce(0, Arc::from([0, 1])).unwrap();
    for _ in 0..1000 {
        g.turn(0).unwrap();
        while let Some(r) = g.next_read(now()) {
            serve(r, now());
        }
        if let Delivery::Batch(_, batch, credit) = g.pop().unwrap() {
            drop((batch, credit));
            let mut pressure = bank.empty();
            assert!(pressure.extend(bank.available()));
            g.announce(1, Arc::from([2])).unwrap();
            g.cancel(1);
            drop(pressure);
            g.end();
            assert!(matches!(g.pop().unwrap(), Delivery::Done));
            assert_eq!(bank.drawn(), 0);
            return;
        }
    }
    panic!("no first delivery");
}
