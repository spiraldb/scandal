use alloc::vec;
use std::thread;

use super::{Marks, Role, Stage, View};

#[test]
fn claims_keep_packet_boundaries_and_count_service_once() {
    let queue = Stage::new(5);
    thread::scope(|scope| {
        for lane in 0..4 {
            let queue = &queue;
            scope.spawn(move || {
                for id in 0..100 {
                    queue.push(lane, vec![lane, id]);
                }
            });
        }
        let mut next = [0; 4];
        for _ in 0..400 {
            let packet = loop {
                if let Some(p) = queue.pop(4) { break p }
                thread::yield_now();
            };
            assert_eq!(packet[1], next[packet[0]]);
            next[packet[0]] += 1;
            queue.finish(4, packet[1] as u64 + 1);
        }
        assert_eq!(next, [100; 4]);
    });
    let s = queue.sample();
    assert_eq!((s.stock(), s.finished, s.busy_ns, s.gap_ns(2)), (0, 400, 20200, 26));
}

#[test]
fn high_applies_only_to_a_continuing_role_and_flight_counts_in_time() {
    let marks = |stock| Marks::new(stock, 4, 10, 0, 1);
    let mut v = View {
        explore: Some(marks(0)),
        io: Some(Marks::new(9, 4, 10, 100, 1)),
        landing: Some(marks(53)),
        cpu: Some(marks(4)),
        deliverable: true,
    };
    assert_eq!(v.next(Some(Role::Landing)).run, Some(Role::Landing));
    v.landing = Some(marks(54));
    assert_eq!(v.next(Some(Role::Landing)).run, Some(Role::Io));
    v.io = None;
    assert_eq!(v.next(Some(Role::Io)).run, Some(Role::Explore));
    v.explore = None;
    let idle = v.next(None);
    assert!(idle.wake_host && !idle.wake_worker && idle.run.is_none());
    assert!(!marks(4).below_low() && marks(3).below_low());
    assert_eq!(v.next(Some(Role::Cpu)).run, Some(Role::Cpu));
}

#[test]
fn a_wave_counts_packets_even_when_their_sizes_and_service_times_differ() {
    let cpu = Stage::new(3);
    for (i, size) in [1, 140, 2, 81].into_iter().enumerate() {
        cpu.push(i % 3, vec![0; size]);
    }
    for (i, ns) in [10, 0, 1_000_000, 5].into_iter().enumerate() {
        let s = cpu.sample();
        let marks = Marks::new(s.stock(), 3, s.gap_ns(3), 0, 10_000);
        assert_eq!(cpu.below_low(3), i >= 2);
        assert_eq!(marks.below_low(), cpu.below_low(3));
        assert!(cpu.pop(i % 3).is_some());
        cpu.finish(i % 3, ns);
    }
}
