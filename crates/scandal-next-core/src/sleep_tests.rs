use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use loom::thread;
use super::{EventCount, Stage};

#[test]
fn loom_publishing_between_listen_and_last_look() {
    let schedules = Arc::new(AtomicUsize::new(0));
    let runs = schedules.clone();
    loom::model(move || {
        let ring = Arc::new(Stage::new(2));
        let count = Arc::new(EventCount::default());
        let reader = ring.clone();
        let events = count.clone();
        let worker = thread::spawn(move || {
            let key = events.register(0);
            let seen = reader.pop(0);
            if seen.is_none() {
                while key.waiting() { thread::park(); }
            }
            seen
        });
        ring.push(1, vec![1]);
        if count.has_workers() { count.signal(); }
        if count.take_wakes() != 0 { worker.thread().unpark(); }
        let seen = worker.join().unwrap();
        if seen.is_none() {
            assert_eq!(ring.pop(1), Some(vec![1]));
        } else {
            assert_eq!(ring.pop(1), None);
        }
        runs.fetch_add(1, Relaxed);
    });
    let n = schedules.load(Relaxed);
    assert!(n > 1);
    println!("{n} interleavings");
}
