use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use loom::thread;
use super::{EventCount, Stage};

#[test]
fn loom_publishing_between_listen_and_last_look() {
    let schedules = Arc::new(AtomicUsize::new(0));
    let runs = schedules.clone();
    loom::model(move || {
        let ring = Arc::new(Stage::default());
        let count = Arc::new(EventCount::default());
        let reader = ring.clone();
        let epoch = count.clone();
        let worker = thread::spawn(move || {
            let key = epoch.listen();
            (reader.pop(), key)
        });
        ring.push(1);
        count.notify();
        let (seen, key) = worker.join().unwrap();
        if seen.is_none() {
            assert_ne!(count.listen(), key);
            assert_eq!(ring.pop(), Some(1));
        } else {
            assert_eq!(ring.pop(), None);
        }
        runs.fetch_add(1, Relaxed);
    });
    let n = schedules.load(Relaxed);
    assert!(n > 1);
    println!("{n} interleavings");
}
