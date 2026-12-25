use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use loom::sync::{Arc, atomic::AtomicBool, mpsc};
use loom::thread;

use super::EventCount;

fn check(model: impl Fn() + Send + Sync + 'static) {
    let runs = std::sync::Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    loom::model(move || {
        count.fetch_add(1, Relaxed);
        model();
    });
    assert!(runs.load(Relaxed) > 1);
}

#[test]
fn loom_park_against_wake() {
    check(|| {
        let state = Arc::new((EventCount::default(), AtomicBool::new(false)));
        let s = Arc::clone(&state);
        let worker = thread::spawn(move || {
            let key = s.0.register(63);
            if !s.1.load(Relaxed) {
                while key.waiting() {
                    thread::park();
                }
            }
            assert!(s.1.load(Relaxed));
        });
        state.1.store(true, Relaxed);
        if state.0.has_workers() && let Some(id) = state.0.notify() {
            assert_eq!(id, 63);
            worker.thread().unpark();
        }
        worker.join().unwrap();
        assert_eq!(state.0.notify_all(), (0, false));
    });
}

#[test]
fn loom_several_sleepers_one_item() {
    check(|| {
        let state = Arc::new((EventCount::default(), AtomicBool::new(false)));
        let (ready, registered) = mpsc::channel();
        let workers = [0, 1].map(|id| {
            let s = Arc::clone(&state);
            let ready = ready.clone();
            thread::spawn(move || {
                let key = s.0.register(id);
                ready.send(()).unwrap();
                while key.waiting() {
                    thread::park();
                }
                s.1.swap(false, Relaxed)
            })
        });
        registered.recv().unwrap();
        registered.recv().unwrap();
        state.1.store(true, Relaxed);
        let selected = state.0.notify().unwrap();
        workers[selected].thread().unpark();
        let mut workers = workers.map(Some);
        assert!(workers[selected].take().unwrap().join().unwrap());
        let other = 1 - selected;
        assert_eq!(state.0.notify_all(), (1 << other, false));
        let sleeper = workers[other].take().unwrap();
        sleeper.thread().unpark();
        assert!(!sleeper.join().unwrap());
    });
}

#[test]
fn loom_end_of_scan() {
    check(|| {
        let state = Arc::new((EventCount::default(), AtomicBool::new(false)));
        let [worker, host] = [false, true].map(|host| {
            let s = Arc::clone(&state);
            thread::spawn(move || {
                let key = if host { s.0.register_host() } else { s.0.register(0) };
                if !s.1.load(Relaxed) {
                    while key.waiting() {
                        thread::park();
                    }
                }
                assert!(s.1.load(Relaxed));
            })
        });
        state.1.store(true, Relaxed);
        let (mask, waiting) = state.0.notify_all();
        if mask == 1 { worker.thread().unpark(); }
        if waiting { host.thread().unpark(); }
        worker.join().unwrap();
        host.join().unwrap();
    });
}
