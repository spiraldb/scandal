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

#[test]
fn loom_stage_publication_or_registered_permit() {
    check(|| {
        let events = std::sync::Arc::new(EventCount::default());
        let stage = Arc::new(crate::stage::Stage::connected(2,events.clone()));
        let publisher = stage.clone();
        let t = thread::spawn(move || publisher.push(0,vec![7]));
        let key = events.register(1);
        let got = stage.pop(1);
        t.join().unwrap();
        assert!(got.is_some() || !key.waiting());
    });
}

#[test]
fn loom_subscriber_racing_memory_refusal() {
    check(|| {
        let state = Arc::new((EventCount::default(),AtomicBool::new(false)));
        let io = state.clone();
        let t = thread::spawn(move || {
            io.0.arm();
            io.1.load(loom::sync::atomic::Ordering::SeqCst)
        });
        state.1.store(true,loom::sync::atomic::Ordering::SeqCst);
        state.0.reconsider();
        assert!(t.join().unwrap() || state.0.retry());
    });
}

#[test]
fn loom_credit_return_against_last_look() {
    check(|| {
        let events = Arc::new(EventCount::default());
        let waiter = events.clone();
        let t = thread::spawn(move || {
            let key = waiter.register(0);
            if !waiter.retry() {
                while key.waiting() { thread::park(); }
            }
            assert!(waiter.granted());
        });
        events.grant();
        if events.take_wakes()!=0 { t.thread().unpark(); }
        t.join().unwrap();
    });
}

#[test]
fn loom_grant_waiting_for_a_claimed_reply() {
    check(|| {
        let events = std::sync::Arc::new(EventCount::default());
        let stage = Arc::new(crate::stage::Stage::connected(2,events.clone()));
        stage.push(0,vec![1]);
        assert!(stage.pop(1).is_some());
        let completion = stage.clone();
        let t = thread::spawn(move || completion.finish(1,1));
        events.grant();
        let key = events.register(0);
        let blocked = stage.unfinished();
        t.join().unwrap();
        assert!(!blocked || !key.waiting());
    });
}
