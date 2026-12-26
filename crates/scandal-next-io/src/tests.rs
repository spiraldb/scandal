use super::*;

#[cfg(all(loom, feature = "loom"))]
use loom::sync::mpsc;
#[cfg(all(loom, feature = "loom"))]
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::mpsc;

fn packet(job: usize) -> Packet<usize> {
    Packet { job, bytes: 65536, local: true }
}

// The second submit races the last pop and the transition to sleep.
// No close, polling or later submission can rescue a missed wake.
fn drain_and_refill() {
    let (tx, rx) = mpsc::channel();
    let readers = Readers::new(1, move |job, _| {
        tx.send(job).unwrap();
        Ok(Some(Transfer { start: 0, end: 1 }))
    }, |_| {}, || {});
    let send = readers.submitter();
    for job in 0..2 {
        send(vec![packet(job)]);
        assert_eq!(rx.recv().unwrap(), job);
    }
}

// Occupy the only dedicated reader. The idle check either takes the
// second job itself or has a submission wake to collect. The host uses
// its existing epoch registration across this same check.
fn idle_and_submit() {
    let (tx, rx) = mpsc::channel();
    let (start, started) = mpsc::channel();
    let rx = Mutex::new(rx);
    let (wake, permit) = mpsc::channel();
    let readers = Readers::new(1, move |job, helper| {
        if job == 0 {
            start.send(()).unwrap();
            rx.lock().unwrap().recv().unwrap();
        } else {
            assert!(helper);
        }
        Ok(Some(Transfer { start: 0, end: 1 }))
    }, move |_| wake.send(()).unwrap(), || {});
    let send = readers.submitter();
    send(vec![Packet { local: false, ..packet(0) }]);
    started.recv().unwrap();
    let sender = thread::spawn(move || send(vec![packet(1)]));
    if !readers.try_read(None) {
        permit.recv().unwrap();
        assert!(readers.try_read(None));
    } else {
        permit.recv().unwrap();
    }
    assert!(!readers.try_read(None));
    sender.join().unwrap();
    tx.send(()).unwrap();
}

#[cfg(all(loom, feature = "loom"))]
#[test]
fn loom_reader_wakes() {
    for run in [drain_and_refill, idle_and_submit] {
        let count = Arc::new(AtomicUsize::new(0));
        let visits = count.clone();
        loom::model(move || {
            run();
            visits.fetch_add(1, Relaxed);
        });
        assert!(count.load(Relaxed) > 1);
        eprintln!("{} interleavings", count.load(Relaxed));
    }
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn reader_wakes() {
    drain_and_refill();
    idle_and_submit();
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn polls_require_a_measured_copy_and_retry_misses_off_thread() {
    let (release, hold) = mpsc::channel();
    let hold = Mutex::new(hold);
    let (record, events) = mpsc::channel();
    let (wake, signals) = mpsc::channel();
    let readers = Readers::new(1, move |job, helper| {
        record.send((job, helper)).unwrap();
        if job == 0 { hold.lock().unwrap().recv().unwrap(); }
        if helper { return Err(job) }
        Ok(Some(Transfer { start: 1, end: 2 }))
    }, move |copy| wake.send(copy).unwrap(), || {});
    // Release the reader before joining it, even on an assertion failure.
    let release_on_exit = release;
    let send = readers.submitter();
    send(vec![Packet { local: false, ..packet(0) }]);
    assert_eq!(events.recv().unwrap(), (0, false));
    assert!(signals.try_recv().is_err());
    // At the same rate a 5 ms delay dominates the next 64 KiB,
    // even when a computation turn would have hidden the delay.
    let mut now = 0;
    for delay in [5_000_000, 0] {
        for i in 1..=8 {
            let bytes = i * 65536;
            let end = now + delay + bytes;
            readers.0.link.land(bytes, now, now, end);
            now = end + 100_000;
        }
        send(vec![packet(if delay > 0 { 1 } else { 2 })]);
        assert_eq!(signals.recv().unwrap(), delay == 0);
        if delay > 0 { assert!(!readers.try_read(Some(u64::MAX))) }
    }
    assert!(!readers.try_read(Some(1000)));
    assert!(readers.try_read(Some(100_000)));
    assert_eq!(events.recv().unwrap(), (1, true));
    // A declined head still precedes the second packet.
    assert!(!readers.try_read(Some(100_000)));
    release_on_exit.send(()).unwrap();
    assert_eq!(events.recv().unwrap(), (1, false));
    assert_eq!(events.recv().unwrap(), (2, false));
    drop(readers);
    assert!(events.try_recv().is_err());
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn a_panicking_settlement_does_not_retire_the_reader() {
    let (tx,rx) = mpsc::channel();
    let readers = Readers::new(1, move |job, _| {
        tx.send(job).unwrap();
        Ok(Some(Transfer { start: 0, end: 1 }))
    }, |_| {}, || panic!("wake failed"));
    readers.submitter()(vec![packet(0),packet(1)]);
    drop(readers);
    assert_eq!(rx.into_iter().collect::<Vec<_>>(),[0,1]);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn a_single_submission_recruits_from_landings() {
    let (tx, rx) = mpsc::channel();
    let (release, wait) = mpsc::channel::<()>();
    let wait = Mutex::new(wait);
    let readers = Readers::new(2, move |i, _| {
        tx.send(i).unwrap();
        if i >= 4 { let _ = wait.lock().unwrap().recv(); }
        Ok(Some(Transfer { start: i as u64, end: i as u64+1 }))
    }, |_| {}, || {});
    readers.submitter()((0..16).map(packet).collect());
    let mut started = (0..6).map(|_| rx.recv_timeout(std::time::Duration::from_secs(5))).collect::<Vec<_>>();
    drop(release);
    started.sort_by_key(|r| r.as_ref().ok().copied());
    assert_eq!(started, (0..6).map(Ok).collect::<Vec<_>>());
    drop(readers);
    assert_eq!(rx.into_iter().count(),10);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn a_tail_of_tiny_packets_fits_before_a_large_transfer_returns() {
    // Equal-length queues. At the measured rate only the second would
    // still have work by the time a new reader could deliver.
    let mut depth = Depth::new(1, 8);
    for i in 0..8 {
        let t = Transfer { start: i * 100, end: (i+1)*100 };
        depth.land(1, 65536, t, if i < 4 { 8 } else { 8*65536 }, 100);
        assert_eq!(depth.readers, if i < 7 { 1 } else { 2 });
    }
}

// The fourth landing can start a second reader just as shutdown takes
// the join handles. Either way, both remaining jobs must settle once.
#[cfg(all(loom, feature = "loom"))]
#[test]
fn loom_recruit_during_shutdown() {
    loom::model(|| {
        let (tx, rx) = mpsc::channel();
        let readers = Readers::new(2, move |job: usize, _| {
            tx.send(job).unwrap();
            Ok(Some(Transfer { start: job as u64, end: job as u64 + 1 }))
        }, |_| {}, || {});
        readers.submitter()((0..6).map(packet).collect());
        for i in 0..4 { assert_eq!(rx.recv().unwrap(), i); }
        drop(readers);
        let mut last = [rx.recv().unwrap(), rx.recv().unwrap()];
        last.sort();
        assert_eq!(last, [4, 5]);
    });
}
