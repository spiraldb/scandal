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
        Ok(Transfer { start: 0, end: 1 })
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
        Ok(Transfer { start: 0, end: 1 })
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
        Ok(Transfer { start: 1, end: 2 })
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
        Ok(Transfer { start: 0, end: 1 })
    }, |_| {}, || panic!("wake failed"));
    readers.submitter()(vec![packet(0),packet(1)]);
    drop(readers);
    assert_eq!(rx.into_iter().collect::<Vec<_>>(),[0,1]);
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn blocking_readers_follow_both_latency_and_demand() {
    for delay in [0,2_000_000,30_000_000] {
        let (release,hold) = mpsc::channel::<()>();
        let hold = Mutex::new(hold);
        let local = Estimate { latency_ns: 100_000, bytes_per_s: 3_000_000_000 };
        let readers = Readers::on_link(32,local,move |_,_| {
            let _ = hold.lock().unwrap().recv();
            Ok(Transfer { start: 0, end: 1 })
        }, |_| {}, || {});
        let mut now = 0;
        for i in 1..=8 {
            let bytes = i * 65536;
            let end = now + delay + bytes;
            readers.0.link.land(bytes,now,now,end);
            now = end + 100_000;
        }
        let threads = || readers.0.queue.lock().unwrap().threads.len();
        let send = readers.submitter();
        assert_eq!(threads(),0);
        send(vec![packet(0)]);
        let first = threads();
        send((1..16).map(packet).collect());
        let busy = threads();
        drop(release);
        assert_eq!(first,1);
        if delay < 30_000_000 { assert!(busy <= 8,"{busy} cached readers"); }
        else { assert_eq!(busy,16); }
    }
}
