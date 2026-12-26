//! Unkeyed control. Each worker claims a batch and runs its private work.
//! The first batch in each group also pays for the dictionary.
use std::sync::{Barrier, mpsc};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::thread;

use super::on_core;
use super::shape::{Plan, Span, spin};

pub fn raw(plan: &Plan, n: u64, workers: usize) -> u64 {
    let (next, gate) = (AtomicU64::new(0), Barrier::new(workers));
    thread::scope(|scope| {
        let threads: Vec<_> = (0..workers).map(|_| scope.spawn(|| {
            gate.wait();
            let before = on_core();
            loop {
                let pos = next.fetch_add(1, Relaxed);
                if pos >= n { return on_core() - before; }
                plan.direct(pos);
            }
        })).collect();
        threads.into_iter().map(|t| t.join().unwrap()).sum()
    })
}

#[test]
fn direct_device_follows_both_read_waves() {
    let plan = super::Shape::Wide.plan();
    let (_,reads,bytes,packets,_) = device(&plan, 7, 4);
    assert_eq!((reads,bytes), plan.expected_reads(7));
    assert_eq!(packets, 14);
}

/// Direct reader for independent batches. The device receives spans,
/// returns lengths and wakes the sender. No scan or shared work directory.
pub fn device(plan: &Plan, n: u64, workers: usize) -> (u64,u64,u64,u64,u64) {
    assert!(plan.cells.is_empty());
    let next = AtomicU64::new(0);
    let gate = Barrier::new(workers + 1);
    let (tx, rx) = mpsc::channel::<(Vec<Span>, mpsc::Sender<Vec<usize>>)>();
    thread::scope(|scope| {
        let start = &gate;
        let service = scope.spawn(move || {
            start.wait();
            let before = on_core();
            let (mut reads, mut bytes, mut packets) = (0,0,0);
            for (request, reply) in rx {
                packets += 1;
                let lengths = request.into_iter().map(|s| {
                    reads += 1;
                    bytes += s.end - s.start;
                    (s.end - s.start) as usize
                }).collect();
                reply.send(lengths).unwrap();
            }
            (reads,bytes,packets,on_core()-before)
        });
        let index = &next;
        let threads: Vec<_> = (0..workers).map(|_| {
            let send = tx.clone();
            scope.spawn(move || {
                let (reply, done) = mpsc::channel();
                start.wait();
                let before = on_core();
                loop {
                    let pos = index.fetch_add(1, Relaxed);
                    if pos >= n { return on_core() - before; }
                    for stage in &plan.stages {
                        for &cost in &stage.costs { spin(cost); }
                        if stage.reads.is_empty() { continue; }
                        let spans = stage.reads.iter().map(|&b| plan.shape.span(pos,b)).collect();
                        send.send((spans, reply.clone())).unwrap();
                        let lengths = done.recv().unwrap();
                        assert_eq!(lengths.len(),stage.reads.len());
                        for (&b, len) in stage.reads.iter().zip(lengths) {
                            let s = plan.shape.span(pos,b);
                            assert_eq!(len as u64,s.end-s.start);
                        }
                    }
                }
            })
        }).collect();
        drop(tx);
        let cpu: u64 = threads.into_iter().map(|t| t.join().unwrap()).sum();
        let (reads,bytes,packets,service) = service.join().unwrap();
        assert_eq!((reads,bytes),plan.expected_reads(n));
        (cpu+service,reads,bytes,packets,service)
    })
}
