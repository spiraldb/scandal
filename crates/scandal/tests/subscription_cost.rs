//! Isolated staging, dispatch and fan-out costs. SharedOne and BeforeIssue
//! reproduce the original control and withdrawal waves. Both withdrawal
//! modes retain a subscriber to slot zero. SharedAll duplicates every slot.

#![cfg(test)]
#![allow(clippy::panic, clippy::expect_used)]

use hashbrown::HashMap;
use std::sync::Arc;
use std::time::Instant;

use scandal::io::{
    ByteRead, FetchPriority, IoLimits, IoScheduler, IoSession, ObjectIdentity, ObjectSpec,
    PhysicalReadResult, ReadBatchStep, ReadTarget,
};
use scandal::plan::IoContext;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

#[test]
#[ignore = "paired local CPU timings"]
fn subscription_lifetimes() {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Mode {
        Unshared,
        SharedOne,
        SharedAll,
        BeforeIssue,
        AfterIssue,
    }

    println!("wave,columns,withdraw,round,waves,issued,total_ns,mode");
    for width in [1_usize, 8, 64, 512] {
        let waves = 2048 / width;
        let buffers = (0..width)
            .map(|slot| {
                BufferHandle::new_host(ByteBuffer::from((slot as u64).to_le_bytes().repeat(8)))
            })
            .collect::<Vec<_>>();
        let verify = |step: ReadBatchStep, count: usize| {
            let ReadBatchStep::Ready(Ok(delivered)) = step else {
                panic!("completed wave failed to deliver");
            };
            assert_eq!(delivered.len(), count);
            for (actual, expected) in delivered.iter().zip(&buffers) {
                assert_eq!(actual.as_host().as_slice(), expected.as_host().as_slice());
            }
        };
        let mut modes = [
            Mode::Unshared,
            Mode::SharedOne,
            Mode::SharedAll,
            Mode::BeforeIssue,
            Mode::AfterIssue,
        ];
        for round in 0..13 {
            modes.rotate_left(1);
            for mode in modes {
                let withdraw = matches!(mode, Mode::BeforeIssue | Mode::AfterIssue);
                let expected = if mode == Mode::BeforeIssue { 1 } else { width };
                let overlap = match mode {
                    Mode::Unshared => 0,
                    Mode::SharedAll => width,
                    _ => 1,
                };
                let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
                let object = io.register(ObjectSpec::new(
                    ObjectIdentity::named("wave"),
                    width,
                    None,
                    Some(width as u64 * 128),
                ));
                let scope = io.scope();
                let mut session = scope.session();
                let target =
                    |slot: usize| ReadTarget::new(object, ByteRead::range(slot as u64 * 128, 64));
                let mut issued = 0;
                let mut reads = Vec::with_capacity(width);
                let started = Instant::now();
                for _ in 0..waves {
                    let mut cx = IoContext::new(&scope, &mut session);
                    let mut batch =
                        Some(cx.submit_fetch((0..width).map(target), FetchPriority::Normal));
                    let shared = (overlap > 0)
                        .then(|| cx.submit_fetch((0..overlap).map(target), FetchPriority::Normal));
                    if mode == Mode::BeforeIssue {
                        drop(batch.take());
                    }
                    let count = io.take_reads(width, &mut reads);
                    assert_eq!(count, expected);
                    issued += count;
                    if mode == Mode::AfterIssue {
                        drop(batch.take());
                    }
                    for read in reads.drain(..) {
                        let ByteRead::Range {
                            byte_offset: offset,
                            ..
                        } = read.read
                        else {
                            panic!("expected positional read");
                        };
                        let slot = usize::try_from(offset / 128).expect("slot index");
                        assert_eq!(read.read, target(slot).read);
                        io.complete(
                            read.id,
                            Ok(PhysicalReadResult::new(buffers[slot].clone(), None)),
                        );
                    }
                    if let Some(mut shared) = shared {
                        verify(shared.poll(), overlap);
                    }
                    if let Some(mut batch) = batch {
                        verify(batch.poll(), width);
                    }
                }
                let elapsed = started.elapsed().as_nanos();
                assert_eq!(issued, waves * expected);
                assert_eq!(io.in_flight_reads(), 0);
                assert_eq!(io.in_flight_bytes(), 0);
                assert!(!io.needs_driver());
                if round > 0 {
                    println!("wave,{width},{withdraw},{round},{waves},{issued},{elapsed},{mode:?}");
                }
            }
        }
    }
}

// Keep one request seeded on every object throughout the timed steady state.
// One outstanding blocker per parked object consumes only its private slot.
// Each successful issue is acknowledged, checked and replaced outside the
// dispatch timer. The wave timer includes those costs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Drain {
    Global,
    Scoped,
    Miss,
    Saturated,
    Blocked,
    Contended,
}

fn measure_dispatch(objects: usize, parked: usize, width: usize, kind: Drain, rounds: usize) {
    let limit = if kind == Drain::Saturated {
        parked
    } else {
        usize::MAX
    };
    // One 64-byte blocker leaves exactly 64 bytes available. The next
    // eight live objects each need 128 and must keep their place.
    let blocked = matches!(kind, Drain::Blocked | Drain::Contended);
    let bytes = if blocked { 128 } else { 0 };
    let io = Arc::new(IoScheduler::new(IoLimits::new(bytes, limit), None));
    let scope = io.scope();
    let mut mine = scope.session();
    let mut other = scope.session();
    let ids = (0..objects)
        .map(|_| {
            io.register(ObjectSpec::new(
                ObjectIdentity::unique("dispatch"),
                1,
                None,
                Some(128),
            ))
        })
        .collect::<Vec<_>>();
    let index = ids
        .iter()
        .enumerate()
        .map(|(i, id)| (*id, i))
        .collect::<HashMap<_, _>>();
    let mut held = Vec::new();
    let mut gate = scope.session();
    let mut blockers = IoContext::new(&scope, &mut gate).submit_fetch(
        ids[..parked]
            .iter()
            .map(|&id| ReadTarget::new(id, ByteRead::range(64, 64))),
        FetchPriority::Normal,
    );
    assert_eq!(io.take_reads(parked, &mut held), parked);
    let publish = |id, session: &mut IoSession| {
        let len = if blocked && (1..=8).contains(&index[&id]) {
            128
        } else {
            64
        };
        IoContext::new(&scope, session).submit_detached(
            ReadTarget::new(id, ByteRead::range(0, len)),
            FetchPriority::Normal,
        )
    };
    let mut batches = ids
        .iter()
        .enumerate()
        .map(|(i, &id)| {
            let session =
                if kind == Drain::Global || (kind == Drain::Scoped && i >= objects - width) {
                    &mut mine
                } else {
                    &mut other
                };
            publish(id, session)
        })
        .collect::<Vec<_>>();
    let mut reads = Vec::with_capacity(width);
    let buffer = BufferHandle::new_host(ByteBuffer::full(17, 64));
    let expected = if matches!(kind, Drain::Miss | Drain::Saturated) {
        0
    } else {
        width
    };
    let mut issue_ns = 0;
    let mut total_ns = 0;
    let rival = scope.session();
    let rival_id = rival.id();
    let start_line = std::sync::Barrier::new(1 + usize::from(kind == Drain::Contended));
    std::thread::scope(|threads| {
        // One competing scoped driver with no matches. Both do a fixed
        // amount of work and start together. Keep teardown outside timing.
        let racing = kind == Drain::Contended;

        let competitor = || {
            let mut none = Vec::new();
            start_line.wait();
            for _ in 0..rounds {
                assert_eq!(io.take_reads_for_session(rival_id, 1, &mut none), 0);
            }
        };
        let handle = racing.then(|| threads.spawn(competitor));
        start_line.wait();
        let start = Instant::now();
        for _ in 0..rounds {
            let clock = Instant::now();
            let issued = match kind {
                Drain::Global | Drain::Blocked | Drain::Contended | Drain::Saturated => {
                    io.take_reads(width, &mut reads)
                }
                Drain::Scoped | Drain::Miss => {
                    io.take_reads_for_session(mine.id(), width, &mut reads)
                }
            };
            issue_ns += clock.elapsed().as_nanos();
            assert_eq!(issued, expected);
            for read in reads.drain(..) {
                let i = index[&read.object];
                assert!(i >= parked && (kind != Drain::Scoped || i >= objects - width));
                io.complete(read.id, Ok(PhysicalReadResult::new(buffer.clone(), None)));
                assert!(matches!(batches[i].poll(), ReadBatchStep::Ready(Ok(b)) if b.len()==1));
                batches[i] = publish(read.object, &mut mine);
            }
        }
        if let Some(handle) = handle {
            handle.join().expect("competing driver");
        }
        total_ns = start.elapsed().as_nanos();
    });
    assert_eq!(io.in_flight_reads(), parked);
    drop(batches);
    for read in held {
        io.complete(read.id, Ok(PhysicalReadResult::new(buffer.clone(), None)));
    }
    if parked > 0 {
        assert!(matches!(blockers.poll(), ReadBatchStep::Ready(Ok(b)) if b.len()==parked));
    }
    assert_eq!(io.in_flight_reads(), 0);
    assert_eq!(io.in_flight_bytes(), 0);
    assert!(!io.needs_driver());
    println!(
        "dispatch,{kind:?},{objects},{parked},{width},{rounds},{expected},{:.2},{:.2}",
        issue_ns as f64 / rounds as f64,
        total_ns as f64 / rounds as f64
    );
}

#[test]
#[ignore = "paired scheduler dispatch costs"]
fn sparse_dispatch() {
    let filter = std::env::var("SCANDAL_DISPATCH").ok();
    let repeat = std::env::var("SCANDAL_ROUNDS")
        .ok()
        .and_then(|n| n.parse().ok());
    println!("dispatch,drain,objects,parked,width,rounds,issued,issue_ns,wave_ns");
    for objects in [1usize, 16, 256, 4096] {
        for width in [1usize, 8, 64] {
            if width > objects {
                continue;
            }
            for kind in [
                Drain::Global,
                Drain::Scoped,
                Drain::Miss,
                Drain::Saturated,
                Drain::Blocked,
                Drain::Contended,
            ] {
                for park in [false, true] {
                    if (park && (objects == width || kind == Drain::Saturated))
                        || (matches!(kind, Drain::Miss | Drain::Saturated)
                            && (width != 1 || objects == 1))
                    {
                        continue;
                    }
                    let blocked = matches!(kind, Drain::Blocked | Drain::Contended);
                    if blocked
                        && (park
                            || width != 1
                            || objects < 16
                            || (kind == Drain::Contended && objects > 256))
                    {
                        continue;
                    }
                    let parked = if kind == Drain::Saturated || blocked {
                        1
                    } else if park {
                        objects - width
                    } else {
                        0
                    };
                    let name = format!("{kind:?}-{objects}-{parked}-{width}");
                    if filter
                        .as_ref()
                        .is_some_and(|sel| !sel.split(',').any(|s| s == name))
                    {
                        continue;
                    }
                    let rounds = repeat.unwrap_or((2048 / width).min(524288 / objects));
                    measure_dispatch(objects, parked, width, kind, rounds);
                }
            }
        }
    }
}
