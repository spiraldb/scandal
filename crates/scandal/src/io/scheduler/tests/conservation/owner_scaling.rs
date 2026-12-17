//! Adjacent reads in one stripe, with varying numbers of slots per batch.
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use super::Ledger;
use crate::budget::SegmentBudget;
use crate::io::{
    ByteRead, CoalesceConfig, FetchPriority, IoLimits, IoScheduler, ObjectSpec, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};

struct Sample {
    gets: Vec<ByteRead>,
    bytes: usize,
    total_ns: u128,
}

fn run(spec: ObjectSpec, owners: &[Vec<ByteRead>]) -> Sample {
    let ledger = Ledger::new(1 << 20);
    let budget = SegmentBudget::new(1 << 20).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let object = io.register(spec);
    let scope = io.scope();
    let mut session = scope.session();
    let mut batches = Vec::with_capacity(owners.len());
    let mut gets = Vec::with_capacity(owners.iter().map(Vec::len).sum());
    let mut bytes = 0;
    let start = Instant::now();
    for slots in owners {
        let mut builder = ReadBatchBuilder::default();
        for &read in slots {
            builder.add_fetch(ReadTarget::new(object, read));
        }
        batches.push(scope.submit_batch(&mut session, builder, FetchPriority::Normal));
    }
    while let Some((read, ack)) = io.issue_reads(None, 1).next() {
        gets.push(read.read);
        bytes += read.read.len();
        ack.complete(Ok(ledger.read(read.read.len())));
    }
    let total_ns = start.elapsed().as_nanos();

    for (batch, slots) in batches.into_iter().zip(owners) {
        let ReadBatchStep::Ready(Ok(out)) = batch.poll() else {
            panic!("owner did not receive all slots")
        };
        assert_eq!(out.len(), slots.len());
        for (buffer, slot) in out.iter().zip(slots) {
            let data = buffer.as_host().as_slice();
            assert_eq!(data.len(), slot.len());
            assert!(data.iter().all(|&byte| byte == 5));
        }
    }
    assert!(!io.has_live_io());
    assert_eq!(budget.total_bytes(), 0);
    assert_eq!(ledger.allocations.load(Ordering::SeqCst), 0);
    assert_eq!(ledger.charged(), 0);
    Sample {
        gets,
        bytes,
        total_ns,
    }
}

fn adjacent(slots: usize, width: usize, reverse: bool) -> Sample {
    let mut owners: Vec<_> = (0..slots)
        .step_by(width)
        .map(|start| {
            (start..start + width)
                .map(|i| ByteRead::range((i * 64) as u64, 64))
                .collect()
        })
        .collect();
    if reverse {
        owners.reverse();
    }
    let bytes = slots * 64;
    let sample = run(
        ObjectSpec::object_storage("owners", Some(bytes as u64)),
        &owners,
    );
    assert_eq!(sample.bytes, bytes);
    sample
}

#[test]
fn adjacent_owners_each_get_one_read() {
    for reverse in [false, true] {
        let sample = adjacent(64, 8, reverse);
        assert_eq!(sample.gets.len(), 8);
        for i in 0..8 {
            assert!(sample.gets.contains(&ByteRead::range(i * 512, 512)));
        }
    }
}

#[test]
fn tentative_neighbor_does_not_split_the_committed_owner() {
    let mut spec = ObjectSpec::object_storage("tentative", Some(65));
    spec.coalesce = Some(CoalesceConfig::new(128, 256).with_unconditional_gap_bytes(0));
    let owners = [
        vec![ByteRead::range(0, 8), ByteRead::range(8, 8)],
        vec![ByteRead::range(64, 1)],
    ];
    let sample = run(spec, &owners);
    assert_eq!(
        sample.gets,
        [ByteRead::range(0, 16), ByteRead::range(64, 1)]
    );
}

#[test]
fn staged_foreign_owner_cannot_join_a_dense_prefix() {
    let mut spec = ObjectSpec::object_storage("staged", Some(113));
    spec.coalesce = Some(CoalesceConfig::new(128, 256).with_unconditional_gap_bytes(0));
    // The final slot would make the span dense enough to commit, but
    // the tentative byte between the two runs belongs to a different batch.
    let owners = [
        vec![
            ByteRead::range(0, 8),
            ByteRead::range(8, 8),
            ByteRead::range(65, 48),
        ],
        vec![ByteRead::range(64, 1)],
    ];
    let sample = run(spec, &owners);
    assert_eq!(sample.gets[0], ByteRead::range(0, 16));
    assert_eq!(sample.bytes, 65);
}

#[test]
#[ignore = "paired local CPU timings"]
fn owner_scaling() {
    let reps = std::env::var("SCANDAL_OWNER_REPS")
        .map_or(Ok(3), |s| s.parse::<usize>())
        .expect("SCANDAL_OWNER_REPS must be an integer");
    assert!(reps > 0);
    println!("slots,mode,width,reverse,round,gets,bytes,total_ns");
    for slots in [8, 64, 512, 4096] {
        for (mode, width) in [("single", slots), ("independent", 1), ("groups", 8)] {
            for reverse in [false, true] {
                for round in 0..=reps {
                    let sample = adjacent(slots, width, reverse);
                    if round > 0 {
                        println!(
                            "{slots},{mode},{width},{reverse},{round},{},{},{}",
                            sample.gets.len(),
                            sample.bytes,
                            sample.total_ns,
                        );
                    }
                }
            }
        }
    }
}
