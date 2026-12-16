use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Wake, Waker};
use std::thread;

use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::{Chunked, PrimitiveArray};
use vortex_array::{ArrayRef, IntoArray};

use super::{OrderedBatch, OutputSegmentBuffer};
use crate::plan::RowSet;
use crate::sync::{OrderBuffer, OrderedStep};

#[test]
fn filtered_fragments_survive_a_gap_and_an_empty_span_through_eof() {
    let delivery = OutputSegmentBuffer::new(Arc::from([8, 12, 16, 20]), false);
    let buffer = OrderBuffer::new(20, None);
    let left = PrimitiveArray::from_iter(1_i64..3).into_array();
    let right = PrimitiveArray::from_iter(4_i64..5).into_array();
    buffer.guard(5..7).emit(1, right.clone().into());
    buffer.guard(1..4).emit(2, left.clone().into());
    drop(buffer.guard(0..1));
    drop(buffer.guard(7..20));
    let OrderedStep::Blocked(waiter) = delivery.pop_next(&buffer).unwrap() else {
        panic!("missing rows 4..5");
    };
    assert!(!waiter.has_advanced());
    drop(buffer.guard(4..5));
    assert!(waiter.has_advanced());

    let OrderedStep::Batch {
        delivery_row_range: range,
        emitted_rows,
        row_limit_take,
        payload,
    } = delivery.pop_next(&buffer).unwrap()
    else {
        panic!("lost the partially filtered segment");
    };
    assert_eq!(range, 0..8);
    assert_eq!((emitted_rows, row_limit_take), (3, 3));
    let chunks = payload.as_opt::<Chunked>().unwrap();
    assert_eq!(chunks.nchunks(), 2);
    assert!(ArrayRef::ptr_eq(chunks.chunk(0), &left));
    assert!(ArrayRef::ptr_eq(chunks.chunk(1), &right));
    assert!(matches!(delivery.pop_next(&buffer), Ok(OrderedStep::Done)));
}

#[test]
fn empty_tail_wakes_at_the_boundary_without_a_following_batch() {
    let delivery = OutputSegmentBuffer::new(Arc::from([4, 8, 12, 16]), false);
    let buffer = OrderBuffer::new(16, None);
    let only = PrimitiveArray::from_iter(0_i64..1).into_array();
    buffer.guard(0..2).emit(1, only.clone().into());
    let OrderedStep::Blocked(waiter) = delivery.pop_next(&buffer).unwrap() else {
        panic!("missing the segment tail");
    };
    drop(buffer.guard(2..3));
    assert!(waiter.has_advanced());
    let OrderedStep::Blocked(waiter) = delivery.pop_next(&buffer).unwrap() else {
        panic!("partially retired segment escaped");
    };
    drop(buffer.guard(3..13));
    assert!(waiter.has_advanced());
    let OrderedStep::Batch {
        delivery_row_range: range,
        payload,
        ..
    } = delivery.pop_next(&buffer).unwrap()
    else {
        panic!("empty spans should have completed the segment");
    };
    assert_eq!(range, 0..4);
    assert!(ArrayRef::ptr_eq(&payload, &only));
    buffer.guard(13..16).emit(1, only.into());
    let OrderedStep::Batch {
        delivery_row_range: range,
        ..
    } = delivery.pop_next(&buffer).unwrap()
    else {
        panic!("missing the segment after the empty prefix");
    };
    assert_eq!(range, 12..16);
}

struct PollOnWake {
    delivery: Arc<OutputSegmentBuffer>,
    buffer: OrderBuffer<OrderedBatch>,
    polled: AtomicBool,
}

impl Wake for PollOnWake {
    fn wake(self: Arc<Self>) {
        assert!(self.delivery.pending.try_lock().is_some());
        assert!(matches!(
            self.delivery.pop_next(&self.buffer),
            Ok(OrderedStep::Blocked(_))
        ));
        self.polled.store(true, Ordering::Release);
    }
}

#[test]
fn draining_a_partial_segment_allows_reentrant_poll_and_cancellation() {
    let delivery = Arc::new(OutputSegmentBuffer::new(Arc::from([10]), false));
    let buffer = OrderBuffer::new(10, None).with_reorder_ceiling_bytes(1);
    buffer
        .guard(0..5)
        .emit(1, PrimitiveArray::from_iter(0_i64..1).into_array().into());
    let parked = buffer.try_admit(5).unwrap_err();
    let poller = Arc::new(PollOnWake {
        delivery: Arc::clone(&delivery),
        buffer: buffer.clone(),
        polled: AtomicBool::new(false),
    });
    let _subscription = parked
        .register_scoped(Waker::from(Arc::clone(&poller)))
        .expect("park");
    let OrderedStep::Blocked(waiter) = delivery.pop_next(&buffer).unwrap() else {
        panic!("segment delivered before its tail");
    };
    assert!(poller.polled.load(Ordering::Acquire));
    assert!(buffer.can_admit(5));
    assert!(!waiter.has_advanced());
    delivery.cancel();
    buffer.cancel();
    assert!(waiter.has_advanced());
    drop(buffer.guard(5..10));
    assert!(matches!(delivery.pop_next(&buffer), Ok(OrderedStep::Done)));
}

#[test]
fn workers_cannot_steal_fragments_from_each_others_segments() {
    let delivery = OutputSegmentBuffer::new((1..=64).map(|i| i * 3).collect(), false);
    let buffer = OrderBuffer::new(192, None);
    for i in (0..192).rev() {
        if i % 3 == 2 {
            drop(buffer.guard(i..i + 1));
        } else {
            buffer
                .guard(i..i + 1)
                .emit(1, PrimitiveArray::from_iter(i..i + 1).into_array().into());
        }
    }
    let mut starts = thread::scope(|scope| {
        let workers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    let mut starts = Vec::new();
                    loop {
                        match delivery.pop_next(&buffer).unwrap() {
                            OrderedStep::Batch {
                                delivery_row_range: range,
                                payload,
                                ..
                            } => {
                                assert_eq!(payload.len(), 2);
                                starts.push(range.start);
                            }
                            OrderedStep::Done => return starts,
                            OrderedStep::Blocked(_) => panic!("all ranges have been committed"),
                        }
                    }
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    starts.sort_unstable();
    assert_eq!(starts, (0..192).step_by(3).collect::<Vec<_>>());
}

#[test]
fn sparse_batch_crossing_a_boundary_is_ambiguous() {
    let delivery = OutputSegmentBuffer::new(Arc::from([3, 6]), false);
    let buffer = OrderBuffer::new(6, None);
    buffer
        .guard(0..2)
        .emit(1, PrimitiveArray::from_iter(0_i64..1).into_array().into());
    buffer
        .guard(2..6)
        .emit(1, PrimitiveArray::from_iter(5_i64..6).into_array().into());
    assert!(delivery.pop_next(&buffer).is_err());
}

#[test]
fn the_selection_stays_charged_until_the_last_cut_or_cancellation() {
    let delivery = OutputSegmentBuffer::new(Arc::from([128, 256]), false);
    let buffer = OrderBuffer::new(256, None);
    let indices: Arc<[u64]> = (0..256).step_by(2).collect();
    let retained = size_of_val(indices.as_ref());
    let array = PrimitiveArray::from_iter(0..128).into_array();
    let payload = OrderedBatch::Selected(array, Box::new(RowSet::indexed(indices).unwrap()));
    buffer.guard(0..256).emit(128, payload);
    assert!(buffer.buffered_bytes() >= retained);
    assert!(matches!(
        delivery.pop_next(&buffer),
        Ok(OrderedStep::Batch {
            emitted_rows: 64,
            ..
        })
    ));
    assert_eq!(buffer.buffered_bytes(), 0);
    assert!(delivery.buffered_bytes() >= retained);
    delivery.cancel();
    assert_eq!(delivery.buffered_bytes(), 0);
}
