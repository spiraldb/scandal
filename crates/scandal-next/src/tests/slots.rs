//! What cells count for, and how urgent their bytes are.

use std::sync::atomic::AtomicBool;

use super::*;
use crate::reads::{Class, Flight, Reads, Urgency, Waiter};
use crate::resolve::{Holds, Slot, Sweep, Until};

fn ask(reads: &Arc<Reads>, slot: &Arc<Slot>, class: Class, at: u64) {
    let sweep = &mut Sweep::new(reads, 1 << 20, None);
    sweep.visit(slot, Urgency { class, at }, Until::Asked, None);
    sweep.finish();
}

fn complete(reads: &Arc<Reads>, flight: Flight, bytes: VortexResult<ByteBuffer>) {
    reads.complete(flight, bytes, 1);
    reads.settled();
}

fn pump(reads: &Arc<Reads>, max: usize) {
    for flight in (0..max).map_while(|_| reads.take(1, 0, 0, true).pop()) {
        let bytes = answer(flight.span);
        complete(reads, flight, Ok(bytes));
    }
}

fn parse(reads: &Arc<Reads>, slot: &Arc<Slot>) {
    let sweep = &mut Sweep::new(reads, 1 << 20, None);
    sweep.visit(
        slot,
        Urgency {
            class: Class::Required,
            at: 1,
        },
        Until::Done,
        None,
    );
    sweep.finish();
    assert!(sweep.open(None, |_| {}));
    sweep.finish();
}

fn region(offset: u64) -> Span {
    Span {
        object: METADATA,
        offset,
        len: 100,
    }
}
fn metadata(offset: u64) -> Need {
    Need::Bytes(region(offset))
}

/// They are kept for whoever asks next, but they are no work for anyone. Bytes that a cell will
/// probably need may arrive after those that it needs.
#[test]
fn bytes_that_nobody_parses_are_not_pending() {
    for likely in [vec![], vec![metadata(500)]] {
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let bytes = 100 * (1 + likely.len());
        let cell = Cell::with_likely(vec![metadata(0)], likely, |_| Ok(Step::Ready((), 8)));
        let slot = reads.cell(&cell.erase());
        ask(&reads, &slot, Class::Speculative, 0);
        assert_eq!((reads.pending(), reads.reserved()), (bytes, bytes));
        (0..2).for_each(|_| pump(&reads, 1));
        assert_eq!((reads.pending(), reads.reserved()), (0, bytes));
        // Someone wants it after all.
        ask(&reads, &slot, Class::Required, 1);
        assert_eq!((reads.pending(), reads.required()), (bytes, 100));
        parse(&reads, &slot);
        assert_eq!(
            (reads.pending(), reads.required(), reads.reserved()),
            (0, 0, 8)
        );
    }
}

#[test]
fn likely_bytes_that_are_needed_become_as_urgent_as_their_cell() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let cell = Cell::read_likely(
        (region(0), None::<Span>),
        vec![region(500)],
        |(_, extra)| {
            Ok(if extra.is_none() {
                Step::More(region(500))
            } else {
                Step::Ready((), 8)
            })
        },
    );
    let slot = reads.cell(&cell.erase());
    ask(&reads, &slot, Class::Required, 1);
    pump(&reads, 1);
    let other = reads.cell(&Cell::<()>::new(vec![metadata(900)], |_| unreachable!()).erase());
    ask(&reads, &other, Class::Required, 9);
    parse(&reads, &slot);
    assert_eq!(reads.take(1, 0, 0, true)[0].span.offset, 500);
}

/// Reads, opens and settles until the slot is done or nothing moves.
fn finish(reads: &Arc<Reads>, slot: &Arc<Slot>, mut fail: impl FnMut() -> bool) {
    for at in 0..20 {
        let sweep = &mut Sweep::new(reads, 1 << 20, None);
        sweep.visit(
            slot,
            Urgency {
                class: Class::Required,
                at,
            },
            Until::Done,
            None,
        );
        sweep.finish();
        let _ = sweep.open(None, |_| {});
        sweep.finish();
        for read in reads.take(usize::MAX, 0, 0, true) {
            let bytes = if fail() {
                Err(vortex_err!("injected"))
            } else {
                Ok(answer(read.span))
            };
            complete(reads, read, bytes);
        }
    }
}

/// A leaf that takes one value, asked for up front or only when it is opened.
fn taking(cell: &Cell<ByteBuffer>, likely: bool) -> Arc<ColumnPlan> {
    /// Keeps the value it was given.
    struct Keep(Need);
    impl ErasedCodec for Keep {
        fn output_type(&self) -> DType {
            int()
        }
        fn open_erased(&self, _: u32, _: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
            Ok(match inputs.0 {
                [] => Step::More(vec![self.0.clone()]),
                [Input::Value(value)] => Step::Ready(Arc::clone(value), 8),
                _ => unreachable!(),
            })
        }
        fn decode_erased(&self, _: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
            unreachable!()
        }
    }
    let need = Need::Value(cell.erase());
    let (inputs, next) = if likely {
        (smallvec![], smallvec![need.clone()])
    } else {
        (smallvec![need.clone()], smallvec![])
    };
    Arc::new(Plan::leaf(
        4,
        Leaf {
            layout: 0,
            part: 0,
            inputs,
            likely: next,
            codec: Arc::new(Keep(need)),
        },
    ))
}

fn block(offset: u64) -> Cell<ByteBuffer> {
    Cell::read(region(offset), |bytes| Ok(Step::Ready(bytes.clone(), 100)))
}

/// It is charged once, for as long as either leaf has it, even when the node that declares it is done.
#[test]
fn a_value_counts_while_what_was_made_of_it_refers_to_it() {
    for held in [true, false] {
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let cell = block(0);
        let holds = Holds::default();
        if held {
            holds.hold(&reads.cell(&cell.erase()));
        }
        let leaves = [false, true]
            .map(|likely| Slot::leaf(&reads, &taking(&cell, likely), None, usize::MAX).0);
        leaves
            .iter()
            .for_each(|leaf| finish(&reads, leaf, || false));
        drop(holds);
        drop(reads.trim(0, 0));
        assert_eq!((reads.reserved(), reads.stats().bytes_read), (116, 100));
        let [first, second] = leaves;
        drop(first);
        drop(reads.trim(0, 0));
        assert_eq!(reads.reserved(), 108);
        Slot::release([second].into_iter());
        (0..2).for_each(|_| drop(reads.trim(0, 0)));
        assert_eq!(reads.reserved(), 0);
    }
}

/// Whoever waited gets the error. What was an option then may be required later.
#[test]
fn a_failed_value_is_read_again_for_whoever_asks_next() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let cell = block(0);
    let optional = reads.cell(&cell.erase());
    finish(&reads, &optional, || true);
    assert!(optional.value().is_err());
    let (leaf, _) = Slot::leaf(&reads, &taking(&cell, false), None, usize::MAX);
    finish(&reads, &leaf, || false);
    assert!(leaf.value().is_ok());
}

/// Nobody has looked at the bytes that did not arrive when somebody needs the value, or what the value
/// was for, after all.
#[test]
fn an_optional_read_that_failed_is_repeated_for_what_is_required() {
    let fail = |reads: &Arc<Reads>| {
        for read in reads.take(1, 0, 0, true) {
            complete(reads, read, Err(vortex_err!("injected")));
        }
    };
    let pair = Cell::read((region(0), region(5000)), |(a, _)| {
        Ok(Step::Ready(a.clone(), 100))
    });
    for (class, cell) in [
        (Class::Speculative, block(0)),
        (Class::Evidence, block(0)),
        (Class::Evidence, pair),
    ] {
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let optional = reads.cell(&cell.erase());
        ask(&reads, &optional, class, 0);
        fail(&reads);
        let (leaf, _) = Slot::leaf(&reads, &taking(&cell, false), None, usize::MAX);
        finish(&reads, &leaf, || false);
        assert!(leaf.value().is_ok());
    }
    let bytes = Cell::read_likely(
        (region(0), None::<Span>),
        vec![region(500)],
        |(_, extra)| {
            Ok(if extra.is_none() {
                Step::More(region(500))
            } else {
                Step::Ready((), 8)
            })
        },
    );
    for early in [Need::Value(block(0).erase()), metadata(0)] {
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let leaf = Leaf {
            layout: 0,
            part: 0,
            inputs: smallvec![early],
            likely: smallvec![],
            codec: Arc::new(Plain::default()),
        };
        let (leaf, _) = Slot::leaf(&reads, &Arc::new(Plan::leaf(4, leaf)), None, usize::MAX);
        ask(&reads, &leaf, Class::Speculative, 0);
        fail(&reads);
        ask(&reads, &leaf, Class::Required, 0);
        assert_eq!(reads.take(1, 0, 0, true).len(), 1);
    }
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let slot = reads.cell(&bytes.erase());
    ask(&reads, &slot, Class::Required, 0);
    let mut answers = [false, true].into_iter();
    finish(&reads, &slot, || answers.next().unwrap_or(false));
    assert!(answers.next().is_none(), "nothing failed");
    assert!(slot.value().is_ok());
}

/// Values that need each other are an error, and nothing of them stays, looked at or not.
#[test]
fn values_that_need_each_other_are_let_go() {
    for (cells, length, drive) in [
        (1, 0, true),
        (2, 0, true),
        (3, 100, true),
        (2, 0, false),
        (3, 100, false),
    ] {
        let ring: Arc<parking_lot::Mutex<Vec<Cell<()>>>> = Arc::default();
        let made = (0..cells)
            .map(|i| {
                let ring = Arc::clone(&ring);
                let first = Need::Bytes(Span {
                    object: METADATA,
                    offset: i as u64 * 1000,
                    len: length,
                });
                Cell::new(vec![first], move |_| {
                    Ok(Step::More(vec![Need::Value(
                        ring.lock()[(i + 1) % cells].erase(),
                    )]))
                })
            })
            .collect();
        *ring.lock() = made;
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let slot = reads.cell(&ring.lock()[0].erase());
        if drive {
            finish(&reads, &slot, || false);
            assert!(
                slot.value()
                    .unwrap_err()
                    .to_string()
                    .contains("its own value")
            );
        } else {
            // Each has said what it needs.
            let all = ring.lock().clone();
            for cell in &all {
                let slot = reads.cell(&cell.erase());
                ask(&reads, &slot, Class::Required, 0);
                pump(&reads, 1);
                parse(&reads, &slot);
            }
            reads.close();
        }
        drop(slot);
        ring.lock().clear();
        drop(reads.trim(0, 0));
        assert_eq!(
            (Arc::strong_count(&reads), reads.reserved(), reads.pending()),
            (1, 0, 0),
            "{cells} {length} {drive}"
        );
    }
}

/// Nobody can ask for them again.
#[test]
fn what_a_private_value_was_made_of_goes_with_its_user() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    for at in 0..100 {
        let inner = block(at * 100);
        let outer = Cell::read(inner.clone(), |bytes| {
            Ok(Step::Ready(bytes.as_ref().clone(), 8))
        });
        let (leaf, _) = Slot::leaf(&reads, &taking(&outer, false), None, usize::MAX);
        finish(&reads, &leaf, || false);
        assert!(leaf.value().is_ok());
        drop(leaf);
        drop(outer);
        drop(inner);
        drop(reads.trim(usize::MAX, 2));
        assert!(reads.reserved() <= 500, "{} after {at}", reads.reserved());
    }
}

#[test]
fn peak_counts_unparsed_cells_without_adding_runway() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let cells: Vec<_> = (0..10)
        .map(|i| Cell::new(vec![metadata(i * 100)], |_| Ok(Step::Ready((), 8))))
        .collect();
    for cell in &cells {
        let slot = reads.cell(&cell.erase());
        ask(&reads, &slot, Class::Speculative, 0);
        pump(&reads, 1);
    }
    assert_eq!((reads.pending(), reads.reserved()), (0, 1000));
    assert_eq!(reads.stats().peak_bytes, 1000);
}

/// A failure of what somebody insisted on is theirs to report, however late the rest arrives.
#[test]
fn a_required_read_that_failed_is_not_repeated() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let cell = Cell::new(vec![metadata(5000), Need::Value(block(0).erase())], |_| {
        Ok(Step::Ready((), 8))
    });
    let slot = reads.cell(&cell.erase());
    ask(&reads, &slot, Class::Required, 0);
    let first = reads.take(1, 0, 0, true).remove(0);
    assert_eq!(first.span.offset, 0);
    complete(&reads, first, Err(vortex_err!("injected")));
    pump(&reads, 1);
    ask(&reads, &slot, Class::Required, 1);
    assert!(!reads.has_queued(), "read again");
    parse(&reads, &slot);
    assert!(slot.value().is_err());
}

/// What failed as an option may come from the host's memory the next time, and then nothing arrives.
/// Either way the first attempt does not count any more.
#[test]
fn an_optional_read_that_failed_may_be_lent_later() {
    let plain = |offset, len, likely: Option<Need>| {
        let inputs = smallvec![Need::Bytes(Span {
            object: METADATA,
            offset,
            len
        })];
        Arc::new(Plan::leaf(
            4,
            Leaf {
                layout: 0,
                part: 0,
                inputs,
                likely: likely.into_iter().collect(),
                codec: Arc::new(Plain::default()),
            },
        ))
    };
    for (likely, lent) in [(false, true), (false, false), (true, false)] {
        let is_here = Arc::new(AtomicBool::new(false));
        let lend = {
            let is_here = Arc::clone(&is_here);
            move |span: Span| {
                (is_here.load(SeqCst) && span.offset == 5000)
                    .then(|| ByteBuffer::zeroed(span.len as usize))
            }
        };
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, Some(Arc::new(lend)));
        let (leaf, _) = Slot::leaf(
            &reads,
            &plain(5000, 800, likely.then(|| metadata(0))),
            None,
            usize::MAX,
        );
        ask(&reads, &leaf, Class::Speculative, 0);
        if likely {
            pump(&reads, 1);
        }
        let read = reads.take(1, 0, 0, true).remove(0);
        complete(&reads, read, Err(vortex_err!("injected")));
        is_here.store(lent, SeqCst);
        finish(&reads, &leaf, || false);
        assert!(leaf.value().is_ok(), "{likely} {lent}");
        drop(leaf);
        assert_eq!(
            (reads.pending(), reads.required(), reads.reserved()),
            (0, 0, 0)
        );
        // Whatever were left of it would add to the peak.
        let before = reads.stats().peak_bytes;
        let (large, _) = Slot::leaf(&reads, &plain(100_000, 8000, None), None, usize::MAX);
        ask(&reads, &large, Class::Required, 0);
        assert_eq!(
            (before < 8000, reads.stats().peak_bytes),
            (true, 8000),
            "{likely} {lent}"
        );
    }
}

/// What nobody wants any more does not stand for the task whose reads are taken.
#[test]
fn a_task_that_went_away_does_not_hide_the_next_one() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let [gone, wanted] = [0, 5000].map(|offset| reads.cell(&block(offset).erase()));
    ask(&reads, &gone, Class::Required, 0);
    ask(&reads, &wanted, Class::Required, 1);
    drop(gone);
    let flights = reads.take(1, 0, 0, true);
    assert_eq!(flights.len(), 1);
    assert_eq!(flights[0].at, 1);
}

/// Its bytes were lent when the leaf was found, so it has had its inputs ever since.
#[test]
fn an_optional_read_that_failed_before_the_first_use_is_repeated() {
    let reads = Reads::new(
        LinkEstimate::LOCAL_DISK,
        Some(Arc::new(|span: Span| {
            (span.offset == 5000).then(|| ByteBuffer::zeroed(span.len as usize))
        })),
    );
    let cell = block(0);
    let inputs = smallvec![metadata(5000), Need::Value(cell.erase())];
    let leaf = Leaf {
        layout: 0,
        part: 0,
        inputs,
        likely: smallvec![],
        codec: Arc::new(Plain::default()),
    };
    let (leaf, away) = Slot::leaf(&reads, &Arc::new(Plan::leaf(4, leaf)), None, usize::MAX);
    assert_eq!(away, 0);
    ask(&reads, &reads.cell(&cell.erase()), Class::Evidence, 0);
    let read = reads.take(1, 0, 0, true).remove(0);
    complete(&reads, read, Err(vortex_err!("injected")));
    finish(&reads, &leaf, || false);
    assert!(leaf.value().is_ok());
}

/// Tasks that went away before the scan closed, or after.
#[test]
fn nobody_is_woken_once_the_scan_is_closed() {
    for before in [true, false] {
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let slot = reads.cell(&block(0).erase());
        let waiter = Waiter::new(0, &reads);
        let sweep = &mut Sweep::new(&reads, 0, Some(Arc::clone(&waiter)));
        sweep.visit(
            &slot,
            Urgency {
                class: Class::Required,
                at: 0,
            },
            Until::Done,
            None,
        );
        sweep.finish();
        assert!(!waiter.park());
        let slot = if before {
            drop(slot);
            None
        } else {
            Some(slot)
        };
        assert_eq!(reads.has_woken(), before);
        reads.close();
        drop(slot);
        assert!(!reads.has_woken(), "{before}");
    }
}

/// From when its bytes are asked for, whoever else needs it too, and whichever part of them comes first.
#[test]
fn metadata_on_its_way_is_charged_once() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let index = block(1000);
    let tables = [5000, 9000].map(|offset| {
        reads.cell(
            &Cell::new(vec![metadata(offset), Need::Value(index.erase())], |_| {
                Ok(Step::Ready((), 8))
            })
            .erase(),
        )
    });
    tables
        .iter()
        .zip([0, 1])
        .for_each(|(table, at)| ask(&reads, table, Class::Evidence, at));
    assert_eq!(reads.reserved(), 300);
    let mut flights = reads.take(8, 0, 0, true);
    let own = flights
        .iter()
        .position(|flight| flight.span.offset == 5000)
        .unwrap();
    complete(&reads, flights.remove(own), Ok(ByteBuffer::zeroed(100)));
    assert_eq!(reads.reserved(), 300, "the index is still missing");
    flights
        .into_iter()
        .for_each(|flight| complete(&reads, flight, Err(vortex_err!("injected"))));
    assert_eq!(
        reads.reserved(),
        200,
        "both tables, and not the index that failed"
    );
    drop(tables);
    drop(reads.take(8, 0, 0, true));
    (0..2).for_each(|_| drop(reads.trim(0, 0)));
    assert_eq!((reads.reserved(), reads.pending()), (0, 0));
}

/// A likely sibling can be queued in the very same wave as its required neighbour.
#[test]
fn required_dispatch_leaves_optional_neighbours_queued() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let cell = Cell::with_likely(vec![metadata(0)], vec![metadata(100)], |_| {
        Ok(Step::Ready((), 8))
    });
    let slot = reads.cell(&cell.erase());
    ask(&reads, &slot, Class::Required, 0);
    let flights = reads.take(2, 0, 0, false);
    assert_eq!(flights.len(), 1);
    assert_eq!(flights[0].span, region(0));
    assert_eq!(reads.stats().queued_bytes, 100);
}

/// A new consumer can arrive on either side of delivery. Only the withdrawn
/// sibling should be registered again, and the two inputs must stay in order.
#[test]
fn withdrawn_sibling_can_be_requested_again() {
    for late in [false, true] {
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let held = Holds::default();
        let cell = Cell::read((region(0), region(500)), |(a, b)| {
            assert_eq!((a[0], b[0]), (1, 0));
            Ok(Step::Ready((), 8))
        });
        let slot = reads.cell(&cell.erase());
        held.hold(&slot);
        ask(&reads, &slot, Class::Evidence, 0);
        let first = reads.take(1, 0, 0, true).remove(0);
        drop(slot);
        assert!(reads.take(1, 0, 0, true).is_empty());
        assert_eq!(reads.pending(), 100);
        let arrive = |first| complete(&reads, first, Ok(ByteBuffer::from(vec![1; 100])));
        let mut first = Some(first);
        if late {
            arrive(first.take().unwrap())
        }
        let next = reads.cell(&cell.erase());
        ask(&reads, &next, Class::Required, 0);
        if let Some(first) = first {
            arrive(first)
        }
        finish(&reads, &next, || false);
        assert!(next.value().is_ok());
        assert_eq!(reads.stats().bytes_read, 200);
        drop((next, held));
        assert_eq!((reads.pending(), reads.reserved()), (0, 0));
    }
}

#[test]
fn withdrawn_leaf_does_not_pin_other_inputs() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let inputs = smallvec![metadata(0), metadata(500), Need::Value(block(1000).erase())];
    let leaf = Leaf {
        layout: 0,
        part: 0,
        inputs,
        likely: smallvec![],
        codec: plain(),
    };
    let (slot, _) = Slot::leaf(&reads, &Arc::new(Plan::leaf(4, leaf)), None, usize::MAX);
    ask(&reads, &slot, Class::Required, 0);
    let first = reads.take(1, 0, 0, true).remove(0);
    drop(slot);
    assert!(reads.take(2, 0, 0, true).is_empty());
    assert_eq!((reads.pending(), reads.required()), (100, 100));
    let bytes = answer(first.span);
    complete(&reads, first, Ok(bytes));
    assert_eq!(
        (reads.pending(), reads.required(), reads.reserved()),
        (0, 0, 0)
    );
}

/// A different worker parses a required dictionary while the batch still waits on data.
#[test]
fn a_parser_failure_wakes_a_consumer_after_delivery() {
    for more in [false, true] {
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let cell = Cell::<()>::read((region(0), None::<Span>), move |_| {
            if more {
                Ok(Step::More(region(1000)))
            } else {
                Err(vortex_err!("bad dictionary"))
            }
        });
        let slot = reads.cell(&cell.erase());
        let waiter = Waiter::new(0, &reads);
        let late = waiter.subscribe();
        let mut sweep = Sweep::new(&reads, 0, Some(Arc::clone(&waiter)));
        sweep.visit(
            &slot,
            Urgency {
                class: Class::Required,
                at: 0,
            },
            Until::Asked,
            None,
        );
        sweep.finish();
        assert!(!waiter.park());
        pump(&reads, 1);
        assert!(!reads.has_woken());
        let mut explorer = Sweep::new(&reads, 0, None);
        explorer.visit(
            &slot,
            Urgency {
                class: Class::Evidence,
                at: 1,
            },
            Until::Done,
            None,
        );
        assert!(explorer.open(None, |_| {}));
        explorer.finish();
        if more {
            let next = reads.take(1, 0, 0, true).pop().unwrap();
            complete(&reads, next, Err(vortex_err!("bad dictionary")));
        }
        assert!(
            slot.value()
                .unwrap_err()
                .to_string()
                .contains("bad dictionary")
        );
        assert_eq!(reads.take_woken().len(), 1);
        drop(late);
        assert!(!reads.has_woken());
    }
}

/// Clearing the inputs cannot give back a sibling that the host still has.
#[test]
fn a_flight_outlives_failure_or_a_declined_likely_input() {
    for likely in [false, true] {
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let mut needs = vec![metadata(0), metadata(5000)];
        let early = if likely {
            vec![needs.pop().unwrap()]
        } else {
            vec![]
        };
        let cell = Cell::with_likely(needs, early, |_| Ok(Step::Ready((), 8)));
        let slot = reads.cell(&cell.erase());
        ask(&reads, &slot, Class::Evidence, 0);
        let mut flights = reads.take(2, 0, 0, true);
        assert_eq!(reads.reserved(), 200);
        let first = flights.remove(0);
        if likely {
            complete(&reads, first, Ok(ByteBuffer::zeroed(100)));
            parse(&reads, &slot);
        } else {
            complete(&reads, first, Err(vortex_err!("injected")));
        }
        let opened = if likely { 8 } else { 0 };
        assert_eq!(reads.reserved(), 100 + opened);
        complete(&reads, flights.pop().unwrap(), Ok(ByteBuffer::zeroed(100)));
        assert_eq!(reads.reserved(), opened);
    }
}

#[test]
fn lent_inputs_count_from_retention_without_link_runway() {
    let reads = Reads::new(
        LinkEstimate::LOCAL_DISK,
        Some(Arc::new(|span| Some(ByteBuffer::zeroed(span.len as usize)))),
    );
    let (leaf, _) = Slot::leaf(
        &reads,
        &Arc::new(leaf(&plain(), 0, 0, 100)),
        None,
        usize::MAX,
    );
    assert_eq!(
        (reads.reserved(), reads.pending(), reads.stats().peak_bytes),
        (800, 0, 800)
    );
    let index = reads.cell(&block(0).erase());
    ask(&reads, &index, Class::Required, 0);
    assert_eq!(
        (reads.reserved(), reads.pending(), reads.stats().peak_bytes),
        (900, 0, 900)
    );
    drop((leaf, index));
    assert_eq!(reads.reserved(), 0);
}

#[test]
fn shared_dependencies_cost_one_read_and_one_subscription() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let mut layer = vec![Need::Value(block(0).erase())];
    for _ in 0..12 {
        layer = (0..2)
            .map(|_| Need::Value(Cell::new(layer.clone(), |_| Ok(Step::Ready((), 0))).erase()))
            .collect();
    }
    let cell = Cell::new(layer, |_| Ok(Step::Ready((), 0))).erase();
    let slot = reads.cell(&cell);
    let waiter = Waiter::new(0, &reads);
    let mut sweep = Sweep::new(&reads, 0, Some(waiter.clone()));
    sweep.visit(
        &slot,
        Urgency {
            class: Class::Required,
            at: 0,
        },
        Until::Done,
        None,
    );
    sweep.finish();
    drop(sweep);
    assert_eq!(
        (
            reads.unread(&cell, &mut Default::default()),
            Arc::strong_count(&waiter) - 1
        ),
        (100, 1)
    );
    pump(&reads, 1);
    assert!(waiter.park());
}

#[test]
fn last_object_can_be_read() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let span = Span {
        object: u32::MAX,
        offset: 0,
        len: 1,
    };
    let cell = Cell::new(vec![Need::Bytes(span)], |_| Ok(Step::Ready((), 0)));
    let slot = reads.cell(&cell.erase());
    ask(&reads, &slot, Class::Required, 0);
    assert_eq!(reads.take(1, 0, 0, true)[0].span, span);
}

/// A queued prefix can go away while the declared tail is still held.
/// Renewing needs the original logical range, and only its prefix goes on the link.
#[test]
fn withdrawn_prefix_still_joins_its_retained_tail() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let holds = Holds::default();
    let tail = Cell::ready(Retained {
        object: METADATA,
        offset: 60,
        bytes: ByteBuffer::from(vec![7; 40]),
    });
    holds.hold(&reads.cell(&tail.erase()));
    let cell = Cell::read(region(0), |bytes| {
        assert_eq!(bytes.len(), 100);
        assert_eq!(&bytes[60..], &[7; 40]);
        Ok(Step::Ready((), 8))
    });
    let slot = reads.cell(&cell.erase());
    holds.hold(&slot);
    ask(&reads, &slot, Class::Evidence, 0);
    assert_eq!((reads.reserved(), reads.pending()), (60, 60));
    drop(slot);
    assert!(reads.take(1, 0, 0, true).is_empty());
    assert_eq!(reads.reserved(), 0);
    let slot = reads.cell(&cell.erase());
    ask(&reads, &slot, Class::Required, 0);
    pump(&reads, 1);
    assert_eq!((reads.reserved(), reads.stats().bytes_read), (100, 60));
    parse(&reads, &slot);
    assert_eq!(reads.reserved(), 8);
}

/// The first projection is filtered out before registration. The second can
/// borrow on admission without waiting for a read or losing the peak charge.
#[test]
fn a_lent_projection_can_wait_for_admission() {
    let reads = Reads::new(
        LinkEstimate::LOCAL_DISK,
        Some(Arc::new(|span| Some(ByteBuffer::zeroed(span.len as usize)))),
    );
    let first = Slot::leaf(&reads, &Arc::new(leaf(&plain(), 0, 0, 100)), None, 1600).0;
    let next = Slot::leaf(&reads, &Arc::new(leaf(&plain(), 0, 100, 200)), None, 1600).0;
    assert_eq!(reads.reserved(), 800);
    Slot::release(std::iter::once(first));
    assert_eq!(reads.reserved(), 0);
    ask(&reads, &next, Class::Required, 100);
    assert_eq!(
        (reads.reserved(), reads.pending(), reads.stats().peak_bytes),
        (1600, 0, 1600)
    );
    assert!(reads.take(1, 0, 0, true).is_empty());
}

#[test]
fn dictionary_dependencies_count_shared_inputs_once() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let children: Vec<_> = (0..1024)
        .map(|i| Cell::read(span(0, i, 1), |_| Ok(Step::Ready((), 0))))
        .collect();
    let twice = children
        .iter()
        .chain(&children)
        .cloned()
        .collect::<Vec<_>>();
    let root = Cell::read(twice, |_| Ok(Step::Ready((), 0)));
    crate::resolve::PROBES.set(0);
    let mut counted = Default::default();
    assert_eq!(reads.unread(&children[0].erase(), &mut counted), 8);
    assert_eq!(reads.unread(&root.erase(), &mut counted), 1023 * 8);
    assert!(crate::resolve::PROBES.get() <= 4 * 1024);
}
