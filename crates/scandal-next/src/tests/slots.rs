//! What cells count for, and how urgent their bytes are.

use super::*;
use crate::reads::{Class, Reads, Urgency};
use crate::resolve::{Slot, Sweep, Until};

fn ask(reads: &Arc<Reads>, slot: &Arc<Slot>, class: Class, at: u64) {
    let sweep = &mut Sweep::new(reads, 1 << 20, None);
    sweep.visit(slot, Urgency { class, at }, Until::Asked, None);
    sweep.finish();
}

fn pump(reads: &Arc<Reads>, max: usize) {
    for flight in (0..max).map_while(|_| reads.take(1, 0, 0).pop()) {
        let bytes = answer(flight.span);
        reads.complete(flight, Ok(bytes), 1);
        reads.settled();
    }
}

fn parse(reads: &Arc<Reads>, slot: &Arc<Slot>) {
    let sweep = &mut Sweep::new(reads, 1 << 20, None);
    sweep.visit(slot, Urgency { class: Class::Required, at: 1 }, Until::Done, None);
    sweep.finish();
    assert!(sweep.open(|_| {}).is_some());
    sweep.finish();
}

fn metadata(offset: u64) -> Need { Need::Bytes(Span { object: METADATA, offset, len: 100 }) }

/// They are kept for whoever asks next, but they are no work for anyone. Bytes that a cell will
/// probably need may arrive after those that it needs.
#[test]
fn bytes_that_nobody_parses_are_not_pending() {
    for likely in [vec![], vec![metadata(500)]] {
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let bytes = 100 * (1 + likely.len());
        let cell = Cell::with_likely(vec![metadata(0)], likely, |_| Ok(Step::Ready((), 8)));
        let slot = reads.cell(cell.erase());
        ask(&reads, &slot, Class::Speculative, 0);
        assert_eq!((reads.pending(), reads.reserved()), (bytes, 0));
        (0..2).for_each(|_| pump(&reads, 1));
        assert_eq!((reads.pending(), reads.reserved()), (0, bytes));
        // Someone wants it after all.
        ask(&reads, &slot, Class::Required, 1);
        assert_eq!((reads.pending(), reads.required()), (bytes, 100));
        parse(&reads, &slot);
        assert_eq!((reads.pending(), reads.required(), reads.reserved()), (0, 0, 8));
    }
}

#[test]
fn likely_bytes_that_are_needed_become_as_urgent_as_their_cell() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let cell = Cell::with_likely(vec![metadata(0)], vec![metadata(500)], |inputs: &Inputs| {
        Ok(if inputs.0.len() == 1 { Step::More(vec![metadata(500)]) } else { Step::Ready((), 8) })
    });
    let slot = reads.cell(cell.erase());
    ask(&reads, &slot, Class::Required, 1);
    pump(&reads, 1);
    let other = reads.cell(Cell::<()>::new(vec![metadata(900)], |_| unreachable!()).erase());
    ask(&reads, &other, Class::Required, 9);
    parse(&reads, &slot);
    assert_eq!(reads.take(1, 0, 0)[0].span.offset, 500);
}

#[test]
fn peak_counts_unparsed_cells_without_adding_runway() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let cells: Vec<_> = (0..10).map(|i| Cell::new(vec![metadata(i * 100)], |_| Ok(Step::Ready((), 8)))).collect();
    for cell in &cells {
        let slot = reads.cell(cell.erase());
        ask(&reads, &slot, Class::Speculative, 0);
        pump(&reads, 1);
    }
    assert_eq!((reads.pending(), reads.reserved()), (0, 1000));
    assert_eq!(reads.stats().peak_bytes, 1000);
}

#[test]
fn withdrawing_first_does_not_strand_the_next_task() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let slot = |offset| reads.cell(Cell::<()>::new(vec![metadata(offset)], |_| unreachable!()).erase());
    let (first, next) = (slot(0), slot(900));
    ask(&reads, &first, Class::Required, 15);
    ask(&reads, &next, Class::Required, 36);
    drop(first);
    let flights = reads.take(1, 0, 0);
    assert_eq!(flights.len(), 1);
    assert_eq!(flights[0].at, 36);
}
