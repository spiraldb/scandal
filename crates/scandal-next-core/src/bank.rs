//! What owners compete for: memory, device slots, and each scan's place in the order of delivery.
//!
//! A bank is plain data. The shell puts one lock around it and takes that lock for one call at a time,
//! always after the lock of the owner that calls.

use alloc::vec::Vec;

use crate::ids::{ScanId, Who};

/// How an owner reaches the bank on behalf of its scan. Every call decides and takes in one go:
/// nothing can be read here and acted on later. An ended scan is refused everything.
pub trait Teller {
    /// Takes `bytes` of memory if the bank has them, or in any case on `debt`. When it refuses,
    /// `or_wait` is woken once memory comes back.
    fn draw(&mut self, bytes: usize, debt: bool, or_wait: Who) -> bool;

    /// Returns memory that was drawn and never left the owner.
    fn give(&mut self, bytes: usize, wake: &mut Vec<Who>);

    /// Takes one device slot. When it refuses, `or_wait` is woken once a slot is free. While another
    /// scan waits for a slot, a scan gets no more than its even share.
    fn slot(&mut self, or_wait: Who) -> bool;

    /// Frees the slot of a read that has arrived, failed or been dropped.
    fn landed(&mut self, wake: &mut Vec<Who>);

    /// The number of the next delivery of this scan, if this part of it may deliver now.
    fn deliver(&mut self, part: u32, or_wait: Who) -> Option<u64>;

    /// Ends the scan. True for the first call only.
    fn end(&mut self, wake: &mut Vec<Who>) -> bool;
}

/// One scan's place in the order of delivery.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct Front {
    /// The part that delivers now.
    head: u32,
    delivered: u64,
    slots: usize,
    ended: bool,
}

/// The budget, the device and the fronts of the scans that share them.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Bank {
    memory: usize,
    drawn: usize,
    slots: usize,
    taken: usize,
    fronts: Vec<Front>,
    /// Callers that were refused memory, and callers that were refused a slot with their scan.
    short: Vec<Who>,
    queued: Vec<(ScanId, Who)>,
}

impl Bank {
    /// A bank with so many bytes of memory and so many reads at a time.
    pub fn new(memory: usize, slots: usize) -> Self {
        todo!("{memory} {slots}")
    }

    /// Adds a scan.
    pub fn open(&mut self) -> ScanId {
        todo!()
    }

    /// The bank as `scan` reaches it.
    pub fn account(&mut self, scan: ScanId) -> Account<'_> {
        Account { bank: self, scan }
    }

    /// Returns memory whose last holder has let go. Callers that wait for memory go to `wake`.
    pub fn give(&mut self, bytes: usize, wake: &mut Vec<Who>) {
        todo!("{bytes} {wake:?}")
    }

    /// Changes the budget. Memory already drawn stays drawn.
    pub fn set_memory(&mut self, bytes: usize, wake: &mut Vec<Who>) {
        todo!("{bytes} {wake:?}")
    }

    /// Bytes drawn and not given back. More than the budget while somebody runs on debt.
    pub fn drawn(&self) -> usize {
        self.drawn
    }

    /// Slots taken by reads that have not landed.
    pub fn taken(&self) -> usize {
        self.taken
    }

    /// Whether `scan` has ended.
    pub fn ended(&self, scan: ScanId) -> bool {
        self.fronts.get(scan.0 as usize).is_none_or(|front| front.ended)
    }

    /// Checks the sums: slots taken are the slots of the fronts, and nobody waits who could be served.
    pub fn audit(&self) -> Result<(), &'static str> {
        todo!()
    }
}

/// A [`Bank`] seen by one scan.
#[derive(Debug)]
pub struct Account<'a> {
    bank: &'a mut Bank,
    scan: ScanId,
}

impl Teller for Account<'_> {
    fn draw(&mut self, bytes: usize, debt: bool, or_wait: Who) -> bool {
        todo!("{bytes} {debt} {or_wait:?} {:?}", self.scan)
    }

    fn give(&mut self, bytes: usize, wake: &mut Vec<Who>) {
        self.bank.give(bytes, wake);
    }

    fn slot(&mut self, or_wait: Who) -> bool {
        todo!("{or_wait:?}")
    }

    fn landed(&mut self, wake: &mut Vec<Who>) {
        todo!("{wake:?}")
    }

    fn deliver(&mut self, part: u32, or_wait: Who) -> Option<u64> {
        todo!("{part} {or_wait:?}")
    }

    fn end(&mut self, wake: &mut Vec<Who>) -> bool {
        todo!("{wake:?}")
    }
}
