//! What owners compete for: memory, device slots, and each scan's place in the order of delivery.
//!
//! A bank is plain data. The shell puts one lock around it and takes that lock for one call at a time,
//! always after the lock of the owner that calls.

use alloc::vec::Vec;

use crate::ids::{ScanId, Who};

/// How an owner reaches the bank on behalf of its scan. Every call decides and takes in one go:
/// nothing can be read here and acted on later. An ended scan is refused memory, slots and delivery;
/// the slots it holds stay taken until their reads land.
pub trait Teller {
    /// Takes `bytes` of memory if the bank has them, or in any case on `debt`. When it refuses,
    /// `or_wait` is woken once memory comes back.
    fn draw(&mut self, bytes: usize, debt: bool, or_wait: Who) -> bool;

    /// Takes what one read needs, all of it or nothing: a device slot and `bytes` of memory, and
    /// `more` bytes on top if the bank has them. Returns the bytes drawn. When it refuses, `or_wait`
    /// is woken once what was lacking comes back. While another scan waits for a slot, a scan gets no
    /// more than its even share of them.
    fn fly(&mut self, bytes: usize, more: usize, debt: bool, or_wait: Who) -> Result<usize, Lack>;

    /// Frees the slot of a read that has arrived, failed or been dropped, also after the scan's end.
    fn landed(&mut self, wake: &mut Vec<Who>);

    /// The number of the next delivery of this scan, if this part of it may deliver now.
    fn deliver(&mut self, part: u32, or_wait: Who) -> Option<u64>;

    /// Ends the scan. True for the first call only.
    fn end(&mut self, wake: &mut Vec<Who>) -> bool;
}

/// What the bank lacked when it refused a read.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Lack {
    Memory,
    Slot,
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
        Bank { memory, drawn: 0, slots, taken: 0, fronts: Vec::new(), short: Vec::new(), queued: Vec::new() }
    }

    /// Adds a scan.
    pub fn open(&mut self) -> ScanId {
        self.fronts.push(Front { head: 0, delivered: 0, slots: 0, ended: false });
        ScanId(u32::try_from(self.fronts.len() - 1).unwrap_or(u32::MAX))
    }

    /// The bank as `scan` reaches it.
    pub fn account(&mut self, scan: ScanId) -> Account<'_> {
        Account { bank: self, scan }
    }

    /// Returns memory whose last holder has let go. Callers that wait for memory go to `wake`.
    pub fn give(&mut self, bytes: usize, wake: &mut Vec<Who>) {
        self.drawn = self.drawn.saturating_sub(bytes);
        if bytes > 0 {
            wake.append(&mut self.short);
        }
    }

    /// Changes the budget. Memory already drawn stays drawn.
    pub fn set_memory(&mut self, bytes: usize, wake: &mut Vec<Who>) {
        if bytes > self.memory {
            wake.append(&mut self.short);
        }
        self.memory = bytes;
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

    /// Checks the sums: the slots taken are the slots of the scans, and no scan holds more than there are.
    pub fn audit(&self) -> Result<(), &'static str> {
        if self.taken != self.fronts.iter().map(|front| front.slots).sum::<usize>() {
            return Err("the slots taken are not the slots of the scans");
        }
        if self.taken > self.slots {
            return Err("more slots are taken than the device has");
        }
        Ok(())
    }

    fn front(&mut self, scan: ScanId) -> Option<&mut Front> {
        self.fronts.get_mut(scan.0 as usize).filter(|front| !front.ended)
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
        if self.bank.front(self.scan).is_none() {
            return false;
        }
        if !debt && self.bank.drawn.saturating_add(bytes) > self.bank.memory {
            if !self.bank.short.contains(&or_wait) {
                self.bank.short.push(or_wait);
            }
            return false;
        }
        self.bank.drawn = self.bank.drawn.saturating_add(bytes);
        true
    }

    fn fly(&mut self, bytes: usize, more: usize, debt: bool, or_wait: Who) -> Result<usize, Lack> {
        let scan = self.scan;
        let open = self.bank.fronts.iter().filter(|front| !front.ended).count().max(1);
        let share = (self.bank.slots / open).max(1);
        let others = self.bank.queued.iter().any(|(other, _)| *other != scan);
        let full = self.bank.taken >= self.bank.slots;
        let Some(front) = self.bank.front(scan) else { return Err(Lack::Slot) };
        if full || (others && front.slots >= share) {
            if !self.bank.queued.contains(&(scan, or_wait)) {
                self.bank.queued.push((scan, or_wait));
            }
            return Err(Lack::Slot);
        }
        if !self.draw(bytes, debt, or_wait) {
            return Err(Lack::Memory);
        }
        let fits = self.bank.drawn.saturating_add(more) <= self.bank.memory;
        let drawn = if fits { bytes.saturating_add(more) } else { bytes };
        self.bank.drawn = self.bank.drawn.saturating_add(drawn - bytes);
        if let Some(front) = self.bank.front(scan) {
            front.slots += 1;
        }
        self.bank.taken += 1;
        Ok(drawn)
    }

    fn landed(&mut self, wake: &mut Vec<Who>) {
        let Some(front) = self.bank.fronts.get_mut(self.scan.0 as usize) else { return };
        if front.slots > 0 {
            front.slots -= 1;
            self.bank.taken -= 1;
            wake.extend(self.bank.queued.drain(..).map(|(_, who)| who));
        }
    }

    fn deliver(&mut self, part: u32, _or_wait: Who) -> Option<u64> {
        let front = self.bank.front(self.scan)?;
        if front.head != part {
            return None;
        }
        front.delivered += 1;
        Some(front.delivered - 1)
    }

    fn end(&mut self, wake: &mut Vec<Who>) -> bool {
        let scan = self.scan;
        let Some(front) = self.bank.front(scan) else { return false };
        front.ended = true;
        wake.extend(self.bank.queued.drain(..).map(|(_, who)| who));
        true
    }
}
