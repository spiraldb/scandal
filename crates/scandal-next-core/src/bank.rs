//! Shared memory and device slots. Grants follow the order of refusal.

use crate::event::EventCount;
use std::sync::{Arc,OnceLock};
use std::collections::BTreeMap;

pub(crate) type Notify = Arc<dyn Fn() + Send + Sync>;

/// Retain the destination when a peer receives credit, then call the
/// host only after releasing both the bank and the scan gate.
#[derive(Default)]
pub(crate) struct Grants(Vec<Notify>);
impl Grants {
    pub fn send(self) {
        for wake in self.0 { wake(); }
    }
}

use crate::ids::{ScanId, Who};

/// Each call decides and takes atomically. Ended scans can only return slots.
pub trait Teller {
    /// Takes `bytes` of memory if the bank has them, or in any case on `debt`. When it refuses,
    /// `or_wait` is woken once memory comes back.
    fn draw(&mut self, bytes: usize, debt: bool, or_wait: Who) -> bool;

    /// Takes a slot and `bytes`, plus `more` if available. Returns bytes drawn. On refusal,
    /// wakes `or_wait` on memory return or a slot grant to its scan. Any worker can claim it.
    fn fly(&mut self, bytes: usize, more: usize, debt: bool, or_wait: Who) -> Result<usize, Lack>;

    /// Frees the slot of a read that has arrived, failed or been dropped, also after the scan's end.
    fn landed(&mut self, wake: &mut Vec<Who>);

    /// Ends the scan. True for the first call only.
    fn end(&mut self, wake: &mut Vec<Who>) -> bool;
}

/// What the bank lacked when it refused a read.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Lack {
    Memory,
    Slot,
}

/// Reclaimed after end and the last outstanding flight.
#[derive(Default)]
struct Front {
    notify: OnceLock<Notify>,
    slots: usize,
    ended: bool,
    waiting: Vec<Who>,
    pub(crate) sleep: Arc<EventCount>,
}

/// The budget, the device and the fronts of the scans that share them.
pub struct Bank {
    grants: Grants,
    memory: usize,
    drawn: usize,
    slots: usize,
    taken: usize,
    fronts: BTreeMap<ScanId,Front>,
    next: u32,
    /// Memory waiters.
    short: Vec<(ScanId, Who)>,
    // One place per scan. The first slots - taken entries own the returned slots.
    queued: Vec<ScanId>,
}

impl Bank {
    /// A bank with so many bytes of memory and so many reads at a time.
    pub fn new(memory: usize, slots: usize) -> Self {
        Bank { grants: Grants::default(), memory, drawn: 0, slots, taken: 0, fronts: Default::default(), next: 0, short: Vec::new(), queued: Vec::new() }
    }

    pub(crate) fn on_grant(&self, id: ScanId, notify: Notify) {
        if let Some(front) = self.fronts.get(&id) {
            assert!(front.notify.set(notify).is_ok());
        }
    }

    pub(crate) fn grants(&mut self) -> Grants { std::mem::take(&mut self.grants) }

    pub(crate) fn available(&self) -> usize { self.memory.saturating_sub(self.drawn) }

    /// Adds a scan.
    pub fn open(&mut self) -> ScanId {
        let id = ScanId(self.next);
        self.next += 1;
        self.fronts.insert(id,Front::default());
        id
    }

    pub(crate) fn sleep(&self, id: ScanId) -> Arc<EventCount> {
        self.fronts[&id].sleep.clone()
    }

    /// The bank as `scan` reaches it.
    pub fn account(&mut self, scan: ScanId) -> Account<'_> {
        Account { bank: self, scan }
    }

    /// Returns memory whose last holder has let go. Callers that wait for memory go to `wake`.
    pub fn give(&mut self, bytes: usize, wake: &mut Vec<Who>) {
        self.drawn = self.drawn.saturating_sub(bytes);
        if bytes > 0 { self.credit(wake); }
    }

    /// Changes the budget. Memory already drawn stays drawn.
    pub fn set_memory(&mut self, bytes: usize, wake: &mut Vec<Who>) {
        if bytes > self.memory {
            self.credit(wake);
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
        self.fronts.get(&scan).is_none_or(|front| front.ended)
    }

    /// Checks slot conservation and capacity.
    pub fn audit(&self) -> Result<(), &'static str> {
        if self.taken != self.fronts.values().map(|front| front.slots).sum::<usize>() {
            return Err("the slots taken are not the slots of the scans");
        }
        if self.taken > self.slots {
            return Err("more slots are taken than the device has");
        }
        Ok(())
    }

    fn credit(&mut self, wake: &mut Vec<Who>) {
        for (id, who) in self.short.drain(..) {
            let front = &self.fronts[&id];
            front.sleep.grant();
            self.grants.0.extend(front.notify.get().cloned());
            wake.push(who);
        }
    }

    fn grant(&mut self, index: usize, wake: &mut Vec<Who>) {
        if let Some(id) = self.queued.get(index) {
            let front = &self.fronts[&id];
            front.sleep.grant();
            self.grants.0.extend(front.notify.get().cloned());
            wake.append(&mut self.fronts.get_mut(id).unwrap().waiting);
        }
    }

    fn front(&mut self, scan: ScanId) -> Option<&mut Front> {
        self.fronts.get_mut(&scan).filter(|front| !front.ended)
    }
}

/// A [`Bank`] seen by one scan.
pub struct Account<'a> {
    bank: &'a mut Bank,
    scan: ScanId,
}

impl Teller for Account<'_> {
    fn draw(&mut self, bytes: usize, debt: bool, or_wait: Who) -> bool {
        if self.bank.ended(self.scan) { return false }
        if !debt && self.bank.drawn.saturating_add(bytes) > self.bank.memory {
            if !self.bank.short.contains(&(self.scan, or_wait)) {
                self.bank.short.push((self.scan, or_wait));
            }
            return false;
        }
        self.bank.drawn = self.bank.drawn.saturating_add(bytes);
        true
    }

    fn fly(&mut self, bytes: usize, more: usize, debt: bool, or_wait: Who) -> Result<usize, Lack> {
        let scan = self.scan;
        let bank = &mut *self.bank;
        if bank.ended(scan) { return Err(Lack::Slot) }
        let place = bank.queued.iter().position(|&id| id == scan);
        if place.unwrap_or(bank.queued.len()) >= bank.slots - bank.taken {
            if place.is_none() { bank.queued.push(scan); }
            let waiting = &mut bank.fronts.get_mut(&scan).unwrap().waiting;
            if !waiting.contains(&or_wait) { waiting.push(or_wait); }
            return Err(Lack::Slot);
        }
        if !self.draw(bytes, debt, or_wait) { self.withdraw(&mut vec![]); return Err(Lack::Memory) }
        if let Some(i) = place { self.bank.queued.remove(i); }
        let fits = self.bank.drawn.saturating_add(more) <= self.bank.memory;
        let drawn = if fits { bytes.saturating_add(more) } else { bytes };
        self.bank.drawn = self.bank.drawn.saturating_add(drawn - bytes);
        self.bank.fronts.get_mut(&scan).unwrap().slots += 1;
        self.bank.taken += 1;
        Ok(drawn)
    }

    fn landed(&mut self, wake: &mut Vec<Who>) {
        let Some(front) = self.bank.fronts.get_mut(&self.scan) else { return };
        if front.slots > 0 {
            front.slots -= 1;
            if front.ended && front.slots == 0 { self.bank.fronts.remove(&self.scan); }
            self.bank.grant(self.bank.slots - self.bank.taken, wake);
            self.bank.taken -= 1;
        }
    }

    fn end(&mut self, wake: &mut Vec<Who>) -> bool {
        let scan = self.scan;
        let Some(front) = self.bank.front(scan) else { return false };
        front.ended = true;
        wake.append(&mut front.waiting);
        if front.slots == 0 { self.bank.fronts.remove(&scan); }
        self.bank.short.retain(|(id,_)| *id != scan);
        self.withdraw(wake);
        true
    }
}

impl Account<'_> {
    /// The I/O owner has no more reads to issue. Pass any reserved slot on.
    pub(crate) fn withdraw(&mut self, wake: &mut Vec<Who>) {
        let scan = self.scan;
        if let Some(i) = self.bank.queued.iter().position(|&id| id == scan) {
            self.bank.queued.remove(i);
            if let Some(front) = self.bank.fronts.get_mut(&scan) { front.waiting.clear(); }
            let free = self.bank.slots - self.bank.taken;
            if i < free { self.bank.grant(free - 1, wake); }
        }
    }
}
