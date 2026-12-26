//! Test device. A receiver owns the queue independently of the bank.
use std::sync::{Arc,mpsc};
#[cfg(all(loom,feature="loom"))]
use loom::sync::Mutex;
#[cfg(not(all(loom,feature="loom")))]
use std::sync::Mutex;
use scandal_next_core::{Bank,Budget};
use scandal_next_core::seam::{Kinds,Read};

pub struct Device<K: Kinds>(mpsc::Receiver<Vec<Read<K>>>);

pub fn bank<K: Kinds>(memory: usize, slots: usize) -> (Budget<K>,Device<K>) {
    let (tx,rx) = mpsc::channel();
    let bank = Bank::new(memory,slots,move |reads| { let _ = tx.send(reads); });
    (Arc::new(Mutex::new(bank)),Device(rx))
}

impl<K: Kinds> Device<K> {
    pub fn take(&self) -> Vec<Read<K>> { self.0.try_iter().flatten().collect() }
}
