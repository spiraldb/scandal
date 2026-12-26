//! A device owns the flight. Only silent drops need a return queue.
use std::ops::Deref;
use std::sync::Arc;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::Mutex;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::Mutex;

use crate::event::EventCount;
use crate::seam::Read;
use crate::{Budget, Counted, ScanId, Teller};

pub(super) struct Returns {
    pub bank: Budget,
    pub scan: ScanId,
    sleep: Arc<EventCount>,
    dropped: Mutex<Vec<(usize, Read)>>,
}

impl Returns {
    pub fn new(bank: Budget, scan: ScanId) -> Self {
        let sleep = bank.lock().counted().unwrap().sleep(scan);
        Self { bank, scan, sleep, dropped: Mutex::new(vec![]) }
    }

    pub fn take(&self) -> Vec<(usize, Read)> {
        std::mem::take(&mut *self.dropped.lock().counted().unwrap())
    }

    pub fn flight(self: &Arc<Self>, object: usize, read: Read) -> Flight {
        Flight { object, read: Some(read), returns: self.clone() }
    }
}

/// Read-only access to the seam token, consumed by Reads::land or reported on drop.
pub struct Flight {
    object: usize,
    read: Option<Read>,
    returns: Arc<Returns>,
}

impl Deref for Flight {
    type Target = Read;
    fn deref(&self) -> &Read { self.read.as_ref().unwrap() }
}

impl Flight {
    pub(super) fn finish(mut self, owner: &Arc<Returns>) -> (usize, Read) {
        assert!(Arc::ptr_eq(owner, &self.returns), "flight belongs to another scan");
        (self.object, self.read.take().unwrap())
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        if let Some(read) = self.read.take() {
            {
                let mut bank = self.returns.bank.lock().counted().unwrap_or_else(|e| e.into_inner());
                bank.account(self.returns.scan).landed(&mut vec![]);
                bank.give(read.span.len() as usize, &mut vec![]);
            }
            self.returns.dropped.lock().counted().unwrap().push((self.object, read));
            self.returns.sleep.signal();
        }
    }
}
