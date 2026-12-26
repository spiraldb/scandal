//! A device owns the flight. Only silent drops need a return queue.

use std::sync::Arc;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::Mutex;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::Mutex;

use crate::event::EventCount;
use crate::seam::{Read, Guard, Span};
use crate::{Budget, Counted, ScanId, Teller};

pub(super) struct Returns {
    pub bank: Budget,
    pub scan: ScanId,
    sleep: Arc<EventCount>,
    dropped: Mutex<Vec<Read>>,
}

impl Returns {
    pub fn new(bank: Budget, scan: ScanId) -> Self {
        let sleep = bank.lock().counted().unwrap().sleep(scan);
        Self { bank, scan, sleep, dropped: Mutex::new(vec![]) }
    }

    pub fn take(&self) -> Vec<Read> {
        std::mem::take(&mut *self.dropped.lock().counted().unwrap())
    }

}

// All reads submitted together share a guard. The number of strong
// references to Returns, less the extent table, counts packets in flight.
pub(super) struct Delivery(pub Arc<Returns>);

impl Guard for Delivery {
    fn dropped(&self, span: &Span, ticket: u64) { self.0.dropped(span,ticket); }
}

impl Guard for Returns {
    fn dropped(&self, span: &Span, ticket: u64) {
        {
            let mut bank = self.bank.lock().counted().unwrap_or_else(|e| e.into_inner());
            bank.account(self.scan).landed(&mut vec![]);
            bank.give(span.len() as usize, &mut vec![]);
        }
        self.dropped.lock().counted().unwrap().push(Read::new(span.clone(),0,ticket));
        self.sleep.grant();
    }
}
