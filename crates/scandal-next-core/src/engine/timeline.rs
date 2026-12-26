//! Optional diagnostics. The host supplies timestamps and owns the trace.
use std::cell::{Cell,RefCell};
use std::sync::Arc;
use crate::seam::{Frontier,Kinds};
use super::{Gate,Live,Scan,lock};

#[derive(Debug)]
pub struct Wait {
    pub reason: &'static str,
    pub sleeping: u64,
    pub notified: u64,
    pub reads: usize,
    pub flying: usize,
    pub free: usize,
    pub bytes: usize,
    pub values: usize,
    pub outputs: usize,
    pub fresh: usize,
    pub ready: usize,
    pub queued: usize,
    pub running: u32,
}

type Trace = (fn()->u64, Vec<(u64,&'static str)>);
thread_local! {
    static EVENTS: RefCell<Option<Trace>> = const { RefCell::new(None) };
    static REASON: Cell<&'static str> = const { Cell::new("") };
}

pub fn start(clock:fn()->u64) { EVENTS.set(Some((clock,Vec::new()))); }
pub fn finish() -> Vec<(u64,&'static str)> { EVENTS.take().unwrap().1 }
pub fn mark(kind:&'static str) {
    EVENTS.with_borrow_mut(|events| {
        if let Some((clock,events)) = events {
            events.push((clock(),kind));
        }
    });
}
pub(super) fn denied(reason:&'static str) { REASON.set(reason); }

pub(super) struct Lock(Option<&'static str>);
impl Lock {
    pub fn waiting() -> Self {
        Self(EVENTS.with_borrow_mut(|trace| {
            let (clock,events) = trace.as_mut()?;
            let prior = events.last()?.1;
            events.push((clock(),"lock"));
            Some(prior)
        }))
    }
}
impl Drop for Lock {
    fn drop(&mut self) { if let Some(prior) = self.0 { mark(prior); } }
}

impl<K:Kinds,F:Frontier<K>> Scan<K,F> {
    /// Called at the gate. The observer must not block or call back into the scan.
    pub fn observe_waits(mut self, observer: impl Fn(Wait)+Send+Sync+'static) -> Self {
        Arc::get_mut(&mut self.gate).unwrap().observer = Some(Box::new(observer));
        self
    }
}

impl<K:Kinds,T> Gate<K,T> {
    pub(super) fn snapshot(&self,live:&Live<K,T>,turns:usize,io:bool) {
        let Some(record) = &self.observer else { return };
        let bank = lock(&self.bank);
        let bytes = bank.bytes;
        let mut outputs = 0;
        for c in live.output.iter().chain(live.closed.values()) {
            if let Some(charge) = &c.charge && Arc::strong_count(charge) == 1 {
                outputs += charge.exclusive();
            }
        }
        let values = bank.drawn() - bytes - outputs;
        let denied = REASON.get();
        let reason = if turns > 0 { "assigned" }
            else if !io && !bank.full() && !live.parked.is_empty() ||
                matches!(denied,"credit"|"handoff") {
                if outputs >= bytes.max(values) { "outputs" }
                else if bytes >= values { "bytes" } else { "values" }
            } else if denied != "" { denied }
            else if bank.taken() != 0 { "flight" }
            else { "empty" };
        let state = Wait { reason, sleeping:live.idle, notified:live.notified,
            reads:bank.taken(), flying:bank.flying, free:bank.slots()-bank.taken(),
            bytes,values,outputs, fresh:live.fresh.len(), ready:live.ready.len(),
            queued:live.parked.len(),running:live.io.owners.count_ones() };
        drop(bank);
        record(state);
    }
}
