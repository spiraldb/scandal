//! The host supplies workers and a device. The scan owns queues and ordered delivery.

use std::collections::{BTreeMap, VecDeque};
use std::mem;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::{Mutex as RingMutex, atomic::{AtomicU64, Ordering::SeqCst}};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{Mutex as RingMutex, atomic::{AtomicU64, Ordering::SeqCst}};
use std::sync::{Arc, Mutex};

use crate::block::{Block, Request};
use crate::region::{Error, Plan, Region, Selection, Value};
use crate::reads::{Budget, Extent, Landing, Read, Reads};
use crate::token::Token;
use crate::{Bank, ScanId, Teller};

pub trait Device { fn submit(&mut self, reads: Vec<Read>); }

pub struct Batch {
    pub at: u64,
    pub rows: Selection,
    pub value: Value,
}

#[derive(Default)]
struct Output {
    live: BTreeMap<u64, Arc<Block>>,
    finished: BTreeMap<u64, Result<Batch, Error>>,
    ready: VecDeque<Result<Batch, Error>>,
    remaining: Option<u64>,
    unordered: bool,
    bound: Option<Selection>,
}

impl Output {
    fn advance(&mut self) -> bool {
        while let Some((&at, _)) = self.finished.first_key_value() {
            if !self.unordered && self.live.keys().next().is_some_and(|head| *head < at) { break; }
            let mut result = self.finished.remove(&at).unwrap();
            if let (Ok(batch), Some(left)) = (&mut result, &mut self.remaining) {
                if batch.rows.count() > *left { batch.rows = batch.rows.first(*left); }
                *left -= batch.rows.count();
            }
            let stop = result.is_err() || self.remaining == Some(0);
            self.ready.push_back(result);
            if stop { return true; }
        }
        self.live.is_empty()
    }

    fn wanted(&self, block: &Block) -> bool {
        self.live.range(block.rows.clone()).next().is_some()
    }
}

pub(crate) struct Stage<T>(RingMutex<VecDeque<T>>);

impl<T> Default for Stage<T> {
    fn default() -> Self { Self(RingMutex::new(VecDeque::new())) }
}

impl<T> Stage<T> {
    pub fn push(&self, item: T) { self.0.lock().unwrap().push_back(item); }
    fn pop(&self) -> Option<T> { self.0.lock().unwrap().pop_front() }
    pub(crate) fn take(&self) -> Vec<T> { mem::take(&mut *self.0.lock().unwrap()).into() }
}

pub struct Scan {
    cpu: Stage<Token>,
    pub(crate) blocked: Stage<Token>,
    io: Stage<Request>,
    pub(crate) landed: Arc<Stage<Landing>>,
    pub(crate) reads: Mutex<Reads>,
    pub(crate) refused: Mutex<Vec<Arc<Extent>>>,
    pub(crate) bank: Budget,
    pub(crate) id: ScanId,
    pub(crate) epoch: Arc<EventCount>,
    output: Mutex<Output>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SleepKey(u64);

#[derive(Debug, Default)]
pub(crate) struct EventCount(AtomicU64);

impl EventCount {
    fn listen(&self) -> SleepKey { SleepKey(self.0.load(SeqCst)) }
    pub fn notify(&self) { self.0.fetch_add(1, SeqCst); }
}

#[derive(Debug, PartialEq)]
pub enum Turned { Did, Idle(SleepKey), Done }
pub struct Worker(pub usize);

impl Scan {
    pub fn new(plan: Plan) -> Self {
        Self::with_bank(plan, Arc::new(Mutex::new(Bank::new(usize::MAX, usize::MAX))))
    }

    pub fn with_bank(plan: Plan, bank: Budget) -> Self { Self::limited(plan, bank, None) }

    pub fn limited(plan: Plan, bank: Budget, limit: Option<u64>) -> Self {
        Self::open(plan, bank, limit, true)
    }

    pub fn open(plan: Plan, bank: Budget, remaining: Option<u64>, ordered: bool) -> Self {
        let (id, epoch) = {
            let mut bank = bank.lock().unwrap();
            (bank.open(), bank.epoch.clone())
        };
        let scan = Self {
            cpu: Stage::default(), blocked: Stage::default(), io: Stage::default(), landed: Arc::default(),
            output: Mutex::new(Output { remaining, unordered: !ordered, ..Output::default() }),
            reads: Mutex::default(), refused: Mutex::default(), bank, id, epoch,
        };
        if remaining == Some(0) || plan.end == 0 {
            scan.end();
        } else {
            let region = Region { rows: 0..plan.end, above: vec![] };
            let root = Token::new(region, plan);
            scan.output.lock().unwrap().live.insert(0, root.block.clone());
            root.start(&scan);
        }
        scan
    }

    pub(crate) fn replace<const N: usize>(&self, parent: &Block, children: [Token; N]) {
        let mut out = self.output.lock().unwrap();
        let Some(old) = out.live.remove(&parent.rows.start) else { return };
        for child in &children {
            let rows = &child.block.rows;
            if out.bound.as_ref().is_none_or(|b| b.intersects(rows)) {
                out.live.insert(rows.start, child.block.clone());
            }
        }
        let end = out.advance();
        if end { self.close(out); } else {
            drop(out);
            for token in children {
                if self.wanted(&token.block) { token.start(self); }
            }
        }
        drop(old);
    }

    pub(crate) fn request(&self, reads: Vec<Request>) {
        if !reads.is_empty() { self.io.0.lock().unwrap().extend(reads); }
    }

    pub(crate) fn push(&self, token: Token) {
        self.cpu.push(token);
        if self.head().is_none() { drop(self.cpu.take()); }
    }

    pub fn refused(&self) -> usize { self.refused.lock().unwrap().len() }

    pub(crate) fn head(&self) -> Option<u64> {
        self.output.lock().unwrap().live.keys().next().copied()
    }

    pub(crate) fn wanted(&self, block: &Block) -> bool {
        self.output.lock().unwrap().wanted(block)
    }

    pub fn turn(&self, worker: &mut Worker, _now_ns: u64, dev: &mut dyn Device) -> Turned {
        self.drive(worker, dev, false)
    }

    pub fn turn_on_debt(&self, worker: &mut Worker, _now_ns: u64, dev: &mut dyn Device) -> Turned {
        self.drive(worker, dev, true)
    }

    pub fn changed(&self, key: SleepKey) -> bool { self.epoch.listen() != key }

    fn drive(&self, worker: &mut Worker, dev: &mut dyn Device, debt: bool) -> Turned {
        let key = self.epoch.listen();
        if let Some(landing) = self.landed.pop() {
            self.settle(landing);
        } else if self.head().is_none() {
            return Turned::Done;
        } else if let Some(token) = self.cpu.pop() {
            if self.wanted(&token.block) { token.run(self, debt); }
        } else if !self.issue(self.io.take(), worker.0, dev, debt) {
            let mut progress = false;
            for token in self.blocked.take() {
                if let Some(refused) = token.publish(self, debt) {
                    self.blocked.push(refused);
                } else { progress = true; }
            }
            if !progress { return Turned::Idle(key); }
        }
        self.epoch.notify();
        Turned::Did
    }

    pub(crate) fn finish(&self, region: Region, rows: &Selection, result: Result<Value, Error>) {
        let at = region.rows.start;
        let mut out = self.output.lock().unwrap();
        let Some(old) = out.live.remove(&at) else { return };
        let rows = rows.clip(&region.rows);
        let rows = out.bound.as_ref().map_or_else(|| rows.clone(), |bound| rows.intersect(bound));
        if let Err(error) = &result && (out.unordered || out.remaining.is_none()) {
            out.ready.push_back(Err(*error));
        } else {
            if rows.count() > 0 || result.is_err() {
                out.finished.insert(at, result.map(|value| Batch { at, rows, value }));
            }
            if !out.advance() { return; }
        }
        self.close(out);
        drop(old);
    }

    pub fn tighten(&self, allowed: Selection) {
        let mut out = self.output.lock().unwrap();
        if out.live.is_empty() { return; }
        let allowed = out.bound.take().map_or_else(|| allowed.clone(), |b| b.intersect(&allowed));
        let dead: Vec<_> = out.live.extract_if(.., |_, b| !allowed.intersects(&b.rows)).collect();
        out.bound = Some(allowed);
        if out.advance() { self.close(out); } else { drop(out); }
        drop(dead);
        self.epoch.notify();
    }

    pub fn cancel(&self, code: Error) {
        let mut out = self.output.lock().unwrap();
        if out.live.is_empty() { return; }
        out.ready.push_back(Err(code));
        self.close(out);
    }

    fn close(&self, mut out: std::sync::MutexGuard<'_, Output>) {
        let dead = (mem::take(&mut out.live), mem::take(&mut out.finished));
        drop(out);
        drop(dead);
        self.end();
    }

    fn end(&self) {
        drop(self.cpu.take());
        drop(self.io.take());
        drop(self.blocked.take());
        self.bank.lock().unwrap_or_else(|e| e.into_inner()).account(self.id).end(&mut vec![]);
        drop(self.landed.take());
        let dead = mem::take(&mut *self.reads.lock().unwrap());
        drop(dead);
        self.epoch.notify();
    }

    pub fn next(&self) -> Option<Result<Batch, Error>> {
        self.output.lock().unwrap().ready.pop_front()
    }
}

impl Drop for Scan {
    fn drop(&mut self) {
        self.bank.lock().unwrap_or_else(|e| e.into_inner()).account(self.id).end(&mut vec![]);
    }
}

#[cfg(all(test, loom, feature = "loom"))]
#[path = "sleep_tests.rs"]
mod tests;
