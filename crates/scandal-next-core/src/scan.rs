//! The host supplies workers and a device. The scan owns queues and ordered delivery.

use crate::Counted;
use std::collections::{BTreeMap, VecDeque};
use std::mem;
use crate::event::EventCount;
use crate::stage::Stage;
pub(crate) mod schedule;
pub use schedule::{Config, Turned, Worker};
pub(crate) use schedule::Packet;
use std::sync::{Arc, Mutex};

use crate::block::{Block, Request};
use crate::region::{Error, Plan, Region, Selection, Value};
use crate::reads::{Budget, Extent, Landing, Read, Reads};
use crate::token::Token;
use crate::{Bank, ScanId, Teller};

#[cfg(all(test, loom, feature = "loom"))]
#[path = "sleep_tests.rs"]
mod tests;

pub trait Device { fn submit(&mut self, reads: Vec<Read>); }

pub struct Batch {
    pub at: u64,
    pub rows: Selection,
    pub value: Value,
}

#[derive(Default)]
struct Output {
    // Last close releases the scan's ownership. Only issue borrows the table.
    reads: Option<Arc<Mutex<Reads>>>,
    live: BTreeMap<u64, Arc<Block>>,
    frontier: BTreeMap<u64, Token>,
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

pub struct Scan {
    pub(crate) cpu: Arc<Stage<Token>>,
    pub(crate) blocked: Mutex<Vec<Token>>,
    io: Stage<Request>,
    pub(crate) landed: Arc<Stage<Landing>>,
    pub(crate) refused: Mutex<Vec<Arc<Extent>>>,
    pub(crate) bank: Budget,
    pub(crate) id: ScanId,
    pub(crate) sleep: Arc<EventCount>,
    pub(crate) policy: Arc<schedule::Policy>,
    output: Mutex<Output>,
}

impl Scan {
    pub fn new(plan: Plan) -> Self {
        Self::with_bank(plan, Arc::new(Mutex::new(Bank::new(usize::MAX, usize::MAX))))
    }

    pub fn with_bank(plan: Plan, bank: Budget) -> Self { Self::limited(plan, bank, None) }

    pub fn limited(plan: Plan, bank: Budget, limit: Option<u64>) -> Self {
        Self::open(plan, bank, limit, true)
    }

    pub fn open(plan: Plan, bank: Budget, remaining: Option<u64>, ordered: bool) -> Self {
        Self::configured(plan, bank, remaining, ordered, Config::default())
    }

    pub fn configured(plan: Plan, bank: Budget, remaining: Option<u64>, ordered: bool, config: Config) -> Self {
        let (id, sleep) = {
            let mut bank = bank.lock().counted().unwrap();
            let id = bank.open();
            (id, bank.sleep(id))
        };
        let n = config.workers;
        assert!((1..=64).contains(&n));
        let scan = Self {
            cpu: Arc::new(Stage::new(n)), blocked: Mutex::default(), io: Stage::new(n),
            landed: Arc::new(Stage::new(n+1)), policy: Arc::new(schedule::Policy::new(config)),
            output: Mutex::new(Output { reads: Some(Arc::default()), remaining, unordered: !ordered, ..Output::default() }),
            refused: Mutex::default(), bank, id, sleep,
        };
        if remaining == Some(0) || plan.end == 0 {
            scan.end();
        } else {
            let region = Region { rows: 0..plan.end, above: vec![] };
            let root = Token::new(region, plan);
            scan.output.lock().counted().unwrap().live.insert(0, root.block.clone());
            scan.output.lock().counted().unwrap().frontier.insert(0, root);
        }
        scan
    }

    pub(crate) fn install(&self, token: &Token) -> bool {
        let mut out = self.output.lock().counted().unwrap();
        let Some(live) = out.live.get_mut(&token.block.rows.start) else { return false };
        *live = token.block.clone();
        true
    }

    pub(crate) fn replace<const N: usize>(&self, parent: &Block, children: [Token; N], local: &mut Vec<Token>, room: usize) {
        let mut out = self.output.lock().counted().unwrap();
        let Some(old) = out.live.remove(&parent.rows.start) else { return };
        let first = local.len();
        for child in children {
            let rows = &child.block.rows;
            if out.bound.as_ref().is_none_or(|b| b.intersects(rows)) {
                out.live.insert(rows.start, child.block.clone());
                if local.len() < room { local.push(child); }
                else { out.frontier.insert(rows.start, child); }
            }
        }
        local[first..].reverse();
        let end = out.advance();
        if end { self.close(out); } else { drop(out); }
        drop(old);
    }

    pub fn refused(&self) -> usize { self.refused.lock().counted().unwrap().len() }

    pub(crate) fn head(&self) -> Option<u64> {
        self.output.lock().counted().unwrap().live.keys().next().copied()
    }

    pub(crate) fn wanted(&self, block: &Block) -> bool {
        self.output.lock().counted().unwrap().wanted(block)
    }

    pub fn turn(&self, worker: &mut Worker, now_ns: u64, dev: &mut dyn Device) -> Turned<'_> {
        self.drive(worker, now_ns, dev, false)
    }

    pub fn turn_on_debt(&self, worker: &mut Worker, now_ns: u64, dev: &mut dyn Device) -> Turned<'_> {
        self.drive(worker, now_ns, dev, true)
    }

    pub(crate) fn finish(&self, region: Region, rows: &Selection, result: Result<Value, Error>) {
        let at = region.rows.start;
        let mut out = self.output.lock().counted().unwrap();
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
        let mut out = self.output.lock().counted().unwrap();
        if out.live.is_empty() { return; }
        let allowed = out.bound.take().map_or_else(|| allowed.clone(), |b| b.intersect(&allowed));
        let dead: Vec<_> = out.live.extract_if(.., |_, b| !allowed.intersects(&b.rows)).collect();
        let abandoned: Vec<_> = out.frontier.extract_if(.., |_, t| !allowed.intersects(&t.block.rows)).collect();
        out.bound = Some(allowed);
        if out.advance() { self.close(out); } else { drop(out); }
        drop(dead);
        drop(abandoned);
        self.signal();
    }

    pub fn cancel(&self, code: Error) {
        let mut out = self.output.lock().counted().unwrap();
        if out.live.is_empty() { return; }
        out.ready.push_back(Err(code));
        self.close(out);
    }

    fn close(&self, mut out: std::sync::MutexGuard<'_, Output>) {
        let dead = (mem::take(&mut out.live), mem::take(&mut out.finished), mem::take(&mut out.frontier), out.reads.take());
        drop(out);
        drop(dead);
        self.end();
    }

    fn end(&self) {
        self.cpu.clear();
        self.io.clear();
        drop(mem::take(&mut *self.blocked.lock().counted().unwrap()));
        self.bank.lock().counted().unwrap_or_else(|e| e.into_inner()).account(self.id).end(&mut vec![]);
        self.landed.clear();
        self.sleep.end();
    }

    pub fn next(&self) -> Option<Result<Batch, Error>> {
        let batch = self.output.lock().counted().unwrap().ready.pop_front();
        if batch.is_some() { self.signal(); }
        batch
    }
}

impl Drop for Scan {
    fn drop(&mut self) {
        self.bank.lock().counted().unwrap_or_else(|e| e.into_inner()).account(self.id).end(&mut vec![]);
    }
}
