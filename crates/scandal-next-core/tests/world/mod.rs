#![allow(dead_code)]
use std::collections::VecDeque;
pub use std::sync::{Arc, Mutex};
pub use scandal_next_core::{Bank, Budget, Cell, Config, Device, Input, Plan, Read, Scan, Selection, Span, Step, Turned, Worker};
pub use Input::*;

pub fn span(i: u32) -> Span { Span::new(i, 0, 8) }
pub fn ready(n: u64) -> Result<Step, u32> { Ok(Step::Ready(Arc::new(n), 0)) }
pub fn read(i: u32) -> Cell { Cell::new([Bytes(span(i))], move |_| ready(i.into())) }
pub fn value(n: u64, size: usize) -> Cell { Cell::new([], move |_| Ok(Step::Ready(Arc::new(n), size))) }
pub fn empty(cell: Cell) -> Cell { cell.under(Selection::new([])) }
pub fn batch(end: u64, id: u32) -> Plan { Plan::batch(end, read(id)) }
pub fn budget(bytes: usize, slots: usize) -> Budget { Arc::new(Mutex::new(Bank::new(bytes, slots))) }

#[derive(Default)]
pub struct Disk {
    pub issued: Vec<Span>,
    pub air: VecDeque<Read>,
}

impl Device for Disk {
    fn submit(&mut self, reads: Vec<Read>) {
        self.issued.extend(reads.iter().map(Read::span));
        self.air.extend(reads);
    }
}

pub struct World {
    workers: Vec<Worker>,
    pub scan: Arc<Scan>,
    pub disk: Disk,
    pub bank: Budget,
    pub rows: Vec<(u64, u64)>,
    pub values: Vec<u64>,
    pub error: Option<u32>,
    pub done: bool,
}

impl World {
    pub fn new(plan: Plan) -> Self { Self::limited(plan, budget(4096, 128), None) }

    pub fn limited(plan: Plan, bank: Budget, limit: Option<u64>) -> Self {
        Self::configured(plan, bank, limit, 2)
    }

    pub fn configured(plan: Plan, bank: Budget, limit: Option<u64>, workers: usize) -> Self {
        let config = Config { workers, ..Config::default() };
        Self { workers: (0..workers).map(Worker::new).collect(),
            scan: Arc::new(Scan::configured(plan, bank.clone(), limit, true, config)), bank,
            disk: Disk::default(), rows: vec![], values: vec![], error: None, done: false }
    }

    pub fn turn(&mut self, worker: usize, debt: bool) -> bool {
        let w = &mut self.workers[worker];
        let state = if debt { self.scan.turn_on_debt(w, 0, &mut self.disk) }
            else { self.scan.turn(w, 0, &mut self.disk) };
        while let Some(batch) = self.scan.next() {
            match batch {
                Ok(b) => {
                    assert!(self.error.is_none());
                    self.rows.push((b.at, b.rows.count()));
                    self.values.push(*b.value.downcast_ref::<u64>().unwrap());
                }
                Err(code) => assert!(self.error.replace(code).is_none()),
            }
        }
        self.done = state == Turned::Done;
        state == Turned::Did
    }

    pub fn drain(&mut self) {
        for _ in 0..128 {
            if !self.turn(0, false) { return; }
        }
        panic!("workers never quiesced");
    }

    pub fn land(&mut self, id: u32, error: Option<u32>) {
        let at = self.disk.air.iter().position(|r| r.span().object == id).unwrap();
        self.complete(at, error);
    }

    pub fn complete(&mut self, at: usize, error: Option<u32>) {
        let read = self.disk.air.remove(at).unwrap();
        let data = (read.span().start..read.span().end).map(|v| v as u8).collect();
        self.scan.land(read, error.map_or(Ok(data), Err), 0);
    }

    pub fn finish(&mut self) {
        for _ in 0..128 {
            self.drain();
            if !self.disk.air.is_empty() { self.complete(0, None); }
            else if self.done {
                let bank = self.bank.lock().unwrap();
                assert_eq!((bank.drawn(), bank.taken()), (0, 0));
                return;
            } else { assert!(self.turn(1, true), "stuck {:?}", self.disk.issued); }
        }
        panic!("no end");
    }
}

pub fn orders(n: u32, mut f: impl FnMut(&[u32])) {
    fn visit(cols: &mut [u32], at: usize, f: &mut dyn FnMut(&[u32])) {
        if at == cols.len() { f(cols); }
        for i in at..cols.len() {
            cols.swap(i, at);
            visit(cols, at + 1, f);
            cols.swap(i, at);
        }
    }
    visit(&mut (1..=n).collect::<Vec<_>>(), 0, &mut f);
}
