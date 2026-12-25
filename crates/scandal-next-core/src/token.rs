//! Exclusive execution of a block, including results awaiting memory credit.

use crate::Counted;
use std::mem;
use std::sync::Arc;

use crate::block::{Block, Handle, Layout, Request};
use crate::region::{Kind, Plan, Region, Step, Value};
use crate::scan::Packet;
use crate::reads::{Bytes, Charge};
use crate::{Teller, Who};

#[must_use]
pub(crate) struct Token {
    pub(crate) block: Arc<Block>,
    turn: Turn,
}

pub(crate) struct Turn {
    region: Option<Region>,
    separate: bool,
    pub(crate) root: Option<usize>,
    offers: Vec<usize>,
    next: Option<Plan>,
    held: Vec<usize>,
    ran: Vec<(usize, Step, Vec<Bytes>)>,
}

impl Token {
    pub fn new(region: Region, mut plan: Plan) -> Self {
        let mut layout = Layout::new(&region);
        if matches!(plan.kind, Kind::Lazy(_) | Kind::Piece(..)) {
            return Self { block: layout.build(), turn: Turn { region: Some(region), root: None, separate: false,
                next: Some(plan), held: vec![], offers: vec![], ran: vec![] } };
        }
        let held = plan.held.iter().map(|cell| layout.add(cell)).collect();
        let offers = mem::take(&mut plan.offers);
        let (root, next) = match plan.kind {
            Kind::Batch(cell) => (Some(layout.add(&cell)), None),
            Kind::After(cell, child) => (Some(layout.add(&cell)), Some(*child)),
            Kind::Lazy(_) | Kind::Piece(..) => unreachable!(),
            Kind::Cut(..) => (None, Some(plan)),
        };
        let offers = offers.iter().map(|cell| layout.add(cell)).collect();
        Self { block: layout.build(), turn: Turn { region: Some(region), separate: false, root, next, held, offers, ran: vec![] } }
    }

    pub fn resume(block: Arc<Block>, turn: Turn) -> Self { Self { block, turn } }

    pub fn queue(mut self, scan: &mut Packet<'_>) {
        if let Some(root) = self.turn.root && let Some(Err(error)) = self.block.slots[root].made.get() {
            let region = self.turn.region.take().unwrap();
            scan.finish(region, &self.block.slots[root].selection, Err(*error));
        } else if self.turn.separate {
            // One shared opener can release both sides of a cut in the same section.
            scan.single(self);
        } else {
            scan.cpu.push(self);
        }
    }

    pub fn start(mut self, scan: &mut Packet<'_>) {
        if self.turn.next.as_ref().is_some_and(|p| matches!(p.kind, Kind::Piece(..) | Kind::Lazy(_))) {
            let w = scan.policy.config.workers;
            let region = self.turn.region.take().unwrap();
            let plan = self.turn.next.take().unwrap();
            let separate = matches!(plan.kind, Kind::Piece(..));
            let plan = plan.expand(region.rows.start, w > 1 && scan.scan.cpu.below_low(w));
            let mut child = Self::new(region, plan);
            child.turn.separate = separate;
            if !scan.install(&child) { return; }
            self = child;
        }
        self.block.bind(self.turn.root.into_iter().chain(self.turn.offers.drain(..)), scan);
        if self.turn.root.is_none() && let Some(plan) = self.turn.next.take() {
            let region = self.turn.region.take().unwrap();
            self.split(region, plan, scan);
        } else { self.seat(scan); }
    }

    fn seat(self, scan: &mut Packet<'_>) {
        let mut wait = self.block.wait.lock().counted().unwrap();
        wait.seat = Some(self.turn);
        // The same section checks for a completion racing the last bind.
        self.block.release(wait, scan);
    }

    fn split(mut self, mut region: Region, plan: Plan, scan: &mut Packet<'_>) {
        region.above.extend(self.turn.held.drain(..).map(|i| Handle(self.block.clone(), i)));
        if self.turn.root.is_none() && let Kind::Cut(left, right) = plan.kind {
            let (a, b) = region.split(left.end);
            scan.replace(&self.block, [Self::new(a, *left), Self::new(b, *right)]);
            if !self.block.slots.is_empty() { self.seat(scan); }
        } else {
            scan.replace(&self.block, [Self::new(region, plan)]);
            self.turn.root = None;
            self.seat(scan);
        }
    }

    pub fn run(mut self, scan: &mut Packet<'_>, debt: bool) {
        let block = &self.block;
        let mut wait = block.wait.lock().counted().unwrap();
        let mut jobs = vec![];
        for i in mem::take(&mut wait.ready) {
            if block.slots[i].made.get().is_none() {
                jobs.push((i, mem::take(&mut wait.state(i).bytes)));
            }
        }
        if jobs.is_empty() {
            if let Some(at) = self.turn.root && let Some(value) = block.slots[at].made.get() {
                drop(wait);
                let region = self.turn.region.take().unwrap();
                if value.is_ok() && let Some(plan) = self.turn.next.take() {
                    return self.split(region, plan, scan);
                }
                scan.finish(region, &block.slots[at].selection, value.clone());
            } else {
                wait.seat = Some(self.turn);
            }
            return;
        }
        drop(wait);

        let mut ran = Vec::with_capacity(jobs.len());
        for (i, bytes) in jobs {
            match block.run(i, &bytes) {
                Ok(step @ Step::Ready(..)) => ran.push((i, step, vec![])),
                Ok(step @ Step::More(_)) => ran.push((i, step, bytes)),
                Err(error) => {
                    let mut wait = block.wait.lock().counted().unwrap();
                    wait.publish(block, i, Err(error));
                    block.release(wait, scan);
                    if self.turn.root.is_some_and(|root| block.slots[root].made.get().is_some_and(Result::is_err)) {
                        return self.queue(scan);
                    }
                }
            }
        }

        self.turn.ran = ran;
        if let Some(token) = self.publish(scan, debt) { scan.blocked.lock().counted().unwrap().push(token); }
    }

    pub fn publish(mut self, scan: &mut Packet<'_>, debt: bool) -> Option<Token> {
        let block = &self.block;
        if !scan.wanted(block) { return None; }
        if self.turn.root.is_some_and(|root| block.slots[root].made.get().is_some_and(Result::is_err)) {
            self.queue(scan);
            return None;
        }
        let ran = &mut self.turn.ran;
        let weight = ran.iter().map(|(_, result, _)| match result {
            Step::Ready(_, size) => *size, _ => 0,
        }).sum();
        if weight > 0 {
            let borrow = debt && scan.head().is_some_and(|head| block.rows.start <= head);
            let draw = || scan.bank.lock().counted().unwrap().account(scan.id).draw(weight, borrow, Who(0));
            if !draw() { return Some(self); }
        }
        let mut more = vec![];
        let mut wait = block.wait.lock().counted().unwrap();
        for (i, step, bytes) in ran.drain(..) {
            match step {
                Step::More(spans) => {
                    wait.state(i).bytes = bytes;
                    wait.state(i).lacks = spans.len();
                    more.extend(spans.into_iter().map(|span| Request {
                        block: Arc::downgrade(block), row: block.rows.start, at: i, span,
                    }));
                }
                Step::Ready(value, size) => {
                    let charge = (size > 0).then(|| Arc::new(Charge::new(&scan.bank, size)));
                    wait.publish(block, i, Ok(Value { data: value, _charge: charge }));
                }
            }
        }
        wait.seat = Some(self.turn);
        block.release(wait, scan);
        scan.request(more);
        None
    }
}
