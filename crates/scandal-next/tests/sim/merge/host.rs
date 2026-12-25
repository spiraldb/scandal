//! Two virtual workers. At most one call per input at a time, no thread per scan.
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};

use scandal_next::condition::Conditions;
use scandal_next::plan::Plan;
use scandal_next::scan::{Config, LinkEstimate, Lookahead, Progress, Query, Scan};
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_functions::expr::dynamic;
use vortex_session::VortexSession;

use crate::driver::{Device, PROFILES};
use crate::table::{A, ID, batch_columns, field_expr, int, path};
use crate::toy::Toy;

use super::Row;

pub(super) struct Input<'a> {
    toy: &'a Toy,
    scan: Scan,
    batch: Box<[Row]>,
    at: usize,
    done: bool,
}

impl Input<'_> {
    pub fn head(&self) -> Option<Row> { self.batch.get(self.at).copied() }

    pub fn advance(&mut self) {
        self.at += 1;
        if self.at == self.batch.len() {
            self.batch = Box::default();
            self.at = 0;
        }
    }

    pub fn missing(&self) -> bool { !self.done && self.batch.is_empty() }

    fn step(&mut self, ctx: &mut ExecutionCtx) {
        while self.missing() {
            match self.scan.step(ctx).unwrap() {
                Progress::Continue => continue,
                Progress::Idle => break,
                Progress::Done => self.done = true,
                Progress::Batch(batch) => {
                    let (n, cols) = batch_columns(&batch.array, &[ID, A], ctx);
                    let value = |f: usize, r: usize| int(cols[f][r].as_ref().unwrap());
                    self.batch = (0..n).map(|r| (value(ID, r), value(A, r))).collect();
                }
            }
        }
    }
}

#[derive(Default, Debug)]
pub(super) struct Work {
    pub reads: usize,
    pub bytes: usize,
    pub rounds: usize,
    pub peak: usize,
    pub forced: usize,
}

pub(super) struct Host {
    session: VortexSession,
    workers: [ExecutionCtx; 2],
    now: Arc<AtomicU64>,
    device: Device,
    budget: usize,
    pub work: Work,
}

impl Host {
    pub fn new(session: &VortexSession, budget: usize) -> Self {
        Self {
            session: session.clone(),
            workers: std::array::from_fn(|_| ExecutionCtx::new(session.clone())),
            now: Arc::default(), device: Device::new(PROFILES[2]), budget, work: Work::default(),
        }
    }

    pub fn open<'a>(
        &self, toy: &'a Toy, plan: Arc<Plan>, k: usize, floor: Option<Arc<AtomicI64>>,
    ) -> Input<'a> {
        let hint = floor.map(|x| dynamic(
            CompareOperator::Gte, move || Some(x.load(Relaxed).into()),
            DType::Primitive(PType::I64, Nullability::NonNullable), true, field_expr(ID),
        ));
        let hint = hint.map(|expr| expr.bind(&plan.dtype).unwrap());
        let conditions = Conditions::compile(&plan.dtype, hint.as_ref(), &self.session).unwrap();
        let query = Query {
            conditions: Arc::new(conditions), ordered: true, limit: None,
            projection: [ID, A].map(|f| path(f).as_slice().into()).into(),
        };
        let now = self.now.clone();
        let config = Config {
            memory: self.budget / k, workers: 1, lookahead: Lookahead::Adaptive,
            clock: Arc::new(move || now.load(Relaxed)), link: LinkEstimate::OBJECT_STORE,
        };
        let scan = Scan::open(plan, query, config).unwrap();
        Input { toy, scan, batch: Box::default(), at: 0, done: false }
    }

    pub fn fill(&mut self, inputs: &mut [Input<'_>]) {
        while inputs.iter().any(Input::missing) {
            for (i, input) in inputs.iter_mut().enumerate() {
                input.step(&mut self.workers[i % 2]);
            }
            // Count backing rows even if just one remains, plus issued, unopened bytes.
            let held: usize = inputs.iter().map(|x| {
                size_of_val(&*x.batch) + x.scan.stats().unread_bytes
            }).sum();
            self.work.peak = self.work.peak.max(held);
            if !inputs.iter().any(Input::missing) { break }

            // Admit a whole queue at a time to avoid stranding two half-read heads.
            let mut wave = vec![];
            let mut used = held;
            for (i, input) in inputs.iter().enumerate().filter(|(_, x)| x.missing()) {
                let need = input.scan.stats().queued_bytes;
                if need > 0 && used + need <= self.budget {
                    wave.push(i);
                    used += need;
                }
            }
            if wave.is_empty() {
                // No flight and no output can return credit. A hard gate would stop here.
                let i = inputs.iter().position(Input::missing).unwrap();
                let need = inputs[i].scan.stats().queued_bytes;
                assert!(need > 0 && held + need > self.budget);
                self.work.forced += 1;
                wave.push(i);
            }
            let mut flights = vec![];
            let mut bytes = 0;
            for i in wave {
                if self.device.room() == 0 { break }
                for read in inputs[i].scan.take_reads(self.device.room()) {
                    bytes += read.span.len as usize;
                    let first = self.device.start(self.now.load(Relaxed), None);
                    flights.push((i, read, first));
                }
            }
            assert!(!flights.is_empty(), "stuck waiting for a head");
            self.work.rounds += 1;
            self.work.reads += flights.len();
            self.work.bytes += bytes;
            self.work.peak = self.work.peak.max(held + bytes);
            for (i, read, first) in flights {
                self.now.store(self.device.transfer(first, read.span.len.into()), Relaxed);
                self.device.finish();
                inputs[i].scan.complete(read.id, Ok(inputs[i].toy.device(read.span)));
            }
        }
    }
}
