//! A deliberately linear interpreter. Try every region and every pending recipe on each turn.
use super::*;
use host::{Config, revision};
use script::{Id, Slot};
use scandal_next_core::seam::{Inputs, Step, Value};
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Plant {
    Clean,
    Primary,
    AliasRevision,
    BadSlice,
    EarlyEnd,
    LostWake,
    WrongKey,
    DoubleClose,
    Leak,
    FatalAdvice,
    IgnoreAsker,
    StaleDeletes,
    LostHandle,
    LateError,
    EarlyJoin,
    DecodeGap,
    LocalRows,
    PrivateTable,
    BadRebuild,
    PrivatePage, PrivateCell, Identity, Idle, Debt, Duplicate, LostBytes, Stale, NoRetry, Premature, WrongRows, WrongPrice, EagerRate, Keep, Speculate, EarlyIssue,
}

impl Trial {
    pub(super) fn reference(self, seed: u64, plant: Plant) -> Log {
        self.run(seed, |core: &mut Reference<Script>| core.fault = self.fault(plant))
    }

    fn fault(self, plant: Plant) -> Plant {
        use Plant::*;
        if plant != Primary { return plant; }
        match self {
            Twice => PrivatePage, Unaided => PrivateCell, Equal | Repeat(_) => Identity,
            Stuck => Idle, Big => Debt, Collision => WrongKey, Page(_) => PrivatePage,
            Shrink(_) => Stale, Overlap(_) => Duplicate, Last(_) => EarlyEnd,
            Failure(ErrorAt::Required) => Premature, Failure(ErrorAt::Optional) => FatalAdvice,
            Failure(ErrorAt::BeyondLimit) => LateError, Retry(_) => NoRetry, Close(_) => Speculate,
            Abandon => LostBytes, FailedCharge => Leak, Leave(_) | Pressure | Remake(_) => Keep,
            Join(_) => LostWake, JoinTiming(_) => EarlyJoin, Dictionary(_) => Premature,
            Positions => DecodeGap, Projection => EarlyIssue, Divide(_) => WrongRows,
            Expression(d) if d < 0 => WrongRows, Expression(_) => PrivateTable, Rate(_) => EagerRate, RoundTrip => WrongPrice,
        }
    }
}

type ResultOf<T> = Result<T, Fault<Test>>;
struct Job {
    spec: Slot,
    scope: Range<u64>,
    under: Option<Rows>,
    result: Option<ResultOf<Value>>,
    weight: usize,
    repeat: bool,
    issued: Range<usize>,
}

struct Open<T> { region: Region, facts: T, waiting: Vec<Id>, fresh: bool, deferred: Option<Ask<Test>> }

struct Reference<F: Frontier<Test>> {
    script: F,
    config: Config,
    fault: Plant,
    regions: Vec<Open<F::Facts>>,
    jobs: BTreeMap<Id, Job>,
    flights: Vec<(Span, Option<ResultOf<Arc<[u8]>>>)>,
    out: VecDeque<(ResultOf<Batch<Test>>, usize)>,
    wakes: usize,
    leaked: usize,
    bytes: u64,
    ns: u64,
}

impl<F: Frontier<Test>> Core<F> for Reference<F> {
    type Read = usize;

    fn start(script: F, config: Config) -> Self {
        let (rows, facts) = script.open();
        Self { script, config, fault: Plant::Clean, regions: vec![Open {
            region: Region { rows }, facts, waiting: vec![], fresh: true, deferred: None,
        }], jobs: BTreeMap::new(), flights: vec![], out: VecDeque::new(),
            wakes: 0, leaked: 0, bytes: 0, ns: 0 }
    }

    fn memory(&self) -> usize {
        self.leaked + self.out.iter().map(|o| o.1).sum::<usize>() + self.jobs.values().map(|j| j.weight).sum::<usize>()
            + self.flights.iter().filter(|f| f.1.is_none()).map(|f| f.0.len() as usize).sum::<usize>()
    }

    fn grant(&mut self, bytes: usize) { self.config.memory = bytes; }
    fn wakes(&self) -> usize { self.wakes }
    fn prices(&self, drain: u64) -> (u64, u64) {
        let (latency, bandwidth) = self.config.link;
        let price = latency * if self.fault == Plant::WrongPrice { drain } else { bandwidth };
        let rate = if self.bytes >= 2 << 20 || self.ns >= 1_000_000 || self.fault == Plant::EagerRate && self.ns > 0 {
            self.bytes * 1_000_000_000 / self.ns
        } else { bandwidth * 1_000_000 };
        (price, rate)
    }

    fn next(&mut self) -> Option<ResultOf<Batch<Test>>> { self.out.pop_front().map(|o| o.0) }
    fn done(&self) -> bool { self.regions.is_empty() || self.fault == Plant::EarlyEnd }

    fn land(&mut self, i: usize, bytes: Result<Arc<[u8]>, u32>, elapsed_ns: u64) {
        let (s, data) = &mut self.flights[i];
        if self.fault == Plant::Leak && bytes.is_err() { self.leaked += s.len() as usize; }
        self.bytes += s.len();
        self.ns += elapsed_ns;
        *data = Some(bytes.map_err(Fault::Format));
        if self.fault == Plant::LostBytes && !self.jobs.values().any(|j| j.under.is_some() && j.spec.spans.contains(s)) { s.bytes = 0..0; }
        if self.fault == Plant::DoubleClose && !self.jobs.values().any(|j| j.under.is_some() && j.spec.spans.contains(s)) {
            self.out.push_back((Ok(Batch { rows: Rows::all(0..1), value: Value::new(0) }), 0));
        }
        if self.fault != Plant::LostWake && self.jobs.values().any(|j|
            j.issued.contains(&i) && self.flights[j.issued.clone()].iter().all(|f| f.1.is_some())) {
            self.wakes += 1;
        }
    }

    fn turn(&mut self, reads: &mut Vec<(Span, usize)>) -> bool {
        for i in 0..self.regions.len() {
            let open = &self.regions[i];
            let report = open.waiting.iter().any(|id| self.jobs[id].result.is_some());
            for id in open.waiting.clone() {
                if report { break; }
                if self.jobs[&id].result.is_none() && self.work(id, i, reads) { return true; }
            }
            let open = &mut self.regions[i];
            let mut made = vec![];
            open.waiting.retain(|&(scope, slot)| {
                let Some(value) = &self.jobs[&(scope, slot)].result else { return true };
                made.push(Made { scope, slot, value: value.as_ref(), ns: 0 });
                false
            });
            if !open.fresh && made.is_empty() { continue; }
            open.fresh = false;
            let ask = open.deferred.take().unwrap_or_else(|| self.script.next(&open.region, &mut open.facts, &made));
            match ask {
                Ask::Enter(scope) => {
                    for (k, spec) in scope.slots.into_iter().enumerate() {
                        let id = (scope.at, k as u32);
                        if self.fault == Plant::DecodeGap && matches!(spec.work, Work::Decode(_)) {
                            let _ = (spec.recipe)(Inputs { rows: spec.rows.clone(), under: &Rows::all(0..1), values: vec![], bytes: vec![] });
                        }
                        if self.fault == Plant::EarlyIssue && matches!(spec.work, Work::Decode(_)) {
                            for s in &spec.spans {
                                reads.push((s.clone(), self.flights.len()));
                                self.flights.push((s.clone(), None));
                            }
                        }
                        self.jobs.insert(id, Job { scope: scope.rows.clone(), spec, under: None, result: None, weight: 0, repeat: false, issued: 0..0 });
                    }
                    open.fresh = true;
                }
                Ask::Slots(list) => for (at, slot, under) in list {
                    let id = (at, slot);
                    let job = self.jobs.get_mut(&id).unwrap();
                    if let Some(old) = &job.under {
                        assert_eq!(old, &under);
                        if self.fault == Plant::IgnoreAsker && i == 0 && job.result.is_none() { continue; }
                        let private = match job.spec.work {
                            Work::Open(_) => self.fault == Plant::PrivatePage && open.region.rows.start > 0,
                            Work::Cell(_) => self.fault == Plant::PrivateCell && open.region.rows.start > 0,
                            Work::Eval(..) => self.fault == Plant::PrivateTable,
                            _ => false,
                        };

                        if private || self.fault == Plant::Identity {
                            job.repeat = job.result.take().is_none();
                        }
                    }
                    job.under = Some(under);
                    if !open.waiting.contains(&id) { open.waiting.push(id); }
                },
                Ask::Cut(at) => {
                    let old = self.regions.remove(i);
                    let rows = old.region.rows.clone();
                    let (a, b) = self.script.split(&old.region, old.facts, at);
                    if self.fault == Plant::LostHandle {
                        for j in self.jobs.values_mut().filter(|j| matches!(j.spec.work, Work::Open(_))) { j.result = None; }
                    }
                    for (rows, facts) in [(at..rows.end, b), (rows.start..at, a)] {
                        self.regions.insert(i, Open { region: Region { rows }, facts, waiting: vec![], fresh: true, deferred: None });
                    }
                }
                Ask::Wait if open.waiting.is_empty() => {
                    if self.fault == Plant::Idle { return false; }
                    self.out.push_back((Err(Fault::Stuck(open.region.rows.clone(), "empty wait")), 0));
                    self.regions.clear();
                }
                Ask::Wait => {}
                Ask::Close(mut rows, emit) => {
                    if i != 0 && self.fault != Plant::LateError {
                        open.deferred = Some(Ask::Close(rows, emit));
                        open.fresh = true;
                        continue;
                    }
                    if let Some(id) = emit {
                        if self.fault == Plant::LocalRows {
                            let start = open.region.rows.start;
                            rows = Rows::from_rows(rows.iter().map(|r| r - start));
                        }
                        if self.fault == Plant::WrongRows { rows = rows.first(1); }
                        let item = self.jobs[&id].result.clone().unwrap().map(|value| Batch { rows, value });
                        let stop = item.is_err() || self.config.limit == Some(1);
                        let job = self.jobs.get_mut(&id).unwrap();
                        let weight = if job.scope.end <= open.region.rows.end { std::mem::take(&mut job.weight) } else { 0 };
                        self.out.push_back((item, weight));
                        if stop { self.regions.truncate(i + 1); }
                    }
                    let open_waiting = self.regions.remove(i).waiting;
                    if self.fault == Plant::Speculate {
                        for id in &open_waiting {
                            if let Some(job) = self.jobs.get(id) {
                                for s in &job.spec.spans {
                                    reads.push((s.clone(), self.flights.len()));
                                    self.flights.push((s.clone(), None));
                                }
                            }
                        }
                    }
                    if self.fault != Plant::Keep {
                        self.jobs.retain(|_, j| self.regions.iter().any(|r| {
                            let rows = &r.region.rows;
                            j.scope.start < rows.end && rows.start < j.scope.end
                        }));
                    }
                }
            }
            return true;
        }
        false
    }
}

impl<F: Frontier<Test>> Reference<F> {
    fn work(&mut self, id: Id, region: usize, reads: &mut Vec<(Span, usize)>) -> bool {
        let job = &self.jobs[&id];
        let spec = &job.spec;
        let mut values = vec![];
        let mut error = None;
        let mut dependency = false;
        for input in &spec.inputs {
            let key = (input.scope, input.slot);
            let Some(value) = &self.jobs[&key].result else { dependency = true; continue };
            if let Err(e) = value && (input.required || self.fault == Plant::FatalAdvice) {
                error = Some(e.clone());
            }
            values.push(value.as_ref().ok());
        }

        if self.fault == Plant::WrongKey && values.len() == 2 { values.swap(0, 1); }
        if self.fault == Plant::Premature && (error.is_some() || matches!(spec.work, Work::Open(_))) { return false; }
        let first = self.flights.len();
        let pending = self.flights[job.issued.clone()].iter().filter(|f| f.1.is_none()).count();
        if error.is_none() && pending > usize::from(self.fault == Plant::EarlyJoin) { return false; }
        let mut bytes = vec![];
        let mut waiting = false;
        'spans: for span in &spec.spans {
            if error.is_some() { break; }
            let mut at = span.bytes.start;
            let mut data = vec![];
            while at < span.bytes.end {
                let have = self.flights.iter().find(|(s, _)| s.source == span.source && s.bytes.contains(&at)
                    && (self.fault != Plant::Duplicate || s.bytes == span.bytes));
                if let Some((s, value)) = have {
                    let end = s.bytes.end.min(span.bytes.end);
                    match value {
                        None => waiting = true,
                        Some(Err(e)) => error = Some(e.clone()),
                        Some(Ok(buf)) if s == span && !matches!(self.fault, Plant::BadSlice | Plant::AliasRevision) => {
                            bytes.push(buf.clone());
                            continue 'spans;
                        }
                        Some(Ok(buf)) => data.extend_from_slice(&buf[(at-s.bytes.start) as usize..(end-s.bytes.start) as usize]),
                    }
                    at = end;
                } else {
                    let end = self.flights.iter().filter(|(s, _)| s.source == span.source && s.bytes.start > at
                        && self.fault != Plant::Duplicate).map(|(s, _)| s.bytes.start).min().unwrap_or(span.bytes.end).min(span.bytes.end);
                    let gap = Span::new(&span.source, at..end);
                    if self.flights.iter().filter(|f| f.1.is_none()).count() >= self.config.flights { break 'spans; }
                    if self.memory() + gap.len() as usize > self.config.memory
                        && (region != 0 || self.fault == Plant::Debt) {
                        if self.fault == Plant::NoRetry { self.regions[region].waiting.retain(|&want| want != id); }
                        return false;
                    }
                    reads.push((gap.clone(), self.flights.len()));
                    at = end;
                    self.flights.push((gap, None));
                }
            }
            if self.fault == Plant::AliasRevision && revision(span) == 2 { data.iter_mut().for_each(|b| *b ^= 73 ^ 146); }
            if self.fault == Plant::BadSlice && span.bytes.start > 0 { data.reverse(); }
            bytes.push(Arc::from(data));
        }
        if self.flights.len() > first {
            self.jobs.get_mut(&id).unwrap().issued = first..self.flights.len();
            return true;
        }
        if error.is_none() && bytes.len() != spec.spans.len() { return false; }
        if dependency && error.is_none() { return false; }
        if waiting && !(self.fault == Plant::EarlyJoin && spec.spans.len() > 1 &&
            self.flights.iter().filter(|f| f.1.is_none()).count() == 1) { return false; }
        let mut under = job.under.clone().unwrap();
        if self.fault == Plant::Stale || self.fault == Plant::StaleDeletes && matches!(spec.work, Work::Decode(_)) && under.0.len() > 1 {
            under = Rows::all(spec.rows.clone());
        }
        let mut rows = spec.rows.clone();
        if self.fault == Plant::WrongRows { rows.end -= 1; }
        if job.repeat {
            let _ = (spec.recipe)(Inputs { rows: rows.clone(), under: &under, values: values.clone(), bytes: bytes.clone() });
        }
        let result = match error {
            Some(e) => Err(e),
            None => (spec.recipe)(Inputs { rows, under: &under, values, bytes }).map_err(Fault::Format),
        };
        let job = self.jobs.get_mut(&id).unwrap();
        job.result = Some(match result {
            Err(e) => Err(e),
            Ok(Step::More(spans)) => { job.spec.spans.extend(spans); return true; }
            Ok(Step::Ready(value, weight)) => {
                job.weight = weight;

                if self.fault == Plant::BadRebuild && weight == 8 && job.scope.start == 1 {
                    Ok(Value::new(0u64))
                } else { Ok(value) }
            }
        });
        true
    }
}
