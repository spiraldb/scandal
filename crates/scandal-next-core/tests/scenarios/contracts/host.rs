//! Only the host sees the device, deliveries, credit and notifications.
use super::*;

pub(super) type Trace = Arc<Mutex<Log>>;
#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq)]
pub(super) struct Test;
impl Kinds for Test {
    type Selection = Rows;
    type Error = u32;
    type Bytes = Arc<[u8]>;
}

#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub(super) struct Rows(pub Vec<Range<u64>>);

impl Rows {
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ { self.0.iter().cloned().flatten() }
    pub fn bits(bits: u64) -> Self { Self::from_rows((0..64).filter(|i| bits & (1 << i) != 0)) }
    pub fn from_rows(rows: impl Iterator<Item = u64>) -> Self {
        let mut runs: Vec<Range<u64>> = vec![];
        for row in rows {
            if let Some(last) = runs.last_mut().filter(|r| r.end == row) { last.end += 1; }
            else { runs.push(row..row+1); }
        }
        Self(runs)
    }
}

impl Selection for Rows {
    fn all(rows: Range<u64>) -> Self { Self(if rows.is_empty() { vec![] } else { vec![rows] }) }
    fn count(&self) -> u64 { self.0.iter().map(|r| r.end - r.start).sum() }
    fn first(&self, n: u64) -> Self { Self::from_rows(self.iter().take(n as usize)) }
    fn clip(&self, rows: &Range<u64>) -> Self {
        Self(self.0.iter().map(|r| r.start.max(rows.start)..r.end.min(rows.end)).filter(|r| !r.is_empty()).collect())
    }
    fn meets(&self, rows: &Range<u64>) -> bool { !self.clip(rows).0.is_empty() }
    fn and(&self, other: &Self) -> Self { Self(other.0.iter().flat_map(|r| self.clip(r).0).collect()) }
}

pub(super) struct Config {
    pub memory: usize,
    pub flights: usize,
    pub limit: Option<u64>,
    pub link: (u64, u64),
}

pub(super) trait Core<F: Frontier<Test>> {
    type Read;
    fn start(frontier: F, config: Config) -> Self;
    fn turn(&mut self, reads: &mut Vec<(Span, Self::Read)>) -> bool;
    fn land(&mut self, read: Self::Read, bytes: Result<Arc<[u8]>, u32>, elapsed_ns: u64);
    fn next(&mut self) -> Option<Result<Batch<Test>, Fault<Test>>>;
    fn done(&self) -> bool;
    fn memory(&self) -> usize;
    fn grant(&mut self, bytes: usize);
    fn wakes(&self) -> usize;
    fn prices(&self, drain: u64) -> (u64, u64);
}

pub(super) fn revision(s: &Span) -> u32 { u32::from_le_bytes(s.source.revision().try_into().unwrap()) }

impl Trial {
    pub(super) fn run<C: Core<Script>>(self, seed: u64, inject: impl Fn(&mut C)) -> Log {
        let first = self.scan(seed, &inject);
        if self != Twice { return first; }
        let second = self.scan(seed, inject);
        assert_eq!(first.declarations, second.declarations, "reopening changed declaration identity");
        if self.check(seed, &first).is_err() { first } else { second }
    }

    fn scan<C: Core<Script>>(self, seed: u64, inject: impl FnOnce(&mut C)) -> Log {
        let trace = Trace::default();
        let link = policy::link(seed);
        let mut core = C::start(Script { trial: self, seed, trace: trace.clone() }, Config {
            memory: match self { Big | Retry(_) => 1, Pressure => 12, _ => usize::MAX },
            flights: if matches!(self, Close(false)) { 1 } else { 128 },
            limit: matches!(self, Failure(ErrorAt::BeyondLimit)).then_some(1),
            link,
        });
        inject(&mut core);
        let mut air = vec![];
        let mut rng = Rng(seed);
        let mut order = match self { Dictionary(_) | Join(_) | JoinTiming(_) => self.order(seed), _ => vec![] };
        order.reverse();
        let mut step = 0;
        for _ in 0..2048 {
            let before = air.len();
            let did = core.turn(&mut air);
            let mut log = trace.lock().unwrap();
            for (s, _) in &air[before..] {
                let v = revision(s);
                if matches!(self, Projection) && v == 1 { log.projection.push(selection::Event::Issue(s.bytes.start)); }
                log.reads.push((v, s.bytes.clone()));
            }
            let held = core.memory().checked_sub(air.iter().map(|(s, _)| s.len() as usize).sum::<usize>())
                .expect("outstanding device reads must stay charged");
            match self {
                Leave(_) | Pressure if log.memory.is_empty() && held == if matches!(self, Pressure) { 12 } else { 8 } =>
                    log.memory.push(held),
                Leave(_) | Pressure | Remake(_) if log.sample => {
                    log.memory.push(held);
                    log.sample = false;
                }
                _ => {}
            }
            while let Some(item) = core.next() {
                if matches!(self, Big) { log.memory.push(held); }
                match item {
                    Ok(batch) => match self {
                        Shrink(_) => {
                            log.selected = Some(batch.rows.iter().fold(0, |m, i| m | 1 << i));
                            log.rows.push((0, batch.rows.count()));
                        }
                        Positions => log.batches.push((batch.rows.iter().collect(), batch.value.downcast_ref::<Vec<u64>>().unwrap().clone())),
                        Projection => log.rows.extend(batch.rows.iter().map(|r| (r, 1))),
                        Expression(_) => {
                            let &(i, value) = batch.value.downcast_ref::<(u64,u64)>().unwrap();
                            log.rows.push((i, batch.rows.count()));
                            log.given.push(value);
                        }
                        _ => log.rows.extend(batch.rows.0.iter().map(|r| (r.start, r.end - r.start))),
                    },
                    Err(Fault::Format(e)) => log.end = Some(Err(e)),
                    Err(Fault::Stuck(rows, _)) => { log.stuck = rows == (0..1); log.end = Some(Err(99)); }
                    Err(_) => log.end = Some(Err(99)),
                }
            }
            if did { continue; }
            if core.done() { log.end.get_or_insert(Ok(())); }
            if step == 0 {
                log.issued_before_close = log.reads.len();
                log.ended_before_landing = core.done();
                log.refused = air.len() == 1 && revision(&air[0].0) == if matches!(self, Big) { 1 } else { 9 };
                if matches!(self, Retry(RetryOn::Memory)) { core.grant(9); step += 1; continue; }
            }
            if matches!(self, Retry(RetryOn::Memory)) && step == 1 {
                log.refused &= air.iter().any(|(s, _)| revision(s) == 1);
            }
            if matches!(self, Unaided) && step < 2 { log.memory.push(held); }
            if matches!(self, FailedCharge) { log.memory.push(core.memory()); }
            if matches!(self, Rate(_)) && step > 0 { log.prices.push(core.prices(0).1); }
            if air.is_empty() || matches!(self, Last(_) | Failure(ErrorAt::Required)) && step > 0 { break; }
            let target = match self {
                Failure(_) if step == 0 => Some(2),
                Page(When::During) if step == 0 => Some(2),
                Overlap(When::During) if step == 0 => Some(9),
                Unaided | Overlap(When::After) if step == 0 => Some(1),
                Overlap(_) => None,
                Close(_) | Abandon | Last(_) => Some(step + 1),
                Retry(RetryOn::Memory) if step == 1 => Some(1),
                _ => order.pop(),
            };
            let i = target.and_then(|v| air.iter().position(|(s, _)| revision(s) == v)).unwrap_or_else(|| rng.pick(air.len()));
            let (s, read) = air.remove(i);
            let v = revision(&s);
            let bytes = match self {
                Failure(_) | FailedCharge if v == 2 => Err(42),
                Rate(_) => Ok(vec![0; s.len() as usize].into()),
                _ => Ok(s.bytes.clone().map(|i| byte(v % 3, i)).collect()),
            };
            let elapsed = if let Rate(b) = self { policy::samples(b)[step as usize].1 * 1000 } else { 1 };
            log.landed += 1;
            drop(log);
            core.land(read, bytes, elapsed);
            step += 1;
        }
        let mut log = std::mem::take(&mut *trace.lock().unwrap());
        log.wakes = core.wakes();
        if matches!(self, RoundTrip) { log.prices = [link.1 / 4, link.1 * 4].map(|d| core.prices(d).0).to_vec(); }
        if matches!(self, Leave(_) | Pressure) { log.memory.push(core.memory()); }
        if matches!(self, Close(_)) { log.closed.extend(log.rows.iter().map(|r| r.0)); }
        log
    }
}
