//! One exposed step per visit. A later step takes its place at purchase.
//! All mutations are inside the physical queue. No file or strip lock here.
use super::*;
use scandal_next_core::link::Estimate;
use std::cmp::Reverse;
use std::collections::VecDeque;

struct Step<W> {
    need: f64,
    bytes: f64,
    pieces: Vec<Instance<W>>,
    real: bool,
    cpu: f64,
}

impl<W> Step<W> {
    fn new(need: f64, pieces: Vec<Instance<W>>, cpu: f64) -> Self {
        let bytes = pieces.iter().map(|(a, _)| f64::from(a.span.len)).sum();
        Self {
            need,
            bytes,
            pieces,
            cpu,
            real: false,
        }
    }
}

#[derive(Default)]
struct Sum {
    bytes: f64,
    // log of the probability of no survivors, additive on insert/remove.
    miss: f64,
}

impl Sum {
    fn change<W>(&mut self, step: &Step<W>, sign: f64) {
        self.bytes += sign * step.need * step.bytes;
        self.miss += sign * (-step.need).ln_1p();
    }
    fn conditional(&self, forecast: &Sum, scale: f64) -> f64 {
        (self.bytes + forecast.bytes * scale) / -(self.miss + forecast.miss * scale).exp_m1()
    }
}

struct Path<W> {
    answer: Step<W>,
    next: VecDeque<Step<W>>,
}

pub(super) struct Ahead<W> {
    paths: BTreeMap<u64, Path<W>>,
    order: BTreeSet<(Reverse<u64>, u64)>,
    waiting: BTreeSet<u64>,
    mass: Sum,
    sample: Sum,
    samples: usize,
    pub(super) due: u64,
}

impl<W> Default for Ahead<W> {
    fn default() -> Self {
        Self {
            paths: BTreeMap::new(),
            order: BTreeSet::new(),
            waiting: BTreeSet::new(),
            mass: Sum::default(),
            sample: Sum::default(),
            samples: 0,
            due: 0,
        }
    }
}

impl<W> Ahead<W> {
    fn put(&mut self, at: u64, path: Path<W>) {
        let Some(step) = path.next.front() else { return };
        if step.real {
            self.waiting.insert(at);
        }
        self.mass.change(step, 1.);
        self.order.insert((Reverse(step.need.to_bits()), at));
        self.paths.insert(at, path);
    }

    fn take(&mut self, at: u64) -> Option<Path<W>> {
        let path = self.paths.remove(&at)?;
        let step = path.next.front().unwrap();
        self.order.remove(&(Reverse(step.need.to_bits()), at));
        self.waiting.remove(&at);
        self.mass.change(step, -1.);
        if self.paths.is_empty() {
            self.mass = Sum::default();
        }
        Some(path)
    }

    pub(super) fn retain(&mut self, keep: &mut impl FnMut(&Slot<VortexResult<Bytes>, W>, bool) -> bool) {
        let waiting = std::mem::take(&mut self.waiting);
        let paths = std::mem::take(&mut self.paths);
        self.order.clear();
        self.mass = Sum::default();
        for at in waiting {
            let step = &paths[&at].next[0];
            for (addr, piece) in &step.pieces {
                if piece.upgrade().is_some_and(|s| keep(&s, false)) {
                    self.defer(at, step.need, (addr.clone(), piece.clone()));
                }
            }
        }
    }

    pub(super) fn defer(&mut self, at: u64, need: f64, piece: Instance<W>) {
        let mut path = self.take(at).unwrap_or_else(|| Path {
            answer: Step::new(1., vec![], 0.),
            next: VecDeque::new(),
        });
        if !path.next.front().is_some_and(|s| s.real) {
            for step in &mut path.next {
                step.need *= need;
            }
            let mut first = Step::new(need, vec![], 0.);
            first.real = true;
            path.next.push_front(first);
        }
        let first = path.next.front_mut().unwrap();
        first.bytes += f64::from(piece.0.span.len);
        first.pieces.push(piece);
        self.put(at, path);
    }

    pub(super) fn any(&self) -> bool {
        !self.paths.is_empty()
    }
    pub(super) fn required(&self) -> bool {
        !self.waiting.is_empty()
    }

    // The first required visit becomes owed as soon as there is no
    // earlier flight. Estimates cannot strand a real subscription.
    pub(super) fn buy(&mut self, link: Estimate, now: u64, flying: bool, unknown: usize)
        -> Option<(u64, bool, Vec<Instance<W>>)>
    {
        let promote = self.waiting.first().copied().filter(|_| !flying);
        let at = promote.or_else(|| self.order.first().map(|x| x.1))?;
        let path = &self.paths[&at];
        let step = path.next.front().unwrap();
        if promote.is_none() {
            let forecast = unknown as f64 / self.samples.max(1) as f64;
            let w = self.mass.conditional(&self.sample, forecast);
            let waits = if step.real || path.answer.pieces.is_empty() {
                if flying { self.due.saturating_sub(now) as f64 } else { 0. }
            } else {
                path.answer.pieces.iter().filter_map(|(a, s)| {
                    let slot = s.upgrade()?;
                    if slot.get().is_some() {
                        return None;
                    }
                    let start = slot.issued.load(Relaxed).checked_sub(1)?;
                    Some(link.cost_ns(a.span.len.into(), 1., 0, 0.) - now.saturating_sub(start) as f64)
                }).fold(0., f64::max)
            };
            let d = (waits + path.answer.cpu).min(link.cost_ns(step.bytes, 1., 0, 0.));
            let b = link.bytes_per_s as f64 / 1e9;
            if step.need * d * b <= (1. - step.need) * w {
                return None;
            }
        }
        let mut path = self.take(at).unwrap();
        let step = path.next.pop_front().unwrap();
        if !path.next.is_empty() && !step.real {
            path.answer = Step::new(1., step.pieces.clone(), step.cpu);
        }
        self.put(at, path);
        Some((at, step.real, step.pieces))
    }
}

impl<W> Reads<W> {
    // The first item is the answer being worked on. Hints don't
    // subscribe until bought and cannot keep an unused page alive.
    pub(crate) fn predict(
        &self,
        at: u64,
        per_file: usize,
        steps: impl IntoIterator<Item = (f64, f64, Args<W>)>,
    ) {
        let mut seen = rustc_hash::FxHashSet::default();
        let mut p: f64 = 1.;
        let mut path = VecDeque::new();
        for (survive, cpu, args) in steps {
            let pieces: Vec<_> = args.into_iter().filter_map(|(key, slot)| {
                let id = Arc::as_ptr(&slot);
                if !seen.insert(id) {
                    return None;
                }
                Some((key, Arc::downgrade(&slot)))
            }).collect();
            if !pieces.is_empty() || path.is_empty() {
                path.push_back(Step::new(p, pieces, cpu));
            }
            p = (p * survive).clamp(f64::MIN_POSITIVE, 1. - f64::EPSILON);
        }
        let mut queue = self.queue.lock();
        let book = &mut queue.ahead;
        if book.waiting.contains(&at) {
            return;
        }
        book.take(at);
        if let Some(answer) = path.pop_front()
            && let Some(first) = path.front() {
            // A missing layout contributes one file like those already seen.
            book.sample.change(first, per_file as f64);
            book.samples += 1;
            book.put(at, Path { answer, next: path });
            self.ready.store(true, Release);
        }
    }

    pub(crate) fn forget(&self, at: u64) {
        let mut queue = self.queue.lock();
        if !queue.ahead.waiting.contains(&at)
            && let Some(path) = queue.ahead.take(at)
        {
            self.traffic.withdrawn.fetch_add(path.next[0].pieces.len() as u64, Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn w(bytes: f64, count: usize) -> f64 {
        let mut sample = Sum::default();
        sample.change(&Step::<()> { bytes, ..Step::new(0.5, vec![], 0.) }, 1.);
        sample.conditional(&sample, (count - 1) as f64)
    }

    #[test]
    fn wide_table_conditions_on_some_survivor() {
        assert_eq!(w(10e6, 1), 10e6);
        assert!((w(10e6, 10) - 50e6 * 1024. / 1023.).abs() < 1e-6);
        assert_eq!(w(10e6, 1000), 5e9);
    }
}
