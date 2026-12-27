//! Ranking owns the last condition. Only positions still competing hold
//! their stretch open. Settlement and projection use the ordinary path.
use super::*;
use scandal_next_core::link::{Estimate, Remaining};
use crate::execution::topn::{Best, Site};

pub(in crate::execution::evaluation::scheduler) struct Ranking {
    pub(in crate::execution::evaluation::scheduler) left: AtomicUsize,
    seats: Vec<Mutex<Best>>,
    visited: AtomicU64,
    passed: AtomicU64,
}

impl Ranking {
    pub(in crate::execution::evaluation::scheduler) fn new(files: usize, workers: usize) -> Self {
        Self {
            left: AtomicUsize::new(files),
            visited: Default::default(),
            passed: Default::default(),
            seats: (0..workers).map(|_| Mutex::default()).collect(),
        }
    }
}

impl File {
    pub(super) fn compete(
        &self, d: &Scheduler, push: &SendWork<'_>, fields: &mut Fields, i: usize, seat: &mut Seat,
    ) -> VortexResult<()> {
        let program = &d.program;
        let order = program.query.top.as_ref().unwrap();
        let ranking = d.top.as_ref().unwrap();
        let strip = self.strip(i);
        let live = strip.state.lock().0.clone();
        let finish = |(g, j): Site, rows: RowSet| {
            let file = d.active[g].load_full().unwrap();
            file.strip(j).state.lock().0 = rows;
            file.send(push, Goal::Winners, j..j + 1);
        };
        let span = &strip.decision.rows;
        let width = span.end - span.start;
        let visited = ranking.visited.fetch_add(width, Relaxed) + width;
        let passed = ranking.passed.fetch_add(live.len(), Relaxed) + live.len();
        let mut keep = RowSet::empty();
        let mut seen = 0;
        if order.k() > 0 && !live.is_empty() {
            let input = &program.query.conditions.iter().last().unwrap().input;
            let batch = input.build(live.len() as usize, |col| {
                selected(&self.cols[col], &strip.decision.rows, &live)
            })?;
            // Only this seat can touch its set until the last rank turn.
            let mut best = ranking.seats[seat.3].lock();
            keep = best.enter(
                order, (self.g, i), &live, &batch, &mut program.ctx.clone(),
                |site| finish(site, RowSet::empty()),
            )?;
            seen = best.seen;
        }
        program.publish_samples(&mut seat.2);
        // A surviving position needs only its projected columns. The last
        // ranking user releases a shared key or filter page.
        self.release_pages(span, self.known.len()..self.cols.len());
        d.retired(self.position(i));
        if keep.is_empty() {
            finish((self.g, i), keep);
        } else {
            // A local top k of m observations is a sample of the best
            // k/m fraction. Its expected final share is m/N (k/N if
            // the seat is not full). N uses the observed passing share.
            let total = program.plan.rows() as f64;
            let n = total * passed as f64 / visited as f64;
            let survive = (order.k().max(seen) as f64 / n).min(1.);
            let early = self.project_now(d, span, &keep, survive, total / width as f64);
            if !early { self.compact(d, i, &keep, None, &mut vec![])? }
            let mut state = strip.state.lock();
            state.0 = keep;
            if early { self.settle(d, push, fields, i, state)? }
        }
        if ranking.left.fetch_sub(1, AcqRel) == 1 {
            let seats = ranking.seats.iter().map(|seat| std::mem::take(&mut *seat.lock()));
            for (site, rows) in Best::merge(order, seats)? {
                finish(site, rows);
            }
            d.promoted();
        }
        Ok(())
    }
}

impl File {
    fn project_now(
        &self, d: &Scheduler, span: &Range<u64>, keep: &RowSet, survive: f64, visits: f64,
    ) -> bool {
        if survive == 1. { return true }
        let book = d.program.rates.load();
        let mut price = Payload::default();
        // Multiple pages can name the same dictionary. It is saved
        // only if every page that would use it drops out.
        let mut inputs = FxHashMap::default();
        for (col, c) in self.cols[..self.known.len()].iter().enumerate() {
            let (setup, each) = book.recipe(Goal::Open(c.0)).unwrap_or_default();
            for j in covering(c, span) {
                let page = &c.2[j];
                if page.get().is_some() || page.any_waiter(|_| true) { continue }
                let n = keep.intersect(&RowSet::from_range(page.rows.clone())).len();
                if n == 0 { continue }
                let miss = (1. - survive).powf(n as f64);
                price.now.cpu_ns += setup + each * n as f64;
                price.late.cpu_ns += setup * (1. - miss) + each * n as f64 * survive;
                let input = self.inputs[col][j].lock();
                let Some(input) = input.as_ref() else { continue };
                for (address, slot) in &input.args {
                    if slot.get().is_some() || slot.any_waiter(|_| true) { continue }
                    let id = Arc::as_ptr(slot);
                    let (_, unused) = inputs.entry(id).or_insert((address.span.len, 1.));
                    *unused *= miss;
                }
            }
        }
        for (len, miss) in inputs.into_values() {
            price.now.bytes += f64::from(len);
            price.late.bytes += f64::from(len) * (1. - miss);
        }
        price.early(d.io.link.estimate(), d.outstanding(), visits, keep.len(), survive)
    }
}

#[derive(Default)]
struct Payload {
    now: Remaining,
    late: Remaining,
}

impl Payload {
    fn early(&self, link: Estimate, queued: u64, visits: f64, rows: u64, survive: f64) -> bool {
        // A page needs one survivor. A deferred wave shared by the
        // winning stretches pays only one exposed wait in total.
        let share = (1. - (1. - survive).powf(rows as f64)).min(1. / visits);
        let price = |work: Remaining, queued| {
            link.cost_ns(work.bytes, share * f64::from(work.bytes > 0.), queued, work.cpu_ns)
        };
        price(self.now, queued) <= price(self.late, 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_hidden_wait_can_outweigh_wasted_transfer_and_decode() {
        let link = Estimate { latency_ns: 1000, bytes_per_s: 1_000_000_000 };
        let payload = |bytes: f64, cpu_ns: f64| Payload {
            now: Remaining { bytes, cpu_ns, ..Default::default() },
            late: Remaining { bytes: bytes / 2., cpu_ns: cpu_ns / 2., ..Default::default() },
        };
        // Two visits sharing one trip, one candidate with even odds.
        assert!(!payload(100., 0.).early(link, 0, 2., 1, 0.5));
        assert!(payload(100., 0.).early(link, 1000, 2., 1, 0.5));
        assert!(!payload(100., 1000.).early(link, 1000, 2., 1, 0.5));
        assert!(!payload(1100., 0.).early(link, 1000, 2., 1, 0.5));
    }
}
