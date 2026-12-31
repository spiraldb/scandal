//! Ranking is the last condition. Only final winners settle the projection.
//! Once every stretch has asked for keys, passive reads may use an idle link.
use super::*;
use crate::execution::topn::{Best, Site};

pub(in crate::execution::evaluation::scheduler) struct Ranking {
    pub(super) requesting: AtomicUsize,
    pub(super) left: AtomicUsize,
    seats: Vec<Mutex<Best>>,
    offered: AtomicBool,
    pending: AtomicBool,
}

impl Ranking {
    pub(in crate::execution::evaluation::scheduler) fn new(files: usize, workers: usize) -> Self {
        Self {
            requesting: AtomicUsize::new(files),
            left: AtomicUsize::new(files),
            seats: (0..workers).map(|_| Mutex::default()).collect(),
            offered: AtomicBool::new(false),
            pending: AtomicBool::new(false),
        }
    }

    // Withdraw unpulled hints when the snapshot changes. A required
    // subscriber sharing the same slot always keeps its read.
    fn withdraw(&self, d: &Scheduler) {
        if self.pending.swap(false, AcqRel) {
            d.io.retain(|| {}, |s, flying| s.prune(u64::MAX, flying, &mut vec![]));
        }
    }

    pub(in crate::execution::evaluation::scheduler) fn overlap(
        &self,
        d: &Scheduler,
    ) -> VortexResult<()> {
        if self.requesting.load(Acquire) != 0
            || d.io.count.load(Acquire) != 0
            || d.io.link.flying() == 0
            || d.demand() == 0
            || d.io.memory.available() == 0
        {
            return Ok(());
        }
        let left = self.left.load(Acquire);
        if left == 0 || self.offered.swap(true, AcqRel) {
            return Ok(());
        }
        let order = d.program.query.top.as_ref().unwrap();
        let winners = Best::merge(order, self.seats.iter().map(|seat| seat.lock().clone()))?;
        let mut wants = vec![];
        for ((g, i), rows) in winners {
            if rows.is_empty() {
                continue;
            }
            let Some(file) = d.active[g].load_full() else {
                continue;
            };
            for (col, c) in file.cols[..file.known.len()].iter().enumerate() {
                for j in covering(c, &file.strips[i].0) {
                    if !rows.overlaps_range(c.2[j].rows.clone()) {
                        continue;
                    }
                    let slot = &file.inputs[col][j];
                    if d.program.winner_only(col) && slot.lock().input.is_none() {
                        // A provisional winner never makes a layout error mandatory.
                        let Ok(input) = file.page_input(col, j, Some(&rows)) else {
                            continue;
                        };
                        let mut guard = slot.lock();
                        if self.left.load(Acquire) == 0 {
                            continue;
                        }
                        guard.input.get_or_insert(input);
                    }
                    let guard = slot.lock();
                    // A refinement still needs the final rows to choose its inputs.
                    if let Some(input) = guard.input.as_ref().filter(|p| p.finer.is_none()) {
                        for arg in &input.args {
                            arg.1
                                .require(Resume::hint(u64::MAX), &mut wants, arg, Resume::landed);
                        }
                    }
                }
            }
        }
        if !wants.is_empty() {
            d.offer(wants);
            self.pending.store(true, Release);
            if self.left.load(Acquire) != left {
                self.withdraw(d);
            }
        }
        Ok(())
    }
}

impl File {
    pub(super) fn compete(
        &self,
        d: &Scheduler,
        push: &SendWork<'_>,
        i: usize,
        seat: &mut Seat,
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
        let mut keep = RowSet::empty();
        if !live.is_empty() {
            let input = &program.query.conditions.iter().last().unwrap().input;
            let batch = input.build(live.len() as usize, |col| {
                selected(&self.cols[col], span, &live, &program.ctx)
            })?;
            keep = ranking.seats[seat.3].lock().enter(
                order,
                (self.g, i),
                &live,
                &batch,
                &mut program.ctx.clone(),
                |site| finish(site, RowSet::empty()),
            )?;
            // Amortize the shared selection over a round of local selections.
            let n = ranking.seats.len();
            if n > 1
                && !keep.is_empty()
                && order.k() <= (span.end - span.start) / n as u64
                && ranking.left.load(Relaxed) % n == seat.3
            {
                Best::tighten(order, &ranking.seats, &mut program.ctx.clone())?;
            }
        }
        program.publish_samples(&mut seat.2);
        self.release_pages(span, self.known.len()..self.cols.len());
        // Charge the read window when the key bet settles. Waiting for
        // output would withhold feedback until all reads had finished.
        let ahead = strip.ahead.lock().take();
        if ahead == Some(true) || !keep.is_empty() {
            d.resize_window(ahead == Some(true));
        }
        d.retired(self.position(i));
        if keep.is_empty() {
            finish((self.g, i), keep);
        } else {
            self.compact(d, i, &keep, None, &mut vec![])?;
            strip.state.lock().0 = keep;
        }
        let last = ranking.left.fetch_sub(1, AcqRel) == 1;
        ranking.withdraw(d);
        if last {
            let seats = ranking
                .seats
                .iter()
                .map(|seat| std::mem::take(&mut *seat.lock()));
            for (site, rows) in Best::merge(order, seats)? {
                finish(site, rows);
            }
            d.promoted();
        }
        Ok(())
    }
}
