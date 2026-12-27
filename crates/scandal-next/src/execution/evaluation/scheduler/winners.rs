//! Ranking owns the last condition. Only positions still competing hold
//! their stretch open. Settlement and projection use the ordinary path.
use super::*;
use crate::execution::topn::{Best, Site};

pub(in crate::execution::evaluation::scheduler) struct Ranking {
    pub(in crate::execution::evaluation::scheduler) left: AtomicUsize,
    seats: Vec<Mutex<Best>>,
}

impl Ranking {
    pub(in crate::execution::evaluation::scheduler) fn new(files: usize, workers: usize) -> Self {
        Self {
            left: AtomicUsize::new(files),
            seats: (0..workers).map(|_| Mutex::default()).collect(),
        }
    }
}

impl File {
    pub(super) fn compete(
        &self, d: &Scheduler, push: &SendWork<'_>, _fields: &mut Fields, i: usize, seat: &mut Seat,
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
        let mut keep = RowSet::empty();
        if order.k() > 0 && !live.is_empty() {
            let input = &program.query.conditions.iter().last().unwrap().input;
            let batch = input.build(live.len() as usize, |col| {
                selected(&self.cols[col], &strip.decision.rows, &live)
            })?;
            // Only this seat can touch its set until the last rank turn.
            keep = ranking.seats[seat.3].lock().enter(
                order, (self.g, i), &live, &batch, &mut program.ctx.clone(),
                |site| finish(site, RowSet::empty()),
            )?;
        }
        program.publish_samples(&mut seat.2);
        d.retired(self.position(i));
        if keep.is_empty() {
            finish((self.g, i), keep);
        } else {
            self.compact(d, i, &keep, None, &mut vec![])?;
            strip.state.lock().0 = keep;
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
