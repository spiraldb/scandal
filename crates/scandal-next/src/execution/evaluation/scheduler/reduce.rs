//! Handoff, grouped pieces and retirement of the last page user.
use super::*;
use vortex_array::{
    arrays::{ExtensionArray, PrimitiveArray, extension::ExtensionArrayExt},
    dtype::NativePType,
    match_each_native_ptype,
};
use vortex_mask::Mask;

impl File {
    // Keep the test stretch and its page owners. A wide projection may
    // still have several independently decodable inputs. One column's
    // boundaries suffice. Taking their union can make tiny fragments.
    fn output_pages(&self, rows: &Range<u64>) -> &[Page] {
        self.known
            .iter()
            .map(|pages| {
                let first = pages.partition_point(|p| p.rows.end <= rows.start);
                let end = pages.partition_point(|p| p.rows.start < rows.end);
                &pages[first..end]
            })
            .max_by_key(|pages| pages.len())
            .unwrap_or_default()
    }

    pub(super) fn pieces(&self, d: &Scheduler, index: usize, live: &RowSet) -> u64 {
        let n = live.len();
        match d.program.query.projection.as_ref().map(|(_, out)| out) {
            Some(Output::Aggregate { keys, .. }) if !keys.is_empty() => {
                // 10. Each extra partial buys a shorter critical path, but also one more
                // handoff. The first wave measures both with one piece per seat.
                let seats = (d.workers as u64).min(n).max(1);
                let (rate, saved, _) = d.program.rates.load().filter(Goal::Groups, 0);
                let ready = d.scan.stock() as f64 * d.cover().0 as f64 / d.workers as f64;
                let Some(ns) = rate else {
                    return seats;
                };
                let work = n as f64 * ns;
                // Splitting a singleton stream adds a turn, but no
                // host merges. Charge the host only for lost reduction.
                let handoff = d.movement.load(Relaxed) as f64 + saved * d.host.load(Relaxed) as f64;
                (2..=seats)
                    .find(|&k| {
                        let left = work / (k - 1) as f64;
                        left <= ready.max(work / k as f64) + handoff
                    })
                    .map_or(seats, |k| k - 1)
            }
            // Split the tail before assembly. Slicing the assembled result can
            // make every consumer open every child of the same chunked array.
            Some(Output::Project(_))
                if d.workers > 1
                    && !d.ordered
                    && !d.prefix
                    && !d.heap()
                    && n > d.program.batch
                    && d.scan.stock() < d.workers =>
            {
                self.output_pages(&self.strips[index].0)
                    .len()
                    .clamp(1, d.workers) as u64
            }
            _ => 1,
        }
    }
    pub(super) fn reduce(
        &self,
        d: &Scheduler,
        seat: &mut Seat,
        now: &dyn Fn() -> u64,
        index: usize,
        (i, count): (usize, usize),
        park: impl FnOnce() -> Resume,
    ) -> VortexResult<bool> {
        let (program, cols, begin) = (&d.program, &self.cols, now());
        let live = self.strip(index).state.lock().0.clone();
        if !live.is_empty() {
            let (input, out) = program.query.projection.as_ref().unwrap();
            let rows = if let Some(first) = program.fetch {
                // A heap can be empty or loose. Grow what it gets by what it
                // had, a share for each seat. The rest waits for its answer.
                let had = program.rates.load().rows(Goal::Emit(0));
                self.best(program, &live, first.max(had.div_ceil(d.workers as u64)))?
            } else if count == 1 {
                live
            } else if matches!(out, Output::Project(_)) {
                let pages = self.output_pages(&self.strips[index].0);
                let cut = |k: usize| k * pages.len() / count;
                let span = pages[cut(i)].rows.start..pages[cut(i + 1) - 1].rows.end;
                let part = live.intersect(&RowSet::from_range(span));
                if part.is_empty() {
                    return Ok(true);
                }
                part
            } else {
                let cut = |k: usize| (k as u128 * live.len() as u128 / count as u128) as u64;
                live.delivery_prefix(cut(i + 1), false)
                    .difference(&live.delivery_prefix(cut(i), false))
            };
            let span = rows.bounds().unwrap();
            let mut inputs = Vec::new();
            let batch = input.build(rows.len() as usize, |col| {
                planning::select(&cols[col], &span, &rows, |held| {
                    if !matches!(out, Output::Aggregate { .. }) {
                        inputs.extend_from_slice(held);
                    }
                })
            })?;
            // Fund the result once. No prefix may be visible if we have
            // to discard this attempt and repeat the piece.
            let op = (self.g, Goal::Reduce(index, count));
            let fund = |array: &ArrayRef| d.output_credit(op, array, &inputs, park);
            let mut ctx = program.ctx.clone();
            match out {
                Output::Aggregate { keys, requests, .. } if keys.is_empty() => {
                    // Reserve the batch when it first has rows. At the end a zero
                    // sequence then proves that even undrained seats are empty.
                    let (_, acc) = match &mut seat.0 {
                        Some(state) => state,
                        slot => slot.insert((
                            d.sequence.fetch_add(1, Relaxed),
                            AccumulatorSet::try_new(requests)?,
                        )),
                    };
                    acc.accumulate_batch(&batch, &mut ctx)?;
                    program.publish_extrema(acc);
                }
                Output::Aggregate { keys, requests, .. } => {
                    let started = now();
                    let array =
                        eval_grouped_partials(&batch, keys, requests, &mut seat.1, &mut ctx)?;
                    let elapsed = now().saturating_sub(started);
                    let Some(credit) = fund(&array) else {
                        return Ok(false);
                    };
                    d.records.group(array.len(), elapsed);
                    let saved = rows.len().saturating_sub(array.len() as u64);
                    seat.2.push((Goal::Groups, rows.len(), saved, rows.len(), elapsed));
                    d.enqueue(self.base + span.start, RowSet::empty(), array, credit);
                }
                Output::Project(expr) => {
                    let expr = program.membership.as_ref().map_or(expr, |m| &m.residual);
                    let array = crate::recipes::apply(&batch, expr, &mut ctx)?;
                    let Some(mut credit) = fund(&array) else {
                        return Ok(false);
                    };
                    let rows = rows.shifted_forward(self.base)?;
                    for start in (0..array.len()).step_by(program.batch as usize) {
                        let end = start
                            .saturating_add(program.batch as usize)
                            .min(array.len());
                        let slice = if end - start == array.len() {
                            array.clone()
                        } else {
                            array.slice(start..end)?
                        };
                        let positions = rows
                            .delivery_prefix(end as u64, false)
                            .difference(&rows.delivery_prefix(start as u64, false));
                        let at = positions.bounds().unwrap().start;
                        let backing = if end == array.len() {
                            std::mem::take(&mut credit)
                        } else {
                            credit.clone()
                        };
                        d.enqueue(at, positions, slice, backing);
                    }
                    if array.len() as u64 > program.batch {
                        (d.notify)()
                    }
                }
                // The last row before a limit may put out more than is left of it.
                Output::Unnest(expansion) => {
                    if let Some(mut array) = expansion.unnest_decoded(
                        batch,
                        &RowSet::from_range(0..rows.len()),
                        &mut ctx,
                    )? {
                        if d.prefix
                            && self.base + self.strip(index).decision.rows.end
                                == d.until.load(Acquire)
                        {
                            array =
                                array.slice(0..array.len().min(d.tail.load(Acquire) as usize))?;
                        }
                        let Some(credit) = fund(&array) else {
                            return Ok(false);
                        };
                        for start in (0..array.len()).step_by(program.batch as usize) {
                            d.enqueue(
                                self.base + span.start,
                                RowSet::empty(),
                                array.slice(
                                    start
                                        ..array
                                            .len()
                                            .min(start.saturating_add(program.batch as usize)),
                                )?,
                                credit.clone(),
                            );
                        }
                        if array.len() as u64 > program.batch {
                            (d.notify)()
                        }
                    }
                }
            }
            if program.fetch.is_some() {
                let mut state = self.strip(index).state.lock();
                state.0 = state.0.difference(&rows);
                *self.strip(index).ahead.lock() = None;
                seat.2.push((Goal::Emit(0), rows.len(), 0, rows.len(), 0));
            }
        }
        program.publish_samples(&mut seat.2);
        d.records.handoff(now().saturating_sub(begin));
        Ok(true)
    }
    /// The rows with the best keys give a heap the tightest bound. The host owns the order, so
    /// this one only chooses who goes first: rows it misjudges stay behind with the others.
    fn best(&self, program: &Program, live: &RowSet, count: u64) -> VortexResult<RowSet> {
        let (path, descending) = program.order.as_ref().unwrap();
        let col = program.query.columns[..self.known.len()]
            .iter()
            .position(|c| c.path == *path);
        if let Some(col) = col
            && live.len() > count
        {
            let mut ctx = program.ctx.clone();
            let mut keys = selected(&self.cols[col], &live.bounds().unwrap(), live)?;
            if keys.dtype().is_extension() {
                keys = keys
                    .execute::<ExtensionArray>(&mut ctx)?
                    .storage_array()
                    .clone()
            }
            if keys.dtype().is_primitive() {
                let keys = keys.execute::<PrimitiveArray>(&mut ctx)?;
                let valid = keys.validity()?.execute_mask(keys.len(), &mut ctx)?;
                let picked = match_each_native_ptype!(keys.ptype(), |T| {
                    let keys = keys.as_slice::<T>();
                    let mut at: Vec<_> = (0..keys.len()).filter(|&i| valid.value(i)).collect();
                    if at.len() > count as usize {
                        at.select_nth_unstable_by(count as usize - 1, |&a, &b| {
                            let order = keys[a].total_compare(keys[b]);
                            if *descending { order.reverse() } else { order }
                        });
                        at.truncate(count as usize);
                    }
                    at.sort_unstable();
                    at
                });
                if !picked.is_empty() {
                    return live
                        .try_intersect_by_rank(&Mask::from_indices(live.len() as usize, picked));
                }
            }
        }
        Ok(live.delivery_prefix(count, false))
    }
    // Only the last prefix of this reduction can release its inputs.
    pub(super) fn retire(&self, d: &Scheduler, push: &SendWork<'_>, i: usize) -> bool {
        let Strip {
            decision: strip,
            state,
            ..
        } = self.strip(i);
        if d.program.fetch.is_some() && !state.lock().0.is_empty() {
            self.send(push, Goal::Groups, i..i + 1);
            return false;
        }
        let cols = &self.cols;
        for (col, column) in cols.iter().enumerate() {
            for j in covering(column, &strip.rows) {
                if self.retained[col][j].fetch_sub(1, AcqRel) == 1 {
                    if let Some(value) = column.2[j].get() {
                        value.lock().take();
                    }
                    self.inputs[col][j].lock().take();
                }
            }
        }
        let ahead = self.strip(i).ahead.lock().take();
        strip.claim.get().unwrap().deliver();
        d.retired(self.position(i));
        // A stretch pruned without making a bet says nothing about a wider window.
        if ahead == Some(true) || !strip.decided().unwrap().is_empty() {
            d.resize_window(ahead.is_some() && state.lock().0.is_empty());
        }
        if d.ordered
            && (i + 1 < self.through.load(Acquire)
                || i + 1 == self.strips.len() && self.g + 1 < d.groups.len())
        {
            self.signal(d, push, i + 1, Goal::Groups)
        }
        // Even an empty reduction can let the next stretch enter the window.
        if !d.front.is_empty() {
            d.scan.nudge()
        }
        self.remaining.fetch_sub(1, AcqRel) == 1
    }
}
