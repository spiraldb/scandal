//! Handoff, grouped pieces and retirement of the last page user.
use super::*;
use scandal::kernel::project::Evaluated;
use vortex_array::{ArrayEq, EqMode, ExecutionCtx};

impl File {
    // Bound assembly by surviving rank. Use the last page end that
    // fits, even if the preceding pages lost all their rows.
    fn spans(&self, live: &RowSet, batch: u64) -> Vec<Range<u64>> {
        let ranks = live.ranks();
        let mut spans = Vec::with_capacity(live.len().div_ceil(batch) as usize);
        let mut at = 0;
        while at < live.len() {
            let start = ranks.select(at).unwrap();
            let end = if live.len() - at <= batch {
                live.bounds().unwrap().end
            } else {
                let limit = ranks.select(at + batch).unwrap();
                self.known
                    .iter()
                    .filter_map(|pages| {
                        let i = pages.partition_point(|p| p.rows.end <= limit);
                        Some(pages.get(i.checked_sub(1)?)?.rows.end)
                    })
                    .filter(|&end| end > start)
                    .max()
                    .unwrap_or(limit)
            };
            spans.push(start..end);
            at = ranks.before(end);
        }
        spans
    }

    pub(super) fn pieces(&self, d: &Scheduler, index: usize, live: &RowSet) -> usize {
        let n = live.len();
        // Splitting a fragmented mask repeats rank and filter work. When
        // the consumer accepts the entire selection, parallelize across
        // stretches instead. Always respect a finite host batch size.
        let fragmented = || live.bounds().is_some_and(|r| r.end - r.start != n);
        let waiting = d.scan.stock();
        let mut slots = d.workers.div_ceil(waiting + 1);
        match &d.program.query.projection.as_ref().unwrap().1 {
            Output::Project(_) => {
                if d.ordered || d.prefix {
                    slots = 1;
                }
                let batch = match d.program.batch {
                    u64::MAX if fragmented() => return 1,
                    u64::MAX => n.div_ceil(slots as u64),
                    batch => batch,
                };
                if n <= batch {
                    return 1;
                }
                let spans = self
                    .strip(index)
                    .spans
                    .get_or_init(|| self.spans(live, batch));
                slots = slots.min(spans.len());
            }
            Output::Aggregate { keys, .. } => {
                if keys.is_empty() && fragmented() {
                    return 1;
                }
                slots = slots.min(n as usize);
            }
            _ => return 1,
        }
        // Without samples share the seats among waiting units. Afterwards
        // each handoff must also shorten the uncovered critical path.
        let (rate, saved, _) = d.program.rates[&Work(Goal::Groups)].get(0).filter();
        let Some(ns) = rate else { return slots };
        let work = n as f64 * ns;
        let ready = waiting as f64 * d.cover().0 as f64 / d.workers as f64;
        let handoff = d.movement.load(Relaxed) as f64 + saved * d.host.load(Relaxed) as f64;
        (1..slots)
            .find(|&k| work / k as f64 <= ready.max(work / (k + 1) as f64) + handoff)
            .unwrap_or(slots)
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
        let extent = &self.strip(index).decision.rows;
        // Compare the rows a copy would write with those it could release.
        // Count the whole selection before cutting host batches: each batch
        // can share the same backing. Explicit positions
        // can retain pages extending beyond the decision interval.
        let discarded = (extent.end - extent.start).saturating_sub(live.len());
        let detach = self.ranked || live.len() < discarded || program.query.rows.is_some();
        let (input, out) = program.query.projection.as_ref().unwrap();
        let rows = if let Some(spans) = self.strip(index).spans.get() {
            live.intersect(&RowSet::from_range(spans[i].clone()))
        } else if count == 1 {
            live
        } else {
            let cut = |k: usize| (k as u128 * live.len() as u128 / count as u128) as u64;
            live.delivery_prefix(cut(i + 1), false)
                .difference(&live.delivery_prefix(cut(i), false))
        };
        let span = rows.bounds().unwrap();
        let mut inputs = Vec::new();
        let mut shared = smallvec::SmallVec::<[&Decoded; 2]>::new();
        let batch = input.build(rows.len() as usize, |col| {
            planning::select(&cols[col], &span, &rows, |held, page| {
                if !matches!(out, Output::Aggregate { .. }) {
                    inputs.extend_from_slice(held);
                    shared.extend(page);
                }
            })
        })?;
        // Fund the result once. No prefix may be visible if we have
        // to discard this attempt and repeat the piece.
        let op = (self.g, Goal::Reduce(index, count));
        let mut ctx = program.ctx.clone();
        let mut saved = 0;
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
                saved = rows.len();
                program.publish_extrema(acc);
            }
            Output::Aggregate { keys, requests, .. } => {
                let started = now();
                let array = d
                    .grouping
                    .partials(&batch, keys, requests, &mut seat.1, &mut ctx)?;
                let elapsed = now().saturating_sub(started);
                let Some(credit) = d.output_credit(op, &array, &inputs, park) else {
                    return Ok(false);
                };
                d.records.group(array.len(), elapsed);
                saved = rows.len().saturating_sub(array.len() as u64);
                d.enqueue(
                    self.base + span.start,
                    rows.len() as f64,
                    RowSet::empty(),
                    array,
                    credit,
                );
            }
            Output::Project(expr) => {
                let expr = program.membership.as_ref().map_or(expr, |m| &m.residual);
                let mut resume = Some(park);
                let mut values = |child: &ArrayRef, ctx: &mut ExecutionCtx| {
                    // The page owns both the evaluated values and their credit.
                    // A slice can remove a chunk wrapper around the same buffer.
                    for page in &shared {
                        let mut slot = page.lock();
                        let PageData {
                            array: source,
                            held,
                            values: cache,
                            ..
                        } = slot.as_mut().unwrap();
                        if !child.depth_first_traversal().any(|a| {
                            source
                                .depth_first_traversal()
                                .any(|b| a.array_eq(&b, EqMode::Ptr))
                        }) {
                            continue;
                        }
                        if let Some(v) = cache.iter().find(|v| v.matches(child)) {
                            inputs.extend_from_slice(held);
                            return Ok(v.clone());
                        }
                        let v = Evaluated::new(child, ctx)?;
                        if resume.is_some()
                            && let Some(paid) =
                                d.output_credit(op, v.result(), held, || resume.take().unwrap()())
                        {
                            inputs.extend_from_slice(&paid);
                            held.extend(paid);
                            cache.push(v.clone());
                        }
                        return Ok(v);
                    }
                    Evaluated::new(child, ctx)
                };
                let array = crate::recipes::apply_with(&batch, expr, &mut ctx, &mut values)?;
                // A slice shares its prepared page with the other batches.
                // Charging the whole backing to each slice would copy it repeatedly.
                let array = if detach && self.strip(index).spans.get().is_none() {
                    crate::decode::prepare::survivors(array, &mut ctx)?
                } else {
                    array
                };
                let Some(park) = resume else { return Ok(false) };
                let Some(credit) = d.output_credit(op, &array, &inputs, park) else {
                    return Ok(false);
                };
                d.enqueue(
                    self.base + span.start,
                    rows.len() as f64,
                    rows.shifted_forward(self.base)?,
                    array,
                    credit,
                );
            }
            // The last row before a limit may put out more than is left of it.
            Output::Unnest(expansion) => {
                if let Some(mut array) =
                    expansion.unnest_decoded(batch, &RowSet::from_range(0..rows.len()), &mut ctx)?
                {
                    if d.prefix
                        && self.base + self.strip(index).decision.rows.end == d.until.load(Acquire)
                    {
                        array = array.slice(0..array.len().min(d.tail.load(Acquire) as usize))?;
                    }
                    let Some(credit) = d.output_credit(op, &array, &inputs, park) else {
                        return Ok(false);
                    };
                    for start in (0..array.len()).step_by(program.batch as usize) {
                        let end = array
                            .len()
                            .min(start.saturating_add(program.batch as usize));
                        d.enqueue(
                            self.base + span.start,
                            rows.len() as f64 * (end - start) as f64 / array.len() as f64,
                            RowSet::empty(),
                            array.slice(start..end)?,
                            credit.clone(),
                        );
                    }
                    if array.len() as u64 > program.batch {
                        (d.notify)()
                    }
                }
            }
        }
        seat.2.push((
            (Goal::Groups, 0),
            rows.len(),
            saved,
            rows.len(),
            rows.len(),
            now().saturating_sub(begin),
        ));
        d.records.handoff(now().saturating_sub(begin));
        Ok(true)
    }
    pub(super) fn release_pages(&self, span: &Range<u64>, columns: Range<usize>) {
        let cols = &self.cols;
        for (col, column) in cols
            .iter()
            .enumerate()
            .take(columns.end)
            .skip(columns.start)
        {
            for j in covering(column, span) {
                if self.retained[col][j].fetch_sub(1, AcqRel) == 1 {
                    if let Some(value) = column.2[j].get() {
                        value.lock().take();
                    }
                    self.inputs[col][j].lock().take();
                }
            }
        }
    }

    // Only the last piece of this reduction can release its inputs.
    pub(super) fn retire(&self, d: &Scheduler, push: &SendWork<'_>, i: usize) -> bool {
        let Strip {
            decision: strip,
            state,
            ..
        } = self.strip(i);
        let end = if self.ranked {
            self.known.len()
        } else {
            self.cols.len()
        };
        self.release_pages(&strip.rows, 0..end);
        strip.claim.get().unwrap().deliver();
        if self.ranked {
            d.io.memory.handoff(&d.io.wake);
            d.retry();
        } else {
            let ahead = self.strip(i).ahead.lock().take();
            d.retired(self.position(i));
            // A stretch pruned without making a bet says nothing about a wider window.
            if ahead == Some(true) || !strip.decided().unwrap().is_empty() {
                d.resize_window(ahead.is_some() && state.lock().0.is_empty());
            }
        }
        if d.ordered
            && (i + 1 < self.through.load(Acquire)
                || i + 1 == self.strips.len() && self.g + 1 < d.groups.len())
        {
            self.signal(d, push, i + 1, Goal::Groups)
        }
        if self.requested(&strip.rows) {
            d.open_spans.fetch_sub(1, Relaxed);
        }
        if d.prefix && !strip.decided().unwrap().is_empty() {
            d.ranked_prefix.fetch_sub(1, Relaxed);
        }
        self.remaining.fetch_sub(1, AcqRel) == 1
    }
}
