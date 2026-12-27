//! Handoff, grouped pieces and retirement of the last page user.
use super::*;
use scandal::kernel::project::Evaluated;
use vortex_array::{ArrayEq, EqMode, ExecutionCtx};
use vortex_array::{
    arrays::{ExtensionArray, PrimitiveArray, extension::ExtensionArrayExt},
    dtype::NativePType,
    match_each_native_ptype,
};
use vortex_mask::Mask;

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
        let waiting = d.scan.stock();
        let mut slots = d.workers.div_ceil(waiting + 1);
        match &d.program.query.projection.as_ref().unwrap().1 {
            Output::Project(_) if d.program.fetch.is_none() => {
                if d.ordered || d.prefix {
                    slots = 1;
                }
                let batch = match d.program.batch {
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
                // A scalar accumulator can consume the selected rows directly.
                // Splitting a fragmented selection rebuilds overlapping prefixes
                // of the same mask for each piece. Leave parallelism to strips.
                if keys.is_empty() && live.bounds().is_some_and(|r| r.end - r.start != n) {
                    return 1;
                }
                slots = slots.min(n as usize);
            }
            _ => return 1,
        }
        // Without samples share the seats among waiting units. Afterwards
        // each handoff must also shorten the uncovered critical path.
        let (rate, saved, _) = d.program.rates.load().filter(Goal::Groups, 0);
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
        // can share the same backing. Explicit positions and ranked prefixes
        // can retain pages extending beyond the decision interval.
        let discarded = (extent.end - extent.start).saturating_sub(live.len());
        let detach = live.len() < discarded
            || program.query.rows.is_some()
            || program.fetch.is_some();
        let (input, out) = program.query.projection.as_ref().unwrap();
        let rows = if let Some(first) = program.fetch {
            // A heap can be empty or loose. Grow what it gets by what it
            // had, a share for each seat. The rest waits for its answer.
            let had = program.rates.load().rows(Goal::Emit(0));
            self.best(
                program,
                &live,
                first.max(had.div_ceil(d.workers as u64)).min(program.batch),
            )?
        } else if let Some(spans) = self.strip(index).spans.get() {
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
                let array = eval_grouped_partials(&batch, keys, requests, &mut seat.1, &mut ctx)?;
                let elapsed = now().saturating_sub(started);
                let Some(credit) = d.output_credit(op, &array, &inputs, park) else {
                    return Ok(false);
                };
                d.records.group(array.len(), elapsed);
                saved = rows.len().saturating_sub(array.len() as u64);
                d.enqueue(self.base + span.start, RowSet::empty(), array, credit);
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
                let array = if detach {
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
        seat.2.push((
            Goal::Groups,
            rows.len(),
            saved,
            rows.len(),
            now().saturating_sub(begin),
        ));
        if program.fetch.is_some() {
            let mut state = self.strip(index).state.lock();
            state.0 = state.0.difference(&rows);
            *self.strip(index).ahead.lock() = None;
            seat.2.push((Goal::Emit(0), rows.len(), 0, rows.len(), 0));
        }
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
