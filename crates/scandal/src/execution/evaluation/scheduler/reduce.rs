//! Handoff, host batches and retirement of the last page user.
use super::*;
use scandal_vortex_kernels::project::Evaluated;
use vortex_array::arrays::{Dict, dict::DictArraySlotsExt};
use vortex_array::{ArrayEq, EqMode, ExecutionCtx};

impl File {
    // Express the cost of repeating a domain in equivalent code slots.
    // A cut only repeats the domain of the page it crosses, so weight each
    // page by its share of the surviving rows.
    pub(super) fn repeated_slots(&self, live: &RowSet) -> f64 {
        let span = live.bounds().unwrap();
        let ranks = live.ranks();
        let mut slots = 0.;
        for (col, pages) in self.known.iter().enumerate() {
            for j in self.live_pages(col, &span, live) {
                let page = &pages[j];
                let Some(slot) = page.get() else { continue };
                let guard = slot.lock();
                let Some(dict) = guard.as_ref().and_then(|p| p.array.as_opt::<Dict>()) else {
                    continue;
                };
                let rows = ranks.before(page.rows.end) - ranks.before(page.rows.start);
                if dict.values().len() as u64 <= rows {
                    let width = dict.codes().dtype().element_size().unwrap_or(1);
                    slots += dict.values().nbytes() as f64 / width as f64 * rows as f64;
                }
            }
        }
        slots / live.len() as f64
    }

    // Align to a page end only when the tail still fits the remaining batches.
    pub(super) fn spans(&self, live: &RowSet, batch: u64) -> Vec<Range<u64>> {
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
                    .filter(|&end| {
                        (live.len() - ranks.before(end)).div_ceil(batch)
                            < (live.len() - at).div_ceil(batch)
                    })
                    .unwrap_or(limit)
            };
            spans.push(start..end);
            at = ranks.before(end);
        }
        spans
    }

    pub(super) fn reduce(
        &self,
        d: &Scheduler,
        seat: &mut Seat,
        now: &dyn Fn() -> u64,
        index: usize,
        (i, lanes): (usize, usize),
        park: impl FnOnce() -> Resume,
    ) -> VortexResult<bool> {
        let (program, cols, begin) = (&d.program, &self.cols, now());
        let Projection {
            rows: live,
            spans,
            pending,
        } = self.strip(index).projection.get().unwrap();
        let extent = &self.strip(index).decision.rows;
        // Compare the rows a copy would write with those it could release.
        // Count the whole selection before cutting host batches: each batch
        // can share the same backing. Explicit positions
        // can retain pages extending beyond the decision interval.
        let discarded = (extent.end - extent.start).saturating_sub(live.len());
        let detach = self.ranked || live.len() < discarded || program.query.rows.is_some();
        let input = &program.query.input;
        let frozen = self.strip(index).frozen(&program.query, i);
        let out = frozen.output()?;
        let rows = if spans.is_empty() {
            live.clone()
        } else {
            live.intersect(&RowSet::from_range(spans[i].clone()))
        };
        let span = rows.bounds().unwrap();
        let mut inputs = Vec::new();
        let mut shared = smallvec::SmallVec::<[&Decoded; 2]>::new();
        let mut histogram = None;
        let batch = input.build(rows.len() as usize, |col| {
            let keep =
                |held: &[Backing],
                 page,
                 counts: Option<&scandal_vortex_kernels::histogram::Counts>| {
                    histogram = counts.cloned();
                    if !matches!(out, Output::Aggregate { keys, .. } if keys.is_empty()) {
                        inputs.extend_from_slice(held);
                        shared.extend(page);
                    }
                };
            planning::select(&cols[col], &span, &rows, keep)
        })?;
        // Fund the result once. No prefix may be visible if we have
        // to discard this attempt and repeat the piece.
        let op = (self.g, Goal::Reduce(index, lanes));
        let mut ctx = program.ctx.clone();
        let mut assembled = rows.len();
        let mut emitted = 0;
        let mut resume = Some(park);
        let mut values = |child: &ArrayRef, ctx: &mut ExecutionCtx| {
            // A live projection can have a different bound on every batch.
            // Keep only reusable expressions in the page and dictionary caches.
            if program.query.live() {
                return Evaluated::new(child, ctx).map_err(Some);
            }
            for &page in &shared {
                let mut slot = page.lock();
                let source = slot.as_mut().unwrap();
                let fund = |array: &ArrayRef, held: &[Backing]| {
                    d.output_credit(op, array, held, || resume.take().unwrap()())
                };
                if let Some(dictionary) = &source.dictionary
                    && let Some(dict) = source.array.as_opt::<Dict>()
                    && child
                        .depth_first_traversal()
                        .any(|a| a.array_eq(dict.values(), EqMode::Ptr))
                {
                    let dictionary = dictionary.clone();
                    drop(slot);
                    return dictionary
                        .projected
                        .lock()
                        .project(child, ctx, &mut inputs, fund);
                }
                // Run ends, list views and opaque encodings share only
                // within the page. A slice may strip a chunk wrapper.
                if !child.depth_first_traversal().any(|a| {
                    source
                        .array
                        .depth_first_traversal()
                        .any(|b| a.array_eq(&b, EqMode::Ptr))
                }) {
                    continue;
                }
                return source.projected.get_or_insert_with(Box::default).project(
                    child,
                    ctx,
                    &mut inputs,
                    fund,
                );
            }
            Evaluated::new(child, ctx).map_err(Some)
        };
        match out {
            Output::Aggregate { keys, requests, .. } if keys.is_empty() => {
                let mut accumulate = |acc: &mut AccumulatorSet| -> VortexResult<()> {
                    if let Some((_, filter)) = self.strip(index).bins.get() {
                        debug_assert!(spans.is_empty());
                        assembled = filter.rows;
                        acc.add_row_count(filter.rows)?;
                    } else {
                        acc.accumulate_batch(requests, &batch, &mut ctx)?;
                    }
                    program.publish_extrema(acc);
                    Ok(())
                };
                if let Some(serial) = &d.serial {
                    accumulate(&mut serial.lock())?;
                } else {
                    // Reserve the batch when it first has rows. At the end a zero
                    // sequence then proves that even undrained seats are empty.
                    let (_, acc) = match &mut seat.0 {
                        Some(state) => state,
                        slot => slot.insert((
                            d.sequence.fetch_add(1, Relaxed),
                            AccumulatorSet::try_new(requests)?,
                        )),
                    };
                    accumulate(acc)?;
                }
            }
            Output::Aggregate { keys, requests, .. } => {
                let started = now();
                let bins = self.strip(index).bins.get();
                #[cfg(test)]
                if bins.is_some() && super::tests::DROP_HISTOGRAM.take() {
                    histogram = None;
                }
                let (array, unique) = if let Some(counts) = histogram
                    && let Some(partial) = scandal_vortex_kernels::group_by::count_partial(
                        &batch,
                        &keys[0],
                        requests,
                        &counts,
                        bins.map(|(_, filter)| filter),
                        &mut ctx,
                    )? {
                    (partial, false)
                } else {
                    // If evaluating the key changed its encoding, the batch
                    // still contains the original rows. Apply the exact test.
                    let selected;
                    let batch = if let Some((id, _)) = bins {
                        let test = program.query.conditions.get(*id);
                        let mask = test.filter(&batch, &mut ctx)?;
                        Event::values_tested.add(batch.len() as u64);
                        selected = batch.filter(mask)?;
                        &selected
                    } else {
                        &batch
                    };
                    match d.grouping.partials_with(
                        batch,
                        keys,
                        (requests, program.plan.rows()),
                        &mut seat.1,
                        &mut ctx,
                        &mut values,
                    ) {
                        Ok(array) => (array, seat.1.unique_integers()),
                        Err(None) => return Ok(false),
                        Err(Some(error)) => return Err(error),
                    }
                };
                let park = resume.unwrap();
                let elapsed = now().saturating_sub(started);
                let grouped = array.len();
                let array = match &program.query.groups {
                    Some(groups) => groups.prune(array, &mut ctx)?,
                    None => array,
                };
                // Each span owns all survivors between its first and last
                // positions. Other spans, including those on this same
                // worker, can still contribute to the same key.
                let array = if let Some(having) = &program.having {
                    let covered = if spans.is_empty() { extent } else { &spans[i] };
                    having.prune(
                        array,
                        unique,
                        self.base + covered.start..self.base + covered.end,
                        &mut ctx,
                    )?
                } else {
                    array
                };
                // A tighter cutoff can remove the whole morsel after grouping.
                // Account for the work without reserving an output sequence.
                if !array.is_empty() {
                    let Some(credit) = d.output_credit(op, &array, &inputs, park) else {
                        return Ok(false);
                    };
                    emitted = array.len() as u64;
                    d.enqueue(
                        Batch::new(self.base + span.start, RowSet::empty(), array),
                        credit,
                    );
                }
                if let Some((_, filter)) = bins {
                    assembled = filter.rows;
                }
                d.grouping.observe_morsel(assembled, grouped as u64);
                d.records.group(grouped, elapsed);
            }
            Output::Project(expr) => {
                let expr = program.membership.as_ref().map_or(expr, |m| &m.residual);
                let mut batch = self.positioned(&rows, batch)?;
                let array = match batch.apply_with(expr, &mut ctx, &mut values) {
                    Ok(array) => array,
                    Err(None) => return Ok(false),
                    Err(Some(error)) => return Err(error),
                };
                let park = resume.unwrap();
                // A slice shares its prepared page with the other batches.
                // Charging the whole backing to each slice would copy it repeatedly.
                let array = if detach && spans.is_empty() {
                    crate::decode::prepare::survivors(array, &mut ctx)?
                } else {
                    array
                };
                let Some(credit) = d.output_credit(op, &array, &inputs, park) else {
                    return Ok(false);
                };
                emitted = array.len() as u64;
                batch.array = array;
                if d.ordered {
                    pending.lock().push((batch, credit));
                } else {
                    d.enqueue(batch, credit);
                }
            }
            // The last row before a limit may put out more than is left of it.
            Output::Unnest(expansion) => {
                if let Some(output) = expansion.project(self.positioned(&rows, batch)?, &mut ctx)? {
                    let mut len = output.array.len();
                    if d.prefix
                        && self.base + self.strip(index).decision.rows.end == d.until.load(Acquire)
                    {
                        len = len.min(d.tail.load(Acquire) as usize);
                    }
                    let Some(credit) = d.output_credit(op, &output.array, &inputs, resume.unwrap())
                    else {
                        return Ok(false);
                    };
                    emitted = len as u64;
                    let lanes = if emitted / program.batch >= d.workers as u64 || d.workers == 1 {
                        1
                    } else {
                        d.shares(d.workers, Remaining::Delivery)(emitted)
                    };
                    let batch = d.batch(emitted, lanes) as usize;
                    for start in (0..len).step_by(batch) {
                        let end = len.min(start.saturating_add(batch));
                        d.enqueue(output.expanded_slice(start..end)?, credit.clone());
                    }
                    if len > batch {
                        (d.notify)()
                    }
                }
            }
        }
        let elapsed = now().saturating_sub(begin);
        program.rates[&Work(Goal::Groups)].assembled(assembled, emitted, elapsed);
        d.records.handoff(elapsed);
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
                if self.inputs[col][j].retained.fetch_sub(1, AcqRel) == 1 {
                    if let Some(value) = column.2[j].get() {
                        value.lock().take();
                    }
                    self.inputs[col][j].lock().input.take();
                }
            }
        }
    }

    // Release inputs after the last host batch.
    pub(super) fn retire(&self, d: &Scheduler, push: &SendWork<'_>, i: usize) {
        let strip = &self.strip(i).decision;
        if d.program.query.live() {
            *self.strip(i).reading.lock() = Vec::new();
        }
        let end = if self.ranked {
            self.known.len()
        } else {
            self.cols.len()
        };
        self.release_pages(&strip.rows, 0..end);
        strip.claim.get().unwrap().deliver();
        // Expose the funded prefix before promoting another borrower.
        if d.ordered_projection() {
            self.publish(d, i);
        }
        if self.ranked {
            d.retry();
        } else {
            d.retired(self.position(i));
        }
        if self.requested(&strip.rows) {
            d.open_spans.fetch_sub(1, Relaxed);
        }
        if d.prefix && !strip.decided().unwrap().is_empty() {
            d.ranked_prefix.fetch_sub(1, Relaxed);
        }
        if !d.ordered_projection() {
            if d.ordered && self.has_next(d, i) {
                self.signal(d, push, i + 1, Goal::Groups)
            }
            self.delivered(d);
        }
    }

    fn has_next(&self, d: &Scheduler, i: usize) -> bool {
        i + 1 < self.through.load(Acquire)
            || i + 1 == self.strips.len() && self.g + 1 < d.groups.len()
    }

    fn delivered(&self, d: &Scheduler) {
        if self.remaining.fetch_sub(1, AcqRel) == 1 {
            d.active[self.g].store(None);
        }
    }

    // A completed strip owns only funded batches. Close a contiguous run
    // in one turn, including strips with no survivors. Never expose a gap
    // to a host which may have a bounded number of outstanding batches.
    fn publish(&self, d: &Scheduler, i: usize) {
        let mut ready = self.join(d, i, Goal::Groups);
        while let Some((g, j)) = ready {
            let file = d.active[g].load_full().unwrap();
            if let Some(projection) = file.strip(j).projection.get() {
                let mut outputs = std::mem::take(&mut *projection.pending.lock());
                outputs.sort_unstable_by_key(|(b, ..)| b.start);
                for (batch, credit) in outputs {
                    d.enqueue(batch, credit);
                }
            }
            file.delivered(d);
            ready = if file.has_next(d, j) {
                file.join(d, j + 1, Goal::Groups)
            } else {
                None
            };
        }
    }
}
