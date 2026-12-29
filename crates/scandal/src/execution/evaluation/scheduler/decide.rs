//! A prefix joins decisions in order. Each settled page then waits
//! only for its inputs. Ordered output has its own independent join.
use super::*;

impl File {
    pub(super) fn send(&self, push: &SendWork<'_>, op: Goal, r: Range<usize>) {
        push(((self.g, op), None), r)
    }
    pub(super) fn signal(&self, d: &Scheduler, push: &SendWork<'_>, i: usize, op: Goal) {
        if op == Goal::Groups && (!d.ordered || d.ordered_projection()) {
            self.send(push, op, i..i + 1);
        } else if let Some((file, index)) = self.join(d, i, op) {
            push(((file, op), None), index..index + 1)
        }
    }

    // Join local readiness with the preceding strip. A file boundary
    // exists even before the next file has a layout.
    pub(super) fn join(&self, d: &Scheduler, i: usize, op: Goal) -> Option<(usize, usize)> {
        let bit = if op == Goal::Rank { 1 } else { 2 };
        let (file, index) = if i == self.strips.len() {
            (self.g + 1, 0)
        } else {
            (self.g, i)
        };
        let gate = if index == 0 {
            &d.boundaries[file]
        } else {
            &self.strip(index).gate
        };
        (file == 0 && index == 0 || gate.fetch_or(bit, AcqRel) & bit != 0).then_some((file, index))
    }
    pub(super) fn resume(&self, push: &SendWork<'_>, (id, i, ticket): User, col: usize) {
        if id.is_none() || self.strip(i).missing.fetch_sub(1, AcqRel) == 1 {
            push(((self.g, id.unwrap_or(Goal::Emit(col))), ticket), i..i + 1)
        }
    }
    pub(super) fn choose(
        &self,
        d: &Scheduler,
        push: &SendWork<'_>,
        fields: &mut Fields,
        ranked: bool,
        i: usize,
        hits: Option<RowSet>,
    ) -> VortexResult<()> {
        let program = &d.program;
        let Strip {
            decision: strip,
            state,
            ..
        } = self.strip(i);
        let mut state = state.lock();
        if strip.decided().is_some() {
            return Ok(());
        }
        if let Some(hits) = hits {
            state.0 = state.0.intersect(&hits);
        }
        while !state.0.is_empty() && !state.1.is_empty() {
            let Some((best, ticket)) = self.pick(d, i, &mut state, Some(fields)) else {
                return Ok(());
            };
            if state.1.is_empty() {
                break;
            }
            let id = state.1[best];
            if !state.2[id.0 as usize].entries {
                self.dictionary(d, i, id, &mut state.0, None)?;
            }
            if self.g == 0 && i == 0 {
                d.records.order[state.1.len() - 1].store(id.0 as usize + 1, Relaxed);
            }
            state.1.remove(best);
            let test = program.query.conditions.get(id);
            // Ranking is itself the last exact key test. Buying the keys
            // twice also conceals the last round of reads from overlap.
            if d.top.is_some()
                && test.is_advice()
                && (state.1.is_empty()
                    || id == program.query.conditions.iter().last().unwrap().id())
            {
                continue;
            }
            let needed = state
                .0
                .difference(&self.proofs.load().as_ref().unwrap().1[id.0 as usize].1);
            drop(state);
            return self.require(
                d,
                push,
                fields,
                (Goal::Test(id), i, ticket),
                &test.input.columns,
                &needed,
            );
        }
        // A measure narrows only its argument. Keep the scan's survivors
        // intact for grouping and for every other measure.
        while !state.0.is_empty()
            && let Some(c) = program.query.conditions.selectors().get(state.4.len())
        {
            let id = c.id();
            let facts = self.proofs.load();
            let (_, accept, reject) = &facts.as_ref().unwrap().1[id.0 as usize];
            let mut yes = accept.intersect(&state.0);
            let mut needed = state.0.difference(reject).difference(&yes);
            if !needed.is_empty() {
                self.dictionary(d, i, id, &mut needed, Some(&mut yes))?;
                needed = needed.difference(&yes);
            }
            state.4.push(yes);
            if !needed.is_empty() {
                state.4.push(needed.clone());
                drop(state);
                return self.require(
                    d,
                    push,
                    fields,
                    (Goal::Test(id), i, None),
                    &c.input.columns,
                    &needed,
                );
            }
        }
        if let Some(top) = &d.top {
            top.requesting.fetch_sub(1, AcqRel);
            if state.0.is_empty() {
                drop(state);
                self.send(push, Goal::Rank, i..i + 1);
                return Ok(());
            }
            let keys = &program
                .query
                .conditions
                .iter()
                .last()
                .unwrap()
                .input
                .columns;
            let live = state.0.clone();
            drop(state);
            return self.require(d, push, fields, (Goal::Rank, i, None), keys, &live);
        }
        if d.prefix && !ranked {
            drop(state);
            self.signal(d, push, i, Goal::Rank);
            return Ok(());
        }
        self.settle(d, push, fields, i, state)
    }

    fn require(
        &self,
        d: &Scheduler,
        push: &SendWork<'_>,
        fields: &mut Fields,
        (goal, i, ticket): (Goal, usize, Ticket),
        columns: &[usize],
        needed: &RowSet,
    ) -> VortexResult<()> {
        let cols = &self.cols;
        let strip = &self.strip(i).decision;
        let mut need = vec![];
        for &col in columns {
            for j in covering(&cols[col], &strip.rows) {
                if needed.overlaps_range(cols[col].2[j].rows.clone()) {
                    need.push((col, j))
                }
            }
        }
        self.strip(i).missing.store(need.len(), Release);
        if need.is_empty() {
            push(((self.g, goal), ticket.clone()), i..i + 1)
        }
        for (col, j) in need {
            cols[col].2[j].require(
                (Some(goal), i, ticket.clone()),
                &mut fields.wants,
                &Want::Page(col, j, true),
                |u| self.resume(push, u, col),
            );
        }
        d.promoted();
        Ok(())
    }

    // Only this stretch uses these pages. Return old charges to the
    // caller so refunds run outside both the page and decision locks.
    pub(super) fn compact(
        &self,
        d: &Scheduler,
        i: usize,
        live: &RowSet,
        batch: Option<u64>,
        replaced: &mut Vec<(Vec<Backing>, ArrayRef)>,
    ) -> VortexResult<()> {
        let strip = &self.strip(i).decision.rows;
        for column in &self.cols[..self.known.len()] {
            for j in covering(column, strip) {
                let page = &column.2[j];
                if page.rows.start < strip.start || page.rows.end > strip.end {
                    continue;
                }
                let Some(slot) = page.get() else { continue };
                let mut value = slot.lock();
                let Some(PageData {
                    rows: under,
                    array,
                    held,
                    ranks,
                    ..
                }) = value.as_mut()
                else {
                    continue;
                };
                let wanted = under.intersect(live);
                let Some(dense) = crate::decode::prepare::selected(
                    array,
                    under,
                    &wanted,
                    batch,
                    &mut d.program.ctx.clone(),
                )?
                else {
                    continue;
                };
                let Some((_, credit)) = crate::decode::backing::retain::<Resume<Op>>(
                    d.io.memory.empty(),
                    &dense,
                    held,
                    &[],
                    |_| None,
                ) else {
                    continue;
                };
                replaced.push((
                    std::mem::replace(held, credit),
                    std::mem::replace(array, dense),
                ));
                *under = wanted;
                *ranks = None;
            }
        }
        Ok(())
    }

    pub(super) fn settle(
        &self,
        d: &Scheduler,
        push: &SendWork<'_>,
        fields: &mut Fields,
        i: usize,
        state: parking_lot::MutexGuard<'_, Facts>,
    ) -> VortexResult<()> {
        let mut cancelled = vec![];
        let mut replaced = vec![];
        let mut state = state;
        let (cols, projected, strip) = (&self.cols, self.known.len(), &self.strip(i).decision);
        let early = self.rows > 0 && d.advice.contains(&true);
        let mut ready = vec![];
        let ends = if d.prefix && !state.0.is_empty() {
            d.program.output_ends(self, self.strip(i), &state.0)?
        } else {
            None
        };
        if d.prefix {
            self.claim(d, i);
        }
        let last = d.rank(&mut state.0, ends.as_deref());
        if d.prefix && !state.0.is_empty() {
            d.ranked_prefix.fetch_add(1, Relaxed);
        }
        if last {
            d.cut(self.base + strip.rows.end, &mut cancelled);
            self.through.store(i + 1, Release);
            let suffix = self.strips.len() - i - 1;
            self.remaining.fetch_sub(suffix, AcqRel);
            // The entire unexplored suffix is now known
            // not to contribute. Settle it in one step.
            let tail = self
                .partition
                .get()
                .unwrap()
                .stretch(strip.rows.end..self.end - self.base, self.known.clone());
            tail.settle((), |col, run| {
                let end = run.end.min(
                    cols[col]
                        .2
                        .partition_point(|p| p.rows.start < strip.rows.end),
                );
                if run.start < end {
                    ready.push((col, run.start..end))
                }
            });
            tail.deliver();
            d.scan.partition().finish();
        } else if let Some(cause) = state.3.take() {
            return Err(cause);
        } else if i + 1 == self.strips.len() && self.base + self.rows < self.end {
            // Unused addresses in this directory slot contain no rows.
            self.partition.get().unwrap().finish();
        }
        // Compact an exclusively owned projected test page before waiting
        // for other columns. Keep the original addresses for later selections.
        if !state.0.is_empty() && state.0.len() < strip.rows.end - strip.rows.start {
            self.compact(d, i, &state.0, None, &mut replaced)?;
        }
        if early {
            let n: usize = d
                .advice
                .iter()
                .enumerate()
                .filter(|(_, yes)| **yes)
                .map(|(col, _)| covering(&cols[col], &strip.rows).count())
                .sum();
            self.strip(i).missing.store(n + 1, Release);
        }
        strip
            .claim
            .get()
            .unwrap()
            .settle(state.0.clone(), |col, run| ready.push((col, run)));
        let required = cols[..projected]
            .iter()
            .filter_map(|c| c.2.get(page_at(c, strip.rows.end - 1)))
            .map(|p| p.rows.end)
            .max()
            .unwrap_or(strip.rows.end);
        // Advice holding the last of these pages may itself straddle
        // another decision. No independent projection extends this path.
        let required = if early {
            let last = self
                .strips
                .partition_point(|(r, _)| r.start < required)
                .saturating_sub(1);
            let row = self.strips[last].0.end.saturating_sub(1);
            d.advice
                .iter()
                .enumerate()
                .filter(|(_, yes)| **yes)
                .map(|(col, _)| cols[col].2[page_at(&cols[col], row)].rows.end)
                .fold(required, u64::max)
        } else {
            required
        };
        self.strip(i)
            .mark
            .store(self.position(i) + (required - strip.rows.start), Release);
        if !self.ranked && !state.0.is_empty() {
            for (col, c) in cols[..projected].iter().enumerate() {
                if early && !d.advice[col] {
                    continue;
                }
                for j in covering(c, &strip.rows) {
                    if c.2[j].rows.end > strip.rows.end
                        && d.program
                            .query
                            .demand(col, &state)
                            .overlaps_range(c.2[j].rows.clone())
                    {
                        fields.wants.push(Want::Page(col, j, false));
                    }
                }
            }
        }
        drop(state);
        drop(cancelled);
        drop(replaced);
        let end = if last { self.by_strip.len() } else { i + 1 };
        for j in i..end {
            for maps in self.maps(j) {
                if maps.left.fetch_sub(1, AcqRel) == 1 {
                    self.tables.lock().bounds.retire(&maps.range);
                }
            }
        }
        if early {
            let (early, late) = ready.into_iter().partition(|(col, _)| d.advice[*col]);
            *self.strip(i).deferred.lock() = late;
            ready = early;
            if self.strip(i).missing.fetch_sub(1, AcqRel) == 1 {
                self.send(push, Goal::Advice, i..i + 1)
            }
        }
        for (col, run) in ready {
            for j in run {
                let page = &cols[col].2[j];
                let used = self.users(page).any(|k| {
                    d.program
                        .query
                        .demand(col, &self.strip(k).state.lock())
                        .overlaps_range(page.rows.clone())
                });
                if !used && !d.advice[col] {
                    // No decode or advice to resume. Pay down the users here
                    // instead of queuing one empty turn per projected page.
                    for k in self.users(page) {
                        self.projected(d, push, k);
                    }
                    continue;
                }
                if d.program.winner_only(col) {
                    // Borrow any provisional slots before releasing the hint.
                    let input = self.page_input(col, j, Some(&self.live_rows(page)))?;
                    let previous = self.inputs[col][j].lock().replace(input);
                    drop(previous);
                }
                self.payload(push, fields, col, j, used);
            }
        }
        d.promoted();
        if projected == 0 && !self.ranked {
            self.signal(d, push, i, Goal::Groups)
        }
        if d.prefix
            && d.needed.load(Acquire) > 0
            && (i + 1 < self.strips.len() || self.g + 1 < d.groups.len())
        {
            self.signal(d, push, i + 1, Goal::Rank)
        }
        Ok(())
    }
    pub(super) fn payload(
        &self,
        push: &SendWork<'_>,
        fields: &mut Fields,
        col: usize,
        j: usize,
        used: bool,
    ) {
        if used {
            self.cols[col].2[j].require(
                (None, j, None),
                &mut fields.wants,
                &Want::Page(col, j, true),
                |u| self.resume(push, u, col),
            )
        } else {
            self.send(push, Goal::Emit(col), j..j + 1)
        }
    }
}
