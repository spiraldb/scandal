//! A prefix joins decisions in order. Each settled page then waits
//! only for its inputs. Ordered output has its own independent join.
use super::*;
use vortex_array::{Canonical, IntoArray};
impl File {
    pub(super) fn send(&self, push: &SendWork<'_>, op: Goal, r: Range<usize>) {
        push((self.g, op), r, 1)
    }
    pub(super) fn signal(&self, d: &Scheduler, push: &SendWork<'_>, i: usize, op: Goal) {
        let (bit, chain) = if op == Goal::Rank {
            (1, d.prefix)
        } else {
            (2, d.ordered)
        };
        let (file, index, gate) = if i == self.strips.len() {
            (self.g + 1, 0, &d.boundaries[self.g + 1])
        } else {
            (
                self.g,
                i,
                if i == 0 {
                    &d.boundaries[self.g]
                } else {
                    &self.strip(i).gate
                },
            )
        };
        if !chain || self.g == 0 && i == 0 || gate.fetch_or(bit, AcqRel) & bit != 0 {
            push((file, op), index..index + 1, 1)
        }
    }
    pub(super) fn resume(&self, push: &SendWork<'_>, (id, i): User, col: usize) {
        if id.is_none() || self.strip(i).missing.fetch_sub(1, AcqRel) == 1 {
            self.send(push, id.map_or(Goal::Emit(col), Goal::Test), i..i + 1)
        }
    }
    pub(super) fn choose(
        &self,
        d: &Scheduler,
        push: &SendWork<'_>,
        fields: &mut Fields,
        goal: Goal,
        i: usize,
        hits: Option<RowSet>,
    ) -> VortexResult<()> {
        let (program, cols) = (&d.program, &self.cols);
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
        if !state.0.is_empty() && !state.1.is_empty() {
            // An infallible test may spare the delete read. Price the actual blob,
            // since its decoded flags can be much smaller than its position list.
            let bytes = |id: &ConditionId| {
                program
                    .query
                    .conditions
                    .get(*id)
                    .input
                    .columns
                    .iter()
                    .map(|&col| {
                        covering(&cols[col], &strip.rows)
                            .map(|j| {
                                let page = &cols[col].2[j];
                                if page.get().is_some() {
                                    return 0.;
                                }
                                self.inputs[col][j].lock().as_ref().map_or(0., |input| {
                                    Inputs::unread(&input.args)
                                        / self.users(page).count().max(1) as f64
                                })
                            })
                            .sum::<f64>()
                    })
                    .sum::<f64>()
            };
            let deletes = if program.query.deletes
                && state.1.len() > 1
                && state.1.contains(&ConditionId(0))
            {
                bytes(&ConditionId(0))
            } else {
                0.
            };
            let near = |id: &ConditionId| {
                let cost = bytes(id);
                cost == 0. || cost < deletes
            };
            let (setup, each) = d.link.price().unwrap_or_default();
            let best = program.choose_test(strip, &state, cols, near, |col, j| {
                self.inputs[col][j].lock().as_ref().map_or(0., |input| {
                    input
                        .args
                        .iter()
                        .filter(|(_, cell)| cell.get().is_none())
                        .map(|(s, _)| setup + each * f64::from(s.span.len))
                        .sum()
                })
            });
            let id = state.1[best];
            // A proof for any pending test can remove the rows that would
            // need the next read. Price it before offering even the keys
            // of a moving bound. A resident test gets the first chance.
            if !self.cold.is_empty()
                && bytes(&id) > 0.
                && let Some(index) = self.proof(d, &state, id, fields)
            {
                *self.strip(i).trial.lock() = Some(index);
                fields.push(Want::Proof(i, index));
                return Ok(());
            }
            if self.dictionary(d, i, id, &mut state.0, fields)? {
                return Ok(());
            }
            let book = program.rates.load();
            if matches!(goal, Goal::Visible(_))
                && self.cold.is_empty()
                && !d.speculative
                && state
                    .1
                    .iter()
                    .all(|&id| book.filter(Goal::Test(id), 0).2 == Some(0.))
            {
                // Every test has always left survivors. Offer the handoff
                // together, but page counts still gate decoding.
                for (col, c) in cols.iter().enumerate() {
                    for j in covering(c, &strip.rows) {
                        if state.0.overlaps_range(c.2[j].rows.clone()) {
                            fields.push(Want::Page(col, j, false))
                        }
                    }
                }
            }
            state.1.remove(best);
            let needed = state
                .0
                .difference(&self.proofs.load().as_ref().unwrap().1[id.0 as usize].1);
            drop(state);
            let mut need = vec![];
            for &col in &program.query.conditions.get(id).input.columns {
                for j in covering(&cols[col], &strip.rows) {
                    if needed.overlaps_range(cols[col].2[j].rows.clone()) {
                        need.push((col, j))
                    }
                }
            }
            self.strip(i).missing.store(need.len(), Release);
            if need.is_empty() {
                self.send(push, Goal::Test(id), i..i + 1)
            }
            for (col, j) in need {
                cols[col].2[j].require((Some(id), i), fields, &Want::Page(col, j, true), |u| {
                    self.resume(push, u, col)
                });
            }
            d.promoted();
            return Ok(());
        }
        if d.prefix && goal != Goal::Rank {
            drop(state);
            self.signal(d, push, i, Goal::Rank);
            return Ok(());
        }
        self.settle(d, push, fields, i, state)
    }

    fn settle(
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
        let first = d
            .advice
            .iter()
            .flatten()
            .copied()
            .next()
            .filter(|_| self.rows > 0);
        let mut ready = vec![];
        let places = if d.prefix && !state.0.is_empty() {
            d.program.occurrences(cols, &strip.rows, &state.0)?
        } else {
            None
        };
        if d.prefix {
            self.claim(d, i);
        }
        if d.rank(&mut state.0, places.as_deref()) {
            d.cut(self.base + strip.rows.end, &mut cancelled);
            self.through.store(i + 1, Release);
            self.remaining.fetch_sub(self.strips.len() - i - 1, AcqRel);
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
            for column in &cols[..projected] {
                for j in covering(column, &strip.rows) {
                    let page = &column.2[j];
                    if page.rows.start < strip.rows.start || page.rows.end > strip.rows.end {
                        continue;
                    }
                    let Some(slot) = page.get() else { continue };
                    let mut value = slot.lock();
                    let Some((under, array, _, held)) = value.as_mut() else {
                        continue;
                    };
                    let wanted = under.intersect(&state.0);
                    if wanted.len() == under.len() || !array.dtype().is_primitive() {
                        continue;
                    }
                    let dense = array
                        .take(
                            vortex_array::arrays::PrimitiveArray::from_iter(
                                under
                                    .subset_positional_mask(&wanted)
                                    .iter()
                                    .enumerate()
                                    .filter_map(|(i, b)| b.then_some(i as u64)),
                            )
                            .into_array(),
                        )?
                        .execute::<Canonical>(&mut d.program.ctx.clone())?
                        .into_array();
                    let Some((_, credit)) =
                        memory::retain(d.memory.empty(), &dense, held, &[], |_| None)
                    else {
                        continue;
                    };
                    replaced.push((
                        std::mem::replace(held, credit),
                        std::mem::replace(array, dense),
                    ));
                    *under = wanted;
                }
            }
        }
        if first.is_some() {
            let n: usize = d
                .advice
                .iter()
                .enumerate()
                .filter(|(_, id)| id.is_some())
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
        let required = if first.is_some() {
            let last = self
                .strips
                .partition_point(|(r, _)| r.start < required)
                .saturating_sub(1);
            let row = self.strips[last].0.end.saturating_sub(1);
            d.advice
                .iter()
                .enumerate()
                .filter(|(_, id)| id.is_some())
                .map(|(col, _)| cols[col].2[page_at(&cols[col], row)].rows.end)
                .fold(required, u64::max)
        } else {
            required
        };
        self.strip(i)
            .mark
            .store(self.position(i) + (required - strip.rows.start), Release);
        if !state.0.is_empty() {
            for (col, c) in cols[..projected].iter().enumerate() {
                if first.is_some() && d.advice[col].is_none() {
                    continue;
                }
                for j in covering(c, &strip.rows) {
                    if c.2[j].rows.end > strip.rows.end
                        && state.0.overlaps_range(c.2[j].rows.clone())
                    {
                        fields.push(Want::Page(col, j, false));
                    }
                }
            }
        }
        drop(state);
        drop(cancelled);
        drop(replaced);
        if let Some(id) = first {
            let (early, late) = ready
                .into_iter()
                .partition(|(col, _)| d.advice[*col].is_some());
            *self.strip(i).deferred.lock() = late;
            ready = early;
            if self.strip(i).missing.fetch_sub(1, AcqRel) == 1 {
                self.send(push, Goal::Advice(id), i..i + 1)
            }
        }
        for (col, run) in ready {
            for j in run {
                let page = &cols[col].2[j];
                let used = self.users(page).any(|k| {
                    self.strip(k)
                        .decision
                        .decided()
                        .unwrap()
                        .overlaps_range(page.rows.clone())
                });
                self.payload(push, fields, col, j, used);
            }
        }
        d.promoted();
        if projected == 0 {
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
            self.cols[col].2[j].require((None, j), fields, &Want::Page(col, j, true), |u| {
                self.resume(push, u, col)
            })
        } else {
            self.send(push, Goal::Emit(col), j..j + 1)
        }
    }
}
