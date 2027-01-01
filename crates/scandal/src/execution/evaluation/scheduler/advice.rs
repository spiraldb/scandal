//! A late hint can cut rows before settlement or during projection.
//! It uses only keys already available for the surviving rows.
use super::*;
use crate::query::{BoundQuery, Template};
use vortex_mask::Mask;

impl Strip {
    // An expansion and any tests sharing sources with output bind at strip
    // granularity. Independent host batches may observe later values.
    pub(super) fn frozen(&self, query: &BoundQuery, batch: usize) -> Arc<Frozen> {
        if let Template::Fixed(frozen) = &query.template {
            return frozen.clone();
        }
        let batch = if query.is_aggregate() || query.conditions.iter().any(|c| c.local()) {
            0
        } else {
            batch
        };
        let mut readings = self.reading.lock();
        if batch >= readings.len() {
            readings.resize_with(batch + 1, || None);
        }
        readings[batch]
            .get_or_insert_with(|| query.freeze())
            .clone()
    }

    fn expansion(&self, program: &Program) -> VortexResult<Arc<crate::kernel::unnest::Expansion>> {
        let frozen = self.frozen(&program.query, 0);
        let Output::Unnest(e) = frozen.output()? else {
            unreachable!()
        };
        Ok(e.clone())
    }
}

impl File {
    pub(super) fn positioned(&self, rows: &RowSet, array: ArrayRef) -> VortexResult<Batch> {
        let start = self.base + rows.bounds().unwrap().start;
        Ok(Batch::new(start, rows.shifted_forward(self.base)?, array))
    }
}

impl Program {
    pub(super) fn output_ends(
        &self,
        file: &File,
        strip: &Strip,
        rows: &RowSet,
    ) -> VortexResult<Option<Vec<u64>>> {
        if !self.query.expands() {
            return Ok(None);
        };
        let e = strip.expansion(self)?;
        let array = e.count.build(rows.len() as usize, |col| {
            selected(&file.cols[col], &strip.decision.rows, rows)
        })?;
        let batch = file.positioned(rows, array)?;
        e.ends(batch, &mut self.ctx.clone()).map(Some)
    }

    fn test_batch(
        &self,
        id: ConditionId,
        file: &File,
        strip: &Strip,
        rows: &RowSet,
        array: ArrayRef,
    ) -> VortexResult<Mask> {
        let c = self.query.conditions.get(id);
        if c.local() {
            let frozen = strip.frozen(&self.query, 0);
            let proof = frozen.tests[id.0 as usize]
                .as_ref()
                .unwrap()
                .as_ref()
                .map_err(Clone::clone)?;
            return proof.filter(&array, &mut self.ctx.clone());
        }
        if !c.expands {
            return c.filter(&array, &mut self.ctx.clone());
        }

        let batch = file.positioned(rows, array)?;
        let ends = strip.expansion(self)?.ends(batch, &mut self.ctx.clone())?;
        let mut previous = 0;
        Ok(Mask::from_indices(
            ends.len(),
            ends.into_iter().enumerate().filter_map(|(i, end)| {
                let start = std::mem::replace(&mut previous, end);
                (end > start).then_some(i)
            }),
        ))
    }
    /// What passes before the first row that fails, and that row.
    pub(super) fn before_failure(
        &self,
        id: ConditionId,
        file: &File,
        strip: &Strip,
        under: &RowSet,
    ) -> VortexResult<(RowSet, u64)> {
        let (cols, span) = (&file.cols, &strip.decision.rows);
        let c = self.query.conditions.get(id);
        let batch = c.input.build(under.len() as usize, |col| {
            selected(&cols[col], span, under)
        })?;
        let (mut passed, mut good, mut bad) = (vortex_mask::Mask::new_false(0), 0, batch.len());
        while bad - good > 1 {
            let middle = good.midpoint(bad);
            match self.test_batch(
                id,
                file,
                strip,
                &under.delivery_prefix(middle as u64, false),
                batch.slice(0..middle)?,
            ) {
                Ok(hits) => (passed, good) = (hits, middle),
                Err(_) => bad = middle,
            }
        }
        let end = under
            .delivery_prefix(bad as u64, false)
            .bounds()
            .unwrap()
            .end
            - 1;
        Ok((
            under
                .delivery_prefix(good as u64, false)
                .try_intersect_by_rank(&passed)?,
            end,
        ))
    }

    pub(super) fn test_rows(
        &self,
        (id, search, ticket): (ConditionId, Option<&crate::condition::Search>, &Ticket),
        file: &File,
        strip: &Strip,
        under: &RowSet,
        seat: &mut Seat,
        now: &dyn Fn() -> u64,
    ) -> VortexResult<RowSet> {
        let start = now();
        // A stable unary test on a whole page can serve both neighbours.
        let (cols, span) = (&file.cols, &strip.decision.rows);
        let c = self.query.conditions.get(id);
        #[cfg(test)]
        if self.query.top.is_some() && c.is_advice() && c.input.columns.len() > 1 {
            super::super::tests::FULL.set(super::super::tests::FULL.get() + 1);
        }
        let version = c.revision();
        // With one exact test and one counted page, the only consumer
        // needs multiplicities. Keep the page intact for reduction.
        let mut accepted = None;
        let mut bins_tested = 0;
        let mut evaluated = 0;
        let mut unary = |rows: &Range<u64>, array: &ArrayRef, entries: Option<&Dictionary>| {
            evaluated += array.len() as u64;
            let mut ctx = self.ctx.clone();
            let ordinary = |array: &ArrayRef, ctx: &mut vortex_array::ExecutionCtx| {
                c.filter_column(array, entries, ctx)
            };
            match search.filter(|s| s.current(c)) {
                Some(s) => s.filter(rows, array, &mut ctx, now, ordinary),
                None => ordinary(array, &mut ctx),
            }
        };
        let hits = if let Some(col) = c.page_test() {
            let column = &cols[col];
            let mut hits = vec![];
            for j in file.live_pages(col, span, under) {
                let page = &column.2[j];
                let mut value = page.get().unwrap().lock();
                let PageData {
                    rows,
                    array,
                    answers,
                    dictionary,
                    histogram,
                    ..
                } = value.as_mut().unwrap();
                if let (Some(counts), Some(dict)) = (histogram, dictionary.as_deref())
                    && !(self.query.deletes && id == ConditionId(0))
                    && page.rows == *span
                    && rows == under
                    && under.len() == span.end - span.start
                    && let Some(filter) = c.filter_bins(dict, counts, &mut self.ctx.clone())?
                {
                    accepted = Some(filter.rows);
                    bins_tested =
                        filter.entries.len() as u64 + u64::from(counts[filter.entries.len()] != 0);
                    if filter.rows != 0 {
                        strip.bins.get_or_init(|| (id, filter));
                        hits.push(under.clone());
                    }
                    break;
                }
                let (_, answer) = if let Some(hit) = answers.iter().find(|(key, _)| *key == id) {
                    hit
                } else {
                    let mask = unary(&page.rows, array, dictionary.as_deref())?;
                    answers.push((id, rows.try_intersect_by_rank(&mask)?));
                    answers.last().unwrap()
                };
                hits.push(answer.intersect(under));
            }
            RowSet::union_all(hits)
        } else if let [col] = c.input.columns[..]
            && !c.expands
            && !c.local()
            && (search.is_some() || !c.can_fail())
        {
            let array = selected(&cols[col], span, under)?;
            under.try_intersect_by_rank(&unary(span, &array, None)?)?
        } else {
            let batch = c.input.build(under.len() as usize, |col| {
                selected(&cols[col], span, under)
            })?;
            evaluated = batch.len() as u64;
            under.try_intersect_by_rank(&self.test_batch(id, file, strip, under, batch)?)?
        };
        evaluated += bins_tested;
        Event::values_tested.add(evaluated);
        let (n, cut, full, ns) = (
            under.len(),
            under.len() - accepted.unwrap_or_else(|| hits.len()),
            span.end - span.start,
            now().saturating_sub(start),
        );
        if let Some(buy) = ticket.as_ref().filter(|b| b.version == version) {
            buy.settle(|h| h.sample(n, cut, full, evaluated, ns));
        } else {
            seat.2
                .push(((Goal::Test(id), version), n, cut, full, evaluated, ns));
        }
        Ok(hits)
    }
}
impl File {
    /// Apply exclusions before deciding which surviving rows still need a test.
    pub(super) fn review(
        &self,
        d: &Scheduler,
        i: usize,
        state: &mut Facts,
        late: bool,
    ) -> VortexResult<Arc<Answers>> {
        let tests = &d.program.query.conditions;
        tests.refresh();
        let (live, pending, seen, _, previous) = state;
        let mut proofs = self.proofs.load_full().unwrap();
        if previous.as_ptr() == Arc::as_ptr(&proofs)
            && (!d.speculative
                || tests
                    .iter()
                    .zip(&*seen)
                    .all(|(c, s)| c.revision() == s.generation))
        {
            return Ok(proofs);
        }
        let stale = |p: &Answers, tables: Option<&plan::Tables>| {
            tests.iter().zip(p).any(|(c, (a, _))| {
                c.revision() != a.generation && tables.is_none_or(|t| t.can_judge(c))
            })
        };
        if d.speculative && stale(&proofs, None) {
            let mut tables = self.tables.lock();
            proofs = tables.answers.clone();
            if stale(&proofs, Some(&tables)) {
                proofs = d.program.judge(&mut tables)?;
                self.proofs.store(Some(proofs.clone()));
            }
        }
        if previous.as_ptr() != Arc::as_ptr(&proofs) {
            for (proof, _) in proofs.iter() {
                if !proof.reject.is_empty() {
                    *live = live.difference(&proof.reject);
                }
            }
            *previous = Arc::downgrade(&proofs);
        }
        let first = seen.is_empty();
        seen.resize(tests.len(), Seen::default());
        for ((c, (proof, _)), mark) in tests.iter().zip(proofs.iter()).zip(seen) {
            let generation = c.revision();
            let changed = first || mark.generation != generation;
            if !changed && !pending.contains(&c.id()) {
                continue;
            }
            mark.generation = generation;
            mark.maybe = (proof.generation == generation
                && proof.accept.overlaps_range(self.strips[i].0.clone()))
            .then(|| (live.len(), live.difference(&proof.accept)));
            if mark.needed(live).is_empty() || !c.is_usable() {
                pending.retain(|&id| id != c.id());
            } else if changed && (first || !pending.contains(&c.id())) {
                pending.push(c.id());
                if !first && !late {
                    self.install(d, i, &[c.id()])?;
                }
            }
        }
        Ok(proofs)
    }

    pub(super) fn current(
        &self,
        d: &Scheduler,
        goal: Goal,
        i: usize,
        seat: &mut Seat,
        now: &dyn Fn() -> u64,
    ) -> VortexResult<parking_lot::MutexGuard<'_, Facts>> {
        // Payload pages can race to apply the same update. The version
        // and its survivors change together, under this stretch alone.
        let strip = self.strip(i);
        let mut facts = strip.state.lock();
        if strip.bins.get().is_some()
            || !d.speculative
            || d.top.is_some()
            || (goal != Goal::Advice && strip.decision.decided().is_none())
            || facts.0.is_empty()
        {
            return Ok(facts);
        }
        let before = facts.0.len();
        let proofs = self.review(d, i, &mut facts, true)?;
        if facts.1.is_empty() && facts.0.len() == before {
            return Ok(facts);
        }
        // A projected key can become resident later without changing the verdict.
        let (live, pending, seen, ..) = &mut *facts;
        let tests = &d.program.query.conditions;
        let waiting: smallvec::SmallVec<[_; 2]> = pending
            .extract_if(.., |id| {
                let mark = &mut seen[id.0 as usize];
                mark.restrict(live);
                tests.get(*id).input.columns.iter().any(|&col| {
                    self.live_pages(col, &strip.decision.rows, mark.needed(live))
                        .any(|j| self.cols[col].2[j].get().is_none())
                })
            })
            .collect();
        while !facts.1.is_empty() && !facts.0.is_empty() {
            let (best, ticket) = self
                .pick(d, i, &mut facts, None)
                .expect("only resident tests");
            if facts.1.is_empty() {
                break;
            }
            let id = facts.1.remove(best);
            let (_, search) = &proofs[id.0 as usize];
            let under = facts.2[id.0 as usize].needed(&facts.0);
            let hits = d.program.test_rows(
                (id, search.as_ref(), &ticket),
                self,
                strip,
                under,
                seat,
                now,
            )?;
            facts.0 = facts.0.retain_hits(under, hits);
            facts.2[id.0 as usize].maybe = None;
            d.records.late(seat);
        }
        facts.1.extend(waiting);
        d.records.late_rejections(before - facts.0.len());
        if facts.0.is_empty()
            && let Some(lost) = strip.ahead.lock().as_mut()
        {
            *lost = true;
        }
        // Other stretches can use the observed selectivity while this
        // one waits for its payload.
        d.program.publish_samples(&mut seat.2);
        Ok(facts)
    }
}
