//! Settlement makes output eligible. A later hint may remove rows using
//! only columns that have already arrived. Nothing waits for a hint.
use super::*;
use crate::query::{BoundQuery, Template};
use vortex_mask::Mask;

impl crate::condition::Condition {
    // Neighbours share the answer. Cutting a stretch cannot split this test.
    pub(super) fn page_test(&self) -> Option<usize> {
        match self.input.columns[..] {
            [col] if !self.expands && !self.is_advice() && !self.can_fail() => Some(col),
            _ => None,
        }
    }
}

impl Strip {
    pub(super) fn selection(&self, test: usize) -> &RowSet {
        self.measures.get().unwrap()[test].selected.get().unwrap()
    }

    /// Once settled, a page must cover the union of its consumers.
    pub(super) fn demand<'a>(
        &self,
        query: &BoundQuery,
        col: usize,
        live: &'a RowSet,
    ) -> std::borrow::Cow<'a, RowSet> {
        if query.selections.is_empty()
            || query.input.columns.contains(&col)
            || col >= query.projected
            || live.is_empty()
        {
            return std::borrow::Cow::Borrowed(live);
        }
        let mut tests = query
            .measures
            .iter()
            .zip(&query.selections)
            .filter(|(input, _)| input.columns.contains(&col))
            .map(|(_, s)| s.unwrap().test);
        // Combine masks directly. Expanding several dense selections into
        // sorted runs costs more than testing the values that produced them.
        let first = tests.next().unwrap();
        let wanted = tests
            .filter(|&test| test != first)
            .fold(self.selection(first).clone(), |rows, test| {
                rows.union(self.selection(test))
            });
        std::borrow::Cow::Owned(wanted.intersect(live))
    }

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
            for j in covering(column, span) {
                let page = &column.2[j];
                if !under.overlaps_range(page.rows.clone()) {
                    continue;
                }
                let mut value = page.get().unwrap().lock();
                let PageData {
                    rows,
                    array,
                    answers,
                    dictionary,
                    ..
                } = value.as_mut().unwrap();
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
        Event::values_tested.add(evaluated);
        let (n, cut, full, ns) = (
            under.len(),
            under.len() - hits.len(),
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
    pub(super) fn current(
        &self,
        d: &Scheduler,
        i: usize,
        seat: &mut Seat,
        now: &dyn Fn() -> u64,
    ) -> VortexResult<parking_lot::MutexGuard<'_, Facts>> {
        // Payload pages can race to apply the same update. The version
        // and its survivors change together, under this stretch alone.
        let cols = &self.cols;
        let strip = self.strip(i);
        let mut facts = strip.state.lock();
        if d.top.is_some() || strip.decision.decided().is_none() || facts.0.is_empty() {
            return Ok(facts);
        }
        let rows = &strip.decision.rows;
        d.program.query.conditions.refresh();
        for c in d.program.query.conditions.iter().filter(|c| c.is_advice()) {
            let seen = &mut facts.2[c.id().0 as usize];
            let version = c.revision();
            if version <= seen.generation || !c.is_usable() {
                continue;
            }
            if c.input
                .columns
                .iter()
                .all(|&i| covering(&cols[i], rows).all(|j| cols[i].2[j].get().is_some()))
            {
                *seen = Seen {
                    generation: version,
                    ..Default::default()
                };
                facts.1.push(c.id());
            }
        }
        if facts.1.is_empty() {
            return Ok(facts);
        }
        while !facts.1.is_empty() && !facts.0.is_empty() {
            let (best, ticket) = self
                .pick(d, i, &mut facts, None)
                .expect("only resident tests");
            if facts.1.is_empty() {
                break;
            }
            let id = facts.1.remove(best);
            facts.0 = d.program.test_rows(
                (
                    id,
                    d.program.query.conditions.get(id).search().as_ref(),
                    &ticket,
                ),
                self,
                strip,
                &facts.0,
                seat,
                now,
            )?;
            d.records.late(seat);
        }
        // Other stretches can use the observed selectivity while this
        // one waits for its payload.
        d.program.publish_samples(&mut seat.2);
        Ok(facts)
    }
}
