//! Settlement makes output eligible. A later hint may remove rows using
//! only columns that have already arrived. Nothing waits for a hint.
use super::*;

impl crate::condition::Condition {
    // Neighbours share the answer. Cutting a stretch cannot split this test.
    pub(super) fn page_test(&self) -> Option<usize> {
        match self.input.columns[..] {
            [col] if !self.is_advice() && !self.can_fail() => Some(col),
            _ => None,
        }
    }
}

impl Program {
    /// What passes before the first row that fails, and that row.
    pub(super) fn before_failure(
        &self,
        id: ConditionId,
        cols: &[Column],
        span: &Range<u64>,
        under: &RowSet,
    ) -> VortexResult<(RowSet, u64)> {
        let c = self.query.conditions.get(id);
        let batch = c.input.build(under.len() as usize, |col| {
            selected(&cols[col], span, under)
        })?;
        let (mut passed, mut good, mut bad) = (vortex_mask::Mask::new_false(0), 0, batch.len());
        while bad - good > 1 {
            let middle = good.midpoint(bad);
            match c.filter(&batch.slice(0..middle)?, &mut self.ctx.clone()) {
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
        cols: &[Column],
        span: &Range<u64>,
        under: &RowSet,
        seat: &mut Seat,
        now: &dyn Fn() -> u64,
    ) -> VortexResult<RowSet> {
        let start = now();
        // A stable unary test on a whole page can serve both neighbours.
        let c = self.query.conditions.get(id);
        #[cfg(test)]
        if self.query.top.is_some() && c.is_advice() && c.input.columns.len() > 1 {
            super::super::tests::FULL.set(super::super::tests::FULL.get() + 1);
        }
        let version = c.generation();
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
            && (search.is_some() || !c.can_fail())
        {
            let array = selected(&cols[col], span, under)?;
            under.try_intersect_by_rank(&unary(span, &array, None)?)?
        } else {
            let batch = c.input.build(under.len() as usize, |col| {
                selected(&cols[col], span, under)
            })?;
            evaluated = batch.len() as u64;
            under.try_intersect_by_rank(&c.filter(&batch, &mut self.ctx.clone())?)?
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
        for c in d.program.query.conditions.iter().filter(|c| c.is_advice()) {
            let seen = &mut facts.2[c.id().0 as usize];
            let version = c.generation();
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
                cols,
                rows,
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
