//! Until a slot is required, the coarse spans are a price, not a subscription.
use super::*;
use crate::plan::Cell;

pub(in crate::execution::evaluation::scheduler) struct Inputs {
    pub(super) plan: Arc<ColumnPlan>,
    pub(super) base: u64,
    pub(in crate::execution::evaluation::scheduler) args: Args,
    // Direct inputs precede the shared domains in args.
    pub(super) direct: usize,
    pub(super) new_bytes: usize,
    pub(super) retry_bytes: usize,
    pub(super) held: Vec<Arc<crate::decode::Shared>>,
    pub(super) finer: Option<Cell<Arc<ColumnPlan>>>,
}

impl Inputs {
    // A keyed span can still be waiting for its first subscriber.
    // Pricing counts any unlanded bytes.
    pub(super) fn unread(args: &[(Address, Input<VortexResult<Bytes>, Op>)]) -> f64 {
        args.iter()
            .filter(|(_, s)| s.get().is_none())
            .map(|(s, _)| u64::from(s.span.len))
            .sum::<u64>() as f64
    }

    pub(super) fn new(
        node: Arc<ColumnPlan>,
        base: u64,
        rows: &RowSet,
        scope: &Scope,
    ) -> VortexResult<Self> {
        let (mut spans, mut cells) = (vec![], vec![]);
        let mut shared = vec![];
        let plan =
            crate::decode::page_inputs(&node, rows, scope, &mut spans, &mut shared, &mut cells)?;
        if !shared.is_empty() {
            spans.retain(|a| !shared.contains(a));
        }
        let direct = spans.len();
        spans.extend(shared);
        let (args, new_bytes) = scope.keyed(spans);
        // A validity mask has the same coordinates as the stream it guards.
        let stream = match node.shape() {
            Shape::Validity { child, .. } => child,
            _ => &node,
        };
        let finer = stream
            .refinement()
            .filter(|_| !matches!(stream.shape(), Shape::Unopened(_)))
            .cloned();
        Ok(Self {
            plan,
            base,
            args,
            direct,
            new_bytes,
            retry_bytes: 0,
            held: scope.share(cells),
            finer,
        })
    }

    pub(super) fn refine(
        &mut self,
        d: &Scheduler,
        col: usize,
        rows: &RowSet,
        scope: &Scope,
    ) -> VortexResult<()> {
        let cell = self.finer.take().unwrap();
        let args = std::mem::take(&mut self.args);
        let read = |s: &Address| io::bytes(&args, s);
        let at = Arrived::new(&read, &d.program.ctx, scope);
        let Some(fine) = at.plan(&cell).ok().flatten() else {
            // If the description is unusable the coarse plan still suffices.
            let local = rows.shifted_back(self.base);
            *self = Self::new(self.plan.clone(), self.base, &local, at.scope)?;
            self.finer = None;
            return Ok(());
        };
        let (stream, mask) = match self.plan.shape() {
            Shape::Validity { child, valid } => (child, Some(valid)),
            _ => (&self.plan, None),
        };
        let fine = stream.refined(fine)?;
        let pages = match fine.shape() {
            Shape::Concat { row_ends, .. } => row_ends.len(),
            _ => 1,
        };
        // A single block gives no spacing between internal boundaries.
        if pages > 1 {
            d.program.rates.rcu(|old| {
                let mut book = Book::clone(old);
                book.record_width(col, fine.rows().div_ceil(pages as u64));
                Arc::new(book)
            });
        }
        let records = matches!(fine.shape(), Shape::Concat { .. }) && pages as u64 == stream.rows();
        if records && d.io.whole(stream, self.base, rows) {
            *self = Self::new(
                self.plan.clone(),
                self.base,
                &rows.shifted_back(self.base),
                at.scope,
            )?;
            self.finer = None;
            return Ok(());
        }
        let fine = match mask {
            Some(valid) => Arc::new(ColumnPlan::nullable(fine, valid.clone())?),
            None => fine,
        };
        let mut next = Self::new(fine, self.base, &rows.shifted_back(self.base), at.scope)?;
        if records {
            for (addr, _) in &mut next.args {
                addr.record = true;
            }
        }
        next.held.append(&mut self.held);
        *self = next;
        Ok(())
    }
}

impl File {
    // Until a refinement states its ends, the selected count is the lower
    // bound on coverage. Then visit whichever is fewer, pages or live rows.
    fn coverage(span: &Range<u64>, live: &RowSet, width: u64) -> u64 {
        if width == 1 {
            return live.len();
        }
        let n = span.end - span.start;
        if n.div_ceil(width) <= live.len() {
            return (0..n.div_ceil(width))
                .map(|i| {
                    let start = span.start + i * width;
                    let end = start.saturating_add(width).min(span.end);
                    if live.overlaps_range(start..end) {
                        end - start
                    } else {
                        0
                    }
                })
                .sum();
        }
        let (mut covered, mut through) = (0, 0);
        live.visit_runs(|run| {
            let first = ((run.start - span.start) / width * width).max(through);
            through = (run.end - span.start)
                .div_ceil(width)
                .saturating_mul(width)
                .min(n);
            covered += through.saturating_sub(first);
        });
        covered
    }

    pub(in crate::execution::evaluation::scheduler) fn offer(
        &self,
        d: &Scheduler,
        fields: Fields,
        after: &Await<'_, Op, Seat, ScanTypes>,
    ) -> Args {
        let mut pending = vec![];
        for want in fields {
            let (col, i, open) = match want {
                Want::Page(col, i, open) => (col, i, open),
                Want::Values(i, args) => {
                    io::fetch(
                        d,
                        self.position(i),
                        after,
                        &mut pending,
                        Some((self.g, Goal::Entries)),
                        i,
                        &args,
                    );
                    continue;
                }
                Want::Proof(i, index) => {
                    io::fetch(
                        d,
                        self.position(i),
                        after,
                        &mut pending,
                        Some((self.g, Goal::Map)),
                        i,
                        &self.cold[index].args,
                    );
                    continue;
                }
            };
            let key = self.cols[col].0;
            let slot = &self.inputs[col][i];
            let mut guard = slot.lock();
            let Some(input) = guard.as_ref() else {
                assert!(!open);
                continue;
            };
            let Some(cell) = &input.finer else {
                io::fetch(
                    d,
                    self.at + self.cols[col].2[i].rows.start,
                    after,
                    &mut pending,
                    open.then_some((self.g, Goal::Open(key))),
                    i,
                    &input.args,
                );
                continue;
            };
            // Never speculate across an unresolved choice. Take stretch locks before inputs.
            if !open {
                continue;
            }
            let cell = cell.clone();
            drop(guard);
            let page = &self.cols[col].2[i];
            let live = RowSet::union_all(self.users(page).map(|k| {
                self.strip(k)
                    .state
                    .lock()
                    .0
                    .intersect(&RowSet::from_range(page.rows.clone()))
            }));
            guard = slot.lock();
            let input = guard.as_mut().unwrap();
            let n = page.rows.end - page.rows.start;
            let mut goal = Goal::Open(key);
            if !live.is_empty() && live.len() < n {
                let mut spans = vec![];
                crate::decode::needs(cell.erase().inputs(), &self.scope, &mut spans, &mut vec![]);
                let index = self.scope.keyed(spans).0;
                let bytes = Inputs::unread(&index);
                let width = d.program.rates.load().width(col).unwrap_or(1);
                let covered = Self::coverage(&page.rows, &live, width);
                let saved =
                    Inputs::unread(&input.args[..input.direct]) * ((n - covered) as f64 / n as f64);
                let link = d.io.link.estimate();
                let price = link.cost_ns(bytes, f64::from(bytes > 0.), d.after_wave(link), 0.);
                if link.cost_ns(saved, 0., 0, 0.) > price {
                    input.direct = 0;
                    input.args = index;
                    goal = Goal::Field(key);
                }
            }
            if goal == Goal::Open(key) {
                input.finer = None
            }
            io::fetch(
                d,
                self.at + self.cols[col].2[i].rows.start,
                after,
                &mut pending,
                Some((self.g, goal)),
                i,
                &input.args,
            );
        }
        pending
    }
}

impl File {
    /// The chosen test needs the entries anyway. A chunk can have its
    /// own dictionary, first seen when installing that page. Give its
    /// domain the chance to exclude the page before subscribing to codes.
    pub(super) fn dictionary(
        &self,
        d: &Scheduler,
        i: usize,
        id: ConditionId,
        live: &mut RowSet,
    ) -> VortexResult<f64> {
        let test = d.program.query.conditions.get(id);
        let [col] = test.input.columns[..] else {
            return Ok(0.);
        };
        let Some(path) = test.decided_by().filter(|_| !test.is_advice()) else {
            return Ok(0.);
        };
        // A single physical input can be a validity stream or the only
        // child of a struct. Neither dictionary describes the parent.
        let field = &d.program.query.columns[col];
        if field.dtype.is_struct() || path != &field.path {
            return Ok(0.);
        }
        let column = &self.cols[col];
        let shared = matches!(column.1.shape(), Shape::Dict { .. });
        let domain = &self.domains[id.0 as usize];
        if shared && let Some(&reject) = domain.get() {
            if reject {
                *live = RowSet::empty()
            }
            return Ok(f64::from(reject));
        }
        let (mut tried, mut saved) = (0, 0);
        let facts = self.proofs.load();
        let accepted = &facts.as_ref().unwrap().1[id.0 as usize].1;
        for j in covering(column, &self.strips[i].0) {
            let page = &column.2[j].rows;
            if !live.overlaps_range(page.clone()) {
                continue;
            }
            let slot = self.inputs[col][j].lock();
            let Some(input) = slot.as_ref().filter(|p| p.finer.is_none()) else {
                continue;
            };
            let Shape::Dict { values, .. } = input.plan.shape() else {
                continue;
            };
            if !accepted.is_empty() && !live.difference(accepted).overlaps_range(page.clone()) {
                continue;
            }
            let read = |s: &Address| io::bytes(&input.args, s);
            let at = Arrived::new(&read, &d.program.ctx, &self.scope);
            if let Some(entries) = at.value(&values.entries().erase())? {
                let dict = entries.downcast::<Dictionary>().unwrap();
                let proof =
                    test.prove_values(page.clone(), &dict.array, &mut d.program.ctx.clone())?;
                if shared
                    && domain
                        .set(proof.reject.len() == page.end - page.start)
                        .is_err()
                {
                    *live = live.difference(&proof.reject);
                    continue;
                }
                tried += page.end - page.start;
                saved += proof.reject.len();
                *live = live.difference(&proof.reject);
            }
        }
        Ok(saved as f64 / tried.max(1) as f64)
    }

    pub(super) fn undecided(&self, range: &Range<u64>, tests: &Tests, id: ConditionId) -> RowSet {
        let mut before = RowSet::from_range(range.clone());
        if let Some(rows) = &self.selected {
            before = before.intersect(rows)
        }
        for (_, _, reject) in tests {
            before = before.difference(reject)
        }
        before.difference(&tests[id.0 as usize].1)
    }

    pub(super) fn apply_proof(
        &self,
        d: &Scheduler,
        push: &SendWork<'_>,
        fields: &mut Fields,
        i: usize,
        now: &dyn Fn() -> u64,
    ) -> VortexResult<()> {
        let strip = self.strip(i);
        let trial = strip.trial.lock().take().unwrap();
        let index = match trial {
            Trial::Map(index) => index,
            Trial::Entries(buy) => {
                let start = now();
                let col = d.program.query.conditions.get(buy.id).input.columns[0];
                let mut state = strip.state.lock();
                let hit = self.dictionary(d, i, buy.id, &mut state.0)?;
                let seen = &mut state.2[buy.id.0 as usize];
                seen.entries = true;
                seen.residual = Some(buy.miss);
                drop(state);
                d.learning[&(buy.id, col, Kind::Dictionary)].observe(
                    buy,
                    hit,
                    hit,
                    now().saturating_sub(start),
                );
                return self.choose(d, push, fields, Goal::Entries, i, None);
            }
        };
        let Table {
            range,
            col,
            kind,
            cell,
            args,
            buyer,
            installed,
            ..
        } = &self.cold[index];
        let buy = *buyer.get().unwrap();
        let id = buy.id;
        let program = &d.program;
        // Install the table once, under the same lock as a moving bound's
        // refresh. All later stretches see it through the ordinary proofs.
        if !installed.load(Acquire) {
            let mut tables = self.tables.lock();
            if !installed.load(Relaxed) {
                // Learn once over the scope the map answers. Its buyer's
                // stretch alone may see none of the pages it rules out.
                let started = now();
                let previous = self.proofs.load();
                let tests = &previous.as_ref().unwrap().1;
                let before = self.undecided(range, tests, id);
                let read = |s: &Address| io::bytes(args, s);
                let at = Arrived::new(&read, &program.ctx, &self.scope);
                let (mut decided, mut rejected) = (0, 0);
                if let Some(table) = program.table(cell, &at) {
                    tables.bounds.push((range.clone(), vec![(*col, table)]));
                    let next = program.judge(&mut tables)?;
                    let (_, accept, reject) = &next.1[id.0 as usize];
                    rejected = before.intersect(reject).len();
                    decided = before.len() - before.difference(reject).difference(accept).len();
                    self.proofs.store(Some(next));
                }
                installed.store(true, Release);
                drop(tables);
                let elapsed = now().saturating_sub(started);
                let history = &d.learning[&(id, *col, *kind)];
                if !before.is_empty() {
                    let rows = before.len() as f64;
                    history.observe(buy, decided as f64 / rows, rejected as f64 / rows, elapsed);
                } else if buy.retry {
                    history.withdraw(buy);
                }
            }
        }
        let mut state = strip.state.lock();
        let seen = &mut state.2[id.0 as usize];
        if seen.generation == buy.version {
            seen.residual = Some(buy.miss)
        }
        let facts = self.proofs.load();
        let tests = &facts.as_ref().unwrap().1;
        for (_, _, reject) in tests {
            state.0 = state.0.difference(reject)
        }
        let (live, pending, ..) = &mut *state;
        pending.retain(|id| !live.difference(&tests[id.0 as usize].1).is_empty());
        drop(state);
        self.choose(d, push, fields, Goal::Entries, i, None)?;
        Ok(())
    }
}

impl Inputs {
    /// Entries packed together with the codes are not a separate choice.
    pub(super) fn entries(
        &self,
        d: &Scheduler,
    ) -> Option<&[(Address, Input<VortexResult<Bytes>, Op>)]> {
        let entries = &self.args[self.direct..];
        if self.finer.is_some()
            || !matches!(self.plan.shape(), Shape::Dict { .. })
            || Self::unread(entries) == 0.
        {
            return None;
        }
        let gap = d.gap_limit();
        for (a, cell) in &self.args[..self.direct] {
            if cell.get().is_some() {
                continue;
            }
            for (b, _) in entries {
                if a.source != b.source {
                    continue;
                }
                let (x, y) = if a < b { (a.span, b) } else { (b.span, a) };
                if y.span.offset.saturating_sub(x.offset + u64::from(x.len)) <= gap(y) {
                    return None;
                }
            }
        }
        Some(entries)
    }
}
