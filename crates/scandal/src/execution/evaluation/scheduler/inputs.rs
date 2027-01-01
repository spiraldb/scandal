//! Until a slot is required, the coarse spans are a price, not a subscription.
use super::*;
use crate::plan::{Cell, Need};

pub(in crate::execution::evaluation::scheduler) struct Inputs {
    pub(super) plan: Arc<ColumnPlan>,
    pub(super) base: u64,
    pub(in crate::execution::evaluation::scheduler) args: Args,
    // Direct inputs precede the shared domains in args.
    pub(super) direct: usize,
    pub(super) new_bytes: usize,
    pub(super) retry_bytes: usize,
    pub(super) held: Vec<Arc<crate::decode::Shared>>,
    pub(super) probe: Ticket,
    pub(super) finer: Option<Cell<Arc<ColumnPlan>>>,
}

impl Table {
    pub(super) fn applies(&self, test: &crate::condition::Condition) -> bool {
        self.index.is_none_or(|(id, _)| id == test.id())
            && (self.kind != Kind::Membership || test.membership().is_some())
    }

    pub(super) fn initial_cost(&self, history: History) -> f64 {
        match self.index {
            Some((_, cost)) if history.trials == 0 => cost as f64,
            _ => 0.,
        }
    }
}

impl Inputs {
    // An empty first wave is inconclusive. A packed page or a codec
    // can still ask for more. Whole arrays have exactly one set of inputs.
    pub(super) fn resident_array(&self) -> bool {
        matches!(self.plan.shape(), Shape::Leaf(leaf)
            if self.finer.is_none()
                && leaf.codec().array_cell().is_some()
                && leaf.inputs().iter().all(|n| matches!(n, Need::Value(c) if c.ready().is_some())))
    }

    pub(super) fn new(
        d: &Scheduler,
        col: usize,
        node: Arc<ColumnPlan>,
        base: u64,
        rows: &RowSet,
        scope: &Scope,
    ) -> VortexResult<Self> {
        let (mut spans, mut cells) = (vec![], vec![]);
        let mut shared = vec![];
        // Price and request the same level stream that decoding will use.
        let masks = node
            .dtype()
            .is_list()
            .then(|| d.program.query.wanted(col, d.program.limit).masks);
        let plan = crate::decode::page_inputs(
            &node,
            rows,
            masks.as_deref().unwrap_or_default(),
            scope,
            &mut spans,
            &mut shared,
            &mut cells,
        )?;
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
            probe: None,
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
        let local = rows.shifted_back(self.base);
        let Some(fine) = at.plan(&cell).ok().flatten() else {
            *self = Self::new(d, col, self.plan.clone(), self.base, &local, scope)?;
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
            d.program.rates[&Work(Goal::Field(col))]
                .record_width(fine.rows().div_ceil(pages as u64));
        }
        let fine = match mask {
            Some(valid) => self.plan.with_validity(fine, valid.clone()),
            None => fine,
        };
        let mut next = Self::new(d, col, fine, self.base, &local, scope)?;
        next.held.append(&mut self.held);
        *self = next;
        Ok(())
    }
}

impl File {
    pub(super) fn live_rows(&self, page: &Page) -> RowSet {
        let range = RowSet::from_range(page.rows.clone());
        RowSet::union_all(
            self.users(page)
                .map(|k| self.strip(k).state.lock().0.intersect(&range)),
        )
    }

    pub(in crate::execution::evaluation::scheduler) fn offer(
        &self,
        d: &Scheduler,
        fields: Fields,
        after: &Await<'_, Op, Seat, vortex_error::VortexError>,
    ) -> Args {
        let mut pending = vec![];
        for want in fields.wants {
            let (col, i, open) = match want {
                Want::Page(col, i, open) => (col, i, open),
                Want::Metadata(i, goal, args, buy) => {
                    io::fetch(
                        d,
                        self.position(i),
                        after,
                        &mut pending,
                        Some(((self.g, goal), Some(buy))),
                        i,
                        &args,
                    );
                    continue;
                }
            };
            let column = &self.cols[col];
            let key = column.0;
            let page = &column.2[i];
            let slot = &self.inputs[col][i];
            let mut guard = slot.lock();
            let Some(input) = guard.input.as_ref() else {
                assert!(!open);
                continue;
            };
            let mut goal = Goal::Open(key);
            if let Some(cell) = input.finer.as_ref().filter(|_| {
                open || input.new_bytes as u64 > d.io.link.estimate().round_trip_bytes()
            }) {
                // Never speculate across an unresolved choice. Take stretch locks before inputs.
                if !open {
                    continue;
                }
                let cell = cell.clone();
                drop(guard);
                let live = self.live_rows(page);
                guard = slot.lock();
                let input = guard.input.as_mut().unwrap();
                let n = page.rows.end - page.rows.start;
                if !live.is_empty() && live.len() < n {
                    let mut spans = vec![];
                    crate::decode::needs(
                        &[crate::plan::Need::Value(cell.erase())],
                        &self.scope,
                        &mut spans,
                        &mut vec![],
                    );
                    let index = self.scope.keyed(spans).0;
                    let h = d.program.rates[&Work(Goal::Field(key))].get(0);
                    if Price::new(d, self.strips.len()).refine(
                        &input.args[..input.direct],
                        &index,
                        page.rows.clone(),
                        &live,
                        (h.width.unwrap_or(1), h.recipe()),
                        fields.at,
                    ) {
                        input.direct = 0;
                        input.args = index;
                        goal = Goal::Field(key);
                    }
                }
                if goal == Goal::Open(key) {
                    input.finer = None
                }
            }
            io::fetch(
                d,
                self.at + page.rows.start,
                after,
                &mut pending,
                open.then_some(((self.g, goal), None)),
                i,
                &guard.input.as_ref().unwrap().args,
            );
        }
        // Publish passive inputs with their buyer so a pull can cover
        // them in the same allocation. Only the buyer resumes work.
        for (from, arg) in fields.companions {
            if !matches!(arg.0.source, scope::Source::Missing(_)) {
                io::fetch(d, from, after, &mut pending, None, 0, &[arg]);
            }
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
        let Some(col) = d.program.dictionary_column(id) else {
            return Ok(0.);
        };
        let column = &self.cols[col];
        let (mut tried, mut saved) = (0, 0);
        let facts = self.proofs.load();
        let accepted = &facts.as_ref().unwrap()[id.0 as usize].0.accept;
        for j in covering(column, &self.strips[i].0) {
            let page = &column.2[j].rows;
            if !live.overlaps_range(page.clone()) {
                continue;
            }
            let slot = self.inputs[col][j].lock();
            let Some(input) = slot.input.as_ref().filter(|p| p.finer.is_none()) else {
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
                if self.joint_miss(d, i, id, &dict) {
                    Event::zones_dict.add(1);
                    tried += page.end - page.start;
                    saved += page.end - page.start;
                    *live = live.difference(&RowSet::from_range(page.clone()));
                    continue;
                }
                let zone = self.tables.try_lock().and_then(|t| {
                    self.maps(i)
                        .flat_map(|m| t.bounds.at(&m.range))
                        .find_map(|(r, group)| {
                            if r.start > page.start || r.end < page.end {
                                return None;
                            }
                            group
                                .iter()
                                .find(|(c, _, _)| *c == col)
                                .map(|(_, table, _)| (r.start, table.clone()))
                        })
                });
                let proof = test.entries(
                    page.clone(),
                    dict,
                    zone.as_ref().map(|(base, t)| (*base, t.as_ref())),
                    false,
                    &mut d.program.ctx.clone(),
                )?;
                tried += page.end - page.start;
                if proof.reject.len() == page.end - page.start {
                    Event::zones_dict.add(1);
                }
                saved += proof.reject.len();
                *live = live.difference(&proof.reject);
            }
        }
        Ok(saved as f64 / tried.max(1) as f64)
    }

    pub(super) fn undecided(&self, range: &Range<u64>, tests: &Answers, id: ConditionId) -> RowSet {
        let mut before = RowSet::from_range(range.clone());
        if let Some(rows) = &self.selected {
            before = before.intersect(rows)
        }
        for (proof, ..) in tests {
            before = before.difference(&proof.reject)
        }
        before.difference(&tests[id.0 as usize].0.accept)
    }

    fn joint_miss(&self, d: &Scheduler, i: usize, id: ConditionId, dict: &Dictionary) -> bool {
        let query = &d.program.query;
        query.conditions.excludes_dictionary(
            query.conditions.get(id),
            dict,
            |id| {
                let frozen = self.strip(i).frozen(query, 0);
                frozen.tests[id.0 as usize].as_ref()?.as_ref().ok().cloned()
            },
            &mut d.program.ctx.clone(),
        )
    }

    // Adjacent entries and codes travel together. Once the bytes land,
    // check the exact domain for each strip before decompressing codes.
    pub(super) fn prune_arrived(&self, d: &Scheduler, col: usize, j: usize) -> VortexResult<()> {
        let query = &d.program.query;
        let tests = &query.conditions;
        if !tests.iter().any(|c| c.local() || c.is_advice()) {
            return Ok(());
        }
        let eligible = |id| d.program.dictionary_column(id) == Some(col);
        if !tests.iter().any(|c| eligible(c.id())) {
            return Ok(());
        }
        let dict = {
            let mut slot = self.inputs[col][j].lock();
            let Some(input) = slot.input.as_mut().filter(|p| p.finer.is_none()) else {
                return Ok(());
            };
            let read = |s: &Address| io::bytes(&input.args, s);
            let at = Arrived::new(&read, &d.program.ctx, &self.scope);
            // The page directory itself can live in the coalesced read.
            // Only an exact dictionary covering the entire page is safe.
            let resolved;
            let plan = match input.plan.shape() {
                Shape::Packed(cell) => {
                    let Some(inner) = at.plan(cell)? else {
                        return Ok(());
                    };
                    resolved = inner;
                    &resolved
                }
                _ => &input.plan,
            };
            let Shape::Dict { values, .. } = plan.shape() else {
                return Ok(());
            };
            let Some(entries) = at.value(&values.entries().erase())? else {
                return Ok(());
            };
            input.held.extend(at.cells.take());
            entries.downcast::<Dictionary>().unwrap()
        };
        tests.refresh();
        let page = &self.cols[col].2[j];
        for i in self.users(page) {
            let strip = self.strip(i);
            let mut state = strip.state.lock();
            let (live, pending, seen, ..) = &mut *state;
            if !live.overlaps_range(page.rows.clone()) {
                continue;
            }
            if pending
                .iter()
                .any(|&id| eligible(id) && self.joint_miss(d, i, id, &dict))
            {
                Event::zones_dict.add(1);
                *live = live.difference(&RowSet::from_range(page.rows.clone()));
                for mark in seen {
                    mark.restrict(live);
                }
            }
        }
        Ok(())
    }

    pub(super) fn apply_entries(
        &self,
        d: &Scheduler,
        i: usize,
        buy: &Purchase,
        now: &dyn Fn() -> u64,
    ) -> VortexResult<()> {
        let strip = self.strip(i);
        let id = ConditionId(buy.index as u32);
        let start = now();
        let mut state = strip.state.lock();
        d.program.query.conditions.refresh();
        let hit = self.dictionary(d, i, id, &mut state.0)?;
        let seen = &mut state.2[id.0 as usize];
        seen.entries = true;
        drop(state);
        let age = d.program.rates[&Work(Goal::Test(id))]
            .get(buy.version)
            .opportunities;
        buy.finish(hit, hit, now().saturating_sub(start), Some(age));
        Ok(())
    }

    pub(super) fn apply_proof(
        &self,
        d: &Scheduler,
        push: &SendWork<'_>,
        fields: &mut Fields,
        i: usize,
        (index, buy): ((usize, usize), &Arc<Purchase>),
        now: &dyn Fn() -> u64,
    ) -> VortexResult<()> {
        let Some(maps) = self.by_strip[i][index.0].upgrade() else {
            return Ok(());
        };
        let range = &maps.range;
        let Table {
            col,
            kind,
            cell,
            args,
            installed,
            owner,
            ..
        } = &maps.cold[index.1];
        let id = ConditionId(buy.index as u32);
        let program = &d.program;
        // Install the table once, under the same lock as a moving bound's
        // refresh. All later stretches see it through the ordinary proofs.
        if !installed.load(Acquire) {
            let mut tables = self.tables.lock();
            if i >= self.through.load(Acquire) {
                return Ok(());
            }
            if !installed.load(Relaxed) {
                // Learn once over the scope the map answers. Its buyer's
                // stretch alone may see none of the pages it rules out.
                let started = now();
                let previous = self.proofs.load();
                let tests = previous.as_ref().unwrap();
                let before = self.undecided(range, tests, id);
                let inputs = std::mem::take(&mut *args.lock());
                let read = |s: &Address| io::bytes(&inputs, s);
                let scope = owner.as_ref().map_or(&self.scope, |(s, _)| s.as_ref());
                let at = Arrived::new(&read, &program.ctx, scope);
                let (mut decided, mut rejected) = (0, 0);
                let next = if *kind == Kind::Index {
                    if let Some(value) = at.value(cell)? {
                        let answer = value
                            .downcast_ref::<crate::plan::Candidates>()
                            .ok_or_else(|| vortex_err!("unexpected index result type"))?;
                        let proof = &mut Arc::make_mut(&mut tables.answers)[id.0 as usize].0;
                        answer.apply(range, &mut proof.accept, &mut proof.reject)?;
                        tables.excluded = tables
                            .excluded
                            .union(&tables.answers[id.0 as usize].0.reject);
                        Some(tables.answers.clone())
                    } else {
                        None
                    }
                } else if let Some(table) = program.table(cell, &at) {
                    // Keep catalog coordinates so tighter bounds can ask the same table again.
                    tables.bounds.push_at(
                        (range.clone(), vec![(*col, table, *kind)]),
                        owner.as_ref().map_or(0, |(_, offset)| *offset),
                    );
                    Some(program.judge(&mut tables)?)
                } else {
                    None
                };
                let more = at.missing.take();
                if !more.is_empty() {
                    let mut wave = inputs.clone();
                    wave.extend(scope.keyed(more).0);
                    *args.lock() = wave.clone();
                    fields
                        .wants
                        .push(Want::Metadata(i, Goal::Map(index), wave, buy.clone()));
                    return Ok(());
                }
                if let Some(next) = next {
                    let proof = &next[id.0 as usize].0;
                    rejected = before.intersect(&proof.reject).len();
                    decided = before.len()
                        - before
                            .difference(&proof.reject)
                            .difference(&proof.accept)
                            .len();
                    self.proofs.store(Some(next));
                }
                installed.store(true, Release);
                drop(tables);
                let elapsed = now().saturating_sub(started);
                Event::map_ns.add(elapsed);
                if !before.is_empty() && buy.version == program.query.conditions.get(id).revision()
                {
                    let rows = before.len() as f64;
                    let age = program.rates[&Work(Goal::Test(id))]
                        .get(buy.version)
                        .opportunities;
                    buy.finish(
                        decided as f64 / rows,
                        rejected as f64 / rows,
                        elapsed,
                        Some(age),
                    );
                }
            }
        }
        self.choose(d, push, fields, false, i)
    }
}

impl Inputs {
    /// Offers dictionary entries as a separate read only when the byte gap to every unread code
    /// span on the same source exceeds `Scheduler::gap_limit()`; otherwise fetching entries first
    /// would split a coalescable read and add a round trip.
    pub(super) fn entries(&self, d: &Scheduler) -> Option<&[io::Arg]> {
        let entries = &self.args[self.direct..];
        if self.finer.is_some()
            || !matches!(self.plan.shape(), Shape::Dict { .. })
            || entries.iter().all(|(_, s)| s.get().is_some())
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
                if y.span.offset.saturating_sub(x.offset + u64::from(x.len)) <= gap {
                    return None;
                }
            }
        }
        Some(entries)
    }
}

impl Program {
    // A predicate on one logical field may still need multiple physical
    // inputs. Only price entries that can decide the entire test.
    pub(super) fn dictionary_column(&self, id: ConditionId) -> Option<usize> {
        let test = self.query.conditions.get(id);
        let [col] = test.input.columns[..] else {
            return None;
        };
        let field = &self.query.columns[col];
        (!test.is_advice() && !field.dtype.is_struct() && test.decided_by() == Some(&field.path))
            .then_some(col)
    }
}
