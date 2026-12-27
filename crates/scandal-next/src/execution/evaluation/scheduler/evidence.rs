//! Until a slot is required, the coarse spans are a price, not a subscription.
use super::*;
use crate::plan::Cell;

pub(in crate::execution::evaluation::scheduler) struct Inputs {
    pub(super) plan: Arc<ColumnPlan>,
    pub(super) base: u64,
    pub(in crate::execution::evaluation::scheduler) args: Args,
    pub(super) new_bytes: usize,
    pub(super) retry_bytes: usize,
    pub(super) held: Vec<Arc<crate::decode::Shared>>,
    finer: Option<Cell<Arc<ColumnPlan>>>,
}

impl Inputs {
    // A keyed span can still be waiting for its first subscriber.
    // Pricing counts any unlanded bytes.
    pub(super) fn unread(args: &Args) -> f64 {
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
        let plan = crate::decode::page_inputs(&node, rows, scope, &mut spans, &mut cells)?;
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
        d.program.rates.rcu(|old| {
            let mut book = Book::clone(old);
            book.record_width(col, fine.rows().div_ceil(pages.max(1) as u64));
            Arc::new(book)
        });
        let records = matches!(fine.shape(), Shape::Concat { .. }) && pages as u64 == stream.rows();
        if records
            && d.io.whole(stream, self.base, rows, d.reads)
        {
            *self = Self::new(self.plan.clone(), self.base, &rows.shifted_back(self.base), at.scope)?;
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

impl Scheduler {
    // The next wave waits only for the part of a trip that queued work cannot cover.
    fn wait_bytes(&self) -> u64 {
        self.io.link
            .estimate()
            .round_trip_bytes()
            .saturating_sub(self.io.bytes.load(Relaxed))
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
                let saved = Inputs::unread(&input.args) * ((n - covered) as f64 / n as f64);
                let wait = if bytes > 0. { d.wait_bytes() } else { 0 };
                if saved > bytes + wait as f64 {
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
        fields: &mut Fields,
    ) -> VortexResult<bool> {
        let test = d.program.query.conditions.get(id);
        let [col] = test.input.columns[..] else {
            return Ok(false);
        };
        let Some(path) = test.decided_by().filter(|_| !test.is_advice()) else {
            return Ok(false);
        };
        // A single physical input can be a validity stream or the only
        // child of a struct. Neither dictionary describes the parent.
        let field = &d.program.query.columns[col];
        if field.dtype.is_struct() || path != &field.path {
            return Ok(false);
        }
        let goal = Goal::Test(id);
        let generation = test.generation();
        let rate = d
            .program
            .rates
            .load()
            .return_on(goal, generation, path, Kind::Dictionary);
        if rate == Some(0.) {
            return Ok(false);
        }
        let column = &self.cols[col];
        let mut pending = vec![];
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
                tried += page.end - page.start;
                saved += proof.reject.len();
                *live = live.difference(&proof.reject);
            } else {
                // Only already priced page inputs. A later wave or a
                // dictionary packed with its codes goes through Open.
                let missing = at.missing.take();
                let entries = self.scope.keyed(missing).0;
                let codes = Inputs::unread(&input.args) - Inputs::unread(&entries);
                let wait = d.wait_bytes() as f64;
                // Hiding a wait behind queued work does not make a second
                // request free. Trial only independently readable entries.
                let split = || {
                    let gap = d.gap();
                    input.args.iter().any(|(a, cell)| {
                        cell.get().is_none()
                            && !entries.iter().any(|(b, _)| a == b)
                            && entries.iter().any(|(b, _)| {
                                if a.source != b.source {
                                    return false;
                                }
                                let (x, y) = if a < b {
                                    (a.span, b.span)
                                } else {
                                    (b.span, a.span)
                                };
                                y.offset.saturating_sub(x.offset + u64::from(x.len))
                                    <= gap.min(y.len.into())
                            })
                    })
                };
                if codes > 0.
                    && rate.is_none_or(|p| p * (codes + wait) > wait)
                    && !split()
                    && entries
                        .iter()
                        .all(|(a, _)| input.args.iter().any(|(b, _)| a == b))
                {
                    pending.extend(entries);
                }
            }
        }
        if tried > 0 {
            d.program.rates.rcu(|old| {
                let mut book = Book::clone(old);
                book.observed((goal, generation), path, Kind::Dictionary, tried, saved);
                Arc::new(book)
            });
        }
        if pending.is_empty() {
            return Ok(false);
        }
        fields.push(Want::Values(i, pending));
        Ok(true)
    }

    fn undecided(&self, range: &Range<u64>, tests: &Tests, id: ConditionId) -> RowSet {
        let mut before = RowSet::from_range(range.clone());
        if let Some(rows) = &self.selected {
            before = before.intersect(rows)
        }
        for (_, _, reject) in tests {
            before = before.difference(reject)
        }
        before.difference(&tests[id.0 as usize].1)
    }

    /// Compare proofs independently of the order of exact tests. A map
    /// can spare every input of its test, including other columns.
    pub(super) fn proof(
        &self,
        d: &Scheduler,
        state: &Facts,
        next: ConditionId,
        fields: &mut Fields,
    ) -> Option<usize> {
        let program = &d.program;
        let book = program.rates.load();
        let wait = d.wait_bytes() as f64;
        let facts = self.proofs.load();
        let tests = &facts.as_ref().unwrap().1;
        let (id, index, _, trial, overlap) = state
            .1
            .iter()
            .filter_map(|&id| {
                let test = program.query.conditions.get(id);
                if test.can_fail() {
                    return None;
                }
                let needed = state.0.difference(&tests[id.0 as usize].1);
                // Advice can only reject. Each row it decides also leaves
                // every other test. Count a shared column just once.
                let mut columns = test.input.columns.clone();
                if test.is_advice() {
                    for &other in &state.1 {
                        for &col in &program.query.conditions.get(other).input.columns {
                            if !columns.contains(&col) {
                                columns.push(col)
                            }
                        }
                    }
                }
                let goal = Goal::Test(id);
                let generation = test.generation();
                self.cold
                    .iter()
                    .enumerate()
                    .filter_map(|(index, table)| {
                        let Table {
                            range,
                            col,
                            kind,
                            args,
                            installed,
                            ..
                        } = table;
                        if installed.load(Acquire) {
                            return None;
                        }
                        if !test.input.columns.contains(col)
                            || *kind == Kind::Membership && test.membership().is_none()
                            || !needed.overlaps_range(range.clone())
                        {
                            return None;
                        }
                        // One trial per kind. Stretches under the same map
                        // share its answer even before the request goes out.
                        if table.buyer.get().is_some() {
                            return Some((id, index, f64::INFINITY, false, None));
                        }
                        let path = &program.query.columns[*col].path;
                        let rate = book.return_on(goal, generation, path, *kind);
                        let cost = Inputs::unread(args);
                        let mut shared = false;
                        let mut coarse = 0.;
                        let mut first = None;
                        for &c in &columns {
                            for j in covering(&self.cols[c], range) {
                                if !needed.overlaps_range(self.cols[c].2[j].rows.clone()) {
                                    continue;
                                }
                                let page = self.inputs[c][j].lock();
                                let Some(input) = page.as_ref() else { continue };
                                shared |= args
                                    .iter()
                                    .all(|(a, _)| input.args.iter().any(|(b, _)| a == b));
                                let bytes = Inputs::unread(&input.args);
                                if c == *col && input.finer.is_none() && bytes > 0. {
                                    first.get_or_insert((j, bytes));
                                }
                                coarse += bytes;
                            }
                        }
                        // A vocabulary that the page itself needs is already a required
                        // read. Let it rule out the codes before asking for them.
                        if shared && coarse > cost {
                            return Some((id, index, f64::INFINITY, false, None));
                        }
                        // For an untried source use the upper bound on avoidable work once.
                        let saved = rate.map_or(coarse, |p| p * (coarse + wait));
                        // Overlap a first trial with the exact read we
                        // would make anyway. Price later live pages at
                        // that page's unread size without opening them.
                        if id == next
                            && rate.is_none()
                            && cost > 0.
                            && saved <= cost + wait
                            && d.reads > 1
                            && d.workers > 1
                            && !d.prefix
                            && let Some((j, bytes)) = first
                        {
                            let live = self.undecided(range, tests, id);
                            let pages = &self.cols[*col];
                            let later = covering(pages, range)
                                .filter(|&k| k > j && live.overlaps_range(pages.2[k].rows.clone()))
                                .count();
                            let tail = later as f64 * bytes;
                            if tail > cost {
                                return Some((id, index, tail / cost, true, Some((*col, j))));
                            }
                        }
                        let cost = if cost == 0. { 0. } else { cost + wait };
                        (coarse > 0. && saved > cost).then_some((
                            id,
                            index,
                            saved / cost,
                            rate.is_none(),
                            None,
                        ))
                    })
                    .max_by(|a, b| a.2.total_cmp(&b.2))
            })
            .max_by(|a, b| a.2.total_cmp(&b.2))?;
        if trial {
            let Table { col, kind, .. } = &self.cold[index];
            let path = &program.query.columns[*col].path;
            let goal = Goal::Test(id);
            let generation = program.query.conditions.get(id).generation();
            let mut won = false;
            program.rates.rcu(|old| {
                let mut book = Book::clone(old);
                won = book.trial(goal, generation, path, *kind);
                Arc::new(book)
            });
            if !won {
                return None;
            }
        }
        if let Some((col, page)) = overlap {
            fields.push(Want::Page(col, page, false));
        }
        self.cold[index].buyer.get_or_init(|| id);
        Some(index)
    }

    pub(super) fn apply_proof(
        &self,
        d: &Scheduler,
        push: &SendWork<'_>,
        fields: &mut Fields,
        i: usize,
    ) -> VortexResult<()> {
        let strip = self.strip(i);
        let trial = strip.trial.lock().take();
        let Some(index) = trial else {
            return self.choose(d, push, fields, Goal::Entries, i, None);
        };
        let Table {
            range,
            col,
            kind,
            cell,
            args,
            buyer,
            installed,
        } = &self.cold[index];
        let id = *buyer.get().unwrap();
        let program = &d.program;
        let path = &program.query.columns[*col].path;
        let generation = program.query.conditions.get(id).generation();
        // Install the table once, under the same lock as a moving bound's
        // refresh. All later stretches see it through the ordinary proofs.
        if !installed.load(Acquire) {
            let mut tables = self.tables.lock();
            if !installed.load(Relaxed) {
                // Learn once over the scope the map answers. Its buyer's
                // stretch alone may see none of the pages it rules out.
                let previous = self.proofs.load();
                let tests = &previous.as_ref().unwrap().1;
                let before = self.undecided(range, tests, id);
                let read = |s: &Address| io::bytes(args, s);
                let at = Arrived::new(&read, &program.ctx, &self.scope);
                let mut decided = 0;
                if let Some(table) = program.table(cell, &at) {
                    let first = tables.len();
                    tables.push((range.clone(), vec![(*col, table)]));
                    let version = d.proof_version();
                    // Each map proves its own accept and reject sets. A
                    // stable filter need only see the newly arrived map.
                    let stable = previous.as_ref().unwrap().0 == version;
                    let mut next =
                        program.judge(if stable { &tables[first..] } else { &tables })?;
                    if stable {
                        for ((_, yes, no), (_, accepted, rejected)) in next.iter_mut().zip(tests) {
                            *yes = yes.union(accepted);
                            *no = no.union(rejected);
                        }
                    }
                    let (_, accept, reject) = &next[id.0 as usize];
                    decided = before.len() - before.difference(reject).difference(accept).len();
                    self.proofs.store(Some(Arc::new((version, next))));
                }
                installed.store(true, Release);
                drop(tables);
                program.rates.rcu(|old| {
                    let mut book = Book::clone(old);
                    book.observed(
                        (Goal::Test(id), generation),
                        path,
                        *kind,
                        before.len(),
                        decided,
                    );
                    Arc::new(book)
                });
            }
        }
        let mut state = strip.state.lock();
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
