//! Compare the work left after one legal step. With the same exact
//! obligations as the baseline, maximize nanoseconds saved minus spent.
use super::*;
use crate::plan::Need;
use smallvec::SmallVec;

enum Next {
    Exact(usize),
    Values(Args),
    Map(usize, Option<usize>),
}

impl File {
    /// A settled stretch only admits new advice on resident columns.
    pub(super) fn pick(
        &self,
        d: &Scheduler,
        i: usize,
        state: &Facts,
        fields: Option<&mut Fields>,
    ) -> Option<usize> {
        let program = &d.program;
        let book = program.rates.load();
        let link = d.io.link.estimate();
        let queued = d.io.bytes.load(Relaxed);
        let cost = |bytes, trips, cpu| link.cost_ns(bytes, trips, queued, cpu);
        let tests = &program.query.conditions;
        let proofs = self.proofs.load();
        let facts = &proofs.as_ref().unwrap().1;
        let span = &self.strips[i].0;
        let mut work = SmallVec::<[_; 4]>::new();
        let (mut transfer, mut compute) = (0., 0.);
        for &id in &state.1 {
            let rows = state.0.difference(&facts[id.0 as usize].1);
            let cpu = |goal| {
                let (fixed, unit) = book.recipe(goal).unwrap_or_default();
                fixed + unit * rows.len() as f64
            };
            let mut ns = cpu(Goal::Test(id));
            let mut unread = vec![];
            for &col in &tests.get(id).input.columns {
                let column = &self.cols[col];
                for j in covering(column, span) {
                    let page = &column.2[j];
                    if page.get().is_some() || !rows.overlaps_range(page.rows.clone()) {
                        continue;
                    }
                    ns += cpu(Goal::Open(column.0));
                    if let Some(input) = self.inputs[col][j].lock().as_ref() {
                        extend(&mut unread, &input.args);
                    }
                }
            }
            let bytes = Inputs::unread(&unread);
            transfer += bytes;
            compute += ns;
            work.push((rows, bytes, ns));
        }

        let mut best = None;
        for (k, &id) in state.1.iter().enumerate() {
            let test = tests.get(id);
            let earlier = test.must_follow();
            if state.1.iter().any(|other| earlier.contains(&other.0)) {
                continue;
            }
            let (rows, bytes, cpu) = &work[k];
            let own = cost(*bytes, 0., *cpu);
            let read = cost((transfer - bytes).max(0.), 0., 0.);
            let evaluate = (compute - cpu).max(0.);
            let rest = read + evaluate;
            let goal = Goal::Test(id);
            let (_, cut, empty) = book.filter(goal, 0);
            // A rejected row spares evaluation. A page is saved only
            // when nothing still needs it.
            let saved = cut * evaluate + empty.unwrap_or(cut) * read;
            let mut offer = |action, gain: f64| {
                if best.as_ref().is_none_or(|&(_, _, score)| gain > score) {
                    best = Some((k, action, gain));
                }
            };
            // An optional exact hint cannot force the projected keys
            // ahead of a required predicate that could spare them.
            if *bytes == 0.
                || !test.is_advice()
                || state.1.iter().all(|&t| tests.get(t).is_advice())
            {
                offer(Next::Exact(k), saved);
            }
            if fields.is_none() || test.can_fail() || *bytes == 0. {
                continue;
            }
            let generation = test.generation();
            let rate = |col: usize, kind| {
                book.return_on(goal, generation, &program.query.columns[col].path, kind)
                    .unwrap_or(1.)
            };
            if let [col] = test.input.columns[..]
                && !test.is_advice()
                && !program.query.columns[col].dtype.is_struct()
                && test.decided_by() == Some(&program.query.columns[col].path)
                && let p = rate(col, Kind::Dictionary)
                && p > 0.
                && let Some((entries, codes)) = self.entries(d, col, span, rows)
            {
                // Both paths need the entries. Only a miss exposes a
                // subsequent wave for the codes.
                offer(
                    Next::Values(entries),
                    p * (cost(codes, 0., *cpu) + rest) - cost(0., 1. - p, 0.),
                );
            }
            for (index, table) in self.cold.iter().enumerate() {
                let Table {
                    col,
                    kind,
                    range,
                    args,
                    installed,
                    ..
                } = table;
                if installed.load(Acquire)
                    || !test.input.columns.contains(col)
                    || *kind == Kind::Membership && test.membership().is_none()
                    || !rows.overlaps_range(range.clone())
                {
                    continue;
                }
                // Join the same decision even before its bytes go out.
                if table.buyer.get().is_some() {
                    offer(Next::Map(index, None), f64::INFINITY);
                    continue;
                }
                let p = rate(*col, *kind);
                if p == 0. {
                    continue;
                }
                let column = &self.cols[*col];
                let Some(j) = covering(column, span).find(|&j| {
                    let page = &column.2[j];
                    page.get().is_none()
                        && rows.overlaps_range(page.rows.clone())
                        && range.start < page.rows.end
                        && page.rows.start < range.end
                }) else {
                    continue;
                };
                let slot = self.inputs[*col][j].lock();
                let Some(input) = slot.as_ref() else { continue };
                let first = Inputs::unread(&input.args);
                let shared = args
                    .iter()
                    .all(|(a, _)| input.args.iter().any(|(b, _)| a == b));
                let map = Inputs::unread(args);
                let later = if d.prefix || range.end <= span.end && range.start >= span.start {
                    0.
                } else {
                    let live = self.undecided(range, facts, id);
                    let count = covering(column, range)
                        .filter(|&k| {
                            let page = &column.2[k];
                            page.get().is_none()
                                && live.overlaps_range(page.rows.clone())
                                && self
                                    .users(page)
                                    .next()
                                    .is_some_and(|s| self.position(s) > self.position(i))
                        })
                        .count();
                    // Sample only the page's own stream. A shared
                    // vocabulary is paid once by the first page.
                    let direct = match input.plan.shape() {
                        Shape::Dict { codes, .. }
                            if matches!(codes.shape(), Shape::Concat { .. })
                                && matches!(column.1.shape(), Shape::Dict { .. }) =>
                        {
                            codes.get(j).ok().and_then(|part| part.coarse_bytes())
                        }
                        _ => input.plan.coarse_bytes(),
                    };
                    count as f64 * first.min(direct.unwrap_or(0) as f64)
                };
                let other = if test.is_advice() || *kind == Kind::Membership {
                    rest
                } else {
                    saved
                };
                let credit = own + other + cost(later, 0., 0.);
                let paid = if shared { p * map } else { map };
                let trips = if map == 0. {
                    0.
                } else if shared {
                    1. - p
                } else {
                    1.
                };
                offer(Next::Map(index, None), p * credit - cost(paid, trips, 0.));
                if later > 0.
                    && first > 0.
                    && !shared
                    && input.finer.is_none()
                    && !d.prefix
                    && d.reads > 1
                    && d.workers > 1
                {
                    offer(
                        Next::Map(index, Some(j)),
                        p * (credit - cost(first, 0., 0.)) - cost(map, 0., 0.),
                    );
                }
            }
        }
        let (k, next, _) = best.expect("a legal exact test");
        match next {
            Next::Exact(index) => return Some(index),
            Next::Values(args) => fields.unwrap().push(Want::Values(i, args)),
            Next::Map(index, overlap) => {
                let fields = fields.unwrap();
                let table = &self.cold[index];
                table.buyer.get_or_init(|| state.1[k]);
                *self.strip(i).trial.lock() = Some(index);
                fields.push(Want::Proof(i, index));
                if let Some(j) = overlap {
                    fields.push(Want::Page(table.col, j, false));
                }
            }
        }
        None
    }

    /// Expose only independently readable entries. Never split a read
    /// the device would join or bypass an unresolved refinement.
    fn entries(
        &self,
        d: &Scheduler,
        col: usize,
        span: &Range<u64>,
        rows: &RowSet,
    ) -> Option<(Args, f64)> {
        let mut pending = vec![];
        let mut all = vec![];
        for j in covering(&self.cols[col], span) {
            if !rows.overlaps_range(self.cols[col].2[j].rows.clone()) {
                continue;
            }
            let slot = self.inputs[col][j].lock();
            let Some(input) = slot.as_ref().filter(|p| p.finer.is_none()) else {
                continue;
            };
            let Shape::Dict { values, .. } = input.plan.shape() else {
                continue;
            };
            let mut spans = vec![];
            crate::decode::needs(
                &[Need::Value(values.entries().erase())],
                &self.scope,
                &mut spans,
                &mut vec![],
            );
            let entries = self.scope.keyed(spans).0;
            if Inputs::unread(&entries) == 0.
                || !entries
                    .iter()
                    .all(|(a, _)| input.args.iter().any(|(b, _)| a == b))
            {
                continue;
            }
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
            if !split() {
                extend(&mut pending, &entries);
                extend(&mut all, &input.args);
            }
        }
        let codes = Inputs::unread(&all) - Inputs::unread(&pending);
        (codes > 0.).then_some((pending, codes))
    }
}

fn extend(out: &mut Args, args: &Args) {
    for (addr, slot) in args {
        if slot.get().is_none() && !out.iter().any(|(a, _)| a == addr) {
            out.push((addr.clone(), slot.clone()));
        }
    }
}
