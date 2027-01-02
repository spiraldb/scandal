//! A file is installed once, when its footer finishes. The last handoff releases it.
use super::*;
#[path = "memory.rs"]
pub(super) mod memory;
use crate::plan::AnyCell;
use crate::query::Frozen;
#[path = "advice.rs"]
mod advice;
#[path = "decide.rs"]
mod decide;
#[path = "reduce.rs"]
mod reduce;

#[path = "finish.rs"]
mod finish;
#[path = "inputs.rs"]
mod inputs;
#[path = "price.rs"]
pub(super) mod price;
#[path = "winners.rs"]
pub(super) mod winners;
pub(super) use inputs::Inputs;

#[path = "order.rs"]
pub(super) mod order;

/// Maps for a row range share the same last user. A cold map can become
/// resident after some of those users have finished.
#[derive(Default)]
pub(super) struct Maps {
    range: Range<u64>,
    cold: Vec<Table>,
    delivering: AtomicUsize,
    left: AtomicUsize,
}

struct Table {
    col: usize,
    kind: Kind,
    index: Option<(ConditionId, u64)>,
    owner: Option<(Arc<Scope>, u64)>,
    cell: Arc<dyn AnyCell>,
    args: Mutex<Args>,
    buyer: Mutex<std::sync::Weak<Purchase>>,
    installed: AtomicBool,
}

struct PlanInputs<T = Inputs> {
    slot: crate::values::Mutex<PageInput<T>>,
    retained: AtomicUsize,
}

// A neighbour can supply an edge before the first charge. Decode can
// later take the input out of the slot without reopening installation.
struct PageInput<T> {
    input: Option<T>,
    charged: bool,
}

impl<T> PlanInputs<T> {
    fn new(users: usize) -> Self {
        Self {
            slot: crate::values::Mutex::new(PageInput {
                input: None,
                charged: false,
            }),
            retained: AtomicUsize::new(users),
        }
    }

    fn lock(&self) -> crate::values::MutexGuard<'_, PageInput<T>> {
        crate::values::lock(&self.slot)
    }

    fn install(
        &self,
        make: impl FnOnce() -> VortexResult<T>,
    ) -> VortexResult<Option<crate::values::MutexGuard<'_, PageInput<T>>>> {
        let mut slot = self.lock();
        if slot.charged {
            return Ok(None);
        }
        if slot.input.is_none() {
            slot.input = Some(make()?);
        }
        slot.charged = true;
        Ok(Some(slot))
    }
}

#[cfg(all(test, scandal_loom, feature = "loom"))]
mod models {
    use super::PlanInputs;
    use loom::{sync::Arc, thread};

    #[test]
    fn loom_shared_page_install() {
        loom::model(|| {
            let page = Arc::new(PlanInputs::new(2));
            let require = |p: Arc<PlanInputs<u8>>| {
                let charged = p.install(|| Ok(42)).unwrap().is_some();
                assert_eq!(p.lock().input, Some(42));
                charged
            };
            let other = page.clone();
            let worker = thread::spawn(move || require(other));
            assert_ne!(require(page), worker.join().unwrap());
        });
    }
}

pub(super) struct File {
    visits: OnceLock<Vec<order::Visit>>,
    g: usize,
    base: u64,
    partial: Option<ArrayRef>,
    end: u64,
    at: u64,
    rows: u64,
    cols: Vec<Column>,
    histogram_column: Option<usize>,
    known: Arc<[Arc<[Page]>]>,
    strips: planning::Layout,
    tables: Mutex<plan::Tables>,
    by_strip: Vec<smallvec::SmallVec<[std::sync::Weak<Maps>; 1]>>,
    proofs: ArcSwapOption<Answers>,
    partition: OnceLock<Partition>,
    through: AtomicUsize,
    unvisited: AtomicUsize,
    remaining: AtomicUsize,
    inputs: Vec<Vec<PlanInputs>>,
    selected: Option<RowSet>,
    ranked: bool,
    pub(super) scope: Scope,
}
impl File {
    fn maps(&self, i: usize) -> impl Iterator<Item = Arc<Maps>> {
        self.by_strip
            .get(i)
            .into_iter()
            .flatten()
            .filter_map(|map| {
                #[cfg(test)]
                super::tests::MAP_VISITS.set(super::tests::MAP_VISITS.get() + 1);
                map.upgrade()
            })
    }
}

struct Projection {
    rows: RowSet,
    spans: Vec<Range<u64>>,
    pending: Mutex<Vec<Delivery>>,
}

pub(crate) struct Strip {
    decision: Decision,
    state: Mutex<Facts>,
    missing: AtomicUsize,
    left: AtomicUsize,
    projection: OnceLock<Projection>,
    bins: OnceLock<(ConditionId, scandal_vortex_kernels::histogram::BinFilter)>,
    reading: Mutex<Vec<Option<Arc<Frozen>>>>,
    ahead: Mutex<Option<bool>>,
    mark: Mark,
    gate: AtomicUsize,
}

// Price only the work still divisible at this point.
enum Remaining {
    Tests(u64),
    Assembly(u64, f64),
    Delivery,
}

impl Scheduler {
    fn shares(&self, lanes: usize, remaining: Remaining) -> impl Fn(u64) -> usize {
        let program = &self.program;
        let turn = self.cover().0 as f64;
        let movement = match self.movement.load(Relaxed) {
            0 => 1_000.,
            ns => ns as f64,
        };
        // Until a batch has been made use the current setup time. A coarse
        // clock can give every step within a turn the same timestamp.
        let (mut cpu, mut turns, assembly, saved) = match remaining {
            Remaining::Delivery => (0., 1, 0., 0.),
            Remaining::Tests(setup) | Remaining::Assembly(setup, _) => {
                let groups = program.rates[&Work(Goal::Groups)].get(0);
                let (rate, saved, _) = groups.filter();
                let setup = if setup == 0 { movement } else { setup as f64 };
                (
                    rate.unwrap_or(1.),
                    2,
                    groups.mean_ns().unwrap_or(setup),
                    saved,
                )
            }
        };
        if let Remaining::Tests(_) = remaining {
            for c in program.query.conditions.iter() {
                if c.page_test().is_none() {
                    cpu += program.rates[&Work(Goal::Test(c.id()))]
                        .get(c.revision())
                        .filter()
                        .0
                        .unwrap_or(1.);
                }
                turns += 1;
            }
        }
        let host = match self.host.load(Relaxed) {
            0 => assembly,
            ns => ns as f64,
        };
        let dispatch = movement * turns as f64;
        let ready = self.scan.stock() as f64 * turn + self.output.len() as f64 * host;
        let workers = self.workers as f64;
        let (output, extra) = if let Remaining::Tests(_) = remaining {
            (0., assembly + host)
        } else if program.query.is_aggregate() {
            (1. - saved, assembly + host)
        } else {
            let rate = program.rates[&Work(Goal::Host)].get(0).filter().0;
            let columns = program.query.input.columns.len().max(1) as f64;
            let repeated = match remaining {
                Remaining::Assembly(_, slots) => slots / columns,
                _ => 0.,
            };
            // Apportion measured return time between rows and the domain
            // exported once per batch. Initially price one unit per field.
            let row = rate.map_or(columns, |ns| {
                if host <= 0. || repeated == 0. {
                    ns
                } else {
                    ns * host / (host + ns * repeated)
                }
            });
            cpu += row;
            (
                1.,
                assembly + row * repeated + if rate.is_none() { host } else { 0. },
            )
        };
        move |rows| {
            let work = rows as f64 * cpu;
            let batches = (rows as f64 * output / program.batch as f64).ceil() as usize;
            finish::shares(
                lanes,
                work,
                (ready + work) / workers,
                dispatch,
                batches,
                extra,
            )
        }
    }

    // Bound a worker's share by the host's maximum output rows.
    fn batch(&self, rows: u64, lanes: usize) -> u64 {
        rows.div_ceil(lanes as u64).clamp(1, self.program.batch)
    }

    #[expect(
        clippy::single_range_in_vec_init,
        reason = "One interval, including its boundaries, is the input."
    )]
    pub(super) fn describe(
        &self,
        g: usize,
        expose: &Expose<'_>,
        after: &Await<'_, Op, Seat, vortex_error::VortexError>,
        elapsed: impl Fn() -> u64,
    ) -> VortexResult<()> {
        let program = &self.program;
        let op = (g, Goal::Describe);
        // An exact count or dense catalog may settle the whole reduction before we visit a group.
        if g == 0
            && !self.prefix
            && program.query.rows.is_none()
            && program.query.conditions.len() == usize::from(program.query.deletes)
            && let Output::Aggregate { keys, requests } = program.query.output()
            && keys.is_empty()
            && let Some((answer, live)) = program
                .plan
                .bound_scalar_partial(requests, &mut program.ctx.clone())
        {
            if let Some(credit) =
                self.output_credit(op, &answer, &[], || after.delay((op, None), 0))
            {
                Event::rows_considered.add(live);
                self.scan.partition().finish();
                self.enqueue(Batch::new(0, RowSet::empty(), answer), credit);
            }
            return Ok(());
        }
        let (file, Range { start: base, end }, at, catalog) = self.groups[g].clone();
        let request = |args: &Args| {
            let mut pending = vec![];
            io::fetch(
                self,
                at,
                after,
                &mut pending,
                Some(((g, Goal::Describe), None)),
                0,
                args,
            );
            self.offer(pending);
        };
        let selected_rows = program.query.rows.as_ref().map(|set| {
            set.intersect(&RowSet::from_range(base..end))
                .shifted_back(base)
        });
        let opening = self.opening[g].lock().take();
        let (opening, mut tables) = match opening {
            Some((root, args, scope, t)) => (Some((root, args, scope)), *t),
            None => (
                None,
                plan::Tables {
                    catalog: Some(self.groups[g].clone()),
                    ..Default::default()
                },
            ),
        };
        let skip = selected_rows.as_ref().is_some_and(RowSet::is_empty)
            || program
                .judge(&mut tables)?
                .iter()
                .any(|(proof, ..)| proof.reject.len() == end - base);
        if !skip {
            for key in catalog.scope.orders() {
                tables.declare(program, 0..end - base, key);
            }
        }
        let (mut root, mut args, mut scope) = match opening {
            Some(turn) => turn,
            None => {
                self.records.file();
                if !skip {
                    Event::files_opened.add(1);
                }
                let child = match file {
                    // Never ask a format for what is excluded.
                    _ if skip => program.plan.clone(),
                    Some(i) => catalog.plan.get(i)?,
                    None => catalog.plan.clone(),
                };
                if g + 1 < self.groups.len() {
                    expose(g + 1, Goal::Describe, 0, at + end - base)
                }
                let mut scope = Scope::below(&catalog.scope);
                if !skip {
                    scope.list(child.objects());
                }
                (child, vec![], scope)
            }
        };
        let mut histogram_column = None;
        let mut considered = 0;
        let mut partial = None;
        let (mut rows, mut cols, mut strips, mut cold) = (0, vec![], vec![0..0], vec![]);
        if !skip {
            let mut live_rows = None;
            // The footer, then the layouts of the columns. Each turn asks for all it lacks.
            let read = |s: &Address| io::bytes(&args, s);
            let mut seen = Arrived::new(&read, &program.ctx, &scope);
            loop {
                if !self.prefix
                    && selected_rows.is_none()
                    && program.query.conditions.len() == usize::from(program.query.deletes)
                    && let Output::Aggregate { keys, requests } = program.query.output()
                    && keys.is_empty()
                    && let Some((mut state, live)) = root.scalar_state(
                        requests,
                        &mut program.ctx.clone(),
                        file.and_then(|i| catalog.plan.records()?.get(i)?.exact()),
                    )
                {
                    // A footer contributes to the same reduction as decoded
                    // rows. Its attained extrema can settle later groups.
                    live_rows = Some(live);
                    program.publish_extrema(&state);
                    partial = Some(state.flush_partials(group_by_field_names(0, requests.len()))?);
                    break;
                }
                if let Shape::Unopened(cell) = root.shape()
                    && let Some(v) = seen.value(&cell.erase())?
                {
                    let opened = root.refined(v.downcast_ref::<Arc<Plan>>().unwrap().clone())?;
                    tables.indexes(&root, 0..opened.rows());
                    root = opened;
                    if !root.objects().is_empty() {
                        drop(seen);
                        scope.list(root.objects());
                        seen = Arrived::new(&read, &program.ctx, &scope);
                    }
                } else if let Shape::Deletes { child, deleted } = root.shape()
                    && let Shape::Unopened(cell) = child.shape()
                    && !(child.is_dense()
                        && program.query.columns.len() == 1
                        && program.query.deletes)
                    && let Some(v) = seen.value(&cell.erase())?
                {
                    let inner = child.refined(v.downcast_ref::<Arc<Plan>>().unwrap().clone())?;
                    tables.indexes(&root, 0..inner.rows());
                    tables.indexes(child, 0..inner.rows());
                    root = Arc::new(Plan::deletes(inner, deleted.clone())?);
                } else {
                    break;
                }
            }
            // A dense unfiltered prefix needs only the groups through
            // its last possible row. Leave the remaining producers untouched.
            if self.prefix
                && !program.query.expands()
                && selected_rows.is_none()
                && program.query.conditions.len() == usize::from(program.query.deletes)
                && root.is_dense()
                && root.rows() > program.limit
                && let Shape::Concat { row_ends, .. } = root.shape()
            {
                let n = row_ends.partition_point(|&e| e < program.limit) + 1;
                if n < row_ends.len() {
                    let prefix = (0..n)
                        .map(|i| root.get(i))
                        .collect::<VortexResult<Vec<_>>>()?;
                    drop(seen);
                    scope.hold(root.held().to_vec());
                    root = Arc::new(Plan::concat(root.dtype().clone(), prefix)?);
                    seen = Arrived::new(&read, &program.ctx, &scope);
                }
            }
            let layout = if partial.is_none() && seen.missing.borrow().is_empty() && root.rows() > 0
            {
                program.columns_of(&root, &seen, &self.records, &mut tables)?
            } else {
                None
            };
            let judging = tables.probe.as_ref().map(|_| (scope.clock)());
            let (missing, held) = (seen.missing.take(), seen.held.take());
            if missing.is_empty()
                && let Some((c, s, found)) = layout
                && !s.is_empty()
                && let Some(more) =
                    program.zone_inputs(root.rows(), found, &seen, false, &mut tables)?
            {
                match if !self.prefix && selected_rows.is_none() {
                    program.answer(root.rows(), &mut tables, &c, &seen)?
                } else {
                    None
                } {
                    Some(answer) => partial = Some(answer),
                    None => (rows, cols, strips, cold) = (root.rows(), c, s, more),
                }
            }
            let mut wave = scope.keyed(missing).0;
            if let Some(buy) = &tables.probe {
                if let Some((.., (_, spans))) = cold.iter_mut().find(|t| t.4.0 == buy.index) {
                    wave.extend(scope.keyed(std::mem::take(spans)).0);
                } else if wave.is_empty() {
                    buy.finish(
                        f64::from(partial.is_some()),
                        0.,
                        (scope.clock)().saturating_sub(judging.unwrap()),
                        None,
                    );
                    tables.probe = None;
                }
            }
            if wave.is_empty()
                && !cold.is_empty()
                && !self.prefix
                && selected_rows.is_none()
                && program.query.conditions.is_empty()
                && let [column] = cols.as_slice()
                && let Shape::Leaf(leaf) = column.1.shape()
                && let Output::Aggregate { keys, requests } = program.query.output()
                && keys.is_empty()
                && requests
                    .iter()
                    .all(|r| r.is_row_count() || r.top_field_ordinal().is_some())
            {
                let mut spans = vec![];
                crate::decode::needs(leaf.inputs(), &scope, &mut spans, &mut vec![]);
                let data = scope.keyed(spans).0;
                // Step::More may have asked for a new range. Replaying the
                // declared inputs would bid for the same header indefinitely.
                let maps = cold.drain(..).map(|(.., missing)| missing);
                if let Some((probe, map)) = Price::new(self, 1).alternatives(
                    &scope,
                    &data,
                    maps,
                    &program.rates[&crate::execution::Question::Summaries],
                ) {
                    wave = map;
                    tables.probe = Some(probe);
                }
            }
            if !wave.is_empty() {
                scope.keep(seen.cells.take());
                args.extend(wave.iter().cloned());
                let mut opening = self.opening[g].lock();
                *opening = Some((root, args, scope, Box::new(tables)));
                drop(opening);
                request(&wave);
                return Ok(());
            }
            scope.hold(held);
            considered = live_rows.unwrap_or_else(|| root.rows());
            histogram_column = program.histogram_column(root.is_dense());
            if !self.ordered
                && let Some(answer) = partial.take()
            {
                let Some(credit) = self.output_credit(op, &answer, &[], || {
                    *self.opening[g].lock() = Some((
                        root,
                        args,
                        std::mem::take(&mut scope),
                        Box::new(std::mem::take(&mut tables)),
                    ));
                    after.delay((op, None), 0)
                }) else {
                    return Ok(());
                };
                self.enqueue(Batch::new(base, RowSet::empty(), answer), credit);
            }
        }
        if program.query.conditions.is_empty() {
            cold.clear()
        }
        // Split the row work, never the physical page. The other open
        // stretches (including those expected in unopened files) share the workers.
        // Every stretch gets this width. Rounding up prices a second
        // wave of work as if it ran alongside the first.
        let lanes = self.workers / self.spans(strips.len()).max(1);
        // With no tests to distribute, split projections at assembly when
        // the decoded pages reveal which dictionary domains would be repeated.
        let defer_projection = program.query.conditions.is_empty()
            && matches!(program.query.output(), Output::Project(_));
        // A histogram covers one physical page. Defer splitting until assembly,
        // when we know whether the codec could count the page directly.
        if lanes > 1
            && rows > 0
            && !defer_projection
            && !histogram_column.is_some_and(|index| {
                matches!(
                    cols[index].1.shape(),
                    Shape::Dict { .. }
                        | Shape::Packed(_)
                        | Shape::Unopened(_)
                        | Shape::Concat { .. }
                )
            })
        {
            let share = self.shares(lanes, Remaining::Tests(elapsed()));
            strips = strips
                .into_iter()
                .flat_map(|r| {
                    let n = r.end - r.start;
                    let live = selected_rows
                        .as_ref()
                        .map_or(n, |set| set.intersect(&RowSet::from_range(r.clone())).len());
                    let width = n.div_ceil(share(live) as u64).max(1);
                    let end = r.end;
                    r.step_by(width as usize)
                        .map(move |start| start..end.min(start.saturating_add(width)))
                })
                .collect();
        }
        let mut indexes = Vec::new();
        let inherited = catalog
            .ancestors()
            .filter(|c| rows > 0 && matches!(c.plan.shape(), Shape::Concat { .. }))
            .flat_map(|c| {
                c.plan
                    .indexes()
                    .map(move |index| (0..rows, index.clone(), Some(c)))
            });
        for (range, index, parent) in tables
            .indexes
            .drain(..)
            .map(|(r, i)| (r, i, None))
            .chain(inherited)
        {
            if let Some(test) = program.query.conditions.iter().find(|c| index.matches(c))
                && let Some(&col) = test.input.columns.first()
            {
                let owner = parent.map(|p| (p.scope.clone(), p.local(&(base..end)).start));
                let at = parent.map_or(&scope, |p| p.scope.as_ref());
                vortex_ensure!(
                    !index.snapshot.revision.is_empty()
                        && matches!(at.names.source(index.object), scope::Source::Named(pin, _) if *pin == index.snapshot),
                    "index snapshot mismatch for object {}",
                    index.object
                );
                let cell = match parent {
                    Some(c) => index
                        .within(c.local(&(base..base + rows)), c.plan.rows())
                        .erase(),
                    None => index.answer.erase(),
                };
                let mut spans = vec![];
                crate::decode::needs(
                    &[crate::plan::Need::Value(cell.clone())],
                    at,
                    &mut spans,
                    &mut vec![],
                );
                indexes.push((
                    range,
                    col,
                    Kind::Index,
                    cell,
                    spans,
                    Some((test.id(), index.cost_ns)),
                    owner,
                ));
            }
        }
        if rows > 0 {
            for parent in catalog.ancestors() {
                for (i, kind, cell, spans) in &parent.cold {
                    let owner = (parent.scope.clone(), parent.local(&(base..end)).start);
                    indexes.push((
                        0..rows,
                        *i,
                        *kind,
                        cell.clone(),
                        spans.clone(),
                        None,
                        Some(owner),
                    ));
                }
            }
        }
        for (range, i, kind, cell, spans, index, owner) in cold
            .into_iter()
            // An already polled cell can have asked for More. Price
            // that wave, not the (possibly empty) initial declaration.
            .map(|(r, i, k, c, (_, spans))| (r, i, k, c, spans, None, None))
            .chain(indexes)
        {
            let inputs = owner
                .as_ref()
                .map_or(&scope, |(s, _)| s.as_ref())
                .keyed(spans)
                .0;
            let entry = tables
                .bounds
                .by_range
                .entry((range.start, range.end))
                .or_default();
            Arc::get_mut(&mut entry.maps).unwrap().cold.push(Table {
                col: i,
                index,
                owner,
                kind,
                cell,
                args: Mutex::new(inputs),
                buyer: Mutex::default(),
                installed: AtomicBool::new(false),
            });
        }
        let answers = program.judge(&mut tables)?;
        Event::rows_considered.add(considered);
        if (skip || (considered > 0 && tables.excluded.len() == considered))
            && !(program.plan.is_dense() && self.groups.len() > 1)
        {
            Event::files_excluded.add(1);
        }
        // A row ruled out by the resident evidence can never return.
        // Freeze this initial selection for both counting and retirement.
        let selected_rows = if tables.excluded.is_empty() {
            selected_rows
        } else {
            let wanted = selected_rows.unwrap_or_else(|| RowSet::from_range(0..rows));
            Some(wanted.difference(&tables.excluded))
        };
        let proofs = ArcSwapOption::from(Some(answers));
        let strips: planning::Layout = strips.into_iter().map(|r| (r, OnceLock::new())).collect();
        let mut by_strip = vec![];
        if !tables.bounds.by_range.is_empty() {
            by_strip.resize_with(strips.len(), smallvec::SmallVec::new);
            for (&(start, end), entry) in &mut tables.bounds.by_range {
                let range = start..end;
                let users = overlaps(&strips, &range);
                let maps = Arc::get_mut(&mut entry.maps).unwrap();
                maps.range = range;
                let n = users
                    .inspect(|&i| by_strip[i].push(Arc::downgrade(&entry.maps)))
                    .count();
                entry.maps.left.store(n, Relaxed);
                entry.maps.delivering.store(n, Relaxed);
            }
        }
        let through = AtomicUsize::new(strips.len());
        let known: Arc<[_]> = cols
            .iter()
            .take(program.query.projected)
            .map(|c| c.2.clone())
            .collect();
        let inputs = cols
            .iter()
            .map(|c| {
                c.2.iter()
                    .map(|p| PlanInputs::new(overlaps(&strips, &p.rows).count()))
                    .collect()
            })
            .collect();
        let file = Arc::new(File {
            visits: OnceLock::new(),
            partition: OnceLock::new(),
            g,
            base,
            partial,
            end,
            at,
            rows,
            cols,
            histogram_column,
            known,
            through,
            inputs,
            tables: Mutex::new(tables),
            by_strip,
            unvisited: AtomicUsize::new(strips.len()),
            remaining: AtomicUsize::new(strips.len()),
            strips,
            proofs,
            selected: selected_rows,
            ranked: self.top.is_some(),
            scope,
        });
        if let Some(top) = &self.top {
            // The file already owns one place, even if empty.
            top.requesting.fetch_add(file.strips.len() - 1, Relaxed);
            top.left.fetch_add(file.strips.len() - 1, Relaxed);
        }
        let demand = if file.selected.is_none() && rows != 0 {
            file.strips.len()
        } else {
            file.strips
                .iter()
                .filter(|(r, _)| file.requested(r))
                .count()
        };
        self.open_spans.fetch_add(demand, Relaxed);
        self.layouts.fetch_add(1, Release);
        self.active[g].store(Some(file));
        self.begin_file(g, expose);
        Ok(())
    }
}

impl File {
    fn position(&self, i: usize) -> u64 {
        self.visits
            .get()
            .map_or_else(|| self.at + self.strips[i].0.start, |v| v[i].at)
    }
    fn requested(&self, rows: &Range<u64>) -> bool {
        !rows.is_empty()
            && self
                .selected
                .as_ref()
                .is_none_or(|set| set.overlaps_range(rows.clone()))
    }
    pub(super) fn strip(&self, i: usize) -> &Strip {
        self.strips[i].1.get_or_init(|| {
            let range = self.strips[i].0.clone();
            let n: usize = self.cols[..self.known.len()]
                .iter()
                .map(|c| covering(c, &range).count())
                .sum();
            let mut live = RowSet::from_range(range.clone());
            if let Some(rows) = &self.selected {
                live = live.intersect(rows)
            }
            Strip {
                decision: Decision {
                    rows: range,
                    claim: OnceLock::new(),
                },
                state: Mutex::new((live, vec![], vec![], None, Default::default())),
                // The final selection is one more input to the projection.
                left: AtomicUsize::new(n + usize::from(self.ranked)),
                ahead: Default::default(),
                projection: Default::default(),
                bins: Default::default(),
                reading: Default::default(),
                mark: Default::default(),
                gate: Default::default(),
                missing: Default::default(),
            }
        })
    }
    fn users(&self, page: &Page) -> impl Iterator<Item = usize> + '_ {
        let end = self.through.load(Acquire);
        overlaps(&self.strips, &page.rows).take_while(move |&i| i < end)
    }

    fn claim(&self, d: &Scheduler, i: usize) -> &Partition {
        let part = self.partition.get_or_init(|| {
            d.scan
                .partition()
                .split(self.at..self.at + (self.end - self.base))
        });
        let strip = &self.strip(i).decision;
        assert!(
            strip
                .claim
                .set(part.stretch(strip.rows.clone(), self.known.clone()))
                .is_ok()
        );
        part
    }

    fn projected(&self, d: &Scheduler, push: &SendWork<'_>, i: usize) {
        if self.strip(i).left.fetch_sub(1, AcqRel) == 1 {
            self.signal(d, push, i, Goal::Groups);
        }
    }

    fn live_pages<'a>(
        &'a self,
        col: usize,
        span: &Range<u64>,
        live: &'a RowSet,
    ) -> impl Iterator<Item = usize> + 'a {
        let column = &self.cols[col];
        covering(column, span).filter(move |&j| live.overlaps_range(column.2[j].rows.clone()))
    }

    fn page_input(
        &self,
        d: &Scheduler,
        col: usize,
        j: usize,
        selected: Option<&RowSet>,
    ) -> VortexResult<Inputs> {
        let column = &self.cols[col];
        let page = &column.2[j];
        // One outer slot can stand for a whole chunk in a file of many groups.
        let (base, node) = match column.1.shape() {
            Shape::Concat { .. } => (page.rows.start, column.1.get(j)?),
            _ => (0, column.1.clone()),
        };
        let mut rows = RowSet::from_range(page.rows.start - base..page.rows.end - base);
        if let Some(selected) = selected {
            rows = selected
                .intersect(&RowSet::from_range(page.rows.clone()))
                .shifted_back(base);
        }
        Inputs::new(d, col, node, base, &rows, &self.scope)
    }
    fn install(&self, d: &Scheduler, i: usize, active: &[ConditionId]) -> VortexResult<usize> {
        let span = &self.strips[i].0;
        let cols = &self.cols;
        let mut charge = 0;
        let (mut object, mut start, mut end) = (None, u64::MAX, 0);
        for (col, column) in cols.iter().enumerate() {
            // Only install and charge a page when its first consumer appears.
            let tests = &d.program.query.conditions;
            if d.program.winner_only(col)
                || (d.streaming()
                    && col >= self.known.len()
                    && !active
                        .iter()
                        .any(|&id| tests.get(id).input.columns.contains(&col)))
            {
                continue;
            }
            let [read, made] = d.grown[col].each_ref().map(|n| n.load(Relaxed) as usize);
            for j in covering(column, span) {
                let page = &self.inputs[col][j];
                // A neighbour can install the slot to share an edge before its first use.
                if column.2[j].get().is_some() {
                    continue;
                }
                let Some(input) = page.install(|| self.page_input(d, col, j, None))? else {
                    continue;
                };
                let input = input.input.as_ref().unwrap();
                for (addr, _) in &input.args[..input.direct] {
                    if *object.get_or_insert(addr.span.object) != addr.span.object {
                        continue;
                    }
                    start = start.min(addr.span.offset);
                    end = end.max(addr.span.offset + u64::from(addr.span.len));
                }
                let new_bytes = input.new_bytes;
                charge +=
                    new_bytes + (new_bytes as u128 * made as u128 / read.max(1) as u128) as usize;
            }
        }
        d.extent.fetch_max(end.saturating_sub(start), Relaxed);
        Ok(charge.max(1))
    }
    fn plan(
        &self,
        d: &Scheduler,
        start: usize,
        expose: &Expose<'_>,
        push: &SendWork<'_>,
        fields: &mut Fields,
    ) -> VortexResult<()> {
        let goal = Goal::Visible;
        // A hint can shrink a selection, but the ordinary admission
        // window already bounds that risk. Only an ordered cutoff
        // can make the next stretch unnecessary by position alone.
        let more = if d.prefix || d.top.is_some() {
            1
        } else {
            d.refill(false).max(1)
        };

        let mut room = d.io.memory.available();
        for i in start..self.strips.len() {
            let span = &self.strips[i].0;
            if i >= self.through.load(Acquire) {
                return Ok(());
            }

            let mut state = self.strip(i).state.lock();
            self.review(d, i, &mut state, false)?;
            room = room.saturating_sub(self.install(d, i, &state.1)?);
            drop(state);
            // Planning walks each stretch once, including on a reordered visit.
            self.unvisited.fetch_sub(1, Relaxed);
            let pos = self.position(i);
            let strip = self.strip(i);
            {
                let mut path = d.history.lock();
                if d.speculative
                    && path
                        .first_key_value()
                        .is_some_and(|(_, head)| head.get().is_none_or(|&(end, _)| pos >= end))
                {
                    *strip.ahead.lock() = Some(false);
                }
                assert!(path.insert(pos, strip.mark.clone()).is_none());
            }
            if !d.prefix && self.visits.get().is_none() {
                self.claim(d, i);
            }
            // Publish the refill together.
            if let Some(visits) = self.visits.get() {
                if let Some((g, j)) = visits[i].next {
                    let next = d.active[g].load_full().unwrap();
                    expose(g, goal, j, next.position(j));
                } else {
                    d.advance(visits[i].end, expose)
                }
            } else if i + 1 == self.strips.len() {
                d.advance(self.g + 1, expose)
            }

            self.choose(d, push, fields, false, i)?;
            if self.visits.get().is_some() {
                break;
            }
            if i + 1 < self.strips.len()
                && (room == 0 || i + 1 - start >= more || !d.admit(self.at + span.end, None))
            {
                expose(self.g, goal, i + 1, self.at + span.end);
                break;
            }
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the inputs to a single turn explicit."
    )]
    pub(super) fn run(
        &self,
        d: &Scheduler,
        (goal, ticket): (Goal, &Ticket),
        range: Range<usize>,
        after: &Await<'_, Op, Seat, vortex_error::VortexError>,
        push: &SendWork<'_>,
        expose: &Expose<'_>,
        fields: &mut Fields,
        seat: &mut Seat,
        now: &dyn Fn() -> u64,
    ) -> VortexResult<()> {
        let (program, cols) = (&d.program, &self.cols);
        let tests = &program.query.conditions;

        'units: for i in range {
            match goal {
                Goal::Map(_) | Goal::Entries if i >= self.through.load(Acquire) => continue,
                Goal::Map(index) => {
                    self.apply_proof(d, push, fields, i, (index, ticket.as_ref().unwrap()), now)?
                }
                Goal::Entries => {
                    self.apply_entries(d, i, ticket.as_ref().unwrap(), now)?;
                    self.choose(d, push, fields, false, i)?;
                }
                Goal::Rank if d.top.is_some() => self.compete(d, push, i, seat)?,
                Goal::Winners => {
                    let strip = self.strip(i);
                    self.settle(d, push, fields, i, strip.state.lock())?;
                    self.projected(d, push, i);
                }
                Goal::Rank => {
                    if i < self.through.load(Acquire) {
                        self.choose(d, push, fields, goal == Goal::Rank, i)?
                    }
                }
                Goal::Visible => return self.plan(d, i, expose, push, fields),
                Goal::Field(key) | Goal::Open(key) => {
                    let col = key;
                    let column = &cols[col];
                    let page = &column.2[i];
                    if matches!(goal, Goal::Open(_)) {
                        self.prune_arrived(d, col, i)?;
                    }
                    let selected = self
                        .users(page)
                        .map(|j| {
                            self.current(d, goal, j, seat, now)
                                .map(|r| r.0.intersect(&RowSet::from_range(page.rows.clone())))
                        })
                        .collect::<VortexResult<Vec<_>>>()?;
                    let rows = RowSet::union_all(selected);
                    let mut slot = self.inputs[col][i].lock();
                    if rows.is_empty() {
                        let stale = slot.input.take();
                        drop(slot);
                        drop(stale);
                        page.land(Mutex::new(None), |user| self.resume(push, user, col));
                        continue;
                    }
                    if matches!(goal, Goal::Field(_)) {
                        let mut input = slot.input.take().unwrap();
                        drop(slot);
                        let start = now();
                        input.refine(d, col, &rows, &self.scope)?;
                        seat.2.push((
                            (goal, 0),
                            rows.len(),
                            0,
                            rows.len(),
                            1,
                            now().saturating_sub(start),
                        ));
                        self.inputs[col][i].lock().input = Some(input);
                        fields.wants.push(Want::Page(col, i, true));
                        continue;
                    }
                    let n = rows.len();
                    let [read, made] = d.grown[col].each_ref().map(|n| n.load(Relaxed));
                    let input = slot.input.as_ref().unwrap();
                    let bytes = input
                        .args
                        .iter()
                        .map(|(a, _)| u64::from(a.span.len))
                        .sum::<u64>();
                    let estimate =
                        if let Some(estimate) = bytes.saturating_mul(made).checked_div(read) {
                            estimate
                        } else {
                            match input.plan.dtype() {
                                vortex_array::dtype::DType::Primitive(p, _) => {
                                    let full = n.saturating_mul(p.byte_width() as u64);
                                    if bytes == full { 0 } else { full }
                                }
                                _ => bytes.max(n),
                            }
                        };
                    let op = (self.g, goal);
                    let estimate = (estimate as usize).max(input.retry_bytes);
                    drop(slot);
                    let Some(credit) = d.decode(op, i, estimate, || after.delay((op, None), i))
                    else {
                        continue;
                    };
                    let mut input = self.inputs[col][i].lock().input.take().unwrap();
                    let start = now();
                    let read = crate::reads::indexed(&input.args);
                    let mut at = Arrived::new(&read, &program.ctx, &self.scope);
                    at.offers = Some((
                        &d.io,
                        (d.workers, d.spans(self.strips.len())),
                        &program.rates[&crate::execution::Question::Elements],
                    ));
                    at.probe.set(input.probe.take());
                    let shared = self.inputs[col][i].retained.load(Relaxed) > 1;
                    let decoded = program.decode_page(
                        col,
                        self.histogram_column == Some(col),
                        input.base,
                        &input.plan,
                        rows,
                        &at,
                    )?;
                    let (missing, edges) = (at.missing.take(), at.edges.take());
                    let edge_cells = at.edge_cells.take();
                    let Some(mut decoded) = decoded else {
                        input.probe = at.probe.take();
                        input.held.extend(edge_cells);
                        input.held.extend(at.cells.take());
                        drop(at);
                        drop(read);
                        input.args.extend(self.scope.keyed(missing).0);
                        self.inputs[col][i].lock().input = Some(input);
                        fields.wants.push(Want::Page(col, i, true));
                        continue;
                    };
                    let elapsed = now().saturating_sub(start);
                    drop(read);
                    let args = std::mem::take(&mut input.args);
                    let made = {
                        let value = decoded.get_mut();
                        let PageData {
                            array,
                            held,
                            histogram,
                            ..
                        } = value.as_mut().unwrap();
                        // Scalars consume the selection without splitting it into host batches.
                        if col < self.known.len()
                            && (n > program.batch || shared)
                            && !matches!(program.query.output(), Output::Aggregate { keys, .. } if keys.is_empty())
                        {
                            #[cfg(test)]
                            super::tests::PREPARED.set(super::tests::PREPARED.get() + 1);
                            crate::decode::prepare::split_runs(
                                array,
                                program.query.is_aggregate(),
                                &mut program.ctx.clone(),
                            )?;
                        }
                        let Some((made, buffers)) = crate::decode::backing::retain_page(
                            credit,
                            array,
                            histogram.as_ref(),
                            &[],
                            &args,
                            |n| {
                                d.decode(op, i, n, || {
                                    // Retry with the measured size and the same landed reads.
                                    input.retry_bytes = n;
                                    input.args = args.clone();
                                    self.inputs[col][i].lock().input = Some(input);
                                    after.delay((op, None), i)
                                })
                            },
                        ) else {
                            continue;
                        };
                        *held = buffers;
                        Event::bytes_decoded.add(crate::decode::backing::sizes(array).0);
                        Event::decode_ns.add(elapsed);
                        made as u64
                    };
                    for (sum, n) in d.grown[col].iter().zip([bytes, made]) {
                        sum.fetch_add(n, Relaxed);
                    }
                    d.records.page(program, col, n, &decoded, elapsed);
                    if !tests.is_empty() {
                        seat.2.push(((goal, 0), n, 0, n, 1, elapsed))
                    }
                    page.land(decoded, |user| self.resume(push, user, col));
                    // Elements at the edge of a page belong to its neighbour too.
                    if !edges.is_empty() || !edge_cells.is_empty() {
                        for near in [i.wrapping_sub(1), i + 1] {
                            let Some(next) = self.inputs[col].get(near) else {
                                continue;
                            };
                            let mut slot = next.lock();
                            // The next list page may belong to a later refill. Give
                            // its shared edge a home before dropping the last reference.
                            if near > i
                                && slot.input.is_none()
                                && self
                                    .users(&cols[col].2[near])
                                    .next()
                                    .is_some_and(|k| self.strips[k].1.get().is_none())
                            {
                                slot.input = Some(self.page_input(d, col, near, None)?);
                            }
                            if let Some(other) = slot.input.as_mut() {
                                other.held.extend(edge_cells.iter().cloned());
                                other
                                    .args
                                    .extend(args.iter().filter(|a| edges.contains(&a.0)).cloned());
                            }
                        }
                    }
                }
                Goal::Test(id) => {
                    if i >= self.through.load(Acquire) {
                        continue;
                    }
                    let state = &self.strip(i).state;
                    let c = tests.get(id);
                    tests.refresh();
                    let facts = self.proofs.load();
                    let proofs = facts.as_ref().unwrap();
                    let mut guard = state.lock();
                    // Keep the test pending until its pages match the verdict we will use.
                    if guard.2[id.0 as usize].generation != c.revision()
                        || guard.4.as_ptr() != Arc::as_ptr(proofs)
                    {
                        drop(guard);
                        self.choose(d, push, fields, false, i)?;
                        continue;
                    }
                    guard.1.retain(|&pending| pending != id);
                    let under = guard.2[id.0 as usize]
                        .maybe
                        .take()
                        .map_or_else(|| guard.0.clone(), |(_, rows)| rows);
                    drop(guard);
                    if under.is_empty() {
                        self.choose(d, push, fields, false, i)?;
                        continue;
                    }
                    let hits = match program.test_rows(
                        (id, proofs[id.0 as usize].1.as_ref(), ticket),
                        self,
                        self.strip(i),
                        &under,
                        seat,
                        now,
                    ) {
                        // The rows before the failure may be all that a limit needs.
                        Err(cause) if d.prefix => {
                            let (hits, end) =
                                program.before_failure(id, self, self.strip(i), &under)?;
                            let mut state = state.lock();
                            state.0 = state.0.intersect(&RowSet::from_range(0..end));
                            state.3 = Some(cause);
                            hits
                        }
                        hits => hits?,
                    };
                    #[cfg(test)]
                    if let Some(range) = super::tests::LATE_REJECT.take() {
                        // Publish a neighbouring worker's proof before reacquiring state.
                        let mut next = self.proofs.load_full().unwrap();
                        Arc::make_mut(&mut next)[id.0 as usize].0.reject =
                            RowSet::from_range(range);
                        self.proofs.store(Some(next));
                    }
                    // A successful hint can leave no output to publish its sample.
                    if c.is_advice() {
                        program.publish_samples(&mut seat.2);
                    }
                    let mut guard = state.lock();
                    // The histogram decided the sole exact predicate. A map
                    // published during the test cannot refine that result.
                    if self.strip(i).bins.get().is_some() {
                        self.settle(d, push, fields, i, guard)?;
                        continue;
                    }
                    guard.0 = guard.0.retain_hits(&under, hits);
                    drop(guard);
                    self.choose(d, push, fields, false, i)?
                }
                Goal::Advice => {
                    let state = self.current(d, goal, i, seat, now)?;
                    self.settle(d, push, fields, i, state)?;
                }
                Goal::Emit(col) => {
                    for j in self.users(&cols[col].2[i]) {
                        self.projected(d, push, j);
                    }
                }
                Goal::Groups => {
                    // A file answered by metadata has one empty strip. Its
                    // turn places the partial between its neighbours.
                    if let Some(answer) = &self.partial {
                        if let Some(serial) = &d.serial {
                            serial.lock().merge(answer, &mut program.ctx.clone())?;
                        } else {
                            let op = (self.g, goal);
                            let Some(credit) =
                                d.output_credit(op, answer, &[], || after.delay((op, None), i))
                            else {
                                continue;
                            };
                            d.enqueue(
                                Batch::new(self.base, RowSet::empty(), answer.clone()),
                                credit,
                            );
                        }
                    }
                    // Transfer the survivors under the same lock as late advice.
                    // Neighbours now see no demand, even while output is parked.
                    let live = std::mem::replace(
                        &mut self.current(d, goal, i, seat, now)?.0,
                        RowSet::empty(),
                    );
                    if d.streaming() && d.speculative {
                        self.retire_maps(i..i + 1, None, true);
                    }
                    if !self.ranked && self.requested(&self.strip(i).decision.rows) {
                        let lost = self.strip(i).ahead.lock().take() == Some(true);
                        d.resize_window(lost);
                    }
                    if live.is_empty() {
                        self.retire(d, push, i);
                        continue;
                    }
                    let strip = self.strip(i);
                    let out = program.query.output();
                    let split = match out {
                        Output::Project(_) => true,
                        Output::Aggregate { .. } => !d.ordered,
                        // The output ranks are known after expansion.
                        Output::Unnest(_) => false,
                    };
                    let mut lanes = if d.prefix || !split || strip.bins.get().is_some() {
                        1
                    } else {
                        // Only this projection is being split. Each queued
                        // task needs one seat, leaving the rest for these rows.
                        d.workers.saturating_sub(d.scan.stock()).max(1)
                    };
                    if lanes > 1 {
                        let slots = if matches!(out, Output::Project(_)) {
                            self.repeated_slots(&live)
                        } else {
                            0.
                        };
                        let work = Remaining::Assembly(now().saturating_sub(fields.at), slots);
                        lanes = d.shares(lanes, work)(live.len());
                    }
                    // A completed histogram already reduced every row on this page.
                    // Splitting it would force every lane to decode its codes again.
                    if lanes > 1
                        && let Output::Aggregate { .. } = out
                        && let [col] = program.query.input.columns.as_slice()
                        && let Some(j) = self.live_pages(*col, &strip.decision.rows, &live).next()
                        && let Some(page) = self.cols[*col].2[j].get()
                        && page
                            .lock()
                            .as_ref()
                            .is_some_and(|p| p.histogram.is_some() && p.rows == live)
                    {
                        lanes = 1;
                    }
                    let batch = if matches!(out, Output::Project(_)) {
                        d.batch(live.len(), lanes)
                    } else {
                        live.len().div_ceil(lanes as u64)
                    };
                    let spans = if live.len() > batch {
                        let spans = self.spans(&live, batch);
                        lanes = lanes.min(spans.len());
                        if matches!(out, Output::Project(_)) {
                            self.compact(d, i, &live, Some(batch), &mut vec![])?;
                        }
                        spans
                    } else {
                        Vec::new()
                    };
                    assert!(
                        strip
                            .projection
                            .set(Projection {
                                rows: live,
                                spans,
                                pending: Default::default()
                            })
                            .is_ok()
                    );
                    if lanes > 1 {
                        strip.left.store(lanes, Release);
                    }
                    self.send(push, Goal::Reduce(i, lanes), 0..lanes);
                }
                Goal::Reduce(index, lanes) => {
                    let strip = self.strip(index);
                    for j in (i..strip.projection.get().unwrap().spans.len().max(1)).step_by(lanes)
                    {
                        let park = || after.delay(((self.g, goal), None), j);
                        if !self.reduce(d, seat, now, index, (j, lanes), park)? {
                            continue 'units;
                        }
                    }
                    program.publish_samples(&mut seat.2);
                    if lanes == 1 || strip.left.fetch_sub(1, AcqRel) == 1 {
                        self.retire(d, push, index);
                    }
                }
                _ => unreachable!(),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/cost.rs"]
mod cost;

#[cfg(test)]
impl File {
    pub(super) fn released_map_inputs(&self) -> bool {
        self.tables
            .lock()
            .bounds
            .by_range
            .values()
            .all(|entry| entry.maps.cold.iter().all(|t| t.args.lock().is_empty()))
    }
}
