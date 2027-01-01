//! Visit each file or row group only on its planning turn.
use super::file::order;
use super::*;
use crate::aggregate::ZoneFold;
use crate::condition::Condition;
use crate::ledger::Kind;
use crate::plan::{AnyCell, Children, SortKey};
use pages::Found;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::{
    IntoArray,
    arrays::{ConstantArray, StructArray},
    validity::Validity,
};

/// Child ordinal, scan addresses, position among visits and the declaring catalog.
pub(super) type Group = (Option<usize>, Range<u64>, u64, Arc<catalog::Catalog>);

pub(super) type Cold = Vec<(
    Range<u64>,
    usize,
    Kind,
    Arc<dyn AnyCell>,
    (usize, Vec<Address>),
)>;

type GroupBounds = (Range<u64>, Vec<(usize, Arc<ZoneTable>, Kind)>);

impl Condition {
    pub(in crate::execution::evaluation) fn uses(&self, col: usize, kind: Kind) -> bool {
        self.input.columns.contains(&col)
            && (kind != Kind::Membership || self.membership().is_some())
    }
}

#[derive(Default)]
pub(super) struct RangeEntry {
    groups: smallvec::SmallVec<[usize; 1]>,
    pub(super) maps: Arc<file::Maps>,
}

/// Sequence numbers let a conjunct resume after the last table it considered
/// even when earlier tables have retired out of order.
#[derive(Default)]
pub(super) struct Bounds {
    next: usize,
    live: BTreeMap<usize, (GroupBounds, u64)>,
    pub(super) by_range: BTreeMap<(u64, u64), RangeEntry>,
}

impl Bounds {
    pub(super) fn iter(&self) -> impl Iterator<Item = &GroupBounds> {
        self.live.values().map(|(group, _)| group)
    }

    pub(super) fn at<'a>(
        &'a self,
        range: &Range<u64>,
    ) -> impl Iterator<Item = &'a GroupBounds> + use<'a> {
        self.earlier(range, 0, self.next)
    }

    fn earlier<'a>(
        &'a self,
        range: &Range<u64>,
        offset: u64,
        before: usize,
    ) -> impl Iterator<Item = &'a GroupBounds> + Clone + use<'a> {
        self.by_range
            .get(&(range.start, range.end))
            .into_iter()
            .flat_map(|entry| &entry.groups)
            .take_while(move |&&id| id < before)
            .filter_map(move |id| {
                let (group, base) = &self.live[id];
                (*base == offset).then_some(group)
            })
    }

    pub(super) fn push(&mut self, group: GroupBounds) {
        self.push_at(group, 0)
    }

    pub(super) fn push_at(&mut self, group: GroupBounds, offset: u64) {
        let range = &group.0;
        self.by_range
            .entry((range.start, range.end))
            .or_default()
            .groups
            .push(self.next);
        self.live.insert(self.next, (group, offset));
        self.next += 1;
    }

    pub(super) fn retire(&mut self, range: &Range<u64>, late: Option<&Program>) {
        let key = (range.start, range.end);
        if let Some(entry) = self.by_range.get_mut(&key) {
            entry.groups.retain(|id| {
                let ((_, group), _) = self.live.get_mut(id).unwrap();
                group.retain(|(col, _, kind)| {
                    late.is_some_and(|p| {
                        p.query
                            .conditions
                            .iter()
                            .any(|c| c.is_advice() && c.uses(*col, *kind))
                    })
                });
                if group.is_empty() {
                    self.live.remove(id);
                    return false;
                }
                true
            });
            if entry.groups.is_empty() {
                self.by_range.remove(&key);
            }
        }
    }
}

/// Track how many tables each conjunct has judged, including inconclusive answers.
#[derive(Default)]
pub(in crate::execution::evaluation) struct Tables {
    pub(super) catalog: Option<Group>,
    pub(super) probe: Ticket,
    pub(super) indexes: Vec<(Range<u64>, Arc<crate::plan::Index>)>,
    pub(super) bounds: Bounds,
    pub(super) through: usize,
    // Union across conditions, also used to count each newly excluded zone once.
    pub(super) excluded: RowSet,
    pub(super) answers: Arc<Answers>,
}

impl Tables {
    pub(in crate::execution::evaluation) fn live(&self, rows: u64) -> RowSet {
        RowSet::from_range(0..rows).difference(&self.excluded)
    }

    pub(super) fn can_judge(&self, c: &Condition) -> bool {
        self.catalog
            .as_ref()
            .is_some_and(|(_, _, _, cat)| cat.covers(c))
            || self
                .bounds
                .iter()
                .any(|(_, group)| group.iter().any(|(i, _, k)| c.uses(*i, *k)))
    }

    pub(in crate::execution::evaluation) fn indexes(&mut self, node: &Plan, range: Range<u64>) {
        self.indexes
            .extend(node.indexes().map(|index| (range.clone(), index.clone())));
    }

    pub(in crate::execution::evaluation) fn declare(
        &mut self,
        program: &Program,
        rows: Range<u64>,
        key: SortKey,
    ) {
        for (c, (_, search)) in program
            .query
            .conditions
            .iter()
            .zip(Arc::make_mut(&mut self.answers).iter_mut())
        {
            if let Some(search) = search {
                search.declare(c, rows.clone(), key)
            }
        }
    }
}

impl Program {
    /// A visit points at its declaring concat and child ordinal. Descend
    /// resident directories without invoking a lazy file provider. Catalogs
    /// stay in the coordinates and object scopes in which they were written.
    pub(super) fn enter(&self, ordered: bool, scope: Scope) -> VortexResult<Vec<Group>> {
        let mut groups = vec![];
        let rank = !self.order.is_empty() && !ordered && self.limit == u64::MAX;
        self.visit(&self.plan, scope, 0, None, rank, &mut groups)?;
        if rank {
            let mut runs: Vec<_> = groups
                .into_iter()
                .map(|g| {
                    let key = order::tuple(self, |i, k| {
                        g.3.ancestors().find_map(|catalog| {
                            order::bounds(
                                self,
                                catalog.keys.get(i)?.as_ref()?,
                                catalog.local(&g.1),
                                k,
                            )
                        })
                    });
                    (key, g)
                })
                .collect();
            order::sort(self, &mut runs);
            groups = runs.into_iter().map(|(_, g)| g).collect();
        }
        Ok(groups)
    }

    fn visit(
        &self,
        node: &Arc<Plan>,
        mut scope: Scope,
        base: u64,
        parent: Option<(&Arc<catalog::Catalog>, usize)>,
        rank: bool,
        groups: &mut Vec<Group>,
    ) -> VortexResult<()> {
        // Without a catalog bound the file must rank its own strips. Probe
        // only the resident leading key and reuse it when descending.
        let mut leading = None;
        if let Some((catalog, i)) = parent
            && node.is_dense()
            && !node.child_objects()
            && !catalog
                .ancestors()
                .any(|c| c.keys.first().is_some_and(Option::is_some))
        {
            if rank {
                let path = &self.query.columns[self.order[0].col].path;
                leading = node
                    .zone_cells(path, false)
                    .find_map(|(_, cell)| cell.ready()?.downcast::<ZoneTable>().ok());
            }
            if leading.is_none() {
                groups.push((Some(i), base..base + node.rows(), 0, catalog.clone()));
                return Ok(());
            }
        }
        let parent = parent.map(|(catalog, _)| catalog.clone());
        let Shape::Concat { row_ends, children } = node.shape() else {
            groups.push((
                None,
                base..base + node.rows(),
                0,
                Arc::new(catalog::Catalog::new(node.clone(), scope, base, parent)),
            ));
            return Ok(());
        };
        self.each_order(node, |key| scope.inherit(key));
        scope.list(node.objects());
        scope.hold(node.held().to_vec());
        let mut catalog = catalog::Catalog::new(node.clone(), scope, base, parent);
        let scope = catalog.scope.clone();
        let at = Arrived::new(&|_| None, &self.ctx, &scope);
        for (i, column) in self
            .query
            .columns
            .iter()
            .enumerate()
            .take(self.query.columns.len() - usize::from(self.query.deletes))
        {
            let uses = |kind| self.query.conditions.iter().any(|c| c.uses(i, kind));
            if uses(Kind::TreeZones) {
                for (kind, cell) in node.zone_cells(&column.path, uses(Kind::Membership)) {
                    at.missing.borrow_mut().clear();
                    if let Some(table) = self.table(&cell, &at)
                        && table.dtype().eq_ignore_nullability(&column.dtype)
                    {
                        if kind != Kind::Membership {
                            catalog.columns.push(i);
                        }
                        catalog.add(self, i, &column.path, &table)?;
                    } else if !at.missing.borrow().is_empty() {
                        catalog.cold.push((i, kind, cell, at.missing.take()));
                    }
                }
            }
        }
        if leading.is_some() {
            catalog.keys.push(leading);
        }
        for k in &self.order[catalog.keys.len()..] {
            catalog.keys.push(
                node.zone_cells(&self.query.columns[k.col].path, false)
                    .find_map(|(_, cell)| self.table(&cell, &at)),
            );
        }
        scope.keep(at.cells.take());
        drop(at);
        catalog.prepare(self)?;
        let catalog = Arc::new(catalog);
        let mut start = base;
        for (i, end) in row_ends.iter().enumerate() {
            let rows = start..base + end;
            start = rows.end;
            if rows.is_empty() {
                continue;
            }
            if let Children::Resident(parts) = children
                && let part = &parts[i]
                && matches!(part.shape(), Shape::Concat { .. })
            {
                self.visit(
                    part,
                    Scope::below(&scope),
                    rows.start,
                    Some((&catalog, i)),
                    rank,
                    groups,
                )?;
            } else {
                groups.push((Some(i), rows, 0, catalog.clone()));
            }
        }
        Ok(())
    }

    /// Resident and optional tables for undecided conditions. None if no row can
    /// pass, which is asked before layouts are read and before any of those tables is.
    pub(in crate::execution::evaluation) fn zone_inputs(
        &self,
        rows: u64,
        found: Found,
        at: &Arrived<'_>,
        early: bool,
        tables: &mut Tables,
    ) -> VortexResult<Option<Cold>> {
        let mut cold = vec![];
        let mut ordinal = 0;
        for (range, cells) in found {
            let whole = range == (0..rows);
            let mut warm = vec![];
            for (i, kind, cell) in cells {
                ordinal += 1;
                if let Ok(value) = at.scope.available(&cell) {
                    if let Ok(table) = value.downcast() {
                        warm.push((i, table, kind));
                    }
                    continue;
                }
                let mut spans = vec![];
                crate::decode::needs(cell.inputs(), at.scope, &mut spans, &mut vec![]);
                // The parts of a file repeat what its own table says
                // unless they came with a layout.
                if !early && !whole && kind == Kind::TreeZones && spans.is_empty() {
                    continue;
                }
                let value = self.table(&cell, at);
                let missing = at.missing.take();
                if let Some(table) = value {
                    warm.push((i, table, kind));
                } else if !missing.is_empty() {
                    cold.push((range.clone(), i, kind, cell, (ordinal, missing)));
                }
            }
            if !warm.is_empty()
                && !tables.bounds.at(&range).any(|(_, t)| {
                    t.len() == warm.len()
                        && t.iter()
                            .zip(&warm)
                            .all(|((a, x, _), (b, y, _))| a == b && Arc::ptr_eq(x, y))
                })
            {
                tables.bounds.push((range, warm))
            }
        }
        // The footer can already settle a test, or another test can
        // reject the entire file. Never subscribe to a map for those rows.
        if early || !cold.is_empty() {
            let answers = self.judge(tables)?;
            let live = tables.live(rows);
            if live.is_empty() {
                return Ok(None);
            }
            cold.retain(|(range, i, kind, ..)| {
                self.query.uses_zone(*i) && *kind != Kind::Membership
                    || self.query.conditions.iter().zip(answers.iter()).any(
                        |(test, (proof, ..))| {
                            // The bound may first become usable after the footer.
                            // Keeping its recipe does not subscribe to the bytes.
                            test.uses(*i, *kind)
                                && (test.is_advice()
                                    || live.difference(&proof.accept).overlaps_range(range.clone()))
                        },
                    )
            });
        }
        Ok(Some(cold))
    }

    /// The partial answer of a whole file, where every row counts and the zones at hand are exact.
    pub(super) fn answer(
        &self,
        rows: u64,
        tables: &mut Tables,
        cols: &[Column],
        at: &Arrived<'_>,
    ) -> VortexResult<Option<ArrayRef>> {
        let Output::Aggregate { keys, requests, .. } = self.query.output() else {
            return Ok(None);
        };
        let whole = RowSet::from_range(0..rows);
        if rows == 0
            || self.judge(tables)?.iter().any(|(proof, ..)| {
                !whole.difference(&proof.accept).is_empty() || !proof.reject.is_empty()
            })
        {
            return Ok(None);
        }
        let mut ctx = self.ctx.clone();
        let names = group_by_field_names(keys.len(), requests.len());
        let mut columns = vec![];
        for key in keys {
            let Some(col) = self.query.columns.iter().position(|f| f.matches(key)) else {
                return Ok(None);
            };
            let field = &self.query.columns[col];
            if field.path.len() != 1 || !field.dtype.is_int() {
                return Ok(None);
            }
            let Some(zone) = tables
                .bounds
                .iter()
                .filter(|(r, _)| *r == (0..rows))
                .flat_map(|(_, t)| t)
                .find_map(|(i, t, kind)| {
                    (*kind != Kind::Membership
                        && *i == col
                        && t.row_ends().as_ref() == [rows]
                        && t.dtype().eq_ignore_nullability(&field.dtype))
                    .then(|| t.claim(0, &mut ctx).ok())
                    .flatten()
                })
            else {
                return Ok(None);
            };
            // With no nulls, as many distinct values as entries proves every
            // entry occurs exactly once in the set of groups. Codes add nothing.
            if keys.len() == 1
                && requests.is_empty()
                && zone.null_count == Some(0)
                && let Shape::Dict { values, .. } = cols[col].1.shape()
                && let Some(count) = zone.distinct_count
                && let Some(dict) = at
                    .value(&values.entries().erase())
                    .ok()
                    .flatten()
                    .and_then(|v| v.downcast::<Dictionary>().ok())
                && dict.array.len() as u64 == count
            {
                let array = dict.array.as_ref().clone().cast(field.dtype.clone())?;
                return Ok(Some(
                    StructArray::try_new(
                        names,
                        vec![array],
                        count as usize,
                        Validity::NonNullable,
                    )?
                    .into_array(),
                ));
            }
            let Some(value) = zone.key(&field.dtype, rows) else {
                return Ok(None);
            };
            columns.push(ConstantArray::new(value, 1).into_array());
        }
        let mut fold = ZoneFold::new(requests, rows, self.plan.rows())?;
        for (slot, req) in requests
            .iter()
            .enumerate()
            .filter(|(_, r)| !r.is_row_count())
        {
            let Some((col, field)) = self
                .query
                .columns
                .iter()
                .enumerate()
                .find(|(_, f)| req.input().is_some_and(|input| f.matches(input)))
            else {
                return Ok(None);
            };
            let offers = tables.bounds.iter().flat_map(|(range, columns)| {
                columns
                    .iter()
                    .filter(move |(i, _, kind)| *i == col && *kind != Kind::Membership)
                    .map(move |(_, table, _)| (range.clone(), table.as_ref()))
            });
            if !fold.add(slot, req, field, offers, &mut ctx, |table, ctx| {
                self.winning_extremum(slot, req, table, ctx)
            })? {
                return Ok(None);
            }
        }
        fold.state.flush_group(names, columns).map(Some)
    }

    pub(super) fn cause(&self, c: &Condition, kind: Kind) -> Event {
        if c.is_advice() {
            return if self.query.order().is_some() {
                Event::zones_top
            } else {
                Event::zones_join
            };
        }
        match kind {
            Kind::Membership => Event::zones_bloom,
            Kind::Refinement => Event::zones_index,
            _ => Event::zones_stats,
        }
    }

    pub(in crate::execution::evaluation) fn judge(
        &self,
        tables: &mut Tables,
    ) -> VortexResult<Arc<Answers>> {
        let mut ctx = self.ctx.clone();
        self.query.conditions.refresh();
        let answers = Arc::make_mut(&mut tables.answers);
        for (i, c) in self.query.conditions.iter().enumerate() {
            // Sample before taking the snapshot. A concurrent change can
            // cause an extra refresh, never a newer tag on an older proof.
            let generation = c.revision();
            let first = i == answers.len();
            if first {
                answers.push(Default::default());
            }
            let (answer, search) = &mut answers[i];
            let mut through = tables.through;
            if first || answer.generation != generation {
                answer.generation = generation;
                answer.accept = RowSet::empty();
                through = 0;
                let old = std::mem::replace(search, c.search());
                if let (Some(old), Some(new)) = (old, search.as_mut()) {
                    new.orders = old.orders;
                }
                if !(self.query.deletes && i == 0)
                    && let Some((_, rows, _, catalog)) = &tables.catalog
                    && (first || catalog.covers(c))
                {
                    catalog.apply(self, rows, c, answer, search)?;
                    if !answer.reject.is_empty() {
                        tables.excluded = tables.excluded.union(&answer.reject);
                    }
                }
            }
            for (&id, ((range, group), offset)) in tables.bounds.live.range(through..) {
                let offset = *offset;
                let uses = |&&(i, _, kind): &&_| c.uses(i, kind);
                let mut fresh = group.iter().filter(uses).peekable();
                if fresh.peek().is_none() {
                    continue;
                }
                // A joint proof sees the same facts whether its maps arrived
                // together or separately. Only a new input triggers the work.
                let prior = (c.input.columns.len() > 1)
                    .then(|| tables.bounds.earlier(range, offset, id))
                    .into_iter()
                    .flatten()
                    .flat_map(|(_, group)| group)
                    .filter(uses);
                let participants = fresh.chain(prior);
                let zones: Vec<_> = participants
                    .clone()
                    .map(|(i, table, _)| (&self.query.columns[*i].path, &**table))
                    .collect();
                let ordered = if let (0, Some(search), [(_, table)]) =
                    (offset, search.as_mut(), &zones[..])
                {
                    search.zones(c, range.clone(), table, &mut ctx)?
                } else {
                    None
                };
                let proof = match ordered {
                    Some(proof) => proof,
                    None => c.prove_in(
                        0,
                        offset..offset + (range.end - range.start),
                        &zones,
                        &mut ctx,
                    )?,
                };
                let rejected = proof
                    .reject
                    .shifted_back(offset)
                    .shifted_forward(range.start)?;
                if !rejected.is_empty() {
                    // A fine proof may accompany a coarser table. Charge the
                    // joint conclusion to its finest participating grid.
                    let (_, table, kind) = participants
                        .max_by_key(|(_, t, _)| t.row_ends().len())
                        .unwrap();
                    let cause = self.cause(c, *kind);
                    let ends = table.row_ends();
                    rejected.difference(&tables.excluded).visit_runs(|r| {
                        let r = offset + (r.start - range.start)..offset + (r.end - range.start);
                        let first =
                            ends.partition_point(|&end| end < r.start) + usize::from(r.start != 0);
                        let last = ends.partition_point(|&end| end <= r.end);
                        cause.add(last.saturating_sub(first) as u64);
                    });
                    tables.excluded = tables.excluded.union(&rejected);
                }
                answer.accept = answer.accept.union(
                    &proof
                        .accept
                        .shifted_back(offset)
                        .shifted_forward(range.start)?,
                );
                answer.reject = answer.reject.union(&rejected);
            }
        }
        tables.through = tables.bounds.next;
        Ok(tables.answers.clone())
    }
}
