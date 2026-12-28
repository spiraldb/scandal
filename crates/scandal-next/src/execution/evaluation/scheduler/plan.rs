//! Visit each file or row group only on its planning turn.
use super::file::order;
use super::*;
use crate::ledger::Kind;
use crate::plan::{AnyCell, Children, SortKey};
use pages::Found;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::{
    IntoArray,
    arrays::{ConstantArray, StructArray},
    validity::Validity,
};

/// A child of the root, its addresses, and its place among those visited.
pub(super) type Group = (usize, Range<u64>, u64, Arc<Scope>);

pub(super) type Cold = Vec<(
    Range<u64>,
    usize,
    Kind,
    Arc<dyn AnyCell>,
    (usize, Vec<Address>),
)>;

type Bounds = (Range<u64>, Vec<(usize, Arc<ZoneTable>, Kind)>);

/// Every new table adds independent evidence. Keep the prefix already
/// considered by each conjunct, including inconclusive answers.
#[derive(Default)]
pub(in crate::execution::evaluation) struct Tables {
    pub(super) probe: Ticket,
    pub(super) indexes: Vec<(Range<u64>, Arc<crate::plan::Index>)>,
    pub(super) bounds: Vec<Bounds>,
    pub(super) excluded: RowSet,
    through: Vec<(u64, usize)>,
    pub(super) answers: Arc<Answers>,
    pub(super) catalog_versions: Vec<u64>,
}

impl Tables {
    pub(in crate::execution::evaluation) fn live(&self, rows: u64) -> RowSet {
        self.answers
            .1
            .iter()
            .fold(RowSet::from_range(0..rows), |rows, (_, _, reject)| {
                rows.difference(reject)
            })
    }

    pub(in crate::execution::evaluation) fn indexes(&mut self, node: &Plan, range: Range<u64>) {
        for offer in node.evidence() {
            if let crate::plan::Evidence::Index(index) = offer {
                self.indexes.push((range.clone(), index.clone()));
            }
        }
    }

    pub(in crate::execution::evaluation) fn declare(
        &mut self,
        program: &Program,
        rows: Range<u64>,
        key: SortKey,
    ) {
        for (c, search) in program
            .query
            .conditions
            .iter()
            .zip(&mut Arc::make_mut(&mut self.answers).2)
        {
            if let Some(search) = search {
                search.declare(c, rows.clone(), key)
            }
        }
    }
}

impl Program {
    /// The files, or the groups of the only one, with their addresses and where they stand in the
    /// order of visits. A heap takes those with the best known keys first.
    pub(super) fn enter(
        &mut self,
        ordered: bool,
        mut scope: Scope,
        catalog: &mut catalog::Catalog,
    ) -> VortexResult<Vec<Group>> {
        // A dense indexed root is one file. Preserve its coordinates
        // when the directory would otherwise split it into row groups.
        if self.plan.is_dense()
            && matches!(self.plan.shape(), Shape::Concat { .. })
            && self.plan.evidence().iter().any(|e| {
                matches!(e, crate::plan::Evidence::Index(index)
                    if self.query.conditions.iter().any(|c| index.matches(c)))
            })
        {
            let dtype = self.plan.dtype().clone();
            self.plan = Arc::new(Plan::concat(dtype, vec![self.plan.clone()])?);
        }
        let mut keys = vec![None; self.order.len()];
        // A catalog over one file or directory adds no rows of its own.
        while let Shape::Concat { row_ends, .. } = self.plan.shape() {
            self.each_order(&self.plan, |key| scope.inherit(key));
            scope.list(self.plan.objects());
            scope.hold(self.plan.held().to_vec());
            let tested = |i: &usize| {
                self.query
                    .conditions
                    .iter()
                    .any(|c| c.input.columns.contains(i))
            };
            for i in (0..self.query.columns.len()).filter(tested) {
                let column = &self.query.columns[i];
                let at = Arrived::new(&|_| None, &self.ctx, &scope);
                for table in self
                    .plan
                    .zone_cells(&column.path, true)
                    .filter_map(|(_, cell)| self.table(&cell, &at))
                {
                    if !table.dtype().eq_ignore_nullability(&column.dtype) {
                        continue;
                    }
                    catalog.add(self, &scope, i, &column.path, &table)?;
                }
            }
            for (slot, k) in keys.iter_mut().zip(&self.order) {
                if slot.is_some() {
                    continue;
                }
                let at = Arrived::new(&|_| None, &self.ctx, &scope);
                *slot = self
                    .plan
                    .zone_cells(&self.query.columns[k.col].path, false)
                    .find_map(|(_, cell)| self.table(&cell, &at));
            }
            if row_ends.len() != 1 {
                break;
            }
            let inner = self.plan.get(0)?;
            if inner.is_dense() && keys.first().is_none_or(Option::is_none)
                || !matches!(inner.shape(), Shape::Concat { .. })
            {
                break;
            }
            self.plan = inner;
        }
        let root = Arc::new(scope);
        let mut parents = vec![];
        // Tables below a table become one list of their files.
        if let Shape::Concat {
            children: Children::Resident(nodes),
            ..
        } = self.plan.shape()
            && nodes
                .iter()
                .any(|n| !n.is_dense() && matches!(n.shape(), Shape::Concat { .. }))
        {
            let (mut start, mut ends, mut files) = (0, vec![], vec![]);
            for node in nodes.iter() {
                match node.shape() {
                    Shape::Concat { row_ends, .. } if !node.is_dense() => {
                        let mut parent = Scope::below(&root);
                        self.each_order(node, |key| parent.inherit(key));
                        parent.list(node.objects());
                        parent.hold(node.held().to_vec());
                        parents.extend(std::iter::repeat_n(Arc::new(parent), row_ends.len()));
                        for (i, end) in row_ends.iter().enumerate() {
                            ends.push(start + end);
                            files.push((node.clone(), Some(i)))
                        }
                    }
                    _ => {
                        ends.push(start + node.rows());
                        files.push((node.clone(), None));
                        parents.push(root.clone())
                    }
                }
                start += node.rows();
            }
            let get = move |i: usize| match &files[i] {
                (node, Some(i)) => node.get(*i),
                (node, None) => Ok(node.clone()),
            };
            self.plan = Arc::new(Plan::lazy(self.plan.dtype().clone(), ends.into(), get)?);
        }
        let mut groups: Vec<Group> = match self.plan.shape() {
            Shape::Concat { row_ends, .. } => (0..row_ends.len())
                .map(|i| {
                    (
                        i,
                        if i == 0 { 0 } else { row_ends[i - 1] }..row_ends[i],
                        0,
                        parents.get(i).unwrap_or(&root).clone(),
                    )
                })
                .filter(|g| !g.1.is_empty())
                .collect(),
            _ => vec![(0, 0..self.plan.rows(), 0, root)],
        };
        if keys.first().is_some_and(Option::is_some) && !ordered && self.limit == u64::MAX {
            let mut runs: Vec<_> = groups
                .into_iter()
                .map(|g| {
                    (
                        order::tuple(self, |i, k| {
                            order::bounds(self, keys[i].as_ref()?, g.1.clone(), k)
                        }),
                        g,
                    )
                })
                .collect();
            order::sort(&mut runs);
            groups = runs.into_iter().map(|(_, g)| g).collect();
        }
        let mut start = 0;
        for (_, rows, at, _) in &mut groups {
            *at = start;
            start += rows.end - rows.start;
        }
        Ok(groups)
    }

    /// Tables at hand and optional evidence for tests still undecided. None if no row can
    /// pass, which is asked before layouts are read and before any of those tables is.
    pub(in crate::execution::evaluation) fn zone_inputs(
        &self,
        rows: u64,
        found: Found,
        at: &Arrived<'_>,
        early: bool,
        tables: &mut Tables,
    ) -> VortexResult<Option<Cold>> {
        let previous = tables.bounds.len();
        let mut cold = vec![];
        let mut ordinal = 0;
        for (range, cells) in found {
            let whole = range == (0..rows);
            let mut warm = vec![];
            for (i, kind, cell) in cells {
                ordinal += 1;
                if let Some(value) = at.scope.available(&cell) {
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
                && !tables.bounds[..previous].iter().any(|(r, t)| {
                    r == &range
                        && t.len() == warm.len()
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
            let proofs = &answers.1;
            let live = tables.live(rows);
            if live.is_empty() {
                return Ok(None);
            }
            cold.retain(|(range, i, kind, ..)| {
                self.query.uses_zone(*i) && *kind != Kind::Membership
                    || proofs.iter().any(|(id, accept, _)| {
                        let test = self.query.conditions.get(*id);
                        // The bound may first become usable after the footer.
                        // Keeping its recipe does not subscribe to the bytes.
                        test.input.columns.contains(i)
                            && (*kind != Kind::Membership || test.membership().is_some())
                            && live.difference(accept).overlaps_range(range.clone())
                    })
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
        let Some(Output::Aggregate { keys, requests, .. }) = self.query.aggregate() else {
            return Ok(None);
        };
        if rows == 0
            || self
                .judge(tables)?
                .1
                .iter()
                .any(|(_, accept, _)| accept.len() != rows)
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
                .find_map(|(i, t, _)| {
                    (*i == col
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
        let mut state = AccumulatorSet::try_new(requests)?;
        state.add_row_count(rows)?;
        let mut direct = vec![];
        for (slot, req) in requests
            .iter()
            .enumerate()
            .filter(|(_, r)| !r.is_row_count())
        {
            let Some(field) = req.top_field_ordinal() else {
                return Ok(None);
            };
            if !req.input_dtype().is_nullable()
                && let Some(value) =
                    crate::condition::Zone::default().partial(req, rows, self.plan.rows())
            {
                state.merge_partial(slot, &value)?;
                continue;
            }
            // The table of the file, or else those of its parts one after the other.
            let mut through = 0;
            for (range, tables) in &tables.bounds {
                let table = tables
                    .iter()
                    .find(|(i, _, _)| *self.query.columns[*i].path == [field]);
                let Some((_, table, _)) = table.filter(|(_, t, _)| {
                    range.start == through && t.dtype().eq_ignore_nullability(&req.input_dtype())
                }) else {
                    continue;
                };
                if let Some(value) = self.winning_extremum(slot, req, table, &mut ctx) {
                    state.merge_partial(slot, &value)?;
                    through = range.end;
                    continue;
                }
                let ends = table.row_ends();
                let known: Option<Vec<_>> = (0..ends.len())
                    .filter(|&i| table.zone_len(i) > 0)
                    .map(|i| {
                        table.claim(i, &mut ctx).ok()?.partial(
                            req,
                            table.zone_len(i),
                            self.plan.rows(),
                        )
                    })
                    .collect();
                // A checked sum proved by one zone is already the final partial.
                // It cannot be appended to an accumulator in arbitrary order.
                if !req.permits_reordered_partials() {
                    let Some(values) = known.as_ref() else {
                        continue;
                    };
                    if range.end != rows || through != 0 || values.len() != 1 {
                        continue;
                    }
                    direct.push((slot, values[0].clone()));
                } else {
                    for value in known.iter().flatten() {
                        state.merge_partial(slot, value)?;
                    }
                }
                if known.is_some() {
                    through = range.end
                }
            }
            if through != rows {
                return Ok(None);
            }
        }
        if keys.is_empty() && direct.is_empty() {
            return state.flush_partials(names).map(Some);
        }
        let mut values = state.export_partials()?;
        for (slot, value) in direct {
            values[slot] = Some(value)
        }
        columns.extend(
            values
                .into_iter()
                .map(|v| ConstantArray::new(v.unwrap(), 1).into_array()),
        );
        Ok(Some(
            StructArray::try_new(names, columns, 1, Validity::NonNullable)?.into_array(),
        ))
    }

    pub(super) fn cause(&self, c: &crate::condition::Condition, kind: Kind) -> Event {
        if c.is_advice() {
            return if self.query.top.is_some() {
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
        self.judge_in(tables, None)
    }

    pub(super) fn judge_in(
        &self,
        tables: &mut Tables,
        live: Option<Range<u64>>,
    ) -> VortexResult<Arc<Answers>> {
        let mut ctx = self.ctx.clone();
        let (version, answers, searches) = Arc::make_mut(&mut tables.answers);
        *version = 0;
        // A catalog rejection may have stopped at the first failing test.
        searches.resize_with(self.query.conditions.len(), || None);
        for (i, c) in self.query.conditions.iter().enumerate() {
            // Sample before taking the snapshot so a concurrent change
            // can cause an extra refresh but never hide a newer bound.
            let generation = c.generation();
            *version += generation;
            if i == answers.len() {
                tables.through.push((generation, 0));
                answers.push((c.id(), RowSet::empty(), RowSet::empty()));
            }
            let (seen, through) = &mut tables.through[i];
            let (_, accept, reject) = &mut answers[i];
            if *seen != generation || searches[i].as_ref().is_some_and(|s| !s.current(c)) {
                (*seen, *through) = (generation, 0);
                (*accept, *reject) = (RowSet::empty(), RowSet::empty());
                let mut next = c.search();
                if let (Some(old), Some(new)) = (&mut searches[i], &mut next) {
                    new.orders = std::mem::take(&mut old.orders);
                }
                searches[i] = next;
            }
            for (j, (range, group)) in tables.bounds.iter().enumerate().skip(*through) {
                let zones: Vec<_> = group
                    .iter()
                    .filter(|(i, _, _)| c.input.columns.contains(i))
                    .map(|(i, table, _)| (&self.query.columns[*i].path, &**table))
                    .collect();
                if zones.is_empty() {
                    continue;
                }
                let ordered = if let (Some(search), [(_, table)]) = (&mut searches[i], &zones[..]) {
                    search.zones(c, range.clone(), table, &mut ctx)?
                } else {
                    None
                };
                let proof = match ordered {
                    Some(proof) => proof,
                    None => {
                        // Only the incoming map has this focus. A generation
                        // refresh also revisits older maps on their own spans.
                        let mut span = 0..range.end - range.start;
                        if let Some(live) = &live
                            && j + 1 == tables.bounds.len()
                        {
                            span = live.start - range.start..live.end - range.start;
                        }
                        c.prove_in(0, span, &zones, &mut ctx)?
                    }
                };
                let rejected = proof.reject.shifted_forward(range.start)?;
                if !rejected.is_empty() {
                    // A fine proof may accompany a coarser table. Charge the
                    // joint conclusion to its finest participating grid.
                    let (_, table, kind) = group
                        .iter()
                        .filter(|(i, _, _)| c.input.columns.contains(i))
                        .max_by_key(|(_, t, _)| t.row_ends().len())
                        .unwrap();
                    let cause = self.cause(c, *kind);
                    let ends = table.row_ends();
                    rejected.difference(&tables.excluded).visit_runs(|r| {
                        let r = r.start - range.start..r.end - range.start;
                        let first =
                            ends.partition_point(|&end| end < r.start) + usize::from(r.start != 0);
                        let last = ends.partition_point(|&end| end <= r.end);
                        cause.add(last.saturating_sub(first) as u64);
                    });
                    tables.excluded = tables.excluded.union(&rejected);
                }
                *accept = accept.union(&proof.accept.shifted_forward(range.start)?);
                *reject = reject.union(&rejected);
            }
            *through = tables.bounds.len();
        }
        Ok(tables.answers.clone())
    }
}
