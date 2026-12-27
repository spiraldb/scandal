//! Visit each file or row group only on its planning turn.
use super::file::order;
use super::*;
use crate::ledger::Kind;
use crate::plan::{AnyCell, Children, SortKey};
use pages::{Arrived, Found};
use scandal::plan::AggRequest;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::{
    ExecutionCtx, IntoArray,
    arrays::{ConstantArray, StructArray},
    validity::Validity,
};

/// A child of the root, its addresses, and its place among those visited.
pub(super) type Group = (usize, Range<u64>, u64, Arc<Scope>);

pub(super) type Cold = Vec<(Range<u64>, usize, Kind, Arc<dyn AnyCell>)>;

type Bounds = (Range<u64>, Vec<(usize, Arc<ZoneTable>)>);

/// Every new table adds independent evidence. Keep the prefix already
/// considered by each conjunct, including inconclusive answers.
#[derive(Default)]
pub(in crate::execution::evaluation) struct Tables {
    pub(super) bounds: Vec<Bounds>,
    pub(super) through: Vec<(u64, usize)>,
    pub(super) answers: Arc<Answers>,
    pub(super) catalog_versions: Vec<u64>,
}

impl Tables {
    pub(in crate::execution::evaluation) fn accepts_non_deleted(
        &self,
        program: &Program,
        rows: u64,
    ) -> bool {
        let skip = usize::from(program.query.deletes);
        let answers = &self.answers.1;
        program
            .query
            .conditions
            .iter()
            .enumerate()
            .skip(skip)
            .all(|(i, c)| {
                answers.get(i).is_some_and(|(_, acc, _)| {
                    self.through[i].0 == c.generation() && acc.len() == rows
                })
            })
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
        let mut keys = None;
        // A catalog over one file or directory adds no rows of its own.
        while let Shape::Concat { row_ends, .. } = self.plan.shape() {
            scope.inherit(&self.plan);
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
            if let Some((path, _)) = &self.order
                && keys.is_none()
            {
                let at = Arrived::new(&|_| None, &self.ctx, &scope);
                keys = self
                    .plan
                    .zone_cells(path, false)
                    .find_map(|(_, cell)| self.table(&cell, &at));
            }
            if row_ends.len() != 1 {
                break;
            }
            let inner = self.plan.get(0)?;
            if inner.is_dense() && keys.is_none() || !matches!(inner.shape(), Shape::Concat { .. })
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
                        parent.inherit(node);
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
        if let Some((_, descending)) = &self.order
            && let Some(table) = keys
            && !ordered
            && self.limit == u64::MAX
        {
            let mut runs: Vec<_> = groups
                .into_iter()
                .map(|g| (order::bounds(self, &table, g.1.clone(), *descending), g))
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
        for (range, cells) in found {
            let whole = range == (0..rows);
            let mut warm = vec![];
            for (i, kind, cell) in cells {
                let mut spans = vec![];
                pages::needs(cell.inputs(), at.scope, &mut spans, &mut vec![]);
                // The parts of a file repeat what its own table says
                // unless they came with a layout.
                if !whole && kind != Kind::Membership && cell.ready().is_none() && spans.is_empty()
                {
                    continue;
                }
                match self.table(&cell, at) {
                    Some(table) => warm.push((i, table)),
                    None if !at.missing.take().is_empty() => {
                        cold.push((range.clone(), i, kind, cell))
                    }
                    None => {
                        at.missing.take();
                    }
                }
            }
            if !warm.is_empty()
                && !tables.bounds[..previous].iter().any(|(r, t)| {
                    r == &range
                        && t.len() == warm.len()
                        && t.iter()
                            .zip(&warm)
                            .all(|((a, x), (b, y))| a == b && Arc::ptr_eq(x, y))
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
            let live = proofs
                .iter()
                .fold(RowSet::from_range(0..rows), |rows, (_, _, reject)| {
                    rows.difference(reject)
                });
            if live.is_empty() {
                return Ok(None);
            }
            cold.retain(|(range, i, kind, _)| {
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
        if rows == 0 {
            return Ok(None);
        }
        let proofs = &self.judge(tables)?.1;
        let skip = usize::from(self.query.deletes);
        if proofs[skip..]
            .iter()
            .any(|(_, accept, _)| accept.len() != rows)
        {
            return Ok(None);
        }
        let mut ctx = self.ctx.clone();
        if skip == 1 && proofs[0].1.len() != rows {
            if !keys.is_empty() || !requests.iter().all(AggRequest::is_row_count) {
                return Ok(None);
            }
            let Some(deleted) = self.deleted_rows(rows, tables, &mut ctx) else {
                return Ok(None);
            };
            let mut state = AccumulatorSet::try_new(requests)?;
            state.add_row_count(rows - deleted)?;
            return state
                .flush_partials(group_by_field_names(0, requests.len()))
                .map(Some);
        }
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
                .find_map(|(i, t)| {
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
                    .find(|(i, _)| *self.query.columns[*i].path == [field]);
                let Some((_, table)) = table.filter(|(_, t)| {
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

    fn deleted_rows(&self, rows: u64, tables: &Tables, ctx: &mut ExecutionCtx) -> Option<u64> {
        let col = self.query.columns.len() - 1;
        let mut through = 0;
        let mut total = 0u64;
        for (range, bounds) in &tables.bounds {
            if range.start != through {
                continue;
            }
            let len = range.end - range.start;
            let mut candidates = bounds
                .iter()
                .filter(|(i, t)| *i == col && t.dtype().is_boolean() && t.covers(len));
            let Some((_, first)) = candidates.next() else {
                continue;
            };
            let mut part = first.exact_bool_sum(len, ctx);
            for (_, other) in candidates {
                match (part, other.exact_bool_sum(len, ctx)) {
                    (Some(a), Some(b)) if a != b => return None,
                    (None, some) => part = some,
                    _ => {}
                }
            }
            total = total.checked_add(part?)?;
            through = range.end;
        }
        (through == rows && total <= rows).then_some(total)
    }

    pub(super) fn judge(&self, tables: &mut Tables) -> VortexResult<Arc<Answers>> {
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
            for (range, tables) in &tables.bounds[*through..] {
                let zones: Vec<_> = tables
                    .iter()
                    .filter(|(i, _)| c.input.columns.contains(i))
                    .map(|(i, table)| (&self.query.columns[*i].path, &**table))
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
                    None => c.prove(0..range.end - range.start, &zones, &mut ctx)?,
                };
                *accept = accept.union(&proof.accept.shifted_forward(range.start)?);
                *reject = reject.union(&proof.reject.shifted_forward(range.start)?);
            }
            *through = tables.bounds.len();
        }
        Ok(tables.answers.clone())
    }
}
