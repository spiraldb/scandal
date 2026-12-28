//! What a file states of its columns, and how a page of one is made.
//! A page owns the inputs of all its nodes: values, flags and entries.
use super::*;
use crate::condition::{InclusiveUpper, Zone};
use crate::decode::needs;
use crate::ledger::Kind;
use crate::plan::{AnyCell, Cell, Children, Cuts, Need, Plan};
use rustc_hash::FxHashMap;
use scandal::plan::AggRequest;
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min, null_count::NullCount};
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::{vortex_bail, vortex_ensure};
use vortex_functions::is_null::IsNull;

/// Tables on the rows they describe, by column.
pub(super) type Found = Vec<(Range<u64>, Vec<(usize, Kind, Arc<dyn AnyCell>)>)>;

type DeleteGroup = (Range<u64>, Vec<(u64, Arc<ColumnPlan>)>);

type Columns = (Vec<Column>, Vec<Range<u64>>, Found);

pub(super) fn page_at(column: &Column, at: u64) -> usize {
    column.2.partition_point(|p| p.rows.end <= at)
}

/// A leaf that opens without a read and decodes any rows has no page of its own.
fn free(plan: &ColumnPlan) -> bool {
    matches!(plan.shape(),Shape::Leaf(leaf) if leaf.cuts(None)==Cuts::Anywhere && leaf.inputs().iter().all(|n|matches!(n,Need::Value(_))))
}

/// The cells of leaves that stand under several pages.
fn rows_of(plan: &ColumnPlan, cells: &mut Vec<Arc<dyn AnyCell>>) -> VortexResult<()> {
    match plan.shape() {
        Shape::Concat { row_ends, .. } => {
            for i in 0..row_ends.len() {
                rows_of(&*plan.get(i)?, cells)?
            }
        }
        Shape::Leaf(leaf) => cells.extend(leaf.inputs().iter().filter_map(|n| match n {
            Need::Value(c) => Some(c.clone()),
            Need::Bytes(_) => None,
        })),
        _ => (),
    }
    Ok(())
}

/// The ends that the values state, and those of the grid where they state none.
fn ends(plan: &ColumnPlan, grid: &[Range<u64>]) -> VortexResult<Vec<u64>> {
    Ok(match plan.shape() {
        Shape::Dict { codes: child, .. } | Shape::Validity { child, .. } => ends(child, grid)?,
        Shape::Concat { row_ends, .. } => row_ends.to_vec(),
        Shape::List { offsets, sizes, .. } => {
            let mut ends = ends(sizes.as_ref().unwrap_or(offsets), grid)?;
            for end in &mut ends {
                *end = plan.rows().min(*end)
            }
            ends.dedup();
            ends
        }
        _ if free(plan) && !grid.is_empty() => grid.iter().map(|r| r.end).collect(),
        _ => vec![plan.rows()],
    })
}

/// Every node of rows with its place.
fn visit(plan: &Arc<Plan>, start: u64, nodes: &mut Vec<(u64, Arc<Plan>)>) -> VortexResult<()> {
    nodes.push((start, plan.clone()));
    match plan.shape() {
        Shape::Struct { .. } => (),
        Shape::Deletes { child, .. } => visit(child, start, nodes)?,
        Shape::Concat { row_ends, .. } => {
            for (i, end) in row_ends.iter().enumerate() {
                let child = plan.get(i)?;
                visit(&child, start + end - child.rows(), nodes)?;
            }
        }
        _ => vortex_bail!("unsupported scan input: {plan:?} below a file"),
    }
    Ok(())
}

// Integer storage, including dates and timestamps. The encoding is
// injective here. A scheduling prefix is not enough to prove a tie.
fn exact_rank(dtype: &DType) -> bool {
    dtype.is_int()
        || dtype
            .as_extension_opt()
            .is_some_and(|ext| ext.storage_dtype().is_int())
}

pub(in crate::execution) fn extrema(
    query: &crate::query::BoundQuery,
    limit: u64,
) -> Vec<ArcSwapOption<Scalar>> {
    let Some(Output::Aggregate { keys, requests }) = query.aggregate() else {
        return vec![];
    };
    if !keys.is_empty()
        || !query.conditions.is_empty()
        || query.rows.is_some()
        || limit != u64::MAX
        || !requests.iter().any(|r| {
            r.top_field_ordinal().is_some()
                && exact_rank(&r.input_dtype())
                && (r.func().is::<Max>() || r.func().is::<Min>())
        })
    {
        return vec![];
    }
    requests.iter().map(|_| ArcSwapOption::empty()).collect()
}

impl Program {
    // Ranking settles every group before projection. One packed column
    // per file suffices. Only winning groups visit their lazy children.
    fn deferred_columns(
        &self,
        nodes: &[(u64, Arc<Plan>)],
        parts: &mut [Vec<Option<Arc<ColumnPlan>>>],
        tested: impl Fn(usize) -> bool,
    ) -> VortexResult<Vec<bool>> {
        let mut groups = vec![];
        let mut ends = vec![];
        for (start, node) in nodes {
            if let Shape::Struct { fields } = node.shape() {
                if matches!(fields, Children::Resident(_)) {
                    return Ok(vec![]);
                }
                groups.push(node.clone());
                ends.push(start + node.rows());
            }
        }
        let groups: Arc<[_]> = groups.into();
        let ends: Arc<[_]> = ends.into();
        let mut deferred = vec![false; parts.len()];
        for (i, field) in self.query.columns[..parts.len()].iter().enumerate() {
            let [top] = &*field.path else { continue };
            if tested(i) || field.dtype.is_struct() {
                continue;
            }
            let groups = groups.clone();
            let index = top.0;
            // A retry after I/O must see the same cells as the first visit.
            let cache = vec![OnceLock::new(); groups.len()];
            let column = ColumnPlan::lazy(field.dtype.clone(), ends.clone(), move |g| {
                if let Some(child) = cache[g].get() {
                    return Ok(Arc::clone(child));
                }
                let child = groups[g].field(index)?;
                Ok(cache[g].get_or_init(|| child).clone())
            })?;
            let packed = ColumnPlan::packed(
                column.rows(),
                field.dtype.clone(),
                Cell::ready(Arc::new(column)),
            );
            parts[i].push(Some(Arc::new(packed)));
            deferred[i] = true;
        }
        Ok(deferred)
    }

    /// Only share a partial that came from rows already in the final reduction.
    /// The choice of seat and the order of publication can only affect pruning.
    pub(super) fn publish_extrema(&self, acc: &AccumulatorSet) {
        if self.extrema.is_empty() {
            return;
        }
        let Some(Output::Aggregate { requests, .. }) = self.query.aggregate() else {
            return;
        };
        let Ok(partials) = acc.export_partials() else {
            return;
        };
        for ((slot, req), partial) in self.extrema.iter().zip(requests).zip(partials) {
            let Some(value) = partial.filter(|v| exact_rank(v.dtype()) && !v.is_null()) else {
                continue;
            };
            let max = req.func().is::<Max>();
            if !max && !req.func().is::<Min>() {
                continue;
            }
            let value = Arc::new(value);
            slot.rcu(|old| match old {
                Some(v) if if max { v >= &value } else { v <= &value } => old.clone(),
                _ => Some(value.clone()),
            });
        }
    }

    /// If only MIN or only MAX consumes a column, repeating the winning value
    /// leaves the state unchanged. All rows must contribute. An attained bound
    /// wins even against inexact bounds that cannot improve it.
    fn extremum(&self, col: usize, plan: &ColumnPlan, at: &Arrived<'_>) -> Option<Arc<ColumnPlan>> {
        let Some(Output::Aggregate { keys, requests }) = self.query.aggregate() else {
            return None;
        };
        if !keys.is_empty()
            || !self.query.conditions.is_empty()
            || self.query.rows.is_some()
            || self.limit != u64::MAX
            || !plan.dtype().is_int()
            || self.query.measures.len() != requests.len()
        {
            return None;
        }
        let mut uses = self
            .query
            .measures
            .iter()
            .zip(requests)
            .enumerate()
            .filter(|(_, (input, _))| input.columns.contains(&col));
        let (index, (_, req)) = uses.next()?;
        if uses.next().is_some() || req.top_field_ordinal().is_none() {
            return None;
        }
        let max = req.func().is::<Max>();
        if !max && !req.func().is::<Min>() {
            return None;
        }
        let mut ctx = self.ctx.clone();
        let table = plan
            .zone_cells(&[], false)
            .find_map(|(_, c)| at.scope.available(&c)?.downcast::<ZoneTable>().ok())?;
        if !table.covers(plan.rows()) || !table.dtype().eq_ignore_nullability(plan.dtype()) {
            return None;
        }
        let value = self.winning_extremum(index, req, &table, &mut ctx)?;
        Some(Arc::new(ColumnPlan::constant(
            plan.rows(),
            value.cast(plan.dtype()).ok()?,
        )))
    }

    /// A bound need not itself be attained when a contributing row
    /// matches or beats it. MIN and MAX have independent witnesses.
    pub(super) fn winning_extremum(
        &self,
        index: usize,
        req: &AggRequest,
        table: &ZoneTable,
        ctx: &mut ExecutionCtx,
    ) -> Option<Scalar> {
        let slot = self.extrema.get(index)?;
        let max = req.func().is::<Max>();
        if !(max || req.func().is::<Min>()) || !exact_rank(table.dtype()) {
            return None;
        }
        let rank = |value: &Scalar| {
            let key = crate::execution::rank::encode(value)?;
            Some(if max { key } else { !key })
        };
        let mut required = None;
        let mut witnessed = None;
        for i in 0..table.row_ends().len() {
            let zone = table.claim(i, ctx).ok()?;
            let rows = table.zone_len(i);
            if rows == 0 || zone.null_count == Some(rows) {
                continue;
            }
            let constant = zone.constant(rows).is_some();
            let (value, exact) = if max {
                (zone.upper?.0, zone.max_exact)
            } else {
                (zone.min?, zone.min_exact)
            };
            let key = rank(&value)?;
            required = required.max(Some(key));
            if (exact || constant) && witnessed.as_ref().is_none_or(|(best, _)| key > *best) {
                witnessed = Some((key, value));
            }
        }
        let required = required?;
        if let Some((key, value)) = witnessed {
            let value = Arc::new(value.into_nullable());
            slot.rcu(|old| match old {
                Some(v) if rank(v) >= Some(key) => old.clone(),
                _ => Some(value.clone()),
            });
        }
        let best = slot.load_full()?;
        (rank(&best)? >= required).then(|| (*best).clone())
    }

    /// Keep a shared column intact if any consumer needs its values. In
    /// particular, a floating count can distinguish NaNs from other values.
    fn only_validity(&self, i: usize) -> bool {
        let field = &self.query.columns[i];
        if i < self.query.projected {
            let Some(Output::Aggregate { keys, requests }) = self.query.aggregate() else {
                return false;
            };
            if !keys.is_empty()
                || !requests.iter().all(|req| {
                    if req.is_row_count() {
                        return true;
                    }
                    let Some(top) = req.top_field_ordinal() else {
                        return false;
                    };
                    field.path.first() != Some(&top)
                        || req.func().is::<NullCount>()
                        || req.func().is::<Count>() && !req.input_dtype().is_float()
                })
            {
                return false;
            }
        }
        self.query
            .conditions
            .iter()
            .filter(|c| c.input.columns.contains(&i))
            .all(|c| {
                let expr = c.expr();
                (expr.is::<IsNull>() || expr.is::<IsNotNull>()) && field.matches(expr.child(0))
            })
    }

    /// None if a layout is still missing. No stretch if what is at hand excludes every row.
    pub(super) fn columns_of(
        &self,
        plan: &Arc<Plan>,
        at: &Arrived<'_>,
        counts: &scheduler::records::Records,
        tables: &mut scheduler::plan::Tables,
    ) -> VortexResult<Option<Columns>> {
        let fields = &self.query.columns;
        let data = fields.len() - self.query.deletes as usize;
        let tested = |i| {
            self.query
                .conditions
                .iter()
                .any(|c| c.input.columns.contains(&i))
        };
        let mut nodes = vec![];
        visit(plan, 0, &mut nodes)?;
        for (_, node) in &nodes {
            at.hold(node)
        }
        vortex_ensure!(
            nodes[1..].iter().all(|(_, n)| n.objects().is_empty()),
            "unsupported scan input: objects listed below a file"
        );
        let mut parts = vec![vec![]; fields.len()];
        let deferred = if self.query.top.is_some() {
            self.deferred_columns(&nodes, &mut parts[..data], tested)?
        } else {
            vec![]
        };
        let mut found: Found = vec![];
        for (start, node) in &nodes {
            for evidence in node.evidence() {
                if let crate::plan::Evidence::Sorted(keys) = evidence
                    && let Some(key) = keys.first()
                {
                    tables.declare(self, *start..start + node.rows(), *key);
                }
            }
            let mut cells = vec![];
            // Columns below one field share the cells of a single visit.
            let mut tops = FxHashMap::<usize, Arc<ColumnPlan>>::default();
            for (i, field) in fields[..data].iter().enumerate() {
                if deferred.get(i) == Some(&true) {
                    continue;
                }
                let mut zones: Vec<_> = node.zone_cells(&field.path, true).collect();
                if matches!(node.shape(), Shape::Struct { .. }) {
                    let (top, rest) = field.path.split_first().expect("column of the root");
                    if let std::collections::hash_map::Entry::Vacant(slot) = tops.entry(top.0) {
                        slot.insert(node.field(top.0)?);
                    }
                    let plan = &tops[&top.0];
                    // Preserve the bound input type while supplying just the mask.
                    // Struct validity already has its own column in the input.
                    let placeholder = |dtype: &DType| {
                        ColumnPlan::resident(
                            ConstantArray::new(Scalar::default_value(dtype), node.rows() as usize)
                                .into_array(),
                        )
                    };
                    let part = if rest.is_empty()
                        && let Some(answer) = self.extremum(i, plan, at)
                    {
                        at.reach(&answer, rest, field.column_dtype(), Some(&mut zones))?
                    } else if rest.is_empty()
                        && !tested(i)
                        && let Shape::List {
                            offsets,
                            elements,
                            sizes,
                        } = plan.shape()
                        && let Shape::Dict { codes, values } = elements.shape()
                        && !values.dtype().is_nullable()
                        && values.rows() != u64::MAX
                        && let Some((_, Output::Project(expr))) = &self.query.projection
                        && field.element_nulls_only(expr)
                    {
                        // Null codes are the only source of nulls. Keep the domain
                        // length for checking codes, without opening its values.
                        let entries = ColumnPlan::resident(
                            ConstantArray::new(
                                Scalar::default_value(values.dtype()),
                                values.rows() as usize,
                            )
                            .into_array(),
                        );
                        let elements = Arc::new(ColumnPlan::dict(codes.clone(), entries)?);
                        Some(Arc::new(ColumnPlan::list(
                            plan.dtype().clone(),
                            offsets.clone(),
                            elements,
                            sizes.clone(),
                        )?))
                    } else if !rest.is_empty() && !tested(i) && self.only_validity(i) {
                        Some(placeholder(field.column_dtype()))
                    } else if rest.is_empty()
                        && !field.dtype.is_struct()
                        && self.only_validity(i)
                        && let Shape::Validity { child, valid } = plan.shape()
                    {
                        // Keep evidence on the nullable column when only its mask will be read.
                        at.hold(plan);
                        zones.extend(plan.zone_cells(rest, true));
                        Some(Arc::new(ColumnPlan::nullable(
                            placeholder(child.dtype()),
                            valid.clone(),
                        )?))
                    } else if rest.is_empty()
                        && !tested(i)
                        && !self.query.conditions.is_empty()
                        && !plan.dtype().is_struct()
                        && matches!(plan.shape(), Shape::Unopened(_))
                    {
                        // The layout can require the entire payload. Only selected
                        // rows need it. Decode resolves it like any packed page.
                        at.hold(plan);
                        zones.extend(plan.zone_cells(rest, true));
                        Some(plan.clone())
                    } else {
                        at.reach(plan, rest, field.column_dtype(), Some(&mut zones))?
                    };
                    parts[i].push(part);
                }
                let membership = || {
                    self.query
                        .conditions
                        .iter()
                        .any(|c| c.input.columns.contains(&i) && c.membership().is_some())
                };
                cells.extend(
                    zones
                        .into_iter()
                        .filter(|(kind, _)| *kind != Kind::Membership || membership())
                        .map(|(kind, cell)| (i, kind, cell)),
                );
            }
            if !cells.is_empty() {
                found.push((*start..start + node.rows(), cells))
            }
        }
        if self.query.deletes {
            self.deleted(&nodes, plan.rows(), at, &mut parts[data], &mut found)?
        }
        let missing = at.missing.take();
        if !missing.is_empty() {
            for (_, cells) in &mut found {
                cells.retain(|(i, ..)| tested(*i))
            }
            if self
                .zone_inputs(plan.rows(), found, at, true, tables)?
                .is_none()
            {
                return Ok(Some(Default::default()));
            }
            at.missing.replace(missing);
            return Ok(None);
        }
        let plans = parts
            .into_iter()
            .zip(fields)
            .map(|(parts, field)| {
                let mut parts = parts
                    .into_iter()
                    .collect::<Option<Vec<_>>>()
                    .expect("nothing is missing");
                Ok(if parts.len() == 1 {
                    parts.pop().unwrap()
                } else {
                    Arc::new(ColumnPlan::concat(field.column_dtype().clone(), parts)?)
                })
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let bound = plans[..data].iter().any(|p| !free(p));
        let own = plans
            .iter()
            .enumerate()
            .map(|(i, p)| Ok((!bound || i < data && !free(p)).then_some(ends(p, &[])?)))
            .collect::<VortexResult<Vec<_>>>()?;
        let strips = self.stretches(&own, plan.rows());
        let cols = plans
            .into_iter()
            .zip(own)
            .enumerate()
            .map(|(i, (col, own))| {
                let field = &fields[i];
                let mut start = 0;
                // Every page of these opens the same leaf.
                if let Shape::Dict { values, .. } = col.shape() {
                    at.held.borrow_mut().push(values.entries().erase());
                }
                if own.is_none() {
                    rows_of(&col, &mut at.held.borrow_mut())?
                }
                let ends = match own {
                    Some(ends) => ends,
                    None => ends(&col, &strips)?,
                };
                let pages: Arc<[Page]> = ends
                    .into_iter()
                    .map(|end| Slot::new(std::mem::replace(&mut start, end)..end))
                    .collect();
                // A resident zone can supply an entire page before any
                // subscribers exist. Never buy evidence to synthesize values.
                for (range, _, kind, cell) in found
                    .iter()
                    .flat_map(|(range, cells)| {
                        cells
                            .iter()
                            .filter(|(_, kind, _)| *kind != Kind::Membership)
                            .map(move |(j, kind, cell)| (range, j, kind, cell))
                    })
                    .filter(|(_, j, _, _)| **j == i)
                {
                    let mut spans = vec![];
                    let resident = at.scope.available(cell);
                    if resident.is_none() {
                        needs(cell.inputs(), at.scope, &mut spans, &mut vec![]);
                    }
                    if !spans.is_empty()
                        || field.dtype.is_struct()
                        || *kind == Kind::TreeZones
                            && *range != (0..plan.rows())
                            && resident.is_none()
                    {
                        continue;
                    }
                    let Some(table) = resident
                        .and_then(|v| v.downcast::<ZoneTable>().ok())
                        .or_else(|| self.table(cell, at))
                    else {
                        // A speculative lookup must not add a second wave to the layout.
                        at.missing.take();
                        continue;
                    };
                    if !table.dtype().eq_ignore_nullability(&field.dtype) {
                        continue;
                    }
                    let mut ctx = self.ctx.clone();
                    let mut start = range.start;
                    for (i, &end) in table.row_ends().iter().enumerate() {
                        let end = range.start + end;
                        let begin = std::mem::replace(&mut start, end);
                        let first = pages.partition_point(|p| p.rows.start < begin);
                        let mut covered = pages[first..]
                            .iter()
                            .take_while(|p| p.rows.end <= end)
                            .filter(|p| p.get().is_none())
                            .peekable();
                        if covered.peek().is_none() {
                            continue;
                        }
                        let Ok(zone) = table.claim(i, &mut ctx) else {
                            continue;
                        };
                        let Some(value) = zone.key(&field.dtype, end - begin) else {
                            continue;
                        };
                        for page in covered {
                            let rows = RowSet::from_range(page.rows.clone());
                            let array =
                                ConstantArray::new(value.clone(), rows.len() as usize).into_array();
                            page.land(decoded(rows, array), |_| unreachable!());
                        }
                    }
                }
                Ok((i, col, pages, counts.column(i)))
            })
            .collect::<VortexResult<_>>()?;
        for (_, cells) in &mut found {
            cells.retain(|(i,..)|tested(*i) || self.query.uses_zone(*i) ||
                matches!(self.query.aggregate(),Some(Output::Aggregate {keys,requests}) if !keys.is_empty()
                    && requests.iter().any(|r|r.top_field_ordinal().is_some_and(|f|*fields[*i].path==[f]))));
        }
        Ok(Some((cols, strips, found)))
    }

    /// The flags of all the delete nodes as one column. Where there is no node a zone says that nothing is
    /// gone. A node below another adds to its flags, whose own zones no longer speak for both.
    fn deleted(
        &self,
        nodes: &[(u64, Arc<Plan>)],
        rows: u64,
        at: &Arrived<'_>,
        parts: &mut Vec<Option<Arc<ColumnPlan>>>,
        found: &mut Found,
    ) -> VortexResult<()> {
        let bool = DType::Bool(Nullability::NonNullable);
        let index = self.query.columns.len() - 1;
        let mut tops: Vec<DeleteGroup> = vec![];
        for (start, node) in nodes {
            let Shape::Deletes { deleted, .. } = node.shape() else {
                continue;
            };
            match tops.last_mut() {
                Some((top, all)) if *start < top.end => {
                    all.push((start - top.start, deleted.clone()))
                }
                _ => tops.push((*start..start + node.rows(), vec![(0, deleted.clone())])),
            }
        }
        let mut through = 0;
        for (range, mut all) in tops.into_iter().chain([(rows..rows, vec![])]) {
            if through < range.start {
                let none = Zone {
                    min: Some(false.into()),
                    min_exact: true,
                    max_exact: true,
                    upper: Some(InclusiveUpper(false.into())),
                    null_count: Some(0),
                    ..Default::default()
                };
                let table = ZoneTable::from_zones(
                    bool.clone(),
                    [range.start - through].into(),
                    &[none],
                    &mut self.ctx.clone(),
                )?;
                found.push((
                    through..range.start,
                    vec![(
                        index,
                        Kind::ColumnZones,
                        crate::plan::Cell::ready(table).erase(),
                    )],
                ));
                parts.push(Some(Arc::new(ColumnPlan::flags(
                    range.start - through,
                    crate::plan::Cell::ready(RowSet::empty()),
                ))));
            }
            through = range.end;
            if all.len() > 1 {
                parts.push(Some(Arc::new(ColumnPlan::any_flag(
                    range.end - range.start,
                    all,
                )?)))
            } else if let Some((_, flags)) = all.pop() {
                let mut zones = vec![];
                parts.push(at.reach(&flags, &[], &bool, Some(&mut zones))?);
                found.push((
                    range,
                    zones
                        .into_iter()
                        .map(|(kind, cell)| (index, kind, cell))
                        .collect(),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn table(
        &self,
        cell: &Arc<dyn AnyCell>,
        at: &Arrived<'_>,
    ) -> Option<Arc<ZoneTable>> {
        at.value(cell).ok()??.downcast().ok()
    }

    pub(super) fn decode_page(
        &self,
        index: usize,
        base: u64,
        plan: &Arc<ColumnPlan>,
        selected: RowSet,
        at: &Arrived<'_>,
    ) -> VortexResult<Option<Decoded>> {
        let mut ctx = self.ctx.clone();
        let mut wanted = self.query.wanted(index, self.limit);
        wanted.lengths = matches!(
            self.query.columns[index].dtype,
            DType::Utf8(_) | DType::Binary(_)
        ) && matches!(&self.query.projection, Some((_, Output::Project(expr)))
                if self.query.columns[index].reads_byte_length(expr));
        let membership = self.membership.as_ref().filter(|_| index == 0);
        wanted.membership = membership.filter(|_| matches!(plan.shape(), Shape::List { .. }));
        // Select after the other tests have narrowed the page. The recipe
        // used to describe the page still states every possible input.
        // With every address wanted, the original recipe can request all
        // contributing pages together and share the result across stretches.
        let all = self.query.conditions.len() == 1
            && self.query.rows.is_none()
            && self.limit == u64::MAX
            && self.query.top.is_none();
        let flags = (self.query.deletes && !all && index + 1 == self.query.columns.len())
            .then(|| plan.for_selection(&selected.shifted_back(base)))
            .flatten()
            .map(Arc::new);
        let plan = flags.as_ref().unwrap_or(plan);
        let mut array = at.chunk(plan, base, &selected, &wanted, &mut ctx)?;
        if let Some(test) = membership
            && wanted.membership.is_none()
        {
            array = array
                .map(|a| test.whole(&self.query, a, &mut ctx))
                .transpose()?;
        }
        Ok(array.map(|array| decoded(selected, array)))
    }
}
