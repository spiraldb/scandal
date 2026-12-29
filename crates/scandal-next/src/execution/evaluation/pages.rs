//! What a file states of its columns, and how a page of one is made.
//! A page owns the inputs of all its nodes: values, flags and entries.
use super::*;
use crate::decode::needs;
use crate::ledger::Kind;
use crate::plan::{AggRequest, BoundFieldExt, Reduction, SumKind};
use crate::plan::{AnyCell, Cuts, Evidence, Need, Plan, SortKey};
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min, null_count::NullCount};
use vortex_array::aggregate_fn::session::AggregateFnSessionExt;
use vortex_array::arrays::{ConstantArray, Dict, MaskedArray, dict::DictArraySlotsExt};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::pack::Pack;
use vortex_array::vtable::ArrayVTable;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::vortex_ensure;
use vortex_functions::is_null::IsNull;
use vortex_functions::like::Like;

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
    pub(super) fn each_order(&self, node: &Plan, mut declare: impl FnMut(SortKey)) {
        for evidence in node.evidence() {
            match evidence {
                Evidence::Sorted(key) => declare(*key),
                Evidence::FieldOrder(order) => {
                    for condition in self.query.conditions.iter() {
                        let mut fields = condition.fields();
                        if let Some([field]) = fields.next().map(|path| &path[..])
                            && fields.next().is_none()
                            && let Some(key) = order(*field)
                        {
                            declare(key);
                        }
                    }
                }
                _ => {}
            }
        }
    }

    // Ranking settles before projection. A field used only by the winners
    // needs neither a layout nor evidence while we are comparing keys.
    pub(super) fn winner_only(&self, i: usize) -> bool {
        self.query.top.is_some()
            && i < self.query.projected
            && self.query.columns[i].path.len() == 1
            && !self.query.columns[i].dtype.is_struct()
            && !self
                .query
                .conditions
                .iter()
                .any(|c| c.input.columns.contains(&i))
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
            if !exact_rank(partial.dtype()) || partial.is_null() {
                continue;
            };
            let max = req.func().is::<Max>();
            if !max && !req.func().is::<Min>() {
                continue;
            }
            let value = Arc::new(partial);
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
    fn only_validity(&self, i: usize, placeholder: bool) -> bool {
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
                    if field.path.first() != Some(&top) {
                        return true;
                    }
                    // A placeholder may stand in for descendants of a counted
                    // struct, never for the counted child or its ancestors.
                    if placeholder
                        && field.path.len() > 1
                        && req
                            .pure_field_path()
                            .is_some_and(|p| p.parts().len() >= field.path.len())
                    {
                        return false;
                    }
                    req.func().is::<NullCount>()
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
        let membership = |i| {
            self.query
                .conditions
                .iter()
                .any(|c| c.input.columns.contains(&i) && c.membership().is_some())
        };
        let mut live = RowSet::from_range(0..plan.rows());
        let mut nodes = vec![];
        let mut headers = vec![];
        // Ask each enclosing table before descending, and each group before
        // opening its columns. Reuse these cells for synthesis and cold reads.
        if !plan.visit(0, &mut |start, node| {
            nodes.push((start, node.clone()));
            at.hold(node);
            let range = start..start + node.rows();
            let mut header = vec![];
            if live.overlaps_range(range.clone()) {
                self.each_order(node, |key| tables.declare(self, range.clone(), key));
                for (i, field) in fields[..data].iter().enumerate() {
                    if tested(i) && !self.winner_only(i) {
                        header.extend(
                            node.zone_cells(&field.path, membership(i))
                                .map(|(kind, cell)| (i, kind, cell)),
                        );
                    }
                }
                let facts = header
                    .iter()
                    .filter(|(_, _, cell)| cell.inputs().is_empty())
                    .cloned()
                    .collect::<Vec<_>>();
                if !facts.is_empty() {
                    if self
                        .zone_inputs(plan.rows(), vec![(range, facts)], at, true, tables)?
                        .is_none()
                    {
                        return Ok(false);
                    }
                    live = tables.live(plan.rows());
                }
            }
            headers.push(header);
            Ok(true)
        })? {
            return Ok(Some(Default::default()));
        }
        vortex_ensure!(
            nodes[1..].iter().all(|(_, n)| n.objects().is_empty()),
            "unsupported scan input: objects listed below a file"
        );
        let mut parts = vec![vec![]; fields.len()];
        let mut found: Found = vec![];
        // A footer above the groups can rule out entire subtrees. Keep
        // their coordinates, without building any of their page recipes.
        let mut skipped = 0;
        let gap = |parts: &mut [Vec<Option<Arc<ColumnPlan>>>], rows| {
            if rows != 0 {
                for (i, field) in fields[..data].iter().enumerate() {
                    if !self.winner_only(i) {
                        parts[i].push(Some(Arc::new(ColumnPlan::constant(
                            rows,
                            Scalar::default_value(field.column_dtype()),
                        ))));
                    }
                }
            }
        };
        for ((start, node), mut cells) in nodes.iter().zip(headers) {
            if matches!(node.shape(), Shape::Struct { .. }) {
                if !live.overlaps_range(*start..*start + node.rows()) {
                    skipped += node.rows();
                    continue;
                }
                gap(&mut parts, std::mem::take(&mut skipped));
            }

            // Columns below one field share the cells of a single visit.
            let mut tops = FxHashMap::<usize, Arc<ColumnPlan>>::default();
            for (i, field) in fields[..data].iter().enumerate() {
                if self.winner_only(i) {
                    continue;
                }
                let mut zones = if tested(i) {
                    vec![]
                } else {
                    node.zone_cells(&field.path, false).collect()
                };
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
                    } else if !rest.is_empty() && !tested(i) && self.only_validity(i, true) {
                        Some(placeholder(field.column_dtype()))
                    } else if rest.is_empty()
                        && !field.dtype.is_struct()
                        && self.only_validity(i, false)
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
                        let part = at.reach(plan, rest, field.column_dtype(), Some(&mut zones))?;
                        if !rest.is_empty()
                            && !field.dtype.is_struct()
                            && let Some(p) = &part
                            && let Shape::Validity { child, valid } = p.shape()
                            && self.only_validity(i, false)
                        {
                            Some(Arc::new(ColumnPlan::nullable(
                                placeholder(child.dtype()),
                                valid.clone(),
                            )?))
                        } else {
                            part
                        }
                    };
                    parts[i].push(part);
                }
                cells.extend(
                    zones
                        .into_iter()
                        .filter(|(kind, _)| *kind != Kind::Membership || membership(i))
                        .map(|(kind, cell)| (i, kind, cell)),
                );
            }
            if !cells.is_empty() {
                found.push((*start..start + node.rows(), cells))
            }
        }
        gap(&mut parts, skipped);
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
        // Share the file's row groups across lazy fields. The normal page
        // decoder descends only into children containing selected rows.
        let groups = std::cell::OnceCell::new();
        let plans = parts
            .into_iter()
            .zip(fields)
            .enumerate()
            .map(|(i, (parts, field))| {
                if self.winner_only(i) {
                    let (ends, nodes) = groups.get_or_init(|| {
                        let (ends, nodes): (Vec<_>, Vec<_>) = nodes
                            .iter()
                            .filter(|(_, n)| matches!(n.shape(), Shape::Struct { .. }))
                            .map(|(start, n)| (start + n.rows(), n.clone()))
                            .unzip();
                        (Arc::<[_]>::from(ends), Arc::<[_]>::from(nodes))
                    });
                    let nodes = nodes.clone();
                    let ordinal = field.path[0].0;
                    return ColumnPlan::lazy(field.dtype.clone(), ends.clone(), move |j| {
                        nodes[j].field(ordinal)
                    })
                    .map(Arc::new);
                }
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
                            page.land(decoded(rows, array, None), |_| unreachable!());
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
        for (start, node) in nodes {
            tables.indexes(&node, start..start + node.rows());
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
            if deleted.mask_sum(self.ctx.session()) == Some(0) {
                continue;
            }
            match tops.last_mut() {
                Some((top, all)) if *start < top.end => {
                    all.push((start - top.start, deleted.clone()))
                }
                _ => tops.push((*start..start + node.rows(), vec![(0, deleted.clone())])),
            }
        }
        let mut through = 0;
        let mut append = |range, flags: Arc<ColumnPlan>| -> VortexResult<()> {
            let mut zones = vec![];
            parts.push(at.reach(&flags, &[], &bool, Some(&mut zones))?);
            found.push((
                range,
                zones
                    .into_iter()
                    .map(|(kind, cell)| (index, kind, cell))
                    .collect(),
            ));
            Ok(())
        };
        for (range, all) in tops.into_iter().chain([(rows..rows, vec![])]) {
            if through < range.start {
                let flags = ColumnPlan::constant(range.start - through, false.into());
                append(through..range.start, Arc::new(flags))?;
            }
            through = range.end;
            if !all.is_empty() {
                let flags = ColumnPlan::any_flag(range.end - range.start, all)?;
                append(range, flags)?;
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
        wanted.validity_only = index < self.query.projected
            && self.membership.is_none()
            && matches!(
                plan.dtype(),
                DType::Utf8(_) | DType::Binary(_) | DType::Primitive(..) | DType::Bool(_)
            )
            && self.only_validity(index, false);
        // A comparison across two columns consumes values, unlike a
        // predicate that can be evaluated on the dictionary alone.
        let column = &self.query.columns[index];
        let mut materialize = false;
        let mut needs_codes = false;
        for test in self
            .query
            .conditions
            .iter()
            .filter(|t| t.input.columns.contains(&index))
        {
            let expr = test.expr();
            if expr.is::<Compare>()
                && test.input.columns.len() == 2
                && expr
                    .children()
                    .iter()
                    .all(|e| e.pure_field_path().is_some())
                && exact_rank(&column.dtype)
            {
                materialize = true;
            } else {
                needs_codes = true;
            }
        }
        let projected = match &self.query.projection {
            Some((_, Output::Project(expr))) => {
                let fields = expr.children();
                expr.is_root()
                    || (expr.is::<Pack>()
                        && fields.iter().all(|e| e.pure_field_path().is_some())
                        && fields.iter().filter(|e| column.matches(e)).count() == 1)
            }
            // Sums without a dictionary kernel consume values. Decode once
            // before sharing the page among partial reductions. Other
            // aggregates can use just validity or delegate to a code kernel.
            Some((_, Output::Aggregate { keys, requests })) if keys.is_empty() => {
                let mut uses = requests
                    .iter()
                    .filter(|req| req.input().is_some_and(|e| column.matches(e)));
                let sum = requests
                    .iter()
                    .all(|r| r.is_row_count() || r.pure_field_path().is_some())
                    && uses.next().is_some_and(|req| {
                        matches!(
                            req.reduction(),
                            Reduction::Sum(
                                SumKind::Legacy | SumKind::SumV2 { .. } | SumKind::Nullable { .. }
                            )
                        ) && uses.next().is_none()
                            && ctx
                                .session()
                                .aggregate_fns()
                                .find_aggregate_kernel(Dict.id(), req.func().id())
                                .is_none()
                    });
                materialize |= sum;
                sum
            }
            _ => false,
        };
        wanted.decode.projected = index < self.query.projected
            && projected
            && !needs_codes
            && self.query.top.is_none()
            && self.query.unnest.is_none();
        wanted.decode.byte_kernel = matches!(
            self.query.columns[index].dtype,
            DType::Utf8(_) | DType::Binary(_)
        ) && (matches!(&self.query.projection, Some((_, Output::Project(expr)))
                if self.query.columns[index].reads_byte_length(expr))
            || self.query.conditions.iter().any(|test| {
                let expr = test.expr();
                if let Some(options) = expr.as_opt::<Like>()
                    && self.query.columns[index].matches(expr.child(0))
                    && let Some(literal) = expr.child(1).as_opt::<Literal>()
                    && let Some(pattern) = literal.as_utf8().value()
                {
                    crate::expr::like_substring(*options, pattern.as_str()).is_some()
                } else {
                    false
                }
            }));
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
        if materialize && let Some(a) = &mut array {
            crate::decode::prepare::prepare_packed(a, &mut ctx)?;
        }
        // Extract the mask before a slice or ancestor mask expands an
        // encoded payload. Keep the bound expression and its dtype intact.
        if wanted.validity_only
            && let Some(a) = &array
            && a.dtype().is_nullable()
            && !a.is_canonical()
        {
            let values =
                ConstantArray::new(Scalar::default_value(&a.dtype().as_nonnullable()), a.len());
            array = Some(
                MaskedArray::try_new(values.into_array(), a.validity()?, &mut ctx)?.into_array(),
            );
        }
        if let Some(test) = membership
            && wanted.membership.is_none()
        {
            array = array
                .map(|a| test.whole(&self.query, a, &mut ctx))
                .transpose()?;
        }
        Ok(array.map(|array| {
            let dictionary = at.dictionary.take().filter(|entries| {
                array.as_opt::<Dict>().is_some_and(|dict| {
                    ArrayRef::ptr_eq(dict.values(), &entries.array)
                        || entries
                            .strings
                            .get()
                            .is_some_and(|a| ArrayRef::ptr_eq(a, dict.values()))
                })
            });
            decoded(selected, array, dictionary)
        }))
    }
}
