//! A measure needs either a certified partial or its argument for the live
//! rows. Both choices end in the same schema of mergeable states.
use super::*;
use crate::condition::Zone;
use crate::fields::Path;
use crate::lattice::slots::{Layout,array_step};
use crate::recipes;
use crate::split::Expressions;
use scandal::FieldOrdinal;
use scandal::kernel::AccumulatorSet;
use scandal::kernel::group_by::group_by_field_names;
use scandal::plan::{AggRequest, BoundFieldExt};
use vortex_array::scalar_fn::builtin::cast::Cast;
use scandal_next_core::seam::Inputs;
use vortex_array::aggregate_fn::fns::{count::Count,null_count::NullCount,min::Min,max::Max};
use vortex_array::dtype::{DType,Nullability};
use vortex_array::expr::BoundExpression as Expr;
use vortex_array::scalar::Scalar;
use vortex_expr::{col,lit};
use vortex_functions::expr::{case_when,is_null};
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::pack::{Pack,PackOptions};

impl Candidate {
    pub(super) fn complete(&self) -> bool {
        matches!(self.goal,Goal::Reduce(_)) && self.answers.iter().all(Option::is_some)
    }

    fn needs_all_inputs(&self, requests: &[AggRequest]) -> bool {
        !self.complete() && requests.iter().zip(&self.answers)
            .all(|(req, answer)| req.is_row_count() || answer.is_none())
    }
}

impl Zone {
    fn key(&self, dtype:&DType, rows:u64) -> Option<Scalar> {
        if dtype.is_nullable() && self.null_count == Some(rows) {
            return Some(Scalar::null(dtype.clone()))
        }
        self.constant_for(rows,dtype.is_nullable())?.cast(dtype).ok()
    }

    fn beaten(&self, req:&AggRequest, best:&Scalar) -> bool {
        if req.input_dtype().is_float() && self.nan_count != Some(0) { return false }
        req.func().is::<Min>() && self.min.as_ref().is_some_and(|v| v >= best)
            || req.func().is::<Max>() && self.upper.as_ref().is_some_and(|v| &v.0 <= best)
    }
}

impl Facts {
    fn boundary(&self, agg: &Output, start: u64, end: u64) -> u64 {
        // A filter's statistics have already settled the selection. Only
        // boundaries that can change a key or a measure can split its sum.
        self.tables.iter().filter(|(path, _, _)| agg.uses_table(path)).fold(end,|end,(_,span,t)| {
            if start < span.start { return end.min(span.start) }
            let ends = t.row_ends();
            let i = ends.partition_point(|e| span.start + e <= start);
            ends.get(i).map_or(end,|e| end.min(span.start + e))
        })
    }

    fn claims(&self, field:FieldOrdinal, span:Range<u64>, ctx:&mut ExecutionCtx) -> Vec<(Range<u64>,Zone)> {
        self.tables.iter().filter_map(|(path,at,t)| {
            if **path != [field] || !at.contains(&span.start) { return None }
            let ends = t.row_ends();
            let i = ends.partition_point(|e| at.start + e <= span.start);
            let end = at.start + ends[i];
            if span.end > end { return None }
            let start = at.start + if i == 0 { 0 } else { ends[i-1] };
            let zone = t.claim(i,ctx).ok()?;
            Some((start..end,zone))
        }).collect()
    }

    pub(super) fn observe(&mut self, agg:&Output, value:&Value, ctx:&mut ExecutionCtx) -> VortexResult<()> {
        let Output::Aggregate { keys,requests,.. } = agg else { unreachable!() };
        if !keys.is_empty() { return Ok(()) }
        let Some(array) = value.downcast_ref::<vortex_array::ArrayRef>() else { return Ok(()) };
        self.best.resize(requests.len(),None);
        for (i,req) in requests.iter().enumerate() {
            let min = req.func().is::<Min>();
            if !min && !req.func().is::<Max>() { continue }
            let next = recipes::partial(array,i,ctx)?;
            if !next.is_null() && !next.as_primitive_opt().is_some_and(|p| p.is_nan())
                && self.best[i].as_ref().is_none_or(|v| if min { &next < v } else { &next > v }) {
                self.best[i] = Some(next);
            }
        }
        Ok(())
    }
}

impl Output {
    // Represent a count input by one nullable bit. This lets the same
    // expression splitter handle scalar and grouped counts, and keeps
    // zone certification on the original field.
    pub(crate) fn only_validity(r:&AggRequest) -> bool {
        r.top_field_ordinal().is_some() && r.input_dtype().is_nullable()
            && (r.func().is::<NullCount>() || r.func().as_opt::<Count>()
                .is_some_and(|o| !o.skip_nans || !r.input_dtype().is_float()))
    }

    /// Keep the bound expression graph when the kernel can consume its
    /// inputs directly. COUNT may use a whole column only if a sibling
    /// already requires the values. Mixed zone answers use argument lowering.
    pub(super) fn original_inputs(&self) -> bool {
        let Self::Aggregate { key_fields, requests, arguments, .. } = self else { return false };
        key_fields.iter().all(Option::is_some) && arguments.iter().any(|a| !a.paths.is_empty())
            && requests.iter().zip(arguments).all(|(r, arg)| {
                if r.is_row_count() || r.supports_fused_sum() { return true }
                if arg.validity_only {
                    return arguments.iter().any(|a| !a.validity_only && a.paths.contains(&arg.paths[0]))
                }
                // Integer sums may wrap, or widen directly to f64 for AVG.
                arg.field.is_some() && r.input_dtype().is_int() && r.stored_sum_options().is_some()
                    || r.is_floating_sum() && r.input().is_some_and(|e| e.is::<Cast>()
                        && e.child(0).dtype().is_int() && e.child(0).top_field_ordinal().is_some())
            })
    }

    fn argument(r:&AggRequest,root:&DType) -> VortexResult<Expr> {
        if Self::only_validity(r) {
            let name = root.as_struct_fields().names()[r.top_field_ordinal().unwrap().0].clone();
            let null = Scalar::null(DType::Bool(Nullability::Nullable));
            return case_when(is_null(col(name)),lit(null),lit(true)).bind(root)
        }
        Ok(r.input().unwrap().clone())
    }

    pub(crate) fn pack(root:&DType, keys:&[Expr], requests:&[AggRequest]) -> VortexResult<Expr> {
        let mut args = keys.to_vec();
        for req in requests.iter().filter(|r| r.input().is_some()) {
            args.push(Self::argument(req,root)?);
        }
        let names = group_by_field_names(keys.len(),args.len()-keys.len());
        Expr::try_new(Pack.bind(PackOptions { names,nullability:Nullability::NonNullable }),args)
    }

    pub(super) fn scalar(&self) -> bool {
        matches!(self,Self::Aggregate { keys,.. } if keys.is_empty())
    }

    /// A zone boundary matters only if it changes how we produce a partial.
    /// Varying keys in consecutive zones share a single grouped reduction.
    pub(super) fn cover(&self, rates:&super::Book, l:&Lattice, f:&Facts, span:Range<u64>, ctx:&mut ExecutionCtx) -> (u64,Candidate) {
        let mut end = f.boundary(self,span.start,span.end);
        let reduction = self.reduce(l,f,span.start..end,ctx);
        // Extrema learned from rows can eliminate later zones. Sums
        // with the same missing inputs can instead share one reduction.
        if end < span.end && self.scalar() && l.groups.is_some() && !reduction.complete()
            && let Some(joined) = self.join_zones(l, f, &reduction, span.end, ctx)
        {
            return (joined.span.end, joined)
        }
        // A key-only shortcut inside a run still owes the measure decode.
        // Each cut creates two packed arguments, a group table and another
        // partial batch. Compare that with one group pass over the run.
        if end < span.end && matches!(self,Self::Aggregate { keys,requests,.. } if !keys.is_empty() && !requests.is_empty()) {
            let whole = self.reduce(l,f,span.clone(),ctx);
            let mut cuts = 0;
            let mut at = span.start;
            let mut saved = 0;
            while at < span.end {
                let next = f.boundary(self,at,span.end);
                let part = self.reduce(l,f,at..next,ctx);
                if part.complete() { return (end,reduction) }
                if matches!(part.goal,Goal::Reduce(_)) { saved += f.rows.count(at..next); }
                at = next;
                cuts += 1;
            }
            if !l.worth_cut(rates,saved,cuts-1,0,0,None) { return (span.end,whole) }
        }
        if matches!(reduction.goal, Goal::Groups) {
            while end < span.end {
                let next = f.boundary(self,end,span.end);
                if !matches!(self.reduce(l,f,end..next,ctx).goal, Goal::Groups) { break }
                end = next;
            }
        }
        (end,reduction)
    }

    // A partial proof for one field need not slice an unrelated input.
    // Keep a proof across a run only if it holds throughout. A change
    // within one physical page cannot save a read if another zone still
    // needs that page. A proof extending beyond its zone is already
    // accounted for by through, so retain the ordinary cut in that case.
    fn join_zones(&self, l: &Lattice, f: &Facts, first: &Candidate, limit: u64,
                  ctx: &mut ExecutionCtx) -> Option<Candidate> {
        let Self::Aggregate { requests, arguments, .. } = self else { return None };
        if f.through.iter().any(|&at| at > first.span.start)
            || first.through.iter().any(|&at| at > first.span.end) { return None }
        let mut end = first.span.end;
        // Last row of the most recent unanswered zone per measure. A
        // proof next to it can be dropped only on that same input page.
        let mut missing: Vec<_> = first.answers.iter().map(|a| a.is_none().then_some(end - 1)).collect();
        let one_page = |i: usize, start: u64, last: u64| {
            let Some(field) = arguments[i].field else { return false };
            let group = f.path.last().unwrap();
            let Ok(column) = group.child(field.0) else { return false };
            match column.physical().shape() {
                Shape::Leaf(_) => true,
                Shape::Concat { row_ends, .. } => {
                    let base = group.at.rows.start;
                    let page = row_ends.partition_point(|&e| base + e <= start);
                    row_ends.get(page).is_some_and(|&e| base + e > last)
                }
                _ => false,
            }
        };
        let mut state = None;
        let fold = |state: &mut AccumulatorSet, part: &Candidate| {
            for (i, answer) in part.answers.iter().enumerate() {
                if let Some(value) = answer { state.merge_partial(i, value).ok()?; }
            }
            Some(())
        };
        while end < limit {
            let next = f.boundary(self, end, limit);
            let part = self.reduce(l, f, end..next, ctx);
            if part.through.iter().any(|&at| at > next) { break }
            if part.answers.iter().enumerate().any(|(i, value)| match (missing[i], value) {
                (None, None) => !one_page(i, first.span.start, end),
                (Some(row), Some(_)) => !one_page(i, row, next - 1),
                _ => false,
            }) { break }
            for (i, value) in part.answers.iter().enumerate() {
                if value.is_none() { missing[i] = Some(next - 1); }
            }
            if !first.needs_all_inputs(requests) {
                if state.is_none() {
                    let mut totals = AccumulatorSet::try_new(requests).ok()?;
                    fold(&mut totals, first)?;
                    state = Some(totals);
                }
                fold(state.as_mut()?, &part)?;
            }
            end = next;
        }
        if end == first.span.end { return None }
        let mut joined = self.reduce(l, f, first.span.start..end, ctx);
        if let Some(state) = state {
            for (i, answer) in state.export_partials().ok()?.into_iter().enumerate() {
                if missing[i].is_none() {
                    joined.answers[i] = Some(answer?);
                    joined.through[i] = end;
                }
            }
        }
        Some(joined)
    }

    fn reduce(&self, l:&Lattice, f:&Facts, span:Range<u64>, ctx:&mut ExecutionCtx) -> Candidate {
        let Self::Aggregate { keys:bound,key_fields,arguments,requests,identity,.. } = self else { unreachable!() };
        let n = f.rows.count(span.clone());
        let group = f.path.last().unwrap();
        let mut keys = vec![];
        for (key,&field) in bound.iter().zip(key_fields) {
            let Some(field) = field else { return Candidate::new(Goal::Groups,span) };
            let claims = f.claims(field,span.clone(),ctx);
            if let Some(k) = claims.iter().find_map(|(rows,z)| z.key(key.dtype(),rows.end-rows.start)) {
                keys.push(k);
            } else if bound.len() == 1 && requests.is_empty()
                && let Shape::Dict { values,.. } = group.column(field.0).plan.shape()
                && let Some(entries) = f.slots.entries(values)
                && let Some(nulls) = claims.iter().find_map(|(rows,z)| {
                    if n != rows.end-rows.start || z.distinct_count != Some(entries) { return None }
                    z.null_count.or_else(|| (!key.dtype().is_nullable()).then_some(0))
                }) {
                return Candidate::new(Goal::Distinct(field.0,nulls != 0),span)
            } else { return Candidate::new(Goal::Groups,span) }
        }
        let mut through = f.through.clone();
        through.resize(requests.len(),0);
        let mut answers: Vec<_> = requests.iter().enumerate().map(|(i,r)| {
            if through[i] > span.start { return identity[i].clone() }
            if r.is_row_count() { return Some(n.into()) }
            let field = arguments[i].field?;
            if !r.input_dtype().is_nullable() {
                if r.func().is::<NullCount>() { return Some(0u64.into()) }
                if r.func().as_opt::<Count>().is_some_and(|o| !o.skip_nans || !r.input_dtype().is_float()) {
                    return Some(n.into())
                }
            }
            let claims = f.claims(field,span.clone(),ctx);
            claims.into_iter().find_map(|(rows,z)| {
                if f.best.get(i).and_then(Option::as_ref).is_some_and(|best| z.beaten(r,best)) {
                    return Some(Scalar::null(r.partial_dtype()?))
                }
                let len = rows.end-rows.start;
                if n != len && !(l.limit == u64::MAX && self.scalar() && rows.start == span.start && rows.end <= group.at.rows.end
                    && f.visible(rows.clone()) && f.rows.count(rows.clone()) == len
                    && l.query.conditions.iter().all(|p| !f.rows.lacks(rows.clone(),&p.id()))) { return None }
                let value = z.partial(r,len,l.plan.rows())?;
                through[i] = rows.end;
                Some(value)
            })
        }).collect();
        // A certified COUNT saves no decode when a sibling still needs
        // the same values. Keep it in the same pass and avoid splitting
        // a sum at every validity zone. Never undo an earlier contribution.
        if l.groups.is_some() && bound.is_empty() {
            for (i, arg) in arguments.iter().enumerate() {
                if arg.validity_only && answers[i].is_some()
                    && f.through.get(i).copied().unwrap_or(0) <= span.start
                    && arguments.iter().enumerate().any(|(j, other)| !other.validity_only
                        && answers[j].is_none() && other.paths.contains(&arg.paths[0]))
                {
                    answers[i] = None;
                    through[i] = 0;
                }
            }
        }
        let mut step = Candidate::new(Goal::Reduce(0),span);
        step.keys = keys;
        step.answers = answers;
        step.through = through;
        step
    }

    pub fn uses_table(&self, path:&Path) -> bool {
        matches!(self,Self::Aggregate { tables,.. } if path.len() == 1 && tables.contains(&path[0]))
    }

    pub(super) fn needed(&self, step:&Candidate, path:&Path) -> bool {
        let Self::Aggregate { key_fields,arguments,.. } = self else { unreachable!() };
        if matches!(step.goal,Goal::Distinct(..)) { return false }
        if step.goal == Goal::Groups && (path.len() == 1 || key_fields.iter().any(|key|
            key.is_none_or(|i| i == path[0]))) { return true }
        arguments.iter().enumerate().any(|(i,arg)|
            (path.len()==1 || !arg.validity_only) && step.answers.get(i).is_none_or(Option::is_none)
            && arg.paths.iter().any(|p| p.starts_with(path) || path.starts_with(p)))
    }

    pub(super) fn empty(&self, lay:&mut Layout<'_>, span:Range<u64>) -> Id {
        let Self::Aggregate { requests,.. } = self else { unreachable!() };
        let requests = requests.clone();
        lay.push(Work::Emit,span.clone(),Rows::empty(),span.end,vec![],Box::new(move |_| {
            Ok(array_step(AccumulatorSet::try_new(&requests)?.flush_partials(group_by_field_names(0,requests.len()))?))
        }))
    }
}

impl Layout<'_> {
    pub fn aggregate(&mut self, agg:&Output, reduction:Candidate, group:&Placed, ids:&mut Expressions,
                     live:&crate::region::Rows, span:Range<u64>, under:Rows) -> VortexResult<Lower> {
        let mut inputs = vec![];
        let Output::Aggregate { pack:expr, keys,requests,arguments,.. } = agg else { unreachable!() };
        let recipe:recipes::Recipe = match reduction.goal {
            Goal::Distinct(index,null) => {
                let col = group.column(index);
                let Shape::Dict { values,.. } = col.plan.shape() else { unreachable!() };
                inputs.push(self.cell(&col.at,values.entries().erase())?);
                let dtype = col.plan.dtype().clone();
                Box::new(move |input:Inputs<'_,Engine>| {
                    let dict = held(input.values[0])?.downcast::<Dictionary>().map_err(|_| vortex_err!("missing entries"))?;
                    recipes::distinct(dict.array.as_ref().clone(),&dtype,null)
                })
            }
            Goal::Groups => {
                // A direct pack has no expression to evaluate. Keep dictionary
                // codes and compressed measures intact for the group kernel.
                if let Some(pack) = &self.l.pack {
                    inputs = bound!(self.columns(group,ids,&span,&under,pack));
                } else {
                    inputs.push(bound!(self.argument(group,ids,live,span.clone(),under.clone(),expr)));
                }
                return Ok(Continue(self.groups(span,under,&inputs)))
            }
            // No decoded measure was settled by a zone. The scalar
            // kernel can consume the same original inputs as grouping.
            Goal::Reduce(_) if keys.is_empty() && self.l.groups.is_some()
                && reduction.needs_all_inputs(requests) =>
            {
                let pack = self.l.pack.as_ref().expect("bound original columns");
                inputs = bound!(self.columns(group, ids, &span, &under, pack));
                return Ok(Continue(self.groups(span, under, &inputs)))
            }
            Goal::Reduce(_) => {
                let mut requests = requests.clone();
                let mut args = expr.children()[keys.len()..].iter();
                inputs = bound!(together(requests.iter_mut().zip(&reduction.answers).zip(arguments).filter_map(|((req,answer),input)| {
                    if req.is_row_count() { return None }
                    let arg = args.next().unwrap();
                    if answer.is_some() { return None }
                    if input.validity_only { *req = AggRequest::expr(arg.clone(),req.func().clone()); }
                    Some(self.argument(group,ids,live,span.clone(),under.clone(),arg))
                })));
                recipes::reduce(self.l.ctx.session().clone(),reduction.keys,&requests,reduction.answers)
            }
            _ => unreachable!("expected a reduction goal"),
        };
        Ok(Continue(self.push(Work::Emit,span.clone(),under,span.end,inputs,recipe)))
    }
}
