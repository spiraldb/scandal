//! A measure needs either a certified partial or its argument for the live
//! rows. Both choices end in the same schema of mergeable states.
use super::*;
use crate::condition::Zone;
use crate::fields::Path;
use crate::lattice::slots::{Layout,array_step};
use crate::recipes::{self,Measure};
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
use vortex_expr::traversal::{NodeExt,Transformed,TraversalOrder};
use vortex_functions::expr::{case_when,is_null};
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::pack::{Pack,PackOptions};

impl Candidate {
    pub(super) fn complete(&self) -> bool {
        matches!(self.goal,Goal::Reduce(_)) && self.answers.iter().all(Measure::complete)
    }
}

impl Zone {
    pub(super) fn key(&self, dtype:&DType, rows:u64) -> Option<Scalar> {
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
    pub(super) fn boundary(&self, start:u64, end:u64) -> u64 {
        self.tables.iter().fold(end,|end,(_,span,t)| {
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

    /// Combine whole disjoint certificates within this region. Bounds
    /// can also rule out surviving rows in a partially selected zone.
    fn zoned_measure(&self, field:FieldOrdinal, req:&AggRequest, slot:usize, span:Range<u64>,
                     row_bound:u64, ctx:&mut ExecutionCtx) -> Option<Measure> {
        let mut exact = Vec::new();
        let mut bounds = Vec::new();
        let extrema = req.func().is::<Min>() || req.func().is::<Max>();
        for (path,at,table) in self.tables.iter() {
            if **path != [field] || at.end <= span.start || at.start >= span.end { continue }
            let ends = table.row_ends();
            let first = ends.partition_point(|&e| at.start+e <= span.start);
            let mut start = at.start + first.checked_sub(1).map_or(0,|i| ends[i]);
            for (i,&end) in ends.iter().enumerate().skip(first) {
                if start >= span.end { break }
                let rows = start..at.start+end;
                start = rows.end;
                if rows.is_empty() || !self.rows.overlaps(&rows) { continue }
                let Ok(z) = table.claim(i,ctx) else { continue };
                let len = rows.end-rows.start;
                if rows.start >= span.start && rows.end <= span.end && self.rows.count(rows.clone()) == len
                    && let Some(value) = z.partial(req,len,row_bound) {
                    exact.push((rows,value));
                } else if extrema {
                    bounds.push((rows,z));
                }
            }
        }
        if exact.is_empty() && bounds.is_empty() { return None }
        // Multiple tables can cover the same rows. Prefer the widest
        // answer at a given start and never add overlaps twice.
        exact.sort_unstable_by_key(|(r,_)| (r.start,std::cmp::Reverse(r.end)));
        let mut covered = Vec::new();
        let mut acc = req.func().accumulator(&req.input_dtype()).ok()?;
        let mut end = span.start;
        for (rows,value) in exact {
            if rows.start < end { continue }
            acc.combine_partials(&value).ok()?;
            end = rows.end;
            covered.push(rows);
        }
        let value = acc.partial_scalar().ok()?;
        let prior = self.best.get(slot).and_then(Option::as_ref);
        for (rows,z) in bounds {
            if prior.is_some_and(|best| z.beaten(req,best))
                || !value.is_null() && !value.as_primitive_opt().is_some_and(|p| p.is_nan()) && z.beaten(req,&value) {
                covered.push(rows);
            }
        }
        if covered.is_empty() { return None }
        let rest = self.rows.selected_in(span,None).difference(&RowSet::from_ranges(covered));
        Some(if rest.is_empty() { Measure::Exact(value) } else { Measure::Mixed(value,rest.into()) })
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

    /// The keys and the arguments that the group kernel starts from. A
    /// number that several measures need is computed once, by the shortest
    /// expression, and the longer ones continue from it.
    pub(crate) fn pack(root:&DType, keys:&[Expr], requests:&[AggRequest]) -> VortexResult<Expr> {
        fn size(e:&Expr) -> usize { 1 + e.children().iter().map(size).sum::<usize>() }
        fn uses(e:&Expr, given:&[Expr]) -> bool { given.contains(e) || e.children().iter().any(|c| uses(c,given)) }
        fn covers(given:&[Expr], e:&Expr) -> bool { given.contains(e) || !e.is_root() && e.children().iter().all(|c| covers(given,c)) }
        let all = requests.iter().filter(|r| r.input().is_some()).map(|r| Self::argument(r,root)).collect::<VortexResult<Vec<_>>>()?;
        let mut order = (0..all.len()).collect::<Vec<_>>();
        order.sort_by_key(|&i| size(&all[i]));
        let (mut given,mut kept) = (vec![],vec![]);
        for i in order {
            if !keys.is_empty() && uses(&all[i],&given) && covers(&given,&all[i]) { continue }
            if matches!(all[i].dtype(),DType::Primitive(..) | DType::Decimal(..)) { given.push(all[i].clone()); }
            kept.push(i);
        }
        kept.sort_unstable();
        let mut args = keys.to_vec();
        args.extend(kept.into_iter().map(|i| all[i].clone()));
        let names = group_by_field_names(keys.len(),args.len()-keys.len());
        Expr::try_new(Pack.bind(PackOptions { names,nullability:Nullability::NonNullable }),args)
    }

    /// Every measure over the columns of [`Self::pack`].
    pub(super) fn measures(root:&DType, pack:&Expr, keys:usize, requests:&[AggRequest]) -> VortexResult<Vec<AggRequest>> {
        let given = &pack.children()[keys..];
        requests.iter().map(|req| {
            if req.is_row_count() { return Ok(req.clone()) }
            let input = Self::argument(req,root)?.transform_down(|e| {
                let Some(i) = given.iter().position(|g| *g == e) else { return Ok(Transformed::no(e)) };
                let value = col(pack.dtype().as_struct_fields().names()[keys+i].clone()).bind(pack.dtype())?;
                Ok(Transformed { value,order:TraversalOrder::Skip,changed:true })
            })?.into_inner();
            Ok(AggRequest::expr(input,req.func().clone()))
        }).collect()
    }

    pub(super) fn scalar(&self) -> bool {
        matches!(self,Self::Aggregate { keys,.. } if keys.is_empty())
    }

    /// A zone boundary matters only if it changes how we produce a partial.
    /// Varying keys in consecutive zones share a single grouped reduction.
    pub(super) fn cover(&self, rates:&super::Book, l:&Lattice, f:&Facts, span:Range<u64>, ctx:&mut ExecutionCtx) -> (u64,Candidate) {
        if self.scalar() {
            // Only an answer already committed by a preceding region can
            // constrain the end. Filter tables never set the output size.
            let end = f.through.iter().copied().filter(|&at| at > span.start)
                .fold(span.end,u64::min);
            return (end,self.reduce(l,f,span.start..end,ctx))
        }
        // A proof about a rejected key contributes no group. Start at
        // the first survivor and skip empty stretches when pricing cuts.
        let first = f.rows.next_row(span.start).filter(|&at| at < span.end).unwrap_or(span.start);
        let mut end = f.boundary(first,span.end);
        let reduction = self.reduce(l,f,first..end,ctx);
        // A key-only shortcut inside a run still owes the measure decode.
        // Each cut creates two packed arguments, a group table and another
        // partial batch. Compare that with one group pass over the run.
        if end < span.end && matches!(self,Self::Aggregate { keys,requests,.. } if !keys.is_empty() && !requests.is_empty()) {
            let whole = self.reduce(l,f,span.clone(),ctx);
            let mut cuts = 0;
            let mut at = first;
            let mut saved = 0;
            while at < span.end {
                let next = f.boundary(at,span.end);
                let part = self.reduce(l,f,at..next,ctx);
                if part.complete() { return (end,reduction) }
                if matches!(part.goal,Goal::Reduce(_)) { saved += f.rows.count(at..next); }
                at = f.rows.next_row(next).unwrap_or(span.end);
                cuts += 1;
            }
            if cuts <= 1 || !l.worth_cut(rates,saved,cuts-1,0,0,None) { return (span.end,whole) }
        }
        if matches!(reduction.goal, Goal::Groups) {
            while end < span.end {
                let at = f.rows.next_row(end).unwrap_or(span.end).min(span.end);
                if at == span.end { end = at; break }
                let next = f.boundary(at,span.end);
                if !matches!(self.reduce(l,f,at..next,ctx).goal, Goal::Groups) { break }
                end = next;
            }
        }
        (end,reduction)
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
        }).map(|answer| answer.map_or(Measure::Evaluate,Measure::Exact)).collect();
        if bound.is_empty() && !f.tables.is_empty() {
            for (i,answer) in answers.iter_mut().enumerate() {
                if !answer.complete() && let Some(field) = arguments[i].field
                    && let Some(partial) = f.zoned_measure(field,&requests[i],i,span.clone(),l.plan.rows(),ctx) {
                    *answer = partial;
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
            (path.len()==1 || !arg.validity_only) && !step.answers.get(i).is_some_and(Measure::complete)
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
        // Scalar sums can use the group kernel with no keys when all
        // value inputs cover the selection. A mixed proof has its own mask.
        let goal = match reduction.goal {
            Goal::Reduce(_) if keys.is_empty() && self.l.groups.is_some()
                && requests.iter().zip(&reduction.answers).all(|(r, a)|
                    r.is_row_count() || matches!(a, Measure::Evaluate)) => Goal::Groups,
            goal => goal,
        };
        let recipe:recipes::Recipe = match goal {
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
            Goal::Reduce(_) => {
                let mut requests = requests.clone();
                inputs = bound!(together(requests.iter_mut().zip(&reduction.answers).zip(arguments).filter_map(|((req,answer),input)| {
                    if req.is_row_count() { return None }
                    let under = match answer {
                        Measure::Exact(_) => return None,
                        Measure::Mixed(_,rows) => rows,
                        Measure::Evaluate => &under,
                    };
                    Some(Output::argument(req,self.l.plan.dtype()).and_then(|arg| {
                        if input.validity_only { *req = AggRequest::expr(arg.clone(),req.func().clone()); }
                        self.argument(group,ids,live,span.clone(),under.clone(),&arg)
                    }))
                })));
                recipes::reduce(self.l.ctx.session().clone(),reduction.keys,&requests,reduction.answers)
            }
            _ => unreachable!("expected a reduction goal"),
        };
        Ok(Continue(self.push(Work::Emit,span.clone(),under,span.end,inputs,recipe)))
    }
}
