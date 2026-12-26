//! A measure needs either a certified partial or its argument for the live
//! rows. Both choices end in the same schema of mergeable states.
use super::*;
use crate::condition::Zone;
use crate::fields::{Fields,Path};
use crate::lattice::region::Group;
use crate::lattice::slots::{Layout,array_step};
use crate::recipes;
use crate::split::Expressions;
use scandal::FieldOrdinal;
use scandal::kernel::AccumulatorSet;
use scandal::kernel::group_by::{PartialGrouping,group_by_field_names};
use scandal::plan::{AggRequest,BoundFieldExt,Emit};
use scandal_next_core::seam::Inputs;
use vortex_array::aggregate_fn::fns::{count::Count,null_count::NullCount,min::Min,max::Max};
use vortex_array::dtype::{DType,Nullability};
use vortex_array::expr::BoundExpression as Expr;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::pack::{Pack,PackOptions};

pub(super) struct Aggregate {
    keys: Vec<Expr>,
    requests: Vec<AggRequest>,
    arguments: Vec<Vec<Path>>,
    identity: Vec<Option<Scalar>>,
    policy: Arc<PartialGrouping>,
}

pub(super) enum Reduction {
    Groups,
    Distinct(usize,bool),
    One(Vec<Scalar>,Vec<Option<Scalar>>,Vec<u64>),
}

impl Reduction {
    pub fn complete(&self) -> bool {
        matches!(self, Self::One(_,values,_) if values.iter().all(Option::is_some))
    }
}

#[derive(Clone,Default)]
pub(super) struct Answers {
    pub tables: Vec<(Path,Range<u64>,Arc<ZoneTable>)>,
    best: Vec<Option<Scalar>>,
    // Credit a whole-zone partial to its first piece only. Later cuts
    // inside that same zone contribute the kernel's empty state.
    pub through: Vec<u64>,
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

impl Answers {
    pub fn boundary(&self, start:u64, end:u64) -> u64 {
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

    pub fn observe(&mut self, agg:&Aggregate, value:&Value, ctx:&mut ExecutionCtx) -> VortexResult<()> {
        if !agg.keys.is_empty() { return Ok(()) }
        let Some(array) = value.downcast_ref::<vortex_array::ArrayRef>() else { return Ok(()) };
        self.best.resize(agg.requests.len(),None);
        for (i,req) in agg.requests.iter().enumerate() {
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

impl Aggregate {
    pub fn bind(scan:&mut scan::Query, root:&DType) -> VortexResult<Option<Self>> {
        let Emit::Aggregate { keys,measures } = &scan.emit else { return Ok(None) };
        vortex_ensure!(matches!(scan.wanted,scan::Wanted::All),"aggregate needs all input rows");
        let identity = AccumulatorSet::try_new(measures)?.export_partials()?;
        let mut fields = Fields::new(root);
        let arguments = measures.iter().map(|req| {
            let deps = crate::condition::fields_read(&mut fields,req.referenced_field_masks())?;
            Ok(deps.iter().map(|f| f.path.clone()).collect())
        }).collect::<VortexResult<_>>()?;
        vortex_ensure!(AccumulatorSet::expected_partial_dtypes(measures).is_some(),"missing partial type");
        let args = keys.iter().chain(measures.iter().filter_map(AggRequest::input)).cloned().collect::<Vec<_>>();
        vortex_ensure!(args.iter().all(|e| e.is_root_bound_to(root)),"aggregate input type mismatch");
        let names = group_by_field_names(keys.len(),args.len()-keys.len());
        let pack = Pack.bind(PackOptions { names,nullability:Nullability::NonNullable });
        let agg = Self { identity,arguments,keys:keys.clone(), requests:measures.clone(), policy:Default::default() };
        scan.emit = Emit::Project(Expr::try_new(pack,args)?);
        Ok(Some(agg))
    }

    pub fn scalar(&self) -> bool { self.keys.is_empty() }

    /// A zone boundary matters only if it changes how we produce a partial.
    /// Varying keys in consecutive zones share a single grouped reduction.
    pub fn cover(&self, l:&Lattice, f:&Facts, span:Range<u64>, ctx:&mut ExecutionCtx) -> (u64,Reduction) {
        let mut end = f.answers.boundary(span.start,span.end);
        let reduction = self.reduce(l,f,span.start..end,ctx);
        if matches!(reduction, Reduction::Groups) {
            while end < span.end {
                let next = f.answers.boundary(end,span.end);
                if !matches!(self.reduce(l,f,end..next,ctx), Reduction::Groups) { break }
                end = next;
            }
        }
        (end,reduction)
    }

    fn reduce(&self, l:&Lattice, f:&Facts, span:Range<u64>, ctx:&mut ExecutionCtx) -> Reduction {
        let n = f.rows.count(span.clone());
        let group = f.path.last().unwrap();
        let mut keys = vec![];
        for key in &self.keys {
            let Some(field) = key.top_field_ordinal() else { return Reduction::Groups };
            let claims = f.answers.claims(field,span.clone(),ctx);
            if let Some(k) = claims.iter().find_map(|(rows,z)| z.key(key.dtype(),rows.end-rows.start)) {
                keys.push(k);
            } else if self.keys.len() == 1 && self.requests.is_empty()
                && let Shape::Dict { values,.. } = group.column(field.0).plan.shape()
                && let Some(entries) = f.slots.entries(values)
                && let Some(nulls) = claims.iter().find_map(|(rows,z)| {
                    if n != rows.end-rows.start || z.distinct_count != Some(entries) { return None }
                    z.null_count.or_else(|| (!key.dtype().is_nullable()).then_some(0))
                }) {
                return Reduction::Distinct(field.0,nulls != 0)
            } else { return Reduction::Groups }
        }
        let mut through = f.answers.through.clone();
        through.resize(self.requests.len(),0);
        let answers = self.requests.iter().enumerate().map(|(i,r)| {
            if through[i] > span.start { return self.identity[i].clone() }
            if r.is_row_count() { return Some(n.into()) }
            let field = r.top_field_ordinal()?;
            if !r.input_dtype().is_nullable() {
                if r.func().is::<NullCount>() { return Some(0u64.into()) }
                if r.func().as_opt::<Count>().is_some_and(|o| !o.skip_nans || !r.input_dtype().is_float()) {
                    return Some(n.into())
                }
            }
            let claims = f.answers.claims(field,span.clone(),ctx);
            claims.into_iter().find_map(|(rows,z)| {
                if f.answers.best.get(i).and_then(Option::as_ref).is_some_and(|best| z.beaten(r,best)) {
                    return Some(Scalar::null(r.partial_dtype()?))
                }
                let len = rows.end-rows.start;
                if n != len && !(self.scalar() && rows.start == span.start && rows.end <= group.at.rows.end
                    && f.visible(rows.clone()) && f.rows.count(rows.clone()) == len
                    && l.query.conditions.iter().all(|p| !f.rows.lacks(rows.clone(),&p.id()))) { return None }
                let value = z.partial(r,len,l.plan.rows())?;
                through[i] = rows.end;
                Some(value)
            })
        }).collect();
        Reduction::One(keys,answers,through)
    }

    pub fn uses_table(&self, path:&Path) -> bool {
        path.len() == 1 && (self.keys.iter().any(|k| k.top_field_ordinal() == Some(path[0]))
            || self.requests.iter().any(|r| r.top_field_ordinal() == Some(path[0]) && !r.is_floating_sum()))
    }

    pub fn needed(&self, reduction:&Reduction, path:&Path) -> bool {
        match reduction {
            Reduction::Distinct(..) => false,
            Reduction::Groups => true,
            Reduction::One(_,answers,_) => self.arguments.iter().zip(answers).any(|(paths,answer)|
                answer.is_none() && paths.iter().any(|p| p.starts_with(path) || path.starts_with(p))),
        }
    }

    pub fn empty(&self, lay:&mut Layout<'_>, span:Range<u64>) -> Id {
        let requests = self.requests.clone();
        lay.push(Work::Emit,span.clone(),Rows::empty(),span.end,vec![],Box::new(move |_| {
            Ok(array_step(AccumulatorSet::try_new(&requests)?.flush_partials(group_by_field_names(0,requests.len()))?))
        }))
    }
}

impl Layout<'_> {
    pub fn aggregate(&mut self, agg:&Aggregate, reduction:Reduction, group:&Group, ids:&mut Expressions,
                     live:&crate::region::Rows, span:Range<u64>, under:Rows) -> VortexResult<Id> {
        let mut inputs = vec![];
        let recipe:recipes::Recipe = match reduction {
            Reduction::Distinct(index,null) => {
                let col = group.column(index);
                let Shape::Dict { values,.. } = col.plan.shape() else { unreachable!() };
                inputs.push(self.cell(&col.at,values.entries().erase())?);
                let dtype = col.plan.dtype().clone();
                Box::new(move |input:Inputs<'_,Engine>| {
                    let dict = held(input.values[0])?.downcast::<Dictionary>().map_err(|_| vortex_err!("missing entries"))?;
                    recipes::distinct(dict.array.as_ref().clone(),&dtype,null)
                })
            }
            Reduction::Groups => {
                let Some((_,Output::Project(expr))) = &self.l.query.projection else { unreachable!() };
                inputs.push(self.argument(group,ids,live,span.clone(),under.clone(),expr)?);
                recipes::groups(self.l.session.clone(),agg.policy.clone(),expr.dtype(),agg.keys.len(),&agg.requests)?
            }
            Reduction::One(keys,answers,_) => {
                for (req,answer) in agg.requests.iter().zip(&answers) {
                    if answer.is_none() {
                        inputs.push(self.argument(group,ids,live,span.clone(),under.clone(),req.input().unwrap())?);
                    }
                }
                recipes::reduce(self.l.session.clone(),keys,&agg.requests,answers)
            }
        };
        Ok(self.push(Work::Emit,span.clone(),under,span.end,inputs,recipe))
    }
}
