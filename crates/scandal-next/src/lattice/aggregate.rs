//! A measure needs either a certified partial or its argument for the live
//! rows. Both choices end in the same schema of mergeable states.
use super::*;
use crate::condition::{Exact,Zone};
use crate::fields::{Fields,Path};
use crate::lattice::region::Group;
use crate::lattice::slots::{Layout,array_step};
use crate::recipes;
use crate::split::Expressions;
use scandal::FieldOrdinal;
use scandal::compile::ZoneStats;
use scandal::kernel::AccumulatorSet;
use scandal::kernel::group_by::{AtomicGroupByCardinalityPolicy,group_by_field_names};
use scandal::plan::{AggRequest,BoundFieldExt,Emit,IntegerSum};
use scandal_next_core::seam::Inputs;
use vortex_array::aggregate_fn::fns::{sum_v2::SumV2,count::Count,null_count::NullCount,min::Min,max::Max};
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
    policy: Arc<AtomicGroupByCardinalityPolicy>,
}

pub(super) enum Reduction {
    Groups,
    Distinct(usize,bool),
    One(Vec<Scalar>,Vec<Option<Scalar>>,Vec<u64>),
}

#[derive(Clone,Default)]
pub(super) struct Answers {
    pub tables: Vec<(Path,Range<u64>,Arc<ZoneTable>)>,
    best: Vec<Option<Scalar>>,
    // Credit a whole-zone partial to its first piece only. Later cuts
    // inside that same zone contribute the kernel's empty state.
    pub through: Vec<u64>,
}

struct Claim {
    zone: Zone,
    exact: Exact,
    full: bool,
    n: u64,
    rows: Range<u64>,
}

impl Claim {
    fn constant(&self, dtype: &DType) -> Option<Scalar> {
        let nulls = self.zone.null_count.or_else(|| (!dtype.is_nullable()).then_some(0))?;
        if nulls == self.n && dtype.is_nullable() { return Some(Scalar::null(dtype.clone())) }
        let value = self.zone.min.as_ref()?;
        if nulls != 0 || self.zone.upper.as_ref()?.0 != *value { return None }
        if dtype.is_float() && (self.zone.nan_count != Some(0) || value.is_zero() != Some(false)) { return None }
        value.cast(dtype).ok()
    }

    fn partial(&self, req: &AggRequest, best: Option<&Scalar>, row_bound:u64) -> Option<Scalar> {
        let dtype = req.input_dtype();
        let z = &self.zone;
        if let Some(best) = best && (!dtype.is_float() || z.nan_count == Some(0)) {
            let beaten = req.func().is::<Min>() && z.min.as_ref().is_some_and(|v| v >= best)
                || req.func().is::<Max>() && z.upper.as_ref().is_some_and(|v| &v.0 <= best);
            if beaten { return Some(Scalar::null(req.partial_dtype()?)) }
        }
        if !self.full { return None }
        let constant = self.constant(&dtype).is_some_and(|s| !s.is_null());
        let stats = ZoneStats {
            min:z.min.clone().filter(|_| self.exact.min_exact || constant),
            max:z.upper.as_ref().map(|v| v.0.clone()).filter(|_| self.exact.max_exact || constant),
            is_exact:true,
            null_count:z.null_count.or_else(|| (!dtype.is_nullable()).then_some(0)),
            nan_count:z.nan_count,
        };
        // A representable total cannot rule out overflow in a prefix.
        if req.stored_sum_options().is_some() && !req.permits_reordered_partials() {
            let fits = match (&dtype,req.return_dtype()?) {
                (DType::Primitive(p,_),_) if p.is_int() => AggRequest::integer_sum_fits(*p,row_bound) ||
                    (self.rows.start == 0 && self.n == row_bound && {
                        let lo = z.min.as_ref()?.as_primitive().as_::<i64>()?;
                        let hi = z.upper.as_ref()?.0.as_primitive().as_::<i64>()?;
                        lo.unsigned_abs().max(hi.unsigned_abs()) <= i64::MAX as u64 / row_bound
                    }),
                (DType::Decimal(d,_),DType::Decimal(out,_)) =>
                    row_bound <= 10u64.saturating_pow(u32::from(out.precision().checked_sub(d.precision())?)),
                (DType::Bool(_),_) => true,
                _ => false,
            };
            if !fits { return None }
        }
        if let Some(sum) = &self.exact.sum && req.stored_sum_options().is_some() && !sum.is_null()
            && stats.null_count != Some(self.n) {
            let witness = stats.null_count.is_some_and(|n| n < self.n) || stats.min.is_some()
                || stats.max.is_some() || sum.is_zero() == Some(false);
            if witness && req.func().is::<IntegerSum>() && sum.dtype().eq_ignore_nullability(&req.partial_dtype()?) {
                return Some(sum.clone().into_nullable())
            }
            if witness && req.func().is::<SumV2>() && matches!(dtype,DType::Decimal(..))
                && sum.dtype().eq_ignore_nullability(&req.return_dtype()?) {
                let value = sum.cast(&sum.dtype().as_nonnullable()).ok()?;
                return Some(Scalar::struct_(req.partial_dtype()?,vec![value,false.into(),false.into()]))
            }
            if let Some(value) = req.partial_from_stored_sum(sum,witness) { return Some(value) }
        }
        req.try_satisfy_from_zone_stats(Some(&stats),self.n,Some(&dtype))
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

    fn claims(&self, field:FieldOrdinal, span:Range<u64>, count:u64, ctx:&mut ExecutionCtx) -> Vec<Claim> {
        self.tables.iter().filter_map(|(path,at,t)| {
            if **path != [field] || !at.contains(&span.start) { return None }
            let ends = t.row_ends();
            let i = ends.partition_point(|e| at.start + e <= span.start);
            let end = at.start + ends[i];
            if span.end > end { return None }
            let start = at.start + if i == 0 { 0 } else { ends[i-1] };
            let (zone,exact) = t.certified(i,ctx).ok()?;
            Some(Claim { zone, exact, n:end-start, full:count == end-start,rows:start..end })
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
            let claims = f.answers.claims(field,span.clone(),n,ctx);
            if let Some(k) = claims.iter().find_map(|c| c.constant(key.dtype())) {
                keys.push(k);
            } else if self.keys.len() == 1 && self.requests.is_empty()
                && let Shape::Dict { values,.. } = group.column(field.0).plan.shape()
                && let Some(entries) = f.slots.entries(values)
                && let Some(nulls) = claims.iter().find_map(|c| {
                    if !c.full || c.exact.distinct_count != Some(entries) { return None }
                    c.zone.null_count.or_else(|| (!key.dtype().is_nullable()).then_some(0))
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
            let claims = f.answers.claims(field,span.clone(),n,ctx);
            claims.into_iter().find_map(|mut c| {
                if self.scalar() && c.rows.start == span.start && c.rows.end <= group.at.rows.end
                    && f.rows.count(c.rows.clone()) == c.n && l.query.conditions.iter().all(|p| !f.rows.lacks(c.rows.clone(),&p.id())) {
                    c.full = true;
                }
                let value = c.partial(r,f.answers.best.get(i).and_then(Option::as_ref),l.plan.rows())?;
                if c.full { through[i] = c.rows.end }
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
