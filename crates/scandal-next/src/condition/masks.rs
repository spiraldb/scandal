//! Interpret a conjunct over a table of directional bounds. Unknown bounds
//! yield a clear bit in both masks. Attainment matters only for aggregates.
use super::*;
use super::domain::{NAN, VALUE};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator as Op, FloatOrder};
use vortex_functions::between::Between;
use vortex_functions::is_null::IsNull;
use vortex_mask::AllOr;

impl ZoneTable {
    pub(super) fn rows(&self, base: u64, mask: &Mask) -> RowSet {
        let end = |i: usize| base + i.checked_sub(1).map_or(0,|j| self.row_ends()[j]);
        match mask.slices() {
            AllOr::None => RowSet::empty(),
            AllOr::All => RowSet::from_range(base..end(mask.len())),
            AllOr::Some(runs) => RowSet::from_ranges(runs.iter().map(|&(i,j)| end(i)..end(j))),
        }
    }

    fn kinds(&self, dtype: &DType) -> (Mask,Mask,Mask) {
        let n = self.row_ends().len();
        let nulls = self.null_counts();
        let nans = self.nan_count.as_deref();
        let null = if dtype.is_nullable() {
            (0..n).map(|i| nulls.and_then(|v| v[i]) != Some(0) && nans.and_then(|v| v[i]) != Some(self.zone_len(i))).collect()
        } else { Mask::new_false(n) };
        let nan = if dtype.is_float() {
            (0..n).map(|i| nans.and_then(|v| v[i]) != Some(0) && nulls.and_then(|v| v[i]) != Some(self.zone_len(i))).collect()
        } else { Mask::new_false(n) };
        let value = if nulls.is_none() && nans.is_none() { Mask::new_true(n) } else {
            (0..n).map(|i| {
                let count = |v: Option<&[Option<u64>]>| v.and_then(|v| v[i]).unwrap_or(0);
                count(nulls) + count(nans) < self.zone_len(i)
            }).collect()
        };
        (value,nan,null)
    }

    // The third mask keeps the two sides of a point separate when
    // another map could turn the interval into a singleton.
    pub(super) fn compare(&self, op: Op, mode: CompareMode, scalar: &Scalar, ctx: &mut ExecutionCtx)
        -> VortexResult<(Mask,Mask,Option<(Mask,Mask)>)> {
        let n = self.row_ends().len();
        let rhs = ConstantArray::new(scalar.clone(),n).into_array();
        let mut test = |bound: &Option<ArrayRef>, op| {
            let Some(array) = bound else { return Ok(Mask::new_false(n)) };
            array.compare(rhs.clone(),op,mode)?.execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)
        };
        Ok(match op {
            Op::Lt | Op::Lte => (test(&self.min,op.inverse())?,test(&self.max,op)?,None),
            Op::Gt | Op::Gte => (test(&self.max,op.inverse())?,test(&self.min,op)?,None),
            Op::Eq | Op::NotEq => {
                let outside = test(&self.min,Op::Gt)? | &test(&self.max,Op::Lt)?;
                let lo = test(&self.min,Op::Gte)?;
                let hi = test(&self.max,Op::Lte)?;
                let point = &lo & &hi;
                let sides = Some((lo,hi));
                if op == Op::Eq { (outside,point,sides) } else { (point,outside,sides) }
            }
        })
    }
}

impl Condition {
    pub(super) fn masks(&self, p: &Proofs, table: &ZoneTable, base: u64,
                        previous: Option<Conclusion>, ctx: &mut ExecutionCtx) -> VortexResult<Option<Conclusion>> {
        let expr = &p.expr;
        let field = &self.fields[0];
        let n = table.row_ends().len();
        // A table can exclude the whole field even when it has no bounds.
        // A possible hit leaves the ordinary zone comparisons intact.
        if let (Some(index), Some(clause)) = (&table.membership, self.membership())
            && index.excludes(clause) {
            return Ok(Some(Conclusion {
                reject: table.rows(base, &Mask::new_true(n)),
                ..Default::default()
            }))
        }
        let mut order = None;
        let possibilities;
        let parts = |value:&Mask, nan:&Mask, null:&Mask, outside:&Mask, lo:&Mask, hi:&Mask| {
            Box::new([
                table.rows(base,&(value & &!outside)),
                table.rows(base,&(value & &!lo)),
                table.rows(base,&(value & &!hi)),
                table.rows(base,nan), table.rows(base,null),
            ])
        };
        let (no,yes) = if let Some(cmp) = expr.as_opt::<Compare>() {
            let (op,literal) = if field.matches(expr.child(0)) {
                (cmp.operator(),expr.child(1))
            } else if field.matches(expr.child(1)) {
                (cmp.operator().swap(),expr.child(0))
            } else { return Ok(None) };
            let Some(k) = literal.as_opt::<Literal>() else { return Ok(None) };
            let mode = cmp.compare_mode();
            let point = Domain::point(k.clone());
            // A dynamic comparison has a fixed operator and order. An
            // arbitrary dynamic expression may change either on refresh.
            let moving = self.expr.is::<DynamicComparison>() && point.kinds == VALUE
                && matches!(op,Op::Lt | Op::Lte | Op::Gt | Op::Gte);
            let ascending = matches!(op,Op::Lt | Op::Lte);
            if moving && let Some(mut answer) = previous && let Some(sorted) = &mut answer.order {
                let keep = sorted.partition_point(|(v,_)| {
                    let equal_zero = mode.float_order() != FloatOrder::TotalOrder && k.dtype().is_float()
                        && k.is_zero() == Some(true) && v.is_zero() == Some(true);
                    let cmp = if equal_zero { std::cmp::Ordering::Equal } else { v.partial_cmp(k).unwrap() };
                    op.to_predicate()(cmp as i8,0)
                });
                if keep < sorted.len() {
                    let added = RowSet::from_ranges(sorted.drain(keep..).map(|(_,i)| {
                        let end = base + table.row_ends()[i];
                        end-table.zone_len(i)..end
                    }));
                    answer.reject = answer.reject.union(&added);
                    if let Some(sets) = &mut answer.possible {
                        sets[0] = sets[0].difference(&added);
                    }
                }
                return Ok(Some(answer))
            }
            let (value,nan,null) = table.kinds(&field.dtype);
            let constant = |kind| {
                let mut d = point.clone();
                d.kinds = kind;
                d.lo = None;
                d.hi = None;
                let decision = truth::compare(&d,op,mode.float_order(),&point).decision();
                (Mask::new(n,decision == Some(false)),Mask::new(n,decision == Some(true)))
            };
            let (no,yes) = if point.kinds == VALUE && !moving {
                // Keep <, = and > separate until all maps agree. Even
                // honest maps can have disjoint intervals on a slice
                // containing only nulls. Merging >= too early loses this.
                let (outside,_,bounds) = table.compare(Op::Eq,mode,k,ctx)?;
                let (lo,hi) = bounds.unwrap();
                possibilities = parts(&value,&nan,&null,&outside,&lo,&hi);
                let relations = [&!lo,&!outside,&!hi];
                let mut pass = Mask::new_false(n);
                let mut fail = Mask::new_false(n);
                for (i,mask) in relations.into_iter().enumerate() {
                    let dst = if op.to_predicate()(i as i8-1,0) { &mut pass } else { &mut fail };
                    *dst = &*dst | mask;
                }
                (!pass,!fail)
            } else {
                let (no,yes) = if moving {
                    let (no,yes,_) = table.compare(op,mode,k,ctx)?;
                    (no,yes)
                } else { constant(VALUE) };
                possibilities = parts(&value,&nan,&null,&no,&yes,&Mask::new_true(n));
                (no,yes)
            };
            let (nan_no,nan_yes) = constant(NAN);
            let possible = &value | &nan;
            let excluded = (&possible | &null) & &(!&value | &no) & &(!&nan | &nan_no);
            let passed = possible & &!null & &(!&value | &yes) & &(!&nan | &nan_yes);
            if moving {
                let bound = if ascending { &table.min } else { &table.max };
                let mut sorted = Vec::new();
                if let Some(array) = bound {
                    let mut probe = array.repeated_probe();
                    for i in 0..n {
                        if excluded.value(i) || !value.value(i) || nan.value(i) && !nan_no.value(i) { continue }
                        let v = probe.execute_scalar(i,ctx)?;
                        if !v.is_null() { sorted.push((v,i)); }
                    }
                    sorted.sort_unstable_by(|(a,_),(b,_)| {
                        let cmp = a.partial_cmp(b).unwrap();
                        if ascending { cmp } else { cmp.reverse() }
                    });
                }
                order = Some(sorted);
            }
            (excluded,passed)
        } else if let Some(b) = expr.as_opt::<Between>() && !field.dtype.is_float()
            && field.matches(expr.child(0)) && let Some(lo) = expr.child(1).as_opt::<Literal>()
            && let Some(hi) = expr.child(2).as_opt::<Literal>() && !lo.is_null() && !hi.is_null() {
            let (a,x,_) = table.compare(if b.lower_strict.is_strict() {Op::Gt} else {Op::Gte},CompareMode::TOTAL_ORDER,lo,ctx)?;
            let (b,y,_) = table.compare(if b.upper_strict.is_strict() {Op::Lt} else {Op::Lte},CompareMode::TOTAL_ORDER,hi,ctx)?;
            let (value,nan,null) = table.kinds(&field.dtype);
            let outside = a | &b;
            possibilities = parts(&value,&nan,&null,&outside,&x,&y);
            ((outside | &!&value) & &(&value | &null),x & &y & &value & &!null)
        } else if (expr.is::<IsNull>() || expr.is::<IsNotNull>()) && field.matches(expr.child(0)) {
            let (value,nan,null) = table.kinds(&field.dtype);
            let valid = value | &nan;
            possibilities = Box::new([table.rows(base,&valid),RowSet::empty(),RowSet::empty(),
                RowSet::empty(),table.rows(base,&null)]);
            let all = &null & &!valid;
            if expr.is::<IsNull>() { (!null,all) } else { (all,!null) }
        } else { return Ok(None) };
        #[cfg(test)]
        ZONE_TRIALS.set(ZONE_TRIALS.get()+1);
        Ok(Some(Conclusion {
            reject: table.rows(base,&no),
            accept: if self.is_advice { RowSet::empty() } else { table.rows(base,&yes) },
            values: None, order, possible: Some(possibilities),
        }))
    }

    pub(super) fn combine(&self,p:&Proofs,sets:[RowSet;5]) -> Conclusion {
        let [mut yes,below,above,nan,null] = sets;
        let mut no = below.union(&above);
        if let Some(cmp) = p.expr.as_opt::<Compare>() {
            let (op,lit) = if self.fields[0].matches(p.expr.child(0)) {
                (cmp.operator(),p.expr.child(1))
            } else { (cmp.operator().swap(),p.expr.child(0)) };
            let k = Domain::point(lit.as_opt::<Literal>().unwrap().clone());
            if k.kinds == VALUE && (!self.expr.is::<DynamicComparison>() || matches!(op,Op::Eq | Op::NotEq)) {
                let equal = std::mem::take(&mut yes);
                no = RowSet::empty();
                for (i,rows) in [below,equal,above].into_iter().enumerate() {
                    let dst = if op.to_predicate()(i as i8-1,0) { &mut yes } else { &mut no };
                    *dst = dst.union(&rows);
                }
            }
            if !nan.is_empty() {
                let mut d = k.clone();
                d.kinds = NAN;
                let decision = truth::compare(&d,op,cmp.compare_mode().float_order(),&k).decision();
                if decision != Some(true) { no = no.union(&nan); }
                if decision != Some(false) { yes = yes.union(&nan); }
            }
        }
        no = no.union(&null);
        if p.expr.is::<IsNull>() { std::mem::swap(&mut yes,&mut no); }
        Conclusion {
            reject:no.difference(&yes),
            accept:if self.is_advice { RowSet::empty() } else { yes.difference(&no) },
            ..Default::default()
        }
    }
}
