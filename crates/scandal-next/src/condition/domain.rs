//! One disjoint run list per referenced path. A cut shares the lists.
//! On the next intersection, seek directly to the changed slice.
use std::ops::Range;
use std::sync::{Arc,OnceLock};
use vortex_array::arrays::{VarBinView,VarBinViewArray};
use vortex_array::{IntoArray,dtype::DType};
use vortex_session::VortexSession;
use vortex_array::scalar_fn::builtin::operators::CompareMode;

use parking_lot::Mutex;
use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_array::arrays::{Primitive, ScalarFn};
use vortex_array::match_each_integer_ptype;
use vortex_array::scalar_fn::builtin::{compare::Compare, operators::CompareOperator};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::{Condition, ConditionId, Conclusion, Generation, Path, Proofs, ZoneTable};
use super::truth::Truth;
use crate::policy::{BATCH_ROWS, ENTRY_ROWS, TRIAL_SHARE};
use crate::resolve::Request;

pub(super) const VALUE: u8 = 1;
pub(super) const NAN: u8 = 2;
pub(super) const NULL: u8 = 4;

#[derive(Clone)]
pub(crate) struct Domain {
    pub lo: Option<Scalar>,
    pub hi: Option<Scalar>,
    pub kinds: u8,
    dictionaries: Vec<Arc<Dictionary>>,
}

pub(crate) struct Dictionary {
    pub array: Arc<ArrayRef>,
    pub(crate) strings: OnceLock<ArrayRef>,
    masks: Mutex<Vec<(ConditionId, Generation, Mask, Truth)>>,
    /// Valid entries with their positions, for looking up the bounds of a zone.
    sorted: Arc<OnceLock<Vec<(Scalar, usize)>>>,
    keyed: bool,
}

impl Dictionary {
    pub fn new(array: Arc<ArrayRef>) -> Self { Self { array, strings:OnceLock::new(), sorted:Arc::default(), masks: Mutex::default(), keyed: false } }

    pub fn from_array(array: &ArrayRef) -> Arc<Self> { Arc::new(Self::new(Arc::new(array.clone()))) }

    /// A keyed table is already evaluated. Other conjuncts and later generations
    /// must price and ask their own entry slots before they can use a mask.
    pub(crate) fn keyed(&self, id: ConditionId, generation: Generation, hits: Mask,
                        ctx: &mut ExecutionCtx) -> VortexResult<Arc<Self>> {
        let truth = Self::summary(&self.array, &hits, ctx)?;
        Ok(Arc::new(Self { array:self.array.clone(), strings:OnceLock::new(), sorted:self.sorted.clone(), keyed: true, masks: Mutex::new(vec![(id,generation,hits,truth)]) }))
    }

    fn summary(array: &ArrayRef, hits: &Mask, ctx: &mut ExecutionCtx) -> VortexResult<Truth> {
        let valid = array.validity()?.execute_mask(array.len(), ctx)?;
        let passed = (hits & &valid).true_count();
        let mut truth = Truth::EMPTY;
        if passed > 0 { truth = Truth::YES }
        if passed < valid.true_count() { truth = truth.union(Truth::NO) }
        Ok(truth)
    }

    /// The bounds of a zone can leave entries that all pass or all fail. Finding out saves testing
    /// the codes at best, and rarely does, so sorting the entries may take only the share of a trial.
    /// None where it would take more, or where the values have no order in common.
    fn between(&self, lo: Option<&Scalar>, hi: Option<&Scalar>, rows: u64, ctx: &mut ExecutionCtx) -> VortexResult<Option<&[(Scalar, usize)]>> {
        let mut dtype = self.array.dtype();
        if lo.is_none() && hi.is_none() || lo.iter().chain(&hi).any(|v| !v.dtype().eq_ignore_nullability(dtype)) { return Ok(None) }
        while let DType::Extension(e) = dtype { dtype = e.storage_dtype() }
        if !dtype.is_int() && !matches!(dtype, DType::Bool(_) | DType::Decimal(..) | DType::Utf8(_) | DType::Binary(_)) { return Ok(None) }
        let sorted = if let Some(sorted) = self.sorted.get() { sorted } else {
            let n = self.array.len() as u64;
            let codes = n * u64::from(n.max(2).ilog2()) * ENTRY_ROWS;
            if codes as f64 > rows.max(BATCH_ROWS) as f64 * TRIAL_SHARE { return Ok(None) }
            #[cfg(test)]
            crate::tests::work::PROBES.set(crate::tests::work::PROBES.get() + self.array.len());
            let mut probe = self.array.repeated_probe();
            let mut sorted = (0..self.array.len()).map(|i| Ok((probe.execute_scalar(i, ctx)?, i))).collect::<VortexResult<Vec<_>>>()?;
            sorted.retain(|(v, _)| !v.is_null());
            sorted.sort_unstable_by(|(a, _), (b, _)| a.partial_cmp(b).expect("scalars of one ordered type"));
            self.sorted.get_or_init(|| sorted)
        };
        let from = lo.map_or(0, |lo| sorted.partition_point(|(v, _)| v < lo));
        let to = hi.map_or(sorted.len(), |hi| sorted.partition_point(|(v, _)| v <= hi));
        Ok(Some(&sorted[from.min(to)..to]))
    }

    // Preserve entry positions for code lookup. Null entries participate in
    // that lookup, but only valid entries constrain the non-null domain.
    fn mask(&self, c: &Condition, p: &Proofs, selected: Option<usize>, ctx: &mut ExecutionCtx) -> VortexResult<Option<(Mask, Truth)>> {
        let mut masks = self.masks.lock();
        if let Some((_, _, hits, truth)) = masks.iter().find(|(id, g, ..)| *id == c.id && *g == p.generation) {
            return Ok(Some((hits.clone(), *truth)))
        }
        if self.keyed || selected.is_some_and(|n| n < self.array.len()) || self.array.is::<ScalarFn>() { return Ok(None) }
        #[cfg(test)]
        super::TRIALS.set(super::TRIALS.get() + 1);
        if matches!(self.array.dtype(), DType::Utf8(_)) && !self.array.is::<VarBinView>()
            && self.strings.get().is_none() && c.orders_strings()
        {
            let plain = self.array.as_ref().clone().execute::<VarBinViewArray>(ctx)?.into_array();
            self.strings.get_or_init(|| plain);
        }
        // A raw miss disproves equality. Even a hit under a null needs the exact mask.
        let misses = if let Some(clause) = c.membership()
            && let [literal] = clause.literals.as_slice()
            && c.expr().as_opt::<Compare>().is_some_and(|cmp| cmp.operator() == CompareOperator::Eq)
            && self.array.dtype().is_int() && self.array.dtype().eq_ignore_nullability(literal.dtype())
            && let Some(array) = self.array.as_opt::<Primitive>()
        {
            #[cfg(test)]
            crate::tests::work::ENTRIES.set(crate::tests::work::ENTRIES.get() + array.len());
            match_each_integer_ptype!(array.ptype(), |I| {
                literal.as_primitive().typed_value::<I>().is_some_and(|needle| {
                    array.as_slice::<I>().iter().fold(true, |miss, &v| miss & (v != needle))
                })
            })
        } else { false };
        let hits = if misses {
            Mask::new_false(self.array.len())
        } else {
            let input = c.input.trial(&c.fields[0], self.strings.get().unwrap_or(&self.array), None)?;
            #[cfg(test)]
            {
                crate::tests::work::ENTRIES.set(crate::tests::work::ENTRIES.get() + input.len());
                super::BITMAP_EVALS.set(super::BITMAP_EVALS.get() + 1);
            }
            p.filter(&input, ctx)?
        };
        let truth = Self::summary(&self.array, &hits, ctx)?;
        masks.retain(|(id, _, ..)| *id != c.id);
        masks.push((c.id, p.generation, hits.clone(), truth));
        Ok(Some((hits, truth)))
    }

    pub fn filter(&self, c: &Condition, codes: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Option<Mask>> {
        let p = c.proofs();
        let Some((hits, _)) = self.mask(c, &p, Some(codes.len()), ctx)? else { return Ok(None) };
        let mut result = scandal::kernel::eval_codes_mask(codes, &hits, ctx)?;
        if codes.dtype().is_nullable() {
            let valid = codes.validity()?.execute_mask(codes.len(), ctx)?;
            if !valid.all_true() {
                let Some(pass) = c.null_passes(&p, 0, ctx) else { return Ok(None) };
                if pass { result = result | &!valid }
            }
        }
        Ok(Some(result))
    }
}

impl Domain {
    fn any() -> Self { Self { lo: None, hi: None, kinds: VALUE | NULL | NAN, dictionaries: vec![] } }

    pub fn point(s: Scalar) -> Self {
        let kinds = if s.is_null() { NULL } else if nan(&s) { NAN } else { VALUE };
        Self { lo: Some(s.clone()), hi: Some(s), kinds, dictionaries: vec![] }
    }

    fn meet(&mut self, other: &Self) -> bool {
        let mut changed = self.kinds & other.kinds != self.kinds;
        self.kinds &= other.kinds;
        if other.lo > self.lo { self.lo.clone_from(&other.lo); changed = true }
        if other.hi.is_some() && (self.hi.is_none() || other.hi < self.hi) { self.hi.clone_from(&other.hi); changed = true }
        for d in &other.dictionaries {
            if !self.dictionaries.iter().any(|e| ArrayRef::ptr_eq(&e.array, &d.array)) {
                self.dictionaries.push(d.clone());
                changed = true;
            }
        }
        changed
    }

    pub(super) fn has_dictionary(&self) -> bool { !self.dictionaries.is_empty() }

    /// What the entries that the other facts leave say. `rows` are those one judgement covers.
    pub(super) fn dictionary(&self, c: &Condition, p: &Proofs, rows: u64, ctx: &mut ExecutionCtx) -> VortexResult<Truth> {
        let mut result = Truth::BOTH;
        for d in &self.dictionaries {
            let Some((hits, mut truth)) = d.mask(c, p, None, ctx)? else { continue };
            if truth == Truth::BOTH && let Some(entries) = d.between(self.lo.as_ref(), self.hi.as_ref(), rows, ctx)? {
                truth = entries.iter().fold(Truth::EMPTY, |t, &(_, i)| t.union(Truth::boolean(hits.value(i))));
            }
            result = result.meet(truth);
        }
        Ok(result)
    }
}

fn nan(s: &Scalar) -> bool { s.as_primitive_opt().is_some_and(|p| p.is_nan()) }

#[derive(Clone)]
pub(crate) struct Runs {
    pub path: Path,
    // Membership covers a table, independently of its zone boundaries.
    membership: Vec<(Range<u64>, Arc<dyn super::Membership>)>,
    data: Arc<OnceLock<Vec<(u64, Domain)>>>,
    table: Option<(u64, Arc<ZoneTable>, VortexSession)>,
    decisions: Arc<Mutex<Vec<(Option<ConditionId>, Generation, Conclusion)>>>,
}

impl Runs {
    fn indexes(base: u64, table: &ZoneTable) -> Vec<(Range<u64>, Arc<dyn super::Membership>)> {
        let end = base.saturating_add(table.row_ends().last().copied().unwrap_or(0));
        table.membership.iter().map(|index| (base..end,index.clone())).collect()
    }

    pub fn zones(path: Path, base: u64, table: &ZoneTable, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        Ok(Self { membership: Self::indexes(base,table), ..Self::materialized(path,Self::claims(base,table,ctx)?) })
    }

    pub fn map(path: Path, base: u64, table: Arc<ZoneTable>, ctx: &ExecutionCtx) -> Self {
        Self { path, membership: Self::indexes(base,&table), data: Default::default(), table: Some((base,table,ctx.session().clone())),
            decisions: Default::default() }
    }

    fn materialized(path: Path, data: Vec<(u64,Domain)>) -> Self {
        Self { path, membership: vec![], data: Arc::new(OnceLock::from(data)), table: None, decisions: Default::default() }
    }

    fn claims(base: u64, table: &ZoneTable, ctx: &mut ExecutionCtx) -> VortexResult<Vec<(u64,Domain)>> {
        let indices = 0..table.row_ends().len();
        let mut runs = Vec::with_capacity(indices.len());
        for i in indices {
            // Null and NaN counts refer to the original zone, even
            // when the region begins or ends inside that zone.
            let n = table.zone_len(i);
            if n == 0 { continue }
            let z = table.claim(i, ctx)?;
            let mut d = Domain::any();
            if z.null_count == Some(0) { d.kinds &= !NULL }
            if z.nan_count == Some(0) { d.kinds &= !NAN }
            if z.null_count == Some(n) { d.kinds &= NULL }
            if z.nan_count == Some(n) { d.kinds &= NAN }
            if z.null_count.unwrap_or(0) + z.nan_count.unwrap_or(0) == n { d.kinds &= !VALUE }
            d.lo = z.min;
            d.hi = z.upper.map(|u| u.0);
            runs.push((base.saturating_add(table.row_ends()[i]), d));
        }
        Ok(runs)
    }

    /// The sole entry for dictionary facts. The shape supplying values
    /// need not know which expressions, if any, will be run on them.
    pub fn values(path: Path, end: u64, values: Arc<Dictionary>) -> Self {
        let mut d = Domain::any();
        d.dictionaries.push(values);
        Self::materialized(path,vec![(end,d)])
    }

    pub(crate) fn visibility(&self, ctx: &mut ExecutionCtx) -> VortexResult<(RowSet,RowSet)> {
        let (base,table,_) = self.table.as_ref().unwrap();
        let mut cache = self.decisions.lock();
        // A flag plan is in its own domain and has no query conjuncts.
        if cache.is_empty() {
            let (deleted,clear,_) = table.compare(
                vortex_array::scalar_fn::builtin::operators::CompareOperator::Lt,
                &super::bounds::bind(CompareMode::TOTAL_ORDER,&true.into()),ctx)?;
            let result = Conclusion { reject:table.rows(*base,&deleted),
                accept:table.rows(*base,&clear),..Default::default() };
            cache.push((None,0,result));
        }
        let answer = &cache[0].2;
        Ok((answer.reject.clone(),answer.accept.clone()))
    }

    fn at(&self, row: u64, end: &mut u64) -> Option<&Domain> {
        // Joint proofs need actual bounds. A single map can stay columnar.
        let data = self.data.get_or_init(|| {
            let (base,table,session) = self.table.as_ref().unwrap();
            Self::claims(*base,table,&mut ExecutionCtx::new(session.clone())).unwrap_or_default()
        });
        let i = data.partition_point(|(to, _)| *to <= row);
        let (to, domain) = data.get(i)?;
        *end = (*end).min(*to);
        Some(domain)
    }
}

#[derive(Clone, Default)]
pub(crate) struct Facts {
    fields: Arc<Vec<Runs>>,
    // Keep charges alive while facts can refer to their backing arrays.
    held: Arc<Vec<Request>>,
}

impl Facts {
    pub fn meet(&mut self, span: Range<u64>, incoming: &Runs, slot: Option<&Request>) -> bool {
        let same = |r: &&Runs| r.path == incoming.path;
        let fields = Arc::make_mut(&mut self.fields);
        if incoming.table.is_some() && fields.iter().filter(same).all(|r| r.table.is_some()) {
            if fields.iter().any(|r| Arc::ptr_eq(&r.data,&incoming.data)) { return false }
            fields.push(incoming.clone());
        } else if fields.iter().any(|r| r.path == incoming.path) {
            let mut membership: Vec<_> = fields.iter().filter(same).flat_map(|r| r.membership.iter().cloned()).collect();
            let mut changed = false;
            for (range,index) in &incoming.membership {
                if !membership.iter().any(|(r,m)| r == range && Arc::ptr_eq(m,index)) {
                    membership.push((range.clone(),index.clone()));
                    changed = true;
                }
            }
            let mut data = vec![];
            let mut at = span.start;
            while at < span.end {
                let mut end = span.end;
                let mut d = self.get(&incoming.path,at,&mut end).unwrap_or_else(Domain::any);
                if let Some(other) = incoming.at(at, &mut end) { changed |= d.meet(other) }
                data.push((end, d));
                at = end;
            }
            if !changed { return false }
            let fields = Arc::make_mut(&mut self.fields);
            fields.retain(|r| r.path != incoming.path);
            fields.push(Runs { membership, ..Runs::materialized(incoming.path.clone(),data) });
        } else {
            fields.push(incoming.clone());
        }
        if let Some(slot) = slot { Arc::make_mut(&mut self.held).push(slot.clone()) }
        true
    }

    pub(super) fn indexes(&self, path: &Path, rows: &Range<u64>) -> impl Iterator<Item = &Arc<dyn super::Membership>> {
        self.fields.iter().filter(move |r| r.path == *path).flat_map(|r| &r.membership)
            .filter_map(move |(span,index)| (span.start <= rows.start && rows.end <= span.end).then_some(index))
    }

    pub(super) fn map(&self, c: &Condition, p: &Proofs, rows: Range<u64>, ctx: &mut ExecutionCtx)
        -> VortexResult<Option<Conclusion>> {
        let [field] = &c.fields[..] else { return Ok(None) };
        if field.nullable_parents().next().is_some() { return Ok(None) }
        let mut maps = self.fields.iter().filter(|r| r.path == field.path).peekable();
        let clip = RowSet::from_range(rows);
        let mut combined: Option<[RowSet;5]> = None;
        while let Some(runs) = maps.next() {
            let Some((base,table,_)) = &runs.table else { return Ok(None) };
            let single = combined.is_none() && maps.peek().is_none();
            let mut cache = runs.decisions.lock();
            let i = cache.iter().position(|(id,..)| *id == Some(c.id));
            if i.is_some_and(|i| cache[i].1 > p.generation) { return Ok(None) }
            let answer = if let Some(i) = i && cache[i].1 == p.generation {
                &cache[i].2
            } else {
                let previous = i.map(|i| cache.swap_remove(i).2);
                let result = if let Ok(Some(result)) = c.masks(p,table,*base,previous,ctx) {
                    result
                } else if single {
                    let span = *base..base.saturating_add(*table.row_ends().last().unwrap_or(&0));
                    c.scalar(self,span,false,p,ctx)?
                } else { return Ok(None) };
                cache.push((Some(c.id),p.generation,result));
                &cache.last().unwrap().2
            };
            if single {
                return Ok(Some(Conclusion { reject: answer.reject.intersect(&clip),
                    accept: answer.accept.intersect(&clip), ..Default::default() }))
            }
            let Some(sets) = &answer.possible else { return Ok(None) };
            let joint = combined.get_or_insert_with(|| std::array::from_fn(|_| clip.clone()));
            for (out,set) in joint.iter_mut().zip(sets.iter()) { *out = out.intersect(set); }
        }
        Ok(combined.map(|sets| c.combine(p,sets)))
    }

    /// Ranking only needs one endpoint. Seek the surviving zone directly,
    /// including when a region starts partway through the map.
    pub(crate) fn rank(&self, path: &Path, row: u64, end: &mut u64, descending: bool,
                       encode: &impl Fn(&Scalar) -> Option<u64>) -> Option<u64> {
        self.fields.iter().filter(|r| r.path == *path).filter_map(|r| {
            let key = if let Some((base,table,session)) = &r.table {
                let i = table.row_ends().partition_point(|&e| base + e <= row);
                *end = (*end).min(base + table.row_ends().get(i)?);
                let bound = if descending { &table.max } else { &table.min };
                let value = bound.as_ref()?.execute_scalar(i,&mut ExecutionCtx::new(session.clone())).ok()?;
                encode(&value)?
            } else {
                let d = r.at(row,end)?;
                encode(if descending { d.hi.as_ref()? } else { d.lo.as_ref()? })?
            };
            Some(if descending { !key } else { key })
        }).max()
    }

    pub(crate) fn get(&self, path: &[scandal::FieldOrdinal], row: u64, end: &mut u64) -> Option<Domain> {
        let mut domains = self.fields.iter().filter(|r| &*r.path == path).filter_map(|r| r.at(row,end));
        let mut result = domains.next()?.clone();
        for other in domains { result.meet(other); }
        Some(result)
    }

    pub fn relevant(&self, c: &Condition, path: &Path, row: u64, end: &mut u64) -> bool {
        let Some(dtype) = c.dtype(path) else { return false };
        let direct = c.fields().any(|p| p == path);
        // An undecided direct comparison still has possible values on
        // either side. Inspecting bounds here would unpack the entire map.
        if direct && c.fields.len() == 1 && c.expr.is::<super::Compare>()
            && self.fields.iter().any(|r| r.path == *path && r.table.is_some()) { return true }
        if !c.is_advice() && c.fields.len() > 1 {
            let inputs = self.inputs(c, row, end, false);
            let mut affected = c.fields().enumerate().filter(|(_, f)| f.starts_with(path));
            if !affected.any(|(i, _)| c.truth(&c.expr, &inputs, Some(i)).1) { return false }
        }
        if !direct && c.fields().filter(|p| p.starts_with(path)).all(|p|
            self.get(p, row, end).is_some_and(|d| d.kinds == NULL)) { return false }
        if (1..path.len()).any(|i| self.get(&path[..i], row, end).is_some_and(|d| d.kinds == NULL)) { return false }
        self.get(path, row, end).is_none_or(|d| {
            let nullable = dtype.is_nullable() && d.kinds & NULL != 0;
            let value = d.kinds & !NULL != 0;
            value && (nullable || direct && (d.lo.is_none() || d.lo != d.hi || dtype.is_float() && d.kinds & NAN != 0))
        })
    }

    pub(super) fn inputs(&self, c: &Condition, row: u64, end: &mut u64, valid: bool) -> SmallVec<[Domain; 2]> {
        c.fields.iter().map(|field| {
            let mut d = self.get(&field.path, row, end).unwrap_or_else(Domain::any);
            if !field.dtype.is_float() { d.kinds &= !NAN }
            if !field.dtype.is_nullable() { d.kinds &= !NULL }
            for parent in field.nullable_parents() {
                let kinds = self.get(&parent.path, row, end).map_or(NULL | VALUE, |p| p.kinds);
                if kinds & VALUE == 0 { d.kinds &= NULL }
                d.kinds |= kinds & NULL;
            }
            if valid { d.kinds &= !NULL }
            d
        }).collect()
    }
}
