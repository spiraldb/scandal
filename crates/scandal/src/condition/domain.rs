//! One disjoint run list per referenced path. A cut shares the lists.
//! On the next intersection, seek directly to the changed slice.
use std::ops::Range;
use std::sync::{Arc, OnceLock, Weak};
use vortex_array::arrays::{VarBinView, VarBinViewArray};
use vortex_array::{IntoArray, dtype::DType};

use parking_lot::Mutex;
use smallvec::SmallVec;
use vortex_array::arrays::{Primitive, ScalarFn};
use vortex_temporal::datetime::{Date, TimeUnit};
use vortex_array::match_each_integer_ptype;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::{compare::Compare, operators::CompareOperator};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::truth::Truth;
use super::{Condition, Path, Proofs, Zone, ZoneTable};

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

type CachedMask = (Weak<Proofs>, Arc<Mask>, Truth);

/// The entries cell is local to a scan. Its condition ids, masks and
/// projection credits live as long as the pages that share it.
pub(crate) struct Dictionary {
    pub(crate) projected: Mutex<crate::decode::backing::Projections>,
    pub array: Arc<ArrayRef>,
    pub(crate) strings: OnceLock<ArrayRef>,
    // A snapshot identifies both the bound condition and the generation.
    masks: Mutex<Vec<CachedMask>>,
    /// Valid entries with their positions, for looking up the bounds of a zone.
    sorted: OnceLock<Vec<(Scalar, usize)>>,
}

impl Dictionary {
    pub fn new(array: Arc<ArrayRef>) -> Self {
        Self {
            array,
            strings: OnceLock::new(),
            projected: Mutex::default(),
            sorted: OnceLock::new(),
            masks: Mutex::default(),
        }
    }

    pub fn from_array(array: &ArrayRef) -> Arc<Self> {
        Arc::new(Self::new(Arc::new(array.clone())))
    }

    fn summary(array: &ArrayRef, hits: &Mask, ctx: &mut ExecutionCtx) -> VortexResult<Truth> {
        let valid = array.validity()?.execute_mask(array.len(), ctx)?;
        let passed = (hits & &valid).true_count();
        let mut truth = Truth::EMPTY;
        if passed > 0 {
            truth = Truth::YES
        }
        if passed < valid.true_count() {
            truth = truth.union(Truth::NO)
        }
        Ok(truth)
    }

    /// Zone bounds can leave entries that all pass or all fail. At best this
    /// saves one code lookup per row. Budget the sort in words, counting two
    /// scalar records per comparison and one index per lookup.
    pub(super) fn between(
        &self,
        lo: Option<&Scalar>,
        hi: Option<&Scalar>,
        rows: u64,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<&[(Scalar, usize)]>> {
        let mut dtype = self.array.dtype();
        if lo.is_none() && hi.is_none()
            || lo
                .iter()
                .chain(&hi)
                .any(|v| !v.dtype().eq_ignore_nullability(dtype))
        {
            return Ok(None);
        }
        while let DType::Extension(e) = dtype {
            dtype = e.storage_dtype()
        }
        if !dtype.is_int()
            && !matches!(
                dtype,
                DType::Bool(_) | DType::Decimal(..) | DType::Utf8(_) | DType::Binary(_)
            )
        {
            return Ok(None);
        }
        let sorted = if let Some(sorted) = self.sorted.get() {
            sorted
        } else {
            let n = self.array.len() as u64;
            let comparisons = n.saturating_mul(u64::from(n.max(2).ilog2()));
            let words = size_of::<(Scalar, usize)>() / size_of::<usize>();
            if comparisons.saturating_mul(2 * words as u64) > rows {
                return Ok(None);
            }
            #[cfg(test)]
            crate::tests::work::PROBES.set(crate::tests::work::PROBES.get() + self.array.len());
            let mut probe = self.array.repeated_probe();
            let mut sorted = (0..self.array.len())
                .map(|i| Ok((probe.execute_scalar(i, ctx)?, i)))
                .collect::<VortexResult<Vec<_>>>()?;
            sorted.retain(|(v, _)| !v.is_null());
            sorted.sort_unstable_by(|(a, _), (b, _)| {
                a.partial_cmp(b).expect("scalars of one ordered type")
            });
            self.sorted.get_or_init(|| sorted)
        };
        let from = lo.map_or(0, |lo| sorted.partition_point(|(v, _)| v < lo));
        let to = hi.map_or(sorted.len(), |hi| sorted.partition_point(|(v, _)| v <= hi));
        Ok(Some(&sorted[from.min(to)..to]))
    }

    // Preserve entry positions for code lookup. Null entries participate in
    // that lookup, but only valid entries constrain the non-null domain.
    pub(super) fn mask(
        &self,
        c: &Condition,
        p: &Arc<Proofs>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<(Arc<Mask>, Truth)>> {
        let mut masks = self.masks.lock();
        if let Some((_, hits, truth)) = masks
            .iter()
            .find(|(key, ..)| key.as_ptr() == Arc::as_ptr(p))
        {
            return Ok(Some((Arc::clone(hits), *truth)));
        }
        if self.array.is::<ScalarFn>() {
            return Ok(None);
        }
        #[cfg(test)]
        super::TRIALS.set(super::TRIALS.get() + 1);
        if matches!(self.array.dtype(), DType::Utf8(_))
            && !self.array.is::<VarBinView>()
            && self.strings.get().is_none()
            && c.orders_strings()
        {
            let plain = self
                .array
                .as_ref()
                .clone()
                .execute::<VarBinViewArray>(ctx)?
                .into_array();
            self.strings.get_or_init(|| plain);
        }
        // A raw miss disproves equality. Even a hit under a null needs the exact mask.
        let misses = if let Some(clause) = c.membership()
            && let [literal] = clause.literals.as_slice()
            && c.expr()
                .as_opt::<Compare>()
                .is_some_and(|cmp| cmp.operator() == CompareOperator::Eq)
            && self.array.dtype().is_int()
            && self.array.dtype().eq_ignore_nullability(literal.dtype())
            && let Some(array) = self.array.as_opt::<Primitive>()
        {
            #[cfg(test)]
            crate::tests::work::ENTRIES.set(crate::tests::work::ENTRIES.get() + array.len());
            match_each_integer_ptype!(array.ptype(), |I| {
                literal
                    .as_primitive()
                    .typed_value::<I>()
                    .is_some_and(|needle| {
                        array
                            .as_slice::<I>()
                            .iter()
                            .fold(true, |miss, &v| miss & (v != needle))
                    })
            })
        } else {
            false
        };
        let hits = if misses {
            Mask::new_false(self.array.len())
        } else {
            let input = c.input.trial(
                &c.fields[0],
                self.strings.get().unwrap_or(&self.array),
                None,
            )?;
            #[cfg(test)]
            {
                crate::tests::work::ENTRIES.set(crate::tests::work::ENTRIES.get() + input.len());
                super::BITMAP_EVALS.set(super::BITMAP_EVALS.get() + 1);
            }
            p.filter(&input, ctx)?
        };
        let truth = Self::summary(&self.array, &hits, ctx)?;
        masks.retain(|(key, ..)| key.strong_count() != 0);
        let hits = Arc::new(hits);
        masks.push((Arc::downgrade(p), Arc::clone(&hits), truth));
        Ok(Some((hits, truth)))
    }
}

impl Default for Domain {
    fn default() -> Self {
        Self::any()
    }
}

impl std::fmt::Debug for Domain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Domain")
            .field("lo", &self.lo)
            .field("hi", &self.hi)
            .field("kinds", &self.kinds)
            .finish_non_exhaustive()
    }
}

impl Domain {
    pub(crate) fn zone(z: Zone, rows: u64) -> Self {
        let mut d = Self::any();
        d.restrict_counts(z.null_count, z.nan_count, Some(rows));
        d.lo = z.min;
        d.hi = z.upper.map(|u| u.0);
        d
    }

    pub(super) fn restrict_counts(
        &mut self,
        nulls: Option<u64>,
        nans: Option<u64>,
        rows: Option<u64>,
    ) {
        if nulls == Some(0) {
            self.kinds &= !NULL;
        }
        if nans == Some(0) {
            self.kinds &= !NAN;
        }
        if let Some(n) = rows {
            if nulls == Some(n) {
                self.kinds &= NULL;
            }
            if nans == Some(n) {
                self.kinds &= NAN;
            }
            if nulls.unwrap_or(0).checked_add(nans.unwrap_or(0)) == Some(n) {
                self.kinds &= !VALUE;
            }
        }
    }

    /// The envelope of disjoint regions needs each bound from every region with values.
    pub(crate) fn union(mut self, other: Self) -> Self {
        if self.kinds & VALUE == 0 {
            self.lo = other.lo;
            self.hi = other.hi;
        } else if other.kinds & VALUE != 0 {
            self.lo = self
                .lo
                .zip(other.lo)
                .and_then(|(a, b)| Some(if a.partial_cmp(&b)?.is_le() { a } else { b }));
            self.hi = self
                .hi
                .zip(other.hi)
                .and_then(|(a, b)| Some(if a.partial_cmp(&b)?.is_ge() { a } else { b }));
        }
        self.kinds |= other.kinds;
        self.dictionaries.clear();
        self
    }

    pub(crate) fn scalar_bounds(&self) -> Option<(&Scalar, &Scalar)> {
        if self.kinds & NAN != 0 {
            return None;
        }
        Some((self.lo.as_ref()?, self.hi.as_ref()?))
    }

    pub(crate) fn string_bounds(&self) -> Option<(&str, &str)> {
        Some((
            self.lo.as_ref()?.as_utf8_opt()?.value()?.as_str(),
            self.hi.as_ref()?.as_utf8_opt()?.value()?.as_str(),
        ))
    }

    pub(super) fn any() -> Self {
        Self {
            lo: None,
            hi: None,
            kinds: VALUE | NULL | NAN,
            dictionaries: vec![],
        }
    }

    pub(super) fn integer_bounds(&self) -> Option<(i128, i128)> {
        let key = |bound: &Option<Scalar>| {
            let scalar = bound.as_ref()?;
            if let Some(p) = scalar.as_primitive_opt() {
                return p.pvalue()?.as_i128();
            }
            let ext = scalar.as_extension_opt()?;
            let DType::Extension(ext_dtype) = scalar.dtype() else {
                return None;
            };
            if !ext_dtype
                .metadata_opt::<Date>()
                .is_some_and(|u| *u == TimeUnit::Days)
            {
                return None;
            }
            ext.to_storage_scalar()
                .as_primitive_opt()?
                .pvalue()?
                .as_i128()
        };
        let (lo, hi) = (key(&self.lo)?, key(&self.hi)?);
        (lo <= hi).then_some((lo, hi))
    }

    pub fn point(s: Scalar) -> Self {
        let kinds = if s.is_null() {
            NULL
        } else if nan(&s) {
            NAN
        } else {
            VALUE
        };
        Self {
            lo: Some(s.clone()),
            hi: Some(s),
            kinds,
            dictionaries: vec![],
        }
    }

    fn meet(&mut self, other: &Self) -> bool {
        let mut changed = self.kinds & other.kinds != self.kinds;
        self.kinds &= other.kinds;
        if other.lo > self.lo {
            self.lo.clone_from(&other.lo);
            changed = true
        }
        if other.hi.is_some() && (self.hi.is_none() || other.hi < self.hi) {
            self.hi.clone_from(&other.hi);
            changed = true
        }
        for d in &other.dictionaries {
            if !self
                .dictionaries
                .iter()
                .any(|e| ArrayRef::ptr_eq(&e.array, &d.array))
            {
                self.dictionaries.push(d.clone());
                changed = true;
            }
        }
        changed
    }

    pub(super) fn has_dictionary(&self) -> bool {
        !self.dictionaries.is_empty()
    }

    /// What the entries that the other facts leave say. `rows` are those one judgement covers.
    pub(super) fn dictionary(
        &self,
        c: &Condition,
        p: &Arc<Proofs>,
        rows: u64,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Truth> {
        let mut result = Truth::BOTH;
        for d in &self.dictionaries {
            let Some((hits, mut truth)) = d.mask(c, p, ctx)? else {
                continue;
            };
            if truth == Truth::BOTH
                && let Some(entries) = d.between(self.lo.as_ref(), self.hi.as_ref(), rows, ctx)?
            {
                truth = entries.iter().fold(Truth::EMPTY, |t, &(_, i)| {
                    t.union(Truth::boolean(hits.value(i)))
                });
            }
            result = result.meet(truth);
        }
        Ok(result)
    }
}

pub(super) fn nan(s: &Scalar) -> bool {
    super::is_float(s.dtype()) && s.value().is_some_and(|v| v.as_primitive().is_nan())
}

#[derive(Clone)]
pub(crate) struct Runs {
    pub path: Path,
    // Membership covers a table, independently of its zone boundaries.
    membership: Vec<(Range<u64>, Arc<dyn super::Membership>)>,
    data: Arc<Vec<(u64, Domain)>>,
}

impl Runs {
    fn indexes(base: u64, table: &ZoneTable) -> Vec<(Range<u64>, Arc<dyn super::Membership>)> {
        let end = base.saturating_add(table.row_ends().last().copied().unwrap_or(0));
        table
            .membership
            .iter()
            .map(|index| (base..end, index.clone()))
            .collect()
    }

    pub fn zones(
        path: Path,
        base: u64,
        table: &ZoneTable,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        Self::zones_in(path, base, table, base..u64::MAX, ctx)
    }

    pub(super) fn zones_in(
        path: Path,
        base: u64,
        table: &ZoneTable,
        rows: Range<u64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        Ok(Self {
            membership: Self::indexes(base, table),
            ..Self::materialized(path, Self::claims(base, table, rows, ctx)?)
        })
    }

    fn materialized(path: Path, data: Vec<(u64, Domain)>) -> Self {
        Self {
            path,
            membership: vec![],
            data: Arc::new(data),
        }
    }

    fn claims(
        base: u64,
        table: &ZoneTable,
        rows: Range<u64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<(u64, Domain)>> {
        // Keep the original zone coordinates and counts at both cut edges.
        let ends = table.row_ends();
        let first = ends.partition_point(|&end| end <= rows.start.saturating_sub(base));
        let last = ends.partition_point(|&end| end < rows.end.saturating_sub(base));
        let indices = first..ends.len().min(last + 1);
        let mut runs = Vec::with_capacity(indices.len());
        for (i, z) in indices.clone().zip(table.regions(indices, ctx)) {
            // Null and NaN counts refer to the original zone, even
            // when the region begins or ends inside that zone.
            let n = table.zone_len(i);
            if n == 0 {
                continue;
            }
            let d = Domain::zone(z?, n);
            runs.push((base.saturating_add(table.row_ends()[i]), d));
        }
        Ok(runs)
    }

    /// The sole entry for dictionary facts. The shape supplying values
    /// need not know which expressions, if any, will be run on them.
    pub fn values(path: Path, end: u64, values: Arc<Dictionary>) -> Self {
        let mut d = Domain::any();
        d.dictionaries.push(values);
        Self::materialized(path, vec![(end, d)])
    }

    fn at(&self, row: u64, end: &mut u64) -> Option<&Domain> {
        let i = self.data.partition_point(|(to, _)| *to <= row);
        let (to, domain) = self.data.get(i)?;
        *end = (*end).min(*to);
        Some(domain)
    }
}

#[derive(Clone, Default)]
pub(crate) struct Facts {
    fields: Arc<Vec<Runs>>,
}

impl Facts {
    pub(crate) fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    pub fn meet(&mut self, span: Range<u64>, incoming: &Runs) -> bool {
        let same = |r: &&Runs| r.path == incoming.path;
        let fields = Arc::make_mut(&mut self.fields);
        if fields.iter().any(|r| r.path == incoming.path) {
            let mut membership: Vec<_> = fields
                .iter()
                .filter(same)
                .flat_map(|r| r.membership.iter().cloned())
                .collect();
            let mut changed = false;
            for (range, index) in &incoming.membership {
                if !membership
                    .iter()
                    .any(|(r, m)| r == range && Arc::ptr_eq(m, index))
                {
                    membership.push((range.clone(), index.clone()));
                    changed = true;
                }
            }
            let mut data = vec![];
            let mut at = span.start;
            while at < span.end {
                let mut end = span.end;
                let mut d = self
                    .get(&incoming.path, at, &mut end)
                    .unwrap_or_else(Domain::any);
                if let Some(other) = incoming.at(at, &mut end) {
                    changed |= d.meet(other)
                }
                data.push((end, d));
                at = end;
            }
            if !changed {
                return false;
            }
            let fields = Arc::make_mut(&mut self.fields);
            fields.retain(|r| r.path != incoming.path);
            fields.push(Runs {
                membership,
                ..Runs::materialized(incoming.path.clone(), data)
            });
        } else {
            fields.push(incoming.clone());
        }
        true
    }

    pub(crate) fn indexes(
        &self,
        path: &Path,
        rows: &Range<u64>,
    ) -> impl Iterator<Item = (&Arc<dyn super::Membership>, Range<u64>)> {
        self.fields
            .iter()
            .filter(move |r| r.path == *path)
            .flat_map(|r| &r.membership)
            .filter(move |(span, _)| span.start <= rows.start && rows.end <= span.end)
            .map(move |(span, index)| (index, rows.start - span.start..rows.end - span.start))
    }

    pub(crate) fn get(
        &self,
        path: &[crate::FieldOrdinal],
        row: u64,
        end: &mut u64,
    ) -> Option<Domain> {
        let mut domains = self
            .fields
            .iter()
            .filter(|r| &*r.path == path)
            .filter_map(|r| r.at(row, end));
        let mut result = domains.next()?.clone();
        for other in domains {
            result.meet(other);
        }
        Some(result)
    }

    /// Seek each premise once, then advance in row order. Each path has
    /// one run list, since meet intersects repeated evidence on arrival.
    pub(super) fn inputs<'a>(
        &'a self,
        c: &'a Condition,
        first: u64,
        valid: bool,
    ) -> impl FnMut(u64, &mut u64) -> SmallVec<[Domain; 2]> + 'a {
        let mut columns: SmallVec<[_; 2]> = c
            .premises()
            .map(|field| {
                let runs = self
                    .fields
                    .iter()
                    .find(|r| r.path == field.path)
                    .map_or(&[][..], |r| r.data.as_slice());
                &runs[runs.partition_point(|(end, _)| *end <= first)..]
            })
            .collect();
        move |row, end| {
            let mut columns = columns.iter_mut();
            let mut next = || {
                let runs = columns.next().expect("one cursor per premise");
                while runs.first().is_some_and(|(to, _)| *to <= row) {
                    *runs = &runs[1..];
                }
                let (to, domain) = runs.first()?;
                *end = (*end).min(*to);
                Some(domain)
            };
            c.fields
                .iter()
                .map(|field| {
                    let mut d = next().cloned().unwrap_or_else(Domain::any);
                    if !super::is_float(&field.dtype) {
                        d.kinds &= !NAN
                    }
                    if !field.dtype.is_nullable() {
                        d.kinds &= !NULL
                    }
                    for _ in field.nullable_parents() {
                        let kinds = next().map_or(NULL | VALUE, |p| p.kinds);
                        if kinds & VALUE == 0 {
                            d.kinds &= NULL
                        }
                        d.kinds |= kinds & NULL;
                    }
                    if valid {
                        d.kinds &= !NULL
                    }
                    d
                })
                .collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::condition::{Advice, Conditions};
    use vortex_array::arrays::dict::DictArraySlotsExt;
    use vortex_array::arrays::{Dict, PrimitiveArray, VarBinArray};
    use vortex_array::dtype::{Nullability, StructFields};
    use vortex_expr::{col, lit, lt, not_eq};
    #[test]
    fn ordered_string_tests_share_decoded_entries_with_gathers() -> VortexResult<()> {
        let session = crate::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let values = VarBinArray::from_strs(vec!["", "alpha", "omega"]).into_array();
        let root = DType::Struct(
            StructFields::new(["x"].into_iter().collect(), vec![values.dtype().clone()]),
            Nullability::NonNullable,
        );
        let dict = Dictionary::from_array(&values);
        let gather = |ctx: &mut ExecutionCtx| {
            let codes = PrimitiveArray::from_iter([2u8, 0, 1, 2]).into_array();
            dict.bind(codes, ctx)
        };
        let mut previous = None;
        let filter = not_eq(col("x"), lit("")).bind(&root)?;
        let advice = [
            Advice::new(lt(col("x"), lit("z")).bind(&root)?)?,
            Advice::new(lt(col("x"), lit("b")).bind(&root)?)?,
        ];
        let filters = Conditions::compile(&root, Some(&filter), &advice)?;
        assert_eq!(filters.len(), 3);
        for (i, condition) in filters.iter().enumerate() {
            dict.mask(condition, &condition.proofs(), &mut ctx)?
                .unwrap();
            let out = gather(&mut ctx)?;
            let entries = out.as_::<Dict>().values().clone();
            if i == 0 {
                assert_eq!(entries.addr(), values.addr());
            } else {
                assert!(entries.is::<VarBinView>());
                if let Some(addr) = previous {
                    assert_eq!(addr, entries.addr())
                }
                previous = Some(entries.addr());
            }
        }
        Ok(())
    }
}
