//! One disjoint run list per referenced path. A cut shares the lists.
//! On the next intersection, seek directly to the changed slice.
use std::ops::Range;
use std::sync::Arc;

use parking_lot::Mutex;
use rustc_hash::FxHashSet;
use smallvec::SmallVec;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::{Condition, ConditionId, Generation, Path, Proofs, ZoneTable};
use super::truth::Truth;
use crate::resolve::Request;

pub(super) const VALUE: u8 = 1;
pub(super) const NAN: u8 = 2;
pub(super) const NULL: u8 = 4;

#[derive(Clone)]
pub(super) struct Domain {
    pub lo: Option<Scalar>,
    pub hi: Option<Scalar>,
    pub kinds: u8,
    dictionaries: Vec<Arc<Dictionary>>,
}

struct Dictionary {
    entries: ArrayRef,
    // The exact filter over values is shared across cuts and later counts.
    masks: Mutex<Vec<(ConditionId, Generation, Mask)>>,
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
            if !self.dictionaries.iter().any(|e| ArrayRef::ptr_eq(&e.entries, &d.entries)) {
                self.dictionaries.push(d.clone());
                changed = true;
            }
        }
        changed
    }

    fn contains(&self, s: &Scalar) -> bool {
        if nan(s) { return self.kinds & NAN != 0 }
        self.kinds & VALUE != 0 && self.lo.as_ref().is_none_or(|l| s >= l) && self.hi.as_ref().is_none_or(|h| s <= h)
    }

    pub fn dictionary(&self, c: &Condition, p: &Proofs, ctx: &mut ExecutionCtx) -> VortexResult<Option<Truth>> {
        let Some((dict, others)) = self.dictionaries.split_first() else { return Ok(None) };
        let mut masks = dict.masks.lock();
        let mask = match masks.iter().find(|(id, g, _)| *id == c.id && *g == p.generation) {
            Some((_, _, mask)) => mask.clone(),
            None => {
                #[cfg(test)]
                super::TRIALS.set(super::TRIALS.get() + 1);
                let input = c.input.trial(&c.fields[0], &dict.entries, None)?;
                #[cfg(test)]
                crate::tests::work::ENTRIES.set(crate::tests::work::ENTRIES.get() + input.len());
                let mask = p.filter(&input, ctx)?;
                masks.retain(|(id, _, _)| *id != c.id);
                masks.push((c.id, p.generation, mask.clone()));
                mask
            }
        };
        drop(masks);
        if mask.len() == 0 { return Ok(Some(Truth::EMPTY)) }
        if mask.all_true() || mask.all_false() { return Ok(Some(Truth::boolean(mask.all_true()))) }
        if others.is_empty() && self.lo.is_none() && self.hi.is_none()
            && (!dict.entries.dtype().is_float() || self.kinds & NAN != 0) { return Ok(Some(Truth::BOTH)) }

        let mut sets = Vec::with_capacity(others.len());
        for d in others {
            let mut probe = d.entries.repeated_probe();
            sets.push((0..d.entries.len()).map(|i| probe.execute_scalar(i, ctx)).collect::<VortexResult<FxHashSet<_>>>()?);
        }
        let mut entries = dict.entries.repeated_probe();
        let mut result = Truth::EMPTY;
        for i in 0..mask.len() {
            let outcome = Truth::boolean(mask.value(i));
            if outcome == result { continue }
            let value = entries.execute_scalar(i, ctx)?;
            if self.contains(&value) && sets.iter().all(|s| s.contains(&value)) {
                result = result.union(outcome);
                if result == Truth::BOTH { break }
            }
        }
        Ok(Some(result))
    }
}

fn nan(s: &Scalar) -> bool { s.as_primitive_opt().is_some_and(|p| p.is_nan()) }

#[derive(Clone)]
pub(crate) struct Runs {
    pub path: Path,
    data: Arc<[(u64, Domain)]>,
}

impl Runs {
    pub fn zones(path: Path, base: u64, table: &ZoneTable, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        let mut runs = Vec::with_capacity(table.row_ends().len());
        for (i, n) in table.lengths().enumerate() {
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
        Ok(Self { path, data: runs.into() })
    }

    /// The sole entry for dictionary facts. The shape supplying values
    /// need not know which expressions, if any, will be run on them.
    pub fn values(path: Path, end: u64, values: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        let valid = values.validity()?.execute_mask(values.len(), ctx)?;
        let entries = if valid.all_true() { values.clone() } else { values.filter(valid)? };
        let mut d = Domain::any();
        d.dictionaries.push(Arc::new(Dictionary { entries, masks: Mutex::default() }));
        Ok(Self { path, data: Arc::new([(end, d)]) })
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
    fields: Vec<Runs>,
    // Keep charges alive while facts can refer to their backing arrays.
    held: Vec<Request>,
}

impl Facts {
    pub fn meet(&mut self, span: Range<u64>, incoming: &Runs, slot: Option<&Request>) -> bool {
        if let Some(prev) = self.fields.iter_mut().find(|r| r.path == incoming.path) {
            let mut changed = false;
            let mut data = vec![];
            let mut at = span.start;
            while at < span.end {
                let mut end = span.end;
                let mut d = prev.at(at, &mut end).cloned().unwrap_or_else(Domain::any);
                if let Some(other) = incoming.at(at, &mut end) { changed |= d.meet(other) }
                data.push((end, d));
                at = end;
            }
            if !changed { return false }
            prev.data = data.into();
        } else {
            self.fields.push(incoming.clone());
        }
        if let Some(slot) = slot { self.held.push(slot.clone()) }
        true
    }

    fn get(&self, path: &[scandal::FieldOrdinal], row: u64, end: &mut u64) -> Option<&Domain> {
        self.fields.iter().find(|r| &*r.path == path)?.at(row, end)
    }

    pub fn relevant(&self, c: &Condition, path: &Path, row: u64, end: &mut u64) -> bool {
        let Some(dtype) = c.dtype(path) else { return false };
        let direct = c.fields().any(|p| p == path);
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
            let mut d = self.get(&field.path, row, end).cloned().unwrap_or_else(Domain::any);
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
