//! Exact conjuncts and their conservative evaluation over possible values.
mod domain;
mod dynamic;
mod intervals;
pub mod join;
pub mod membership;
mod predicate;
pub use dynamic::snapshot_dynamic_expr;
pub(crate) use dynamic::{Snapshot, is_dynamic};
pub use membership::MembershipClause;
pub use predicate::Predicate;
mod estimate;
mod keys;
mod prefix;
pub(crate) use keys::Search;
mod truth;
mod zones;

pub use zones::{InclusiveUpper, Membership, Zone, ZoneColumns, ZoneTable};
#[cfg(test)]
mod tests;

use domain::NULL;
pub(crate) use domain::{Dictionary, Domain, Facts, Runs};
use truth::Truth;

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::{Arc, OnceLock};
use vortex_array::scalar_fn::builtin::operators::FloatOrder;

#[cfg(test)]
use crate::FieldOrdinal;
use crate::condition::membership::prepare_membership;
use crate::fields::ScanMasks;
use crate::kernel::RowSet;
use crate::kernel::dict_filter::eval_codes_mask;
use crate::plan::BoundFieldExt;
use arc_swap::ArcSwap;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::sync::atomic::{
    AtomicU64,
    Ordering::{Acquire, Release},
};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, Dict, dict::DictArraySlotsExt};
use vortex_array::arrays::{
    PrimitiveArray, RunEnd,
    runend::{RunEndArrayExt, RunEndArraySlotsExt, decompress_bool::runend_decode_bools},
};
use vortex_array::dtype::{DType, FieldMask};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::{
    boolean::Boolean,
    compare::Compare,
    literal::Literal,
    operators::{BooleanOperator, CompareOperator},
};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_functions::dynamic::DynamicComparison;
use vortex_functions::dynamic_expression::DynamicExpression;
use vortex_mask::Mask;

use crate::fields::{Field as Binding, Fields, Input, Path};

/// Position of a condition in its [`Conditions`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConditionId(pub u32);

/// Advances when advice changes. Conditions of a filter stay at zero.
pub type Generation = u64;

/// A condition that whoever takes the output checks again, such as the bound of a top k or a join. The
/// scan may use it to leave out rows, and waits for nothing on its account.
///
/// Rows that it rejects are gone for good, so its dynamic parts may only tighten: each later predicate
/// must imply the one before. A bound without a value, or one that could fail on some value, decides
/// nothing for as long as it is so.
#[derive(Clone)]
pub struct Advice {
    expr: BoundExpression,
    lookup: Option<Lookup>,
}

/// Test an inclusive integer interval against the keys of one immutable snapshot.
pub type MayContain = Box<dyn Fn(i128, i128) -> bool + Send + Sync>;
type Lookup = fn(&BoundExpression, &vortex_session::VortexSession) -> Option<MayContain>;

impl Advice {
    /// A partial can be rechecked only by its group keys. A measure or
    /// a component of a computed key can vary within a surviving group.
    pub(crate) fn on_keys(&self, keys: &[BoundExpression]) -> bool {
        let masks = ScanMasks::referenced_field_masks(&self.expr);
        !masks.is_empty()
            && masks.iter().all(|mask| {
                let (FieldMask::Exact(path) | FieldMask::Prefix(path)) = mask else {
                    return false;
                };
                keys.iter()
                    .any(|key| key.pure_field_path().as_ref() == Some(path))
            })
    }

    /// Refuses what may fail on some value, since rows that the host would never have looked at would then
    /// end the scan, and a dynamic part below anything but AND and OR, because it could loosen.
    pub fn new(expr: BoundExpression) -> VortexResult<Self> {
        vortex_ensure!(expr.dtype().is_boolean(), "advice must be boolean");
        vortex_ensure!(
            is_monotone(&expr),
            "advice that may let more rows through later: {expr}"
        );
        vortex_ensure!(safe_advice(&expr), "advice that may fail: {expr}");
        Ok(Self { expr, lookup: None })
    }

    /// Bind a positive membership test to each unary integer snapshot.
    /// Return None for unrecognized expressions. A negative answer must rule
    /// out every key in the interval and NULL must never match.
    #[must_use]
    pub fn with_integer_lookup(mut self, lookup: Lookup) -> Self {
        self.lookup = Some(lookup);
        self
    }
}

/// The conjuncts of a filter in written order, and after them those of the advice.
#[derive(Default)]
pub struct Conditions(Vec<Condition>, Option<ArcSwap<Snapshot>>);

#[derive(PartialEq, Eq, Clone, Copy)]
pub(crate) enum Reading {
    Fixed,
    // An exact expression or a hint sharing its strip’s inputs.
    Strip,
    // Advisory proofs change only when the scheduler polls the hints.
    Advice,
    // A caller using Conditions independently of a scan.
    Direct,
}

pub struct Condition {
    // Match the index predicate against the bound conjunct before preparing IN sets.
    predicate: BoundExpression,
    id: ConditionId,
    expr: BoundExpression,
    pub(crate) fields: SmallVec<[Arc<Binding>; 2]>,
    pub(crate) input: Input,
    fallible: bool,
    is_advice: bool,
    lookup: Option<Lookup>,
    reading: Reading,
    /// Instead of an expression, the rows that an UNNEST puts anything out for.
    pub(crate) expands: bool,
    /// Proofs for the latest generation seen.
    membership: OnceLock<Option<MembershipClause>>,
    proofs: Mutex<Arc<Proofs>>,
    revision: AtomicU64,
}

pub(crate) struct Proofs {
    range: OnceLock<Option<MayContain>>,
    generation: Generation,
    /// As it was in this generation.
    expr: BoundExpression,
    /// Whether advice has a value for each of its bounds, says something with them and cannot fail.
    is_usable: bool,
    sets: Vec<keys::Keys>,
    nulls: SmallVec<[OnceLock<Option<bool>>; 1]>,
}

/// Rejections are permanent. Acceptances apply only to this generation.
#[derive(Clone, Default)]
pub struct Conclusion {
    pub generation: Generation,
    pub(crate) reject: RowSet,
    pub(crate) accept: RowSet,
}

impl Conclusion {
    pub fn permits(&self, row: u64, hit: bool) -> bool {
        !(if hit { &self.reject } else { &self.accept }).contains(row)
    }
}

impl Conditions {
    /// Every part must be bound to `root_dtype`, which is that of the plan they are used on.
    pub fn compile(
        root: &DType,
        filter: Option<&BoundExpression>,
        advice: &[Advice],
    ) -> VortexResult<Self> {
        vortex_ensure!(root.is_struct(), "conditions need a struct root");
        Self::build(&mut Fields::new(root), filter, advice, Reading::Direct)
    }

    pub(crate) fn elements(dtype: &DType, filter: Option<&BoundExpression>) -> VortexResult<Self> {
        Self::build(&mut Fields::new(dtype), filter, &[], Reading::Fixed)
    }

    /// A poll publishes all the independent hints from one snapshot. Take
    /// their locks in query order so an older poll cannot overwrite a newer one.
    pub(crate) fn refresh(&self) {
        let Some(watch) = &self.1 else { return };
        let previous = watch.load();
        let Some(mut snapshot) = previous.update() else {
            return;
        };
        let mut held = SmallVec::<[_; 2]>::new();
        for c in self.iter().filter(|c| c.reading == Reading::Advice) {
            let Some(proofs) = c.proofs.try_lock() else {
                return;
            };
            held.push((c, proofs));
        }
        if !Arc::ptr_eq(&previous, &watch.load()) {
            return;
        }
        for (c, proofs) in &mut held {
            c.refresh(&mut snapshot, proofs);
        }
        watch.store(Arc::new(snapshot));
    }

    pub(crate) fn build(
        schema: &mut Fields,
        filter: Option<&BoundExpression>,
        advice: &[Advice],
        reading: Reading,
    ) -> VortexResult<Self> {
        let mut snapshot = Snapshot::default();
        vortex_ensure!(
            filter.is_none_or(|f| f.dtype().is_boolean()),
            "filter must be boolean"
        );
        let mut conditions = vec![];
        for (whole, hint) in filter
            .map(|filter| (filter, None))
            .into_iter()
            .chain(advice.iter().map(|advice| (&advice.expr, Some(advice))))
        {
            vortex_ensure!(
                whole.is_root_bound_to(&schema.root.dtype),
                "condition is bound to a different root dtype"
            );
            for expr in Self::split_conjuncts(whole) {
                let id = ConditionId(u32::try_from(conditions.len())?);
                conditions.push(Condition::compile(
                    id,
                    schema,
                    expr,
                    hint,
                    reading,
                    &mut snapshot,
                )?);
            }
        }
        let watch = conditions
            .iter()
            .any(|c| c.reading == Reading::Advice)
            .then(|| ArcSwap::from_pointee(snapshot));
        Ok(Self(conditions, watch))
    }

    // Required predicates precede advice. A dynamic body can fail to bind
    // or expose a fallible operation. Leave advice at its initial true
    // predicate in that case so it cannot hide an error in this strip.
    pub(crate) fn freeze_tests(
        &self,
        snapshot: &mut Snapshot,
    ) -> Vec<Option<VortexResult<Arc<Proofs>>>> {
        let mut safe = true;
        self.iter()
            .map(|c| {
                if !c.local() {
                    safe &= !c.can_fail();
                    return None;
                }
                if c.is_advice() && !safe {
                    return Some(Ok(c.proofs()));
                }
                let proof = c.freeze(snapshot);
                safe &= proof.as_ref().is_ok_and(|p| !may_fail(&p.expr));
                Some(proof.map(Arc::new))
            })
            .collect()
    }

    /// Intersect the entry domains only for this decision. A nullable
    /// ancestor can also admit a row without any dictionary entry.
    pub(crate) fn excludes_dictionary(
        &self,
        test: &Condition,
        dict: &Dictionary,
        frozen: impl Fn(ConditionId) -> Option<Arc<Proofs>>,
        ctx: &mut ExecutionCtx,
    ) -> bool {
        let [field] = &test.fields[..] else {
            return false;
        };
        if field.dtype.is_struct() || test.can_fail() || test.expands {
            return false;
        }
        let mut masks = SmallVec::<[_; 4]>::new();
        for c in self.iter() {
            let proof = if c.local() {
                let Some(p) = frozen(c.id) else {
                    return false;
                };
                if may_fail(&p.expr) {
                    return false;
                }
                p
            } else if c.can_fail() {
                return false;
            } else {
                c.proofs()
            };
            if !c.expands
                && matches!(&c.fields[..], [other] if other.path == field.path)
                && c.input.columns == test.input.columns
                && proof.is_usable
                && !is_true(&proof.expr)
            {
                masks.push((c, proof));
            }
        }
        if masks.len() < 2
            || (0..test.proofs().nulls.len()).any(|i| {
                !masks.iter().any(|(c, p)| c.null_passes(p, i, ctx) == Some(false))
            })
        {
            return false;
        }
        let mut live = Mask::new_true(dict.array.len());
        for (c, proof) in masks {
            let Ok(Some((hits, _))) = dict.mask(c, &proof, ctx) else {
                return false;
            };
            live = &live & &*hits;
            if live.all_false() {
                return true;
            }
        }
        false
    }

    /// One more test, before those that are there.
    pub(crate) fn precede(
        &mut self,
        schema: &mut Fields,
        expr: BoundExpression,
    ) -> VortexResult<()> {
        self.0.insert(
            0,
            Condition::compile(
                ConditionId(0),
                schema,
                expr,
                None,
                Reading::Fixed,
                &mut Snapshot::default(),
            )?,
        );
        for (id, test) in (0..).zip(&mut self.0) {
            test.id = ConditionId(id)
        }
        Ok(())
    }

    /// Drop parents with no surviving occurrences before reading their siblings.
    pub(crate) fn expand(&mut self, input: Input, fallible: bool) -> VortexResult<()> {
        let mut test = Condition::compile(
            ConditionId(u32::try_from(self.0.len())?),
            &mut Fields::new(&DType::Null),
            vortex_expr::lit(true).bind(&DType::Null)?,
            None,
            Reading::Fixed,
            &mut Snapshot::default(),
        )?;
        (test.input, test.fallible, test.expands) = (input, fallible, true);
        self.0.push(test);
        Ok(())
    }

    pub fn iter(&self) -> std::slice::Iter<'_, Condition> {
        self.0.iter()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn get(&self, id: ConditionId) -> &Condition {
        &self.0[id.0 as usize]
    }
}

impl Condition {
    pub(crate) fn matches_index(&self, predicate: &BoundExpression) -> bool {
        !self.is_advice && !self.fallible && !self.expands && &self.predicate == predicate
    }

    fn compile(
        id: ConditionId,
        schema: &mut Fields,
        predicate: BoundExpression,
        hint: Option<&Advice>,
        reading: Reading,
        snapshot: &mut Snapshot,
    ) -> VortexResult<Self> {
        let is_advice = hint.is_some();
        let expr = prepare_membership(predicate.clone());
        let reading = if is_dynamic(&expr) {
            vortex_ensure!(
                reading == Reading::Strip || is_advice,
                "live conditions require a scan or advice"
            );
            reading
        } else {
            Reading::Fixed
        };
        let fields = schema.read(ScanMasks::referenced_field_masks(&expr))?;
        let input = schema.input(&fields, &expr)?;
        let fallible = !is_advice && (reading == Reading::Strip || may_fail(&expr));
        let initial = match reading {
            Reading::Strip => vortex_expr::bound::lit(true),
            Reading::Fixed => expr.clone(),
            _ => snapshot.advice(&expr),
        };
        let proofs = Proofs::compile(initial, is_advice || reading == Reading::Strip, 0, &fields);
        Ok(Self {
            predicate,
            id,
            expr,
            input,
            fields,
            membership: OnceLock::new(),
            fallible,
            is_advice,
            lookup: hint.and_then(|a| a.lookup),
            reading,
            expands: false,
            proofs: Mutex::new(Arc::new(proofs)),
            revision: AtomicU64::new(0),
        })
    }

    pub(crate) fn membership(&self) -> Option<&MembershipClause> {
        if self.is_advice
            || self.fallible
            || self.fields.len() != 1
            || self.fields[0].path.is_empty()
        {
            return None;
        }
        self.membership
            .get_or_init(|| {
                MembershipClause::extract_all(&self.expr)
                    .into_iter()
                    .find(|c| c.column == self.fields[0].path[0])
            })
            .as_ref()
    }

    pub fn id(&self) -> ConditionId {
        self.id
    }

    pub fn expr(&self) -> &BoundExpression {
        &self.expr
    }

    /// Fields read, in ascending order. None is part of another.
    pub fn fields(&self) -> impl ExactSizeIterator<Item = &Path> {
        self.fields.iter().map(|f| &f.path)
    }

    /// Whether the host checks it again. See [`Advice`].
    pub fn is_advice(&self) -> bool {
        self.is_advice
    }

    /// Whether it says anything now, and so whether a row that it rejects stays rejected.
    pub fn is_usable(&self) -> bool {
        !self.is_advice || self.local() || self.proofs().is_usable
    }

    pub(crate) fn orders_strings(&self) -> bool {
        fn ordered(expr: &BoundExpression) -> bool {
            if let Some(cmp) = expr.as_opt::<Compare>()
                && !matches!(cmp.operator(), CompareOperator::Eq | CompareOperator::NotEq)
            {
                return expr.children().iter().any(|arg| {
                    arg.as_opt::<Literal>()
                        .and_then(|s| s.as_utf8_opt()?.value())
                        .is_some_and(|v| !v.is_empty())
                });
            }
            expr.is::<Boolean>() && expr.children().iter().any(ordered)
        }
        let proofs = self.proofs();
        proofs.is_usable && ordered(&proofs.expr)
    }

    pub fn generation(&self) -> Generation {
        if matches!(self.reading, Reading::Advice | Reading::Direct) {
            self.refresh(&mut Snapshot::default(), &mut self.proofs.lock());
        }
        self.revision()
    }

    pub(crate) fn revision(&self) -> Generation {
        self.revision.load(Acquire)
    }

    pub(crate) fn local(&self) -> bool {
        self.reading == Reading::Strip
    }

    pub(crate) fn freeze(&self, snapshot: &mut Snapshot) -> VortexResult<Proofs> {
        let expr = if self.is_advice {
            snapshot.advice(&self.expr)
        } else {
            snapshot.freeze(&self.expr)?
        };
        Ok(Proofs::compile(expr, self.is_advice, 0, &self.fields))
    }

    /// Whether some values make it fail, so that it must not see rows that are ruled out.
    pub fn can_fail(&self) -> bool {
        self.fallible
    }

    /// Conditions that must have removed their rows before [`Self::filter`] runs. A condition that
    /// can fail on some values waits for every condition written before it, since any of them may
    /// be its guard. Proofs never evaluate row values and may run at any time.
    pub fn must_follow(&self) -> Range<u32> {
        0..if self.fallible { self.id.0 } else { 0 }
    }

    /// Nullable prefixes are separate premises. A child's counts say
    /// nothing about the validity of the struct containing it.
    pub(crate) fn premises(&self) -> impl Iterator<Item = &Arc<Binding>> {
        self.fields
            .iter()
            .flat_map(|f| std::iter::once(f).chain(f.nullable_parents()))
    }

    pub(crate) fn dtype(&self, path: &Path) -> Option<&DType> {
        self.premises().find(|f| f.path == *path).map(|f| &f.dtype)
    }

    pub fn decided_by(&self) -> Option<&Path> {
        match &self.fields[..] {
            [field] if !self.fallible => Some(&field.path),
            _ => None,
        }
    }

    pub fn prove(
        &self,
        rows: Range<u64>,
        zones: &[(&Path, &ZoneTable)],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Conclusion> {
        self.prove_in(rows.start, rows, zones, ctx)
    }

    pub(crate) fn prove_in(
        &self,
        base: u64,
        rows: Range<u64>,
        zones: &[(&Path, &ZoneTable)],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Conclusion> {
        let mut facts = Facts::default();
        for &(path, table) in zones {
            let Some(dtype) = self.dtype(path) else {
                continue;
            };
            vortex_ensure!(
                dtype.eq_ignore_nullability(table.dtype()),
                "wrong zone type"
            );
            facts.meet(
                rows.clone(),
                &Runs::zones_in(path.clone(), base, table, rows.clone(), ctx)?,
            );
        }
        self.judge(&facts, rows, false, ctx)
    }

    pub fn prove_values(
        &self,
        rows: Range<u64>,
        values: &ArrayRef,
        valid: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Conclusion> {
        self.entries(rows, Dictionary::from_array(values), None, valid, ctx)
    }

    pub(crate) fn entries(
        &self,
        rows: Range<u64>,
        values: Arc<Dictionary>,
        zone: Option<(u64, &ZoneTable)>,
        valid: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Conclusion> {
        let Some(path) = self.decided_by() else {
            return Ok(Conclusion::default());
        };
        vortex_ensure!(
            self.fields[0]
                .dtype
                .eq_ignore_nullability(values.array.dtype()),
            "wrong dictionary type"
        );
        let mut facts = Facts::default();
        facts.meet(rows.clone(), &Runs::values(path.clone(), rows.end, values));
        if let Some((base, table)) = zone {
            facts.meet(
                rows.clone(),
                &Runs::zones_in(path.clone(), base, table, rows.clone(), ctx)?,
            );
        }
        self.judge(&facts, rows, valid, ctx)
    }

    pub(crate) fn judge(
        &self,
        facts: &Facts,
        rows: Range<u64>,
        valid: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Conclusion> {
        let p = self.proofs();
        if self.expands || !p.is_usable {
            return Ok(Conclusion::default());
        }
        if let [field] = &self.fields[..]
            && facts.indexes(&field.path, &rows).any(|(index, relative)| {
                self.membership()
                    .is_some_and(|c| index.excludes_range(c, relative))
            })
        {
            return Ok(Conclusion {
                generation: p.generation,
                reject: RowSet::from_range(rows),
                ..Default::default()
            });
        }
        #[cfg(test)]
        ZONE_TRIALS.set(ZONE_TRIALS.get() + 1);
        let (mut no, mut yes) = (vec![], vec![]);
        let lookup = self.lookup.and_then(|bind| {
            p.range
                .get_or_init(|| {
                    let [field] = &self.fields[..] else {
                        return None;
                    };
                    let [arg] = p.expr.children() else {
                        return None;
                    };
                    if !field.dtype.is_int() || !field.matches(arg) {
                        return None;
                    }
                    bind(&p.expr, ctx.session())
                })
                .as_deref()
        });
        let append = |runs: &mut Vec<Range<u64>>, at, end| {
            if let Some(last) = runs.last_mut()
                && last.end == at
            {
                last.end = end;
            } else {
                runs.push(at..end);
            }
        };
        let mut inputs_at = facts.inputs(self, rows.start, valid);
        let mut all_null = None;
        let mut at = rows.start;
        while at < rows.end {
            let mut end = rows.end;
            let mut inputs = inputs_at(at, &mut end);
            #[cfg(test)]
            crate::tests::work::examine(inputs.len(), 1);
            if let Some(may_contain) = lookup
                && let [d] = inputs.as_slice()
                && let Some((lo, hi)) = d.integer_bounds()
                && !may_contain(lo, hi)
            {
                append(&mut no, at, end);
                at = end;
                continue;
            }
            // With only NULL inputs the proof is identical across zones.
            let truth = if inputs
                .iter()
                .all(|d| d.kinds == NULL && !d.has_dictionary())
            {
                *all_null.get_or_insert_with(|| self.truth(&p, &p.expr, &inputs))
            } else {
                self.outcomes(&p, &mut inputs, rows.end - rows.start, ctx)?
            };
            match truth.decision() {
                Some(true) => append(&mut yes, at, end),
                Some(false) => append(&mut no, at, end),
                _ => {}
            }
            at = end;
        }
        Ok(Conclusion {
            generation: p.generation,
            reject: RowSet::from_ranges(no),
            accept: RowSet::from_ranges(yes),
        })
    }

    fn null_passes(&self, p: &Proofs, i: usize, ctx: &mut ExecutionCtx) -> Option<bool> {
        *p.nulls.get(i)?.get_or_init(|| {
            #[cfg(test)]
            NULL_TRIALS.set(NULL_TRIALS.get() + 1);
            let field = &self.fields[0];
            let null = ConstantArray::new(Scalar::null(field.dtype.as_nullable()), 1).into_array();
            let input = self.input.trial(field, &null, field.nulls().nth(i)).ok()?;
            Some(p.filter(&input, ctx).ok()?.value(0))
        })
    }

    fn outcomes(
        &self,
        p: &Arc<Proofs>,
        inputs: &mut [Domain],
        rows: u64,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Truth> {
        // A fallible expression can use a proof, never a trial on unused entries.
        if self.fallible || inputs.len() != 1 {
            return Ok(self.truth(p, &p.expr, inputs));
        }
        let d = &mut inputs[0];
        // For a single input, all mentions see the same validity. In
        // particular, x IS NULL OR x >= n passes under a lower bound of n.
        let kinds = d.kinds;
        d.kinds &= !NULL;
        let values = if kinds == NULL {
            Truth::EMPTY
        } else {
            self.truth(p, &p.expr, std::slice::from_ref(d))
        };
        let nulls = |d: &mut Domain, ctx: &mut ExecutionCtx| {
            if kinds & NULL == 0 {
                return Truth::EMPTY;
            }
            if d.has_dictionary() {
                return (0..p.nulls.len()).fold(Truth::EMPTY, |t, i| {
                    t.union(
                        self.null_passes(p, i, ctx)
                            .map_or(Truth::BOTH, Truth::boolean),
                    )
                });
            }
            let kinds = std::mem::replace(&mut d.kinds, NULL);
            let result = self.truth(p, &p.expr, std::slice::from_ref(d));
            d.kinds = kinds;
            result
        };
        if !d.has_dictionary() || kinds == NULL {
            return Ok(values.union(nulls(d, ctx)));
        }
        // Ask the entries only where the bounds leave the answer open.
        if values.decision().is_some() {
            let result = values.union(nulls(d, ctx));
            if result.decision().is_some() {
                return Ok(result);
            }
        }
        let values = values.meet(d.dictionary(self, p, rows, ctx)?);
        Ok(if values == Truth::BOTH {
            values
        } else {
            values.union(nulls(d, ctx))
        })
    }

    // Neighbours share the answer. Cutting a stretch cannot split this test.
    pub(crate) fn page_test(&self) -> Option<usize> {
        match self.input.columns[..] {
            [col] if !self.expands && !self.is_advice() && !self.can_fail() => Some(col),
            _ => None,
        }
    }

    pub(crate) fn filter_bins(
        &self,
        dictionary: &Dictionary,
        counts: &crate::kernel::histogram::Counts,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<crate::kernel::histogram::BinFilter>> {
        let [field] = self.fields.as_slice() else {
            return Ok(None);
        };
        let Some((&nulls, bins)) = counts.split_last() else {
            return Ok(None);
        };
        if self.page_test().is_none()
            || field.dtype.is_struct()
            || (nulls != 0 && !field.dtype.is_nullable())
            || bins.len() != dictionary.array.len()
            || !field.dtype.eq_ignore_nullability(dictionary.array.dtype())
        {
            return Ok(None);
        }
        let p = self.proofs();
        let Some((entries, _)) = dictionary.mask(self, &p, ctx)? else {
            return Ok(None);
        };
        let null = if nulls == 0 {
            false
        } else if let Some(pass) = self.null_passes(&p, 0, ctx) {
            pass
        } else {
            return Ok(None);
        };
        let rows = bins
            .iter()
            .enumerate()
            .filter_map(|(i, &n)| entries.value(i).then_some(n))
            .sum::<u64>()
            + if null { nulls } else { 0 };
        Ok(Some(crate::kernel::histogram::BinFilter {
            entries,
            null,
            rows,
        }))
    }

    /// A single input can stay encoded through the test. Unreferenced
    /// entries must never trigger a fallible expression.
    pub(crate) fn filter_column(
        &self,
        array: &ArrayRef,
        dictionary: Option<&Dictionary>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask> {
        let batch = |a: &ArrayRef| self.input.build(a.len(), |_| Ok(a.clone()));
        if !self.can_fail()
            && !self.expands
            && let Some(dict) = array.as_opt::<Dict>()
            && (dictionary.is_some() || dict.values().len() < array.len())
        {
            let p = self.proofs();
            let entries = if let Some(dictionary) = dictionary
                && let [field] = &self.fields[..]
                && !field.dtype.is_struct()
            {
                let Some((hits, _)) = dictionary.mask(self, &p, ctx)? else {
                    return p.filter(&batch(array)?, ctx);
                };
                hits
            } else {
                #[cfg(test)]
                BITMAP_EVALS.set(BITMAP_EVALS.get() + 1);
                Arc::new(p.filter(&batch(dict.values())?, ctx)?)
            };
            let codes = dict.codes();
            let hits = if let Some(runs) = codes.as_opt::<RunEnd>() {
                let keep = eval_codes_mask(runs.values(), &entries, ctx)?;
                runend_decode_bools(
                    runs.ends().clone().execute::<PrimitiveArray>(ctx)?,
                    BoolArray::from(keep.to_bit_buffer()),
                    runs.offset(),
                    codes.len(),
                    ctx,
                )?
                .execute::<BoolArray>(ctx)?
                .to_mask_fill_null_false(ctx)?
            } else {
                eval_codes_mask(codes, &entries, ctx)?
            };
            // Null codes have no entry. Test one under the same snapshot.
            if codes.dtype().is_nullable() {
                let passes = if let [field] = &self.fields[..]
                    && field.dtype.is_nullable()
                    && !field.dtype.is_struct()
                    && let Some(passes) = self.null_passes(&p, 0, ctx)
                {
                    passes
                } else {
                    let null =
                        ConstantArray::new(Scalar::null(array.dtype().clone()), 1).into_array();
                    p.filter(&batch(&null)?, ctx)?.value(0)
                };
                if passes {
                    return Ok(&hits | &!codes.validity()?.execute_mask(array.len(), ctx)?);
                }
            }
            return Ok(hits);
        }
        self.filter(&batch(array)?, ctx)
    }

    /// Exact evaluation, with null counted as not true. `rows` is a struct array holding at least
    /// [`Self::fields`] by name. See [`Self::must_follow`].
    pub fn filter(&self, rows: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Mask> {
        #[cfg(test)]
        crate::tests::work::ENTRIES.set(crate::tests::work::ENTRIES.get() + rows.len());
        debug_assert!(!self.expands);
        self.proofs().filter(rows, ctx)
    }

    fn refresh(&self, snapshot: &mut Snapshot, proofs: &mut Arc<Proofs>) {
        let expr = snapshot.advice(&self.expr);
        if proofs.expr != expr {
            *proofs = Arc::new(Proofs::compile(
                expr,
                true,
                proofs.generation + 1,
                &self.fields,
            ));
            self.revision.store(proofs.generation, Release);
        }
    }

    fn proofs(&self) -> Arc<Proofs> {
        if self.reading == Reading::Direct {
            self.refresh(&mut Snapshot::default(), &mut self.proofs.lock());
        }
        self.proofs.lock().clone()
    }
}

pub(crate) fn is_float(dtype: &DType) -> bool {
    match dtype {
        DType::Extension(ext) => is_float(ext.storage_dtype()),
        _ => dtype.is_float(),
    }
}

fn scalar_order(a: &Scalar, b: &Scalar, mode: FloatOrder) -> Option<Ordering> {
    if mode != FloatOrder::TotalOrder && is_float(a.dtype()) && a.is_zero()? && b.is_zero()? {
        Some(Ordering::Equal)
    } else {
        a.partial_cmp(b)
    }
}

impl Proofs {
    pub(crate) fn filter(&self, rows: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Mask> {
        if rows.is_empty() {
            return Ok(Mask::new_false(0));
        }
        if !self.is_usable {
            return Ok(Mask::new_true(rows.len()));
        }
        if let Some(mask) =
            crate::kernel::dict_filter::compare_columns(rows, &self.expr, ctx.allocator())
        {
            return Ok(mask);
        }
        crate::recipes::apply(rows, &self.expr, ctx)?
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)
    }

    fn compile(
        expr: BoundExpression,
        is_advice: bool,
        generation: Generation,
        fields: &[Arc<Binding>],
    ) -> Self {
        let mut sets = vec![];
        keys::Keys::collect(&expr, &mut sets);
        Self {
            generation,
            sets,
            range: OnceLock::new(),
            nulls: fields
                .first()
                .into_iter()
                .flat_map(|f| f.nulls())
                .map(|_| OnceLock::new())
                .collect(),
            is_usable: !is_advice || !may_fail(&expr) && !is_true(&expr),
            expr,
        }
    }
}

fn safe_advice(expr: &BoundExpression) -> bool {
    if expr.is::<DynamicExpression>() || expr.is::<Boolean>() {
        expr.children().iter().all(safe_advice)
    } else {
        !may_fail(expr)
    }
}

pub(crate) fn may_fail(expr: &BoundExpression) -> bool {
    match expr.as_opt::<Boolean>() {
        Some(BooleanOperator::And | BooleanOperator::Or) => expr.children().iter().any(may_fail),
        _ if expr.is::<DynamicExpression>() => true,
        _ => !crate::expr::is_infallible_expr(expr),
    }
}

fn is_true(expr: &BoundExpression) -> bool {
    expr.as_opt::<Literal>()
        .and_then(|value| value.as_bool_opt()?.value())
        .unwrap_or(false)
}

/// Whether it can only tighten when its dynamic parts do.
fn is_monotone(expr: &BoundExpression) -> bool {
    let is_static = |expr: &BoundExpression| !is_dynamic(expr);
    match expr.as_opt::<Boolean>() {
        Some(BooleanOperator::And | BooleanOperator::Or) => expr.children().iter().all(is_monotone),
        _ if expr.is::<DynamicComparison>() || expr.is::<DynamicExpression>() => {
            expr.children().iter().all(is_static)
        }
        _ => is_static(expr),
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static BITMAP_EVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static TRIALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static ZONE_TRIALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static NULL_TRIALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
