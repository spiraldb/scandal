//! Filter conjuncts: proofs from zone statistics and exact evaluation.
//!
//! Splitting, proof rewrites and proof evaluation come from `scandal::compile`. Float order is part
//! of each comparison in the bound filter, so the host chooses it when it builds the filter.

use std::ops::Range;
use std::sync::Arc;

use parking_lot::Mutex;
use scandal::compile::evidence::{CompiledProof, CompiledStatSlot};
use scandal::compile::membership::prepare_membership;
use scandal::compile::{
    DictPushdownCompiler, EvidenceEvaluator, ScanMasks, ScanProgram, ZoneStats,
};
use scandal::plan::{RowSet, ZoneBounds};
use scandal::{DynamicExprUpdates, FieldOrdinal};
use smallvec::SmallVec;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, PrimitiveArray};
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{DType, Field, FieldMask};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_expr::ArrayExprExt;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_float_ptype};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_functions::dynamic::DynamicComparison;
use vortex_functions::dynamic_expression::DynamicExpression;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_functions::is_null::IsNull;
use vortex_mask::{AllOr, Mask};
use vortex_session::VortexSession;

use crate::aggregate::ExactI64;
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
pub struct Advice(BoundExpression);

impl Advice {
    /// Refuses what may fail on some value, since rows that the host would never have looked at would then
    /// end the scan, and a dynamic part below anything but AND and OR, because it could loosen.
    pub fn new(expr: BoundExpression) -> VortexResult<Self> {
        vortex_ensure!(expr.dtype().is_boolean(), "advice must be boolean");
        vortex_ensure!(is_monotone(&expr), "advice that may let more rows through later: {expr}");
        vortex_ensure!(!may_fail(&expr), "advice that may fail: {expr}");
        Ok(Self(expr))
    }
}

/// The conjuncts of a filter in written order, and after them those of the advice.
#[derive(Default)]
pub struct Conditions(Vec<Condition>);

pub struct Condition {
    id: ConditionId,
    expr: BoundExpression,
    fields: SmallVec<[Arc<Binding>; 2]>,
    pub(crate) input: Input,
    fallible: bool,
    is_advice: bool,
    updates: Option<DynamicExprUpdates>,
    session: VortexSession,
    /// Proofs for the latest generation seen.
    proofs: Mutex<Arc<Proofs>>,
}

struct Proofs {
    generation: Generation,
    /// As it was in this generation.
    expr: BoundExpression,
    /// Whether advice has a value for each of its bounds, says something with them and cannot fail.
    is_usable: bool,
    falsify: Option<BoundProof>,
    satisfy: Option<BoundProof>,
}

/// One input position per statistic, in CompiledProof evaluation order.
struct BoundProof {
    proof: CompiledProof,
    inputs: Vec<Option<usize>>,
}

/// Rows not in either set are undecided.
#[derive(Clone, Debug, Default)]
pub struct Proof {
    pub proven_false: RowSet,
    /// Of a dynamic condition, only until it tightens.
    pub proven_true: RowSet,
}

impl Conditions {
    /// Every part must be bound to `root_dtype`, which is that of the plan they are used on.
    pub fn compile(
        root_dtype: &DType,
        filter: Option<&BoundExpression>,
        advice: &[Advice],
        session: &VortexSession,
    ) -> VortexResult<Self> {
        Self::bind(&mut Fields::new(root_dtype), filter, advice, session).map(|(conditions, _)| conditions)
    }

    pub(crate) fn bind(schema: &mut Fields, filter: Option<&BoundExpression>, advice: &[Advice], session: &VortexSession) -> VortexResult<(Self, usize)> {
        let mut demanded = schema.columns.len();
        let root_dtype = schema.root.dtype.clone();
        vortex_ensure!(root_dtype.is_struct(), "conditions need a struct root");
        if let Some(filter) = filter {
            vortex_ensure!(filter.dtype().is_boolean(), "filter must be boolean");
        }
        let mut conditions = vec![];
        for (whole, is_advice) in filter.map(|filter| (filter, false)).into_iter().chain(advice.iter().map(|advice| (&advice.0, true))) {
            vortex_ensure!(whole.is_root_bound_to(&root_dtype), "condition is bound to a different root dtype");
            for expr in ScanProgram::split_conjuncts(Some(whole), None).0 {
                let id = ConditionId(u32::try_from(conditions.len())?);
                conditions.push(Condition::compile(id, schema, expr, is_advice, session)?);
            }
            if !is_advice { demanded = schema.columns.len(); }
        }
        Ok((Self(conditions), demanded))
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
    fn compile(
        id: ConditionId,
        schema: &mut Fields,
        expr: BoundExpression,
        is_advice: bool,
        session: &VortexSession,
    ) -> VortexResult<Self> {
        let expr = prepare_membership(expr);
        let updates = DynamicExprUpdates::new(&expr);
        vortex_ensure!(is_advice || updates.is_none(), "a filter must not change, and may be given as advice instead: {expr}");
        let generation = updates.as_ref().map_or(0, DynamicExprUpdates::version);
        let fields = fields_read(schema, &expr)?;
        let validity_only = (expr.is::<IsNull>() || expr.is::<IsNotNull>()) && expr.child(0).dtype().is_struct()
            && fields.iter().any(|field| field.matches(expr.child(0)));
        let input = schema.input(&fields, validity_only)?;
        Ok(Self {
            id,
            input,
            fallible: !is_advice && may_fail(&expr),
            proofs: Mutex::new(Arc::new(Proofs::compile(&expr, is_advice, generation, session, &fields))),
            is_advice,
            updates,
            expr,
            fields,
            session: session.clone(),
        })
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

    pub(crate) fn bindings(&self) -> &[Arc<Binding>] { &self.fields }

    /// Whether the host checks it again. See [`Advice`].
    pub fn is_advice(&self) -> bool { self.is_advice }

    /// Whether it says anything now, and so whether a row that it rejects stays rejected.
    pub fn is_usable(&self) -> bool { !self.is_advice || self.proofs().is_usable }

    pub fn generation(&self) -> Generation {
        self.updates.as_ref().map_or(0, DynamicExprUpdates::version)
    }

    /// Whether some values make it fail, so that it must not see rows that are ruled out.
    pub fn can_fail(&self) -> bool { self.fallible }

    /// Conditions that must have removed their rows before [`Self::filter`] runs. A condition that
    /// can fail on some values waits for every condition written before it, since any of them may
    /// be its guard. Proofs never evaluate row values and may run at any time.
    pub fn must_follow(&self) -> Range<u32> {
        0..if self.fallible { self.id.0 } else { 0 }
    }

    /// Decides rows from zone statistics. Tables for fields this condition does not read are
    /// ignored, and a field with no table is unknown. Tables with different cuts prove nothing.
    pub fn prove(
        &self,
        zones: &[(&Path, &ZoneTable)],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Proof> {
        let proofs = self.proofs();
        if !proofs.is_usable {
            return Ok(Proof::default());
        }
        let mut proof = Proof {
            proven_false: RowSet::from_ranges([]),
            proven_true: RowSet::from_ranges([]),
        };
        // Statistics of a field do not count the nulls that a null struct around it adds.
        let mut tables = SmallVec::<[(usize, &ZoneTable, bool); 2]>::new();
        for (path, table) in zones {
            let Some(index) = self.fields().position(|p| p == *path) else { continue };
            let field = &self.fields[index];
            vortex_ensure!(field.dtype.eq_ignore_nullability(&table.dtype),
                "zone table of {} for a field of {}", table.dtype, field.dtype);
            tables.push((index, *table, !field.below_nullable()));
        }
        let Some((_, first, _)) = tables.first() else {
            return Ok(proof);
        };
        if tables.iter().any(|(_, t, _)| t.bounds != first.bounds) {
            return Ok(proof);
        }
        let mut run = |compiled: &Option<BoundProof>| -> VortexResult<RowSet> {
            let Some(compiled) = compiled else {
                return Ok(RowSet::from_ranges([]));
            };
            let mut inputs = compiled.inputs.iter();
            let mask = compiled.proof.evaluate_bound(
                &first.bounds,
                |slot, _| {
                    let field = inputs.next().copied().flatten();
                    match tables.iter().find(|(other, ..)| field == Some(*other)) {
                        Some((_, table, count_nulls)) => table.bind(slot, *count_nulls),
                        None => Ok(None),
                    }
                },
                ctx,
            )?;
            Ok(first.rows(&mask))
        };
        proof.proven_false = run(&proofs.falsify)?;
        // Even an all-NaN zone can contain rows hidden by a null struct.
        if tables.iter().all(|(_, _, count_nulls)| *count_nulls) {
            proof.proven_true = run(&proofs.satisfy)?;
        }
        Ok(proof)
    }

    /// The field whose value alone decides this condition. None if it reads others or may fail on some
    /// value, since a set of values may hold some that occur in no row.
    pub fn decided_by(&self) -> Option<&Path> {
        match &self.fields[..] {
            [field] if !self.fallible => Some(&field.path),
            _ => None,
        }
    }

    /// The field that decides this condition, if [`Self::prove_values`] can use that it has no nulls.
    pub(crate) fn minds_nulls_of(&self) -> Option<&Path> {
        let [field] = &self.fields[..] else { return None };
        (!self.is_advice && !self.fallible && field.dtype.is_nullable() && !field.below_nullable()).then_some(&field.path)
    }

    /// Decides `rows` rows as a whole from a set that holds every value of [`Self::decided_by`] in them,
    /// apart from null. The set may hold more. `not_null` tells that the field itself has no null there,
    /// whatever its type says.
    pub fn prove_values(&self, values: &ArrayRef, not_null: bool, rows: u64, ctx: &mut ExecutionCtx) -> VortexResult<Proof> {
        let [field] = &self.fields[..] else { return Ok(Proof::default()) };
        if self.fallible || !self.is_usable() { return Ok(Proof::default()) }
        let dtype = &field.dtype;
        vortex_ensure!(dtype.eq_ignore_nullability(values.dtype()), "values of {} for a field of {dtype}", values.dtype());
        let (mut none, mut all) = (true, true);
        let mut test = |values: &ArrayRef, null_at| -> VortexResult<bool> {
            let input = self.input.trial(field, values, null_at)?;
            let mask = self.filter(&input, ctx)?;
            none &= mask.true_count() == 0;
            all &= mask.true_count() == mask.len();
            Ok(none || all)
        };
        if test(values, None)? {
            for depth in field.nulls() {
                if depth == field.path.len() && not_null { continue }
                let null = ConstantArray::new(Scalar::null(dtype.as_nullable()), 1).into_array();
                if !test(&null, Some(depth))? { break }
            }
        }
        let rows = |proven: bool| if proven { RowSet::from_range(0..rows) } else { RowSet::default() };
        Ok(Proof { proven_false: rows(none), proven_true: rows(all && !none) })
    }

    /// Exact evaluation, with null counted as not true. `rows` is a struct array holding at least
    /// [`Self::fields`] by name. See [`Self::must_follow`].
    pub fn filter(&self, rows: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Mask> {
        if rows.is_empty() {
            return Ok(Mask::new_false(0));
        }
        let proofs = self.proofs();
        if !proofs.is_usable {
            return Ok(Mask::new_true(rows.len()));
        }
        rows.clone().apply_bound(&proofs.expr)?
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)
    }

    fn proofs(&self) -> Arc<Proofs> {
        // Read the generation before the values. A tighter value under an older generation is
        // still sound, but the reverse is not.
        let generation = self.generation();
        let mut proofs = self.proofs.lock();
        if proofs.generation < generation {
            *proofs = Arc::new(Proofs::compile(&self.expr, self.is_advice, generation, &self.session, &self.fields));
        }
        Arc::clone(&proofs)
    }
}

impl Proofs {
    fn compile(expr: &BoundExpression, is_advice: bool, generation: Generation, session: &VortexSession, fields: &[Arc<Binding>]) -> Self {
        // Before the values are read.
        let has_values = has_values(expr);
        let expr = ScanProgram::snapshot_dynamic_expr(expr);
        let compile = |proof: Option<BoundExpression>| {
            let proof = CompiledProof::compile(proof?).ok()?;
            let inputs = proof.stat_slots.iter().map(|slot| fields.iter().position(|f| f.matches(&slot.input))).collect();
            Some(BoundProof { proof, inputs })
        };
        Self {
            generation,
            falsify: compile(EvidenceEvaluator::compile_falsify_with_session(
                &expr, session,
            )),
            satisfy: compile(EvidenceEvaluator::compile_satisfy_with_session(
                &expr, session,
            )),
            is_usable: !is_advice || has_values && !may_fail(&expr) && !is_true(&expr),
            expr,
        }
    }
}

/// Apart from what a dynamic predicate may turn into, which is looked at whenever it changes.
fn may_fail(expr: &BoundExpression) -> bool {
    match expr.as_opt::<Boolean>() {
        Some(BooleanOperator::And | BooleanOperator::Or) => expr.children().iter().any(may_fail),
        _ if expr.is::<DynamicExpression>() => expr.children().iter().any(may_fail),
        _ => !DictPushdownCompiler::is_infallible_expr(expr),
    }
}

fn is_true(expr: &BoundExpression) -> bool {
    expr.as_opt::<Literal>().and_then(|value| value.as_bool_opt()?.value()).unwrap_or(false)
}

/// Whether it can only tighten when its dynamic parts do.
fn is_monotone(expr: &BoundExpression) -> bool {
    let is_static = |expr: &BoundExpression| DynamicExprUpdates::new(expr).is_none();
    match expr.as_opt::<Boolean>() {
        Some(BooleanOperator::And | BooleanOperator::Or) => expr.children().iter().all(is_monotone),
        _ if expr.is::<DynamicComparison>() || expr.is::<DynamicExpression>() => expr.children().iter().all(is_static),
        _ => is_static(expr),
    }
}

/// Whether every dynamic comparison has something to compare with.
fn has_values(expr: &BoundExpression) -> bool {
    expr.as_opt::<DynamicComparison>().is_none_or(|dynamic| dynamic.scalar().is_some()) && expr.children().iter().all(has_values)
}

fn fields_read(schema: &mut Fields, expr: &BoundExpression) -> VortexResult<SmallVec<[Arc<Binding>; 2]>> {
    let mut fields = SmallVec::<[Arc<Binding>; 2]>::new();
    for mask in ScanMasks::referenced_field_masks(expr) {
        let field = match &mask {
            FieldMask::Exact(path) | FieldMask::Prefix(path) => schema.named(path.parts().iter().map_while(|part| match part {
                Field::Name(name) => Some(name),
                _ => None,
            }))?,
            FieldMask::All => schema.root.clone(),
        };
        if field.path.is_empty() {
            return (0..schema.root.dtype.as_struct_fields().nfields()).map(|i| schema.get(&[FieldOrdinal(i)])).collect();
        }
        fields.push(field);
    }
    fields.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    fields.dedup_by(|part, field| part.path.starts_with(&field.path));
    Ok(fields)
}

/// Statistics of one field for many consecutive zones. Unsafe bounds are removed when the table is
/// built, so binding a bound to a proof is a pointer copy.
#[derive(Clone, Debug)]
pub struct ZoneTable {
    dtype: DType,
    row_ends: Arc<[u64]>,
    bounds: ZoneBounds,
    exact_bounds: bool,
    min: Option<ArrayRef>,
    max: Option<ArrayRef>,
    null_count: Option<Arc<[Option<u64>]>>,
    nan_count: Option<Arc<[Option<u64>]>>,
    exact: Option<Arc<[ExactI64]>>,
}

/// Every non-null, non-NaN value in the zone is <= this bound in column order.
/// A reader must round a truncated maximum up or omit it. For arrays this
/// guarantee applies separately to each non-null entry.
#[derive(Clone, Debug)]
pub struct InclusiveUpper<T>(pub T);

/// One array entry per zone. A null entry or a missing array is unknown. Counts are `u64`.
#[derive(Clone, Debug)]
pub struct ZoneColumns {
    /// A lower bound, possibly rounded down.
    pub min: Option<ArrayRef>,
    pub upper: Option<InclusiveUpper<ArrayRef>>,
    pub null_count: Option<ArrayRef>,
    /// Without it no float comparison is proven true. Ignored for other types.
    pub nan_count: Option<ArrayRef>,
}

/// Statistics of one zone, for formats that hold scalars.
#[derive(Clone, Debug, Default)]
pub struct Zone {
    /// A lower bound, possibly rounded down.
    pub min: Option<Scalar>,
    pub upper: Option<InclusiveUpper<Scalar>>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
}

impl ZoneTable {
    /// Retained column and range storage, excluding shared row ends.
    pub fn weight(&self) -> usize {
        self.min.iter().chain(&self.max).map(|a| a.nbytes() as usize).sum::<usize>()
            + self.row_ends.len() * size_of::<Range<u64>>()
            + self.null_count.iter().chain(&self.nan_count).map(|v| size_of_val(&**v)).sum::<usize>()
            + self.exact.as_ref().map_or(0, |v| size_of_val(&**v))
    }

    /// `row_ends` are exclusive and ascending. The first zone starts at row zero.
    pub fn try_new(
        dtype: DType,
        row_ends: Arc<[u64]>,
        columns: ZoneColumns,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let zones = row_ends.len();
        vortex_ensure!(row_ends.is_sorted(), "zone row ends must ascend");
        let ZoneColumns {
            min,
            upper,
            null_count,
            nan_count,
        } = columns;
        let max = upper.map(|InclusiveUpper(value)| value);
        for column in [&min, &max, &null_count, &nan_count].into_iter().flatten() {
            vortex_ensure!(column.len() == zones, "one statistic per zone");
        }
        for bound in [&min, &max].into_iter().flatten() {
            vortex_ensure!(
                bound.dtype().eq_ignore_nullability(&dtype),
                "bounds of {} for a field of {dtype}",
                bound.dtype()
            );
        }
        let min = min.map(|min| clean_bound(min, true, ctx)).transpose()?;
        let max = max.map(|max| clean_bound(max, false, ctx)).transpose()?;
        let mut start = 0;
        let ranges: Arc<[Range<u64>]> = row_ends
            .iter()
            .map(|&end| std::mem::replace(&mut start, end)..end)
            .collect();
        Ok(Self {
            dtype,
            row_ends,
            bounds: ZoneBounds::Ragged(ranges),
            exact_bounds: false,
            exact: None,
            min,
            max,
            null_count: null_count.map(|counts| read_counts(counts, ctx)).transpose()?,
            nan_count: nan_count.map(|counts| read_counts(counts, ctx)).transpose()?,
        })
    }

    pub fn from_zones(
        dtype: DType,
        row_ends: Arc<[u64]>,
        zones: &[Zone],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let target = dtype.as_nullable();
        let bounds = |get: fn(&Zone) -> Option<&Scalar>| -> VortexResult<ArrayRef> {
            let mut out =
                builder_with_capacity_in(&target, zones.len(), BufferAllocatorRef::static_ref());
            for zone in zones {
                match get(zone) {
                    Some(value) if !value.is_null() => out.append_scalar(&value.cast(&target)?)?,
                    _ => out.append_null(),
                }
            }
            Ok(out.finish())
        };
        let counts = |get: fn(&Zone) -> Option<u64>| {
            PrimitiveArray::from_option_iter(zones.iter().map(get)).into_array()
        };
        let columns = ZoneColumns {
            min: Some(bounds(|z| z.min.as_ref())?),
            upper: Some(InclusiveUpper(bounds(|z| z.upper.as_ref().map(|b| &b.0))?)),
            null_count: Some(counts(|z| z.null_count)),
            nan_count: Some(counts(|z| z.nan_count)),
        };
        Self::try_new(dtype, row_ends, columns, ctx)
    }

    /// Exact SQL results for these same zones, independent of the pruning bounds.
    pub fn with_exact_i64(mut self, exact: Vec<ExactI64>) -> VortexResult<Self> {
        vortex_ensure!(matches!(self.dtype, DType::Primitive(vortex_array::dtype::PType::I64, _)), "expected i64 zones");
        vortex_ensure!(exact.len() == self.row_ends.len(), "one set of answers per zone");
        self.exact = Some(exact.into());
        Ok(self)
    }

    pub(crate) fn i64_stats(&self, zone: usize) -> Option<(Option<u64>, ExactI64)> {
        if !matches!(self.dtype, DType::Primitive(vortex_array::dtype::PType::I64, _)) {
            return None;
        }
        let nulls = self.null_count.as_ref().and_then(|counts| counts[zone]);
        let exact = self.exact.as_ref().map(|answers| answers[zone]).unwrap_or_default();
        Some((nulls, exact))
    }

    /// A table is usable only over the complete local row range it describes.
    pub fn covers(&self, rows: u64) -> bool { self.row_ends.last().copied().unwrap_or(0) == rows }

    pub fn row_ends(&self) -> &Arc<[u64]> {
        &self.row_ends
    }

    /// The format certifies that both bounds, wherever present, are attained.
    /// This is stronger than the upper-bound guarantee needed for pruning.
    pub fn with_exact_bounds(mut self, exact: bool) -> Self {
        self.exact_bounds = exact;
        self
    }

    /// One count per zone, with missing entries for unknown counts.
    pub fn null_counts(&self) -> Option<&[Option<u64>]> {
        self.null_count.as_deref()
    }

    /// Bounds certified by the format, with missing entries for unknown values.
    /// Float bounds require proof of no NaNs. Zero has a normalized sign.
    pub fn exact_bounds(&self) -> Option<(&ArrayRef, &ArrayRef)> {
        if !self.exact_bounds {
            return None;
        }
        if self.dtype.is_float() && !self.nan_count.as_ref()?.iter().all(|n| *n == Some(0)) {
            return None;
        }
        Some((self.min.as_ref()?, self.max.as_ref()?))
    }

    /// Rows of zones that are known to hold no null.
    pub(crate) fn without_nulls(&self) -> RowSet {
        let Some(counts) = &self.null_count else { return RowSet::default() };
        self.rows(&Mask::from_iter(counts.iter().map(|count| *count == Some(0))))
    }

    fn rows(&self, zones: &Mask) -> RowSet {
        let start = |zone: usize| zone.checked_sub(1).map_or(0, |prev| self.row_ends[prev]);
        match zones.slices() {
            AllOr::None => RowSet::from_ranges([]),
            AllOr::All => RowSet::from_ranges(self.row_ends.last().map(|&end| 0..end)),
            AllOr::Some(runs) => {
                RowSet::from_ranges(runs.iter().map(|&(a, b)| start(a)..start(b)))
            }
        }
    }

    fn bind(&self, slot: &CompiledStatSlot, count_nulls: bool) -> VortexResult<Option<ArrayRef>> {
        let is_min = slot.agg.is::<Min>();
        if is_min || slot.agg.is::<Max>() {
            // These bounds leave NaN out, so they cannot answer an aggregate that includes it.
            if self.dtype.is_float() && Stat::from_aggregate_fn(&slot.agg).is_none() {
                return Ok(None);
            }
            return Ok(if is_min { &self.min } else { &self.max }.clone());
        }
        // The rules for counts live in `ZoneStats`, which does not need the bounds for them.
        let at = |counts: &Option<Arc<[Option<u64>]>>, zone: usize| counts.as_ref()?[zone];
        let zones: Vec<_> = (0..self.row_ends.len())
            .map(|zone| {
                Some(ZoneStats {
                    min: None,
                    max: None,
                    null_count: at(&self.null_count, zone).filter(|_| count_nulls),
                    nan_count: at(&self.nan_count, zone),
                    is_exact: false,
                })
            })
            .collect();
        ZoneStats::bind_stat_array(&zones, &self.bounds, &self.dtype, &slot.agg, &slot.stat_dtype)
    }
}

fn read_counts(counts: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<u64>]>> {
    let counts = counts.execute::<PrimitiveArray>(ctx)?;
    let valid = counts.validity()?.execute_mask(counts.len(), ctx)?;
    Ok(counts
        .as_slice::<u64>()
        .iter()
        .zip(valid.iter())
        .map(|(&count, valid)| valid.then_some(count))
        .collect())
}

/// Drops NaN and widens signed zeros.
fn clean_bound(
    bound: ArrayRef,
    is_min: bool,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    Ok(if bound.dtype().is_float() {
        let values = bound.execute::<PrimitiveArray>(ctx)?;
        let valid = values.validity()?.execute_mask(values.len(), ctx)?;
        match_each_float_ptype!(values.ptype(), |T| {
            let zero = if is_min {
                -T::default()
            } else {
                T::default()
            };
            let source = values.as_slice::<T>();
            let clean = |value: T| if value == zero { zero } else { value };
            PrimitiveArray::from_option_iter(
                source
                    .iter()
                    .zip(valid.iter())
                    .map(|(&value, valid)| (valid && !value.is_nan()).then(|| clean(value))),
            )
            .into_array()
        })
    } else {
        bound.execute::<Canonical>(ctx)?.into_array()
    })
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;
    use std::sync::atomic::{AtomicI32, Ordering as Atomic};

    use vortex_array::arrays::{StructArray, VarBinViewArray};
    use vortex_array::dtype::{FieldNames, Nullability, PType, StructFields};
    use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
    use vortex_array::validity::Validity;
    use vortex_expr::{Expression, and, binary, col, compare_with_mode, lit, not, or};
    use vortex_functions::expr::{dynamic, is_null};
    use scandal::ArrayExprExt;
    use vortex_array::scalar::NumericOperator;

    use super::*;

    const NAMES: [&str; 4] = ["a", "b", "f", "s"];
    const OPS: [CompareOperator; 6] = [
        CompareOperator::Eq,
        CompareOperator::NotEq,
        CompareOperator::Lt,
        CompareOperator::Lte,
        CompareOperator::Gt,
        CompareOperator::Gte,
    ];

    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            ((self.0 >> 11) % n as u64) as usize
        }

        fn one_in(&mut self, n: usize) -> bool {
            self.below(n) == 0
        }

        fn pick<T: Clone>(&mut self, from: &[T]) -> T {
            from[self.below(from.len())].clone()
        }
    }

    fn root_dtype(nullable: Nullability) -> DType {
        let n = Nullability::Nullable;
        let i32s = DType::Primitive(PType::I32, n);
        DType::Struct(
            StructFields::new(
                FieldNames::from(NAMES),
                vec![
                    i32s.clone(),
                    i32s,
                    DType::Primitive(PType::F64, n),
                    DType::Utf8(n),
                ],
            ),
            nullable,
        )
    }

    /// Values cluster by position so that zones differ and proofs succeed.
    struct Table {
        ints: [Vec<Option<i32>>; 2],
        floats: Vec<Option<f64>>,
        strings: Vec<Option<String>>,
        validity: Vec<bool>,
    }

    const FLOATS: [f64; 7] = [f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f64::INFINITY, f64::NAN];
    const STRINGS: [&str; 8] = ["", "a", "ab", "abc", "abd", "b", "ba", "bab"];

    fn table(rng: &mut Rng, rows: usize, nullable_root: bool) -> Table {
        let mut t = Table {
            ints: [vec![], vec![]],
            floats: vec![],
            strings: vec![],
            validity: vec![],
        };
        let (mut base, mut width, mut nulls) = (0, 1, 0);
        for row in 0..rows {
            if row % 5 == 0 {
                (base, width, nulls) = (rng.below(6), 1 + rng.below(3), rng.below(4));
            }
            // 0 and 1: no nulls, 2: some, 3: all.
            let mut null = || nulls == 3 || (nulls == 2 && rng.one_in(3));
            let null = [null(), null(), null(), null()];
            for (i, ints) in t.ints.iter_mut().enumerate() {
                ints.push((!null[i]).then(|| (base + rng.below(width)) as i32));
            }
            t.floats
                .push((!null[2]).then(|| FLOATS[(base + rng.below(width)) % 7]));
            t.strings
                .push((!null[3]).then(|| STRINGS[(base + rng.below(width)) % 8].to_string()));
            t.validity.push(!nullable_root || !rng.one_in(6));
        }
        t
    }

    impl Table {
        fn array(&self, nullable_root: bool, fields: &[Path]) -> ArrayRef {
            let column = |field: &Path| match field[0].0 {
                i @ (0 | 1) => PrimitiveArray::from_option_iter(self.ints[i].clone()).into_array(),
                2 => PrimitiveArray::from_option_iter(self.floats.clone()).into_array(),
                _ => VarBinViewArray::from_iter_nullable_str(self.strings.clone()).into_array(),
            };
            let validity = if nullable_root {
                Validity::from_iter(self.validity.iter().copied())
            } else {
                Validity::NonNullable
            };
            StructArray::try_new(
                fields.iter().map(|f| NAMES[f[0].0]).collect(),
                fields.iter().map(column),
                self.floats.len(),
                validity,
            )
            .unwrap()
            .into_array()
        }

        fn zone(&self, rng: &mut Rng, field: usize, rows: Range<usize>) -> Zone {
            fn ints(values: &[Option<i32>]) -> Zone {
                Zone {
                    min: values.iter().flatten().min().map(|&v| v.into()),
                    upper: values.iter().flatten().max().map(|&v| InclusiveUpper(v.into())),
                    null_count: Some(values.iter().filter(|v| v.is_none()).count() as u64),
                    ..Default::default()
                }
            }
            let mut zone = match field {
                0 | 1 => ints(&self.ints[field][rows]),
                2 => {
                    let values = &self.floats[rows];
                    let real = || values.iter().flatten().filter(|v| !v.is_nan()).copied();
                    // The sign of a zero bound depends on row order, as in real writers.
                    let ends = |keep: Ordering| {
                        real().reduce(|a, b| if b.partial_cmp(&a) == Some(keep) { b } else { a })
                    };
                    let nans = values.iter().flatten().filter(|v| v.is_nan()).count();
                    let bound = |v: Option<f64>, rng: &mut Rng| {
                        // Some writers store NaN as a bound when the zone holds one.
                        if nans > 0 && rng.one_in(6) {
                            Some(f64::NAN.into())
                        } else {
                            v.map(Scalar::from)
                        }
                    };
                    Zone {
                        min: bound(ends(Ordering::Less), rng),
                        upper: bound(ends(Ordering::Greater), rng).map(InclusiveUpper),
                        null_count: Some(values.iter().filter(|v| v.is_none()).count() as u64),
                        nan_count: (!rng.one_in(4)).then_some(nans as u64),
                    }
                }
                _ => {
                    let values = &self.strings[rows];
                    let min = values.iter().flatten().min().cloned();
                    let max = values.iter().flatten().max().cloned();
                    let cut = |s: &String| s.chars().take(1).collect::<String>();
                    let mut zone = Zone {
                        null_count: Some(values.iter().filter(|v| v.is_none()).count() as u64),
                        ..Default::default()
                    };
                    if let (Some(min), Some(max)) = (min, max) {
                        let lo = if rng.one_in(3) { cut(&min) } else { min };
                        let hi = if rng.one_in(3) { max + "~" } else { max };
                        zone.min = Some(lo.as_str().into());
                        zone.upper = Some(InclusiveUpper(hi.as_str().into()));
                    }
                    zone
                }
            };
            if rng.one_in(10) {
                zone.min = None;
            }
            if rng.one_in(10) {
                zone.upper = None;
            }
            if rng.one_in(8) {
                zone.null_count = None;
            }
            zone
        }
    }

    fn cuts(rng: &mut Rng, rows: usize) -> Arc<[u64]> {
        let mut ends = vec![];
        let mut at = 0;
        while at < rows {
            at = (at + rng.below(7)).min(rows); // Some zones are empty.
            ends.push(at as u64);
        }
        ends.into()
    }

    fn predicate(rng: &mut Rng, mode: CompareMode, depth: usize) -> Expression {
        if depth > 0 {
            match rng.below(6) {
                0 => return not(predicate(rng, mode, depth - 1)),
                1 | 2 => {
                    return or(
                        predicate(rng, mode, depth - 1),
                        predicate(rng, mode, depth - 1),
                    );
                }
                3 => {
                    return and(
                        predicate(rng, mode, depth - 1),
                        predicate(rng, mode, depth - 1),
                    );
                }
                _ => {}
            }
        }
        let op = rng.pick(&OPS);
        match rng.below(6) {
            0 => is_null(col(rng.pick(&NAMES))),
            1 => compare_with_mode(op, mode, col("a"), col("b")),
            2 => compare_with_mode(op, mode, col("f"), lit(rng.pick(&FLOATS))),
            3 => compare_with_mode(op, mode, col("s"), lit(rng.pick(&STRINGS))),
            _ => compare_with_mode(op, mode, col(rng.pick(&["a", "b"])), lit(rng.below(8) as i32)),
        }
    }

    #[test]
    fn unicode_prefix_needs_an_upper_limit() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let dtype = root_dtype(Nullability::NonNullable);
        let filter = vortex_functions::expr::like(col("s"), lit("a\u{10ffff}%")).bind(&dtype)?;
        let conditions = Conditions::compile(&dtype, Some(&filter), &[], &session)?;
        let zone = Zone {
            min: Some("a\u{10ffff}".into()),
            upper: Some(InclusiveUpper("b".into())),
            null_count: Some(0),
            ..Default::default()
        };
        let table = ZoneTable::from_zones(DType::Utf8(Nullability::Nullable), [2].into(), &[zone], &mut ctx)?;
        let field = Path::from(FieldOrdinal(3));
        let proof = conditions.iter().next().unwrap().prove(&[(&field, &table)], &mut ctx)?;
        assert!(!proof.proven_true.contains(1));
        Ok(())
    }

    #[test]
    fn missing_and_outward_upper_bounds() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let dtype = root_dtype(Nullability::NonNullable);
        let filter = compare_with_mode(CompareOperator::Eq, CompareMode::TOTAL_ORDER, col("s"), lit("zebra")).bind(&dtype)?;
        let conditions = Conditions::compile(&dtype, Some(&filter), &[], &session)?;
        let zones = [
            // ["apple", "zebra"] with only the prefixes "a" and "z". Omit "z".
            Zone { min: Some("a".into()), ..Default::default() },
            // ["apple"] rounded up to "b", even without a lower bound.
            Zone { upper: Some(InclusiveUpper("b".into())), ..Default::default() },
        ];
        let table = ZoneTable::from_zones(DType::Utf8(Nullability::Nullable), [2, 3].into(), &zones, &mut ctx)?;
        let field = Path::from(FieldOrdinal(3));
        let proof = conditions.iter().next().unwrap().prove(&[(&field, &table)], &mut ctx)?;
        assert_eq!(proof.proven_false.to_runs_vec(), [2..3]);
        Ok(())
    }

    #[test]
    fn proofs_agree_with_exact_filters() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        // Proven false, in zones with no match, proven true, in zones where every row matches.
        // Counted over shared cuts.
        let mut single = [0_u64; 4];
        let mut joint = [0_u64; 4];
        let mut floats = [0_u64; 4];
        for case in 0..3000 {
            let nullable_root = rng.one_in(3);
            let mode = CompareMode::new(if case % 2 == 0 {
                FloatOrder::TotalOrder
            } else {
                FloatOrder::Ieee754
            });
            let dtype = root_dtype(nullable_root.into());
            let rows = 1 + rng.below(40);
            let table = table(&mut rng, rows, nullable_root);
            let filter = (0..1 + rng.below(3))
                .map(|_| predicate(&mut rng, mode, 2))
                .reduce(and)
                .unwrap()
                .bind(&dtype)?;
            let conditions = Conditions::compile(&dtype, Some(&filter), &[], &session)?;

            let shared = (!rng.one_in(4)).then(|| cuts(&mut rng, rows));
            let mut zones = vec![];
            let mut raw = vec![];
            for field in 0..4 {
                if rng.one_in(12) {
                    continue;
                }
                let ends = shared.clone().unwrap_or_else(|| cuts(&mut rng, rows));
                let mut start = 0;
                let stats: Vec<_> = ends
                    .iter()
                    .map(|&end| {
                        let range = std::mem::replace(&mut start, end as usize)..end as usize;
                        table.zone(&mut rng, field, range)
                    })
                    .collect();
                let dtype = dtype.as_struct_fields().field_by_index(field).unwrap();
                raw.push((field, ends.clone(), stats.clone()));
                zones.push((
                    Path::from(FieldOrdinal(field)),
                    ZoneTable::from_zones(dtype, ends, &stats, &mut ctx)?,
                ));
            }
            let zones: Vec<_> = zones.iter().map(|(f, z)| (f, z)).collect();

            let stats_at = |row: usize| -> Vec<_> {
                raw.iter()
                    .map(|(f, ends, stats)| {
                        (*f, stats[ends.partition_point(|&end| end <= row as u64)].clone())
                    })
                    .collect()
            };

            let mut all = Mask::new_true(rows);
            for condition in conditions.iter() {
                let fields: Vec<_> = condition.fields().cloned().collect();
                let input = table.array(nullable_root, &fields);
                let exact = condition.filter(&input, &mut ctx)?;
                let proof = condition.prove(&zones, &mut ctx)?;
                for row in 0..rows {
                    let hit = exact.value(row);
                    let context = || {
                        format!(
                            "case {case} row {row} {} a={:?} b={:?} f={:?} s={:?} {:?}",
                            condition.expr(),
                            table.ints[0][row],
                            table.ints[1][row],
                            table.floats[row],
                            table.strings[row],
                            stats_at(row)
                        )
                    };
                    assert!(!(hit && proof.proven_false.contains(row as u64)), "{}", context());
                    assert!(hit || !proof.proven_true.contains(row as u64), "{}", context());
                }
                let mut counts = [proof.proven_false.len(), 0, proof.proven_true.len(), 0];
                let mut start = 0;
                for &end in shared.iter().flat_map(|ends| ends.iter()) {
                    let zone = exact.slice(std::mem::replace(&mut start, end as usize)..end as usize);
                    counts[1] += if zone.all_false() { zone.len() as u64 } else { 0 };
                    counts[3] += if zone.all_true() { zone.len() as u64 } else { 0 };
                }
                if shared.is_none() {
                    counts = [0; 4];
                }
                let add = |to: &mut [u64; 4]| (0..4).for_each(|i| to[i] += counts[i]);
                match &fields[..] {
                    [field] => {
                        add(&mut single);
                        if field[0].0 == 2 {
                            add(&mut floats);
                        }
                    }
                    _ => add(&mut joint),
                }
                if shared.is_none() && condition.fields().len() > 1 {
                    let tables = zones.iter().filter(|z| fields.contains(z.0));
                    let mut ends = tables.map(|z| z.1.row_ends());
                    let first = ends.next();
                    if ends.any(|e| Some(e) != first) {
                        assert!(proof.proven_false.is_empty() && proof.proven_true.is_empty());
                    }
                }
                all = &all & &exact;
            }
            // Splitting must not change the filter.
            let everything = table.array(nullable_root, &[0, 1, 2, 3].map(|f| FieldOrdinal(f).into()));
            let whole = everything
                .apply_bound(&filter)?
                .execute::<BoolArray>(&mut ctx)?
                .to_mask_fill_null_false(&mut ctx)?;
            assert_eq!(all, whole, "case {case} {filter}");
        }
        println!("proven of provable, false then true: single {single:?} joint {joint:?} floats {floats:?}");
        for [no, all_no, yes, all_yes] in [single, joint, floats] {
            assert!(no * 10 > all_no && yes * 5 > all_yes, "{no}/{all_no} {yes}/{all_yes}");
        }
        Ok(())
    }

    #[test]
    fn guarded_division_waits_for_its_guard() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let dtype = root_dtype(Nullability::NonNullable);
        let ratio = binary(NumericOperator::Div, lit(12_i32), col("a"));
        let filter = and(
            compare_with_mode(CompareOperator::NotEq, CompareMode::TOTAL_ORDER, col("a"), lit(0)),
            and(
                compare_with_mode(CompareOperator::Gt, CompareMode::TOTAL_ORDER, ratio, lit(2)),
                is_null(col("b")),
            ),
        )
        .bind(&dtype)?;
        let conditions = Conditions::compile(&dtype, Some(&filter), &[], &session)?;
        let order: Vec<_> = conditions.iter().map(Condition::must_follow).collect();
        assert_eq!(order, [0..0, 0..1, 0..0]);

        let rows = |values: &[i32]| {
            StructArray::try_from_iter([(
                "a",
                PrimitiveArray::from_option_iter(values.iter().copied().map(Some)).into_array(),
            )])
            .unwrap()
            .into_array()
        };
        let ratio = conditions.get(ConditionId(1));
        assert!(ratio.filter(&rows(&[0, 3, 6]), &mut ctx).is_err());
        let kept = ratio.filter(&rows(&[3, 6]), &mut ctx)?;
        assert_eq!(kept.iter().collect::<Vec<_>>(), [true, false]);
        Ok(())
    }

    #[test]
    fn two_fields_prove_jointly_only_on_shared_cuts() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let dtype = root_dtype(Nullability::NonNullable);
        let filter = compare_with_mode(
            CompareOperator::Lt,
            CompareMode::TOTAL_ORDER,
            col("a"),
            col("b"),
        )
        .bind(&dtype)?;
        let conditions = Conditions::compile(&dtype, Some(&filter), &[], &session)?;
        let condition = conditions.get(ConditionId(0));
        let [first, second] = [0, 1].map(|f| Path::from(FieldOrdinal(f)));
        assert_eq!(condition.fields().cloned().collect::<Vec<_>>(), [first.clone(), second.clone()]);
        let mut table = |ends: [u64; 3], values: [(i32, i32); 3]| {
            let zones = values.map(|(min, max)| Zone {
                min: Some(min.into()),
                upper: Some(InclusiveUpper(max.into())),
                null_count: Some(0),
                ..Default::default()
            });
            let dtype = DType::Primitive(PType::I32, Nullability::Nullable);
            ZoneTable::from_zones(dtype, ends.into(), &zones, &mut ctx)
        };
        let a = table([10, 20, 30], [(0, 9), (10, 19), (20, 29)])?;
        let b = table([10, 20, 30], [(10, 12), (15, 16), (5, 20)])?;
        let moved = table([10, 21, 30], [(10, 12), (15, 16), (5, 20)])?;
        let proof = condition.prove(&[(&first, &a), (&second, &b)], &mut ctx)?;
        assert_eq!(proof.proven_true.to_runs_vec(), [0..10]);
        assert_eq!(proof.proven_false.to_runs_vec(), [20..30]);
        let proof =
            condition.prove(&[(&first, &a), (&second, &moved)], &mut ctx)?;
        assert!(proof.proven_true.is_empty() && proof.proven_false.is_empty());
        Ok(())
    }

    /// Every rule about sets of values, one case each. The oracle checks that they are sound.
    #[test]
    fn values_decide_only_what_holds_for_all_rows() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let op = |op, value: i32| compare_with_mode(op, CompareMode::TOTAL_ORDER, col("a"), lit(value));
        let ratio = binary(NumericOperator::Div, lit(12_i32), col("a"));
        let (no, yes, open) = ((true, false), (false, true), (false, false));
        let nullable_root = root_dtype(Nullability::Nullable);
        let cases = [
            // An entry that passes may occur, whether it does or not.
            (op(CompareOperator::Eq, 3), vec![1, 2], false, no),
            (op(CompareOperator::Eq, 3), vec![1, 3], false, open),
            // Null does not pass, so all rows do only if there is none.
            (op(CompareOperator::Gt, 0), vec![1, 3], false, open),
            (op(CompareOperator::Gt, 0), vec![1, 3], true, yes),
            // Null passes, so no row does only if there is none.
            (is_null(col("a")), vec![1, 3], false, open),
            (is_null(col("a")), vec![1, 3], true, no),
            (is_null(col("a")), vec![], false, yes),
            (or(is_null(col("a")), op(CompareOperator::Gt, 0)), vec![1, 3], false, yes),
            // It would fail on an entry that a guard keeps out.
            (compare_with_mode(CompareOperator::Gt, CompareMode::TOTAL_ORDER, ratio, lit(2)), vec![0], true, open),
            (compare_with_mode(CompareOperator::Lt, CompareMode::TOTAL_ORDER, col("a"), col("b")), vec![0], true, open),
        ];
        for (expr, values, not_null, want) in cases {
            for (dtype, not_null) in [(root_dtype(Nullability::NonNullable), not_null), (nullable_root.clone(), false)] {
                let filter = expr.bind(&dtype)?;
                let conditions = Conditions::compile(&dtype, Some(&filter), &[], &session)?;
                let values = PrimitiveArray::from_option_iter(values.iter().copied().map(Some)).into_array();
                let prove = |not_null, ctx: &mut _| conditions.get(ConditionId(0)).prove_values(&values, not_null, 10, ctx);
                let proof = prove(not_null, &mut ctx)?;
                let got = (proof.proven_false.len() == 10, proof.proven_true.len() == 10);
                if !dtype.is_nullable() {
                    assert_eq!(got, want, "{expr}");
                } else {
                    // Statistics of the field do not speak for rows whose struct is null.
                    let claimed = prove(true, &mut ctx)?;
                    assert_eq!((claimed.proven_false, claimed.proven_true), (proof.proven_false, proof.proven_true), "{expr}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn dynamic_bound_tightens() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let dtype = root_dtype(Nullability::NonNullable);
        let field = DType::Primitive(PType::I32, Nullability::Nullable);
        let bound = Arc::new(AtomicI32::new(100));
        let live = Arc::clone(&bound);
        let filter = dynamic(
            CompareOperator::Lt,
            move || Some(live.load(Atomic::SeqCst).into()),
            DType::Primitive(PType::I32, Nullability::NonNullable),
            true,
            col("a"),
        )
        .bind(&dtype)?;
        assert!(Conditions::compile(&dtype, Some(&filter), &[], &session).is_err(), "a filter that changes");
        let conditions = Conditions::compile(&dtype, None, &[Advice::new(filter)?], &session)?;
        let condition = conditions.get(ConditionId(0));
        assert!(condition.is_advice());
        let columns = ZoneColumns {
            min: Some(PrimitiveArray::from_iter([0_i32, 10, 20]).into_array()),
            upper: Some(InclusiveUpper(PrimitiveArray::from_iter([9_i32, 19, 29]).into_array())),
            null_count: Some(PrimitiveArray::from_iter([0_u64, 0, 0]).into_array()),
            nan_count: None,
        };
        let zones = ZoneTable::try_new(field, [10, 20, 30].into(), columns, &mut ctx)?;
        let before = condition.prove(&[(&FieldOrdinal(0).into(), &zones)], &mut ctx)?;
        assert_eq!(before.proven_true.to_runs_vec(), [0..30]);
        assert!(before.proven_false.is_empty());
        bound.store(15, Atomic::SeqCst);
        let after = condition.prove(&[(&FieldOrdinal(0).into(), &zones)], &mut ctx)?;
        assert_eq!(after.proven_true.to_runs_vec(), [0..10]);
        assert_eq!(after.proven_false.to_runs_vec(), [20..30]);
        Ok(())
    }
}
