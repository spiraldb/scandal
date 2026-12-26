//! Filter conjuncts: proofs from zone statistics and exact evaluation.
//!
//! Splitting, proof rewrites and proof evaluation come from `scandal::compile`. Float order is part
//! of each comparison in the bound filter, so the host chooses it when it builds the filter.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use scandal::compile::evidence::{CompiledProof, CompiledStatSlot};
use scandal::compile::membership::prepare_membership;
use scandal::compile::{
    MembershipClause, DictPushdownCompiler, EvidenceEvaluator, ScanMasks, ScanProgram,
};
use scandal::operator::scan::ColumnFacts;
use scandal::plan::{RowSet, ZoneBounds};
use scandal::{DynamicExprUpdates, FieldOrdinal};
use smallvec::SmallVec;
use vortex_array::aggregate_fn::fns::{all_nan::AllNan, all_non_nan::AllNonNan, all_non_null::AllNonNull, all_null::AllNull};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, Primitive, PrimitiveArray};
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{DType, Field, FieldMask};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_expr::ArrayExprExt;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_integer_ptype, match_each_float_ptype};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_functions::dynamic::DynamicComparison;
use vortex_functions::dynamic_expression::DynamicExpression;
use vortex_mask::{AllOr, Mask};
use vortex_session::VortexSession;

use crate::fields::{Field as Binding, Fields, Input, Path};

use crate::region::{Fact, Known, root_rows};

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
    nullable: SmallVec<[Arc<Binding>; 1]>,
    pub(crate) input: Input,
    membership: Option<MembershipClause>,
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
    /// A first null has the same outcome for every table and dictionary
    /// evaluated against this snapshot.
    nulls: SmallVec<[OnceLock<Option<bool>>; 1]>,
}

/// One evaluation against the entries, in dictionary order. The snapshot
/// also owns the first-null trials shared with bounds and nullable codes.
#[derive(Clone)]
pub(crate) struct Verdict {
    proofs: Arc<Proofs>,
    hits: Mask,
    // Summarize non-null entries once, even when many pages share this mask.
    none: bool,
    all: bool,
}

impl Verdict {
    pub(crate) fn apply(&self, condition: &Condition, codes: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Mask> {
        crate::recipes::gather_hits(codes, &self.hits, ctx, |ctx| condition.null_passes(&self.proofs, 0, ctx))
    }
}

/// One input position per statistic, in CompiledProof evaluation order.
struct BoundProof {
    proof: CompiledProof,
    inputs: Vec<Option<usize>>,
}

/// A conclusion in root coordinates. The two sets describe rows with a
/// value. Each possible first null can veto one of those conclusions.
#[derive(Clone)]
pub struct Conclusion {
    pub(crate) rows: Range<u64>,
    pub(crate) key: (ConditionId, Generation),
    reject: RowSet,
    accept: RowSet,
    nulls: SmallVec<[(Fact, bool); 1]>,
    pub(crate) valid: SmallVec<[(Fact, RowSet); 1]>,
}

impl Conclusion {
    /// Restrict by address before touching a sparse operand. Only outcomes
    /// still vetoed by a possible null have to survive this evaluation.
    pub(crate) fn decide(&self, known: &Known, open: &RowSet,
                         mut defer: impl FnMut(bool, RowSet, SmallVec<[Fact; 1]>)) -> (RowSet, RowSet) {
        #[cfg(test)]
        crate::tests::work::PROOFS.set(crate::tests::work::PROOFS.get() + 1);
        let Some(bounds) = open.bounds() else { return Default::default() };
        let span = RowSet::from_range(bounds);
        let mut decide = |set: &RowSet, holds| {
            let rows = set.intersect(&span).intersect(open);
            if rows.is_empty() { return rows }
            let needs: SmallVec<[_; 1]> = self.nulls.iter().filter(|(_, pass)| *pass != holds).map(|(f, _)| f.clone()).collect();
            let ready = known.supported(rows.clone(), &needs);
            if ready.len() < rows.len() { defer(holds, rows.difference(&ready), needs) }
            ready
        };
        let (no, yes) = (decide(&self.reject, false), decide(&self.accept, true));
        // Contradictory claims decide nothing.
        let conflict = no.intersect(&yes);
        (no.difference(&conflict), yes.difference(&conflict))
    }

    /// Audit a row whose entire path is valid.
    pub fn permits_value(&self, row: u64, hit: bool) -> bool {
        !(if hit { &self.reject } else { &self.accept }).contains(row)
    }

    /// Audit a covered row against its exact filter result.
    pub fn permits(&self, row: u64, hit: bool) -> bool {
        self.permits_value(row, hit) || self.nulls.iter().any(|(fact, passes)| *passes == hit
            && self.valid.iter().all(|(valid, rows)| fact != valid || !rows.contains(row)))
    }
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

    pub fn iter(&self) -> std::slice::Iter<'_, Condition> { self.0.iter() }

    pub fn len(&self) -> usize { self.0.len() }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn get(&self, id: ConditionId) -> &Condition { &self.0[id.0 as usize] }
}

impl Condition {
    fn compile(id: ConditionId, schema: &mut Fields, expr: BoundExpression,
               is_advice: bool, session: &VortexSession) -> VortexResult<Self> {
        let expr = prepare_membership(expr);
        let updates = DynamicExprUpdates::new(&expr);
        vortex_ensure!(is_advice || updates.is_none(), "a filter must not change, and may be given as advice instead: {expr}");
        let generation = updates.as_ref().map_or(0, DynamicExprUpdates::version);
        let fields = fields_read(schema, ScanMasks::referenced_field_masks(&expr))?;
        let input = schema.input(&fields, &expr)?;
        let fallible = !is_advice && may_fail(&expr);
        let mut nullable = SmallVec::new();
        if let [field] = &fields[..] && !fallible {
            for depth in field.nulls() { nullable.push(schema.get(&field.path[..depth])?) }
        }
        let proofs = Proofs::compile(&expr, is_advice, generation, session, &fields, nullable.len());
        let membership = if !is_advice && !fallible && fields.len() == 1 && fields[0].path.len() == 1 {
            MembershipClause::extract_all(&expr).into_iter().find(|c| c.column == fields[0].path[0])
        } else { None };
        Ok(Self { id, expr, input, fields, nullable, membership, fallible, is_advice, updates,
            proofs: Mutex::new(Arc::new(proofs)), session: session.clone() })
    }

    pub(crate) fn membership(&self) -> Option<&MembershipClause> { self.membership.as_ref() }

    pub fn id(&self) -> ConditionId { self.id }

    pub fn expr(&self) -> &BoundExpression { &self.expr }

    /// Fields read, in ascending order. None is part of another.
    pub fn fields(&self) -> impl ExactSizeIterator<Item = &Path> {
        self.fields.iter().map(|f| &f.path)
    }

    pub(crate) fn bindings(&self) -> &[Arc<Binding>] { &self.fields }

    /// Whether the host checks it again. See [`Advice`].
    pub fn is_advice(&self) -> bool { self.is_advice }

    /// Whether it says anything now, and so whether a row that it rejects stays rejected.
    pub fn is_usable(&self) -> bool { !self.is_advice || self.proofs().is_usable }

    pub(crate) fn orders_strings(&self) -> bool {
        fn ordered(expr: &BoundExpression) -> bool {
            if let Some(cmp) = expr.as_opt::<Compare>()
                && !matches!(cmp.operator(), CompareOperator::Eq | CompareOperator::NotEq)
            {
                return expr.children().iter().any(|arg| arg.as_opt::<Literal>()
                    .and_then(|s| s.as_utf8_opt()?.value()).is_some_and(|v| !v.is_empty()));
            }
            expr.is::<Boolean>() && expr.children().iter().any(ordered)
        }
        let proofs = self.proofs();
        proofs.is_usable && ordered(&proofs.expr)
    }

    pub fn generation(&self) -> Generation { self.updates.as_ref().map_or(0, DynamicExprUpdates::version) }

    /// Whether some values make it fail, so that it must not see rows that are ruled out.
    pub fn can_fail(&self) -> bool { self.fallible }

    /// Conditions that must have removed their rows before [`Self::filter`] runs. A condition that
    /// can fail on some values waits for every condition written before it, since any of them may
    /// be its guard. Proofs never evaluate row values and may run at any time.
    pub fn must_follow(&self) -> Range<u32> { 0..if self.fallible { self.id.0 } else { 0 } }

    /// Nullable prefixes are separate premises. A child's counts say
    /// nothing about the validity of the struct containing it.
    pub(crate) fn paths(&self) -> impl Iterator<Item = &Path> {
        self.fields().chain(self.nullable.iter().map(|f| &f.path).filter(|p| Some(*p) != self.decided_by()))
    }

    fn conclusion(&self, rows: Range<u64>, proofs: &Proofs) -> VortexResult<Conclusion> {
        vortex_ensure!(rows.start <= rows.end, "reversed coverage");
        Ok(Conclusion { rows, key: (self.id, proofs.generation), reject: RowSet::default(),
            accept: RowSet::default(), nulls: SmallVec::new(), valid: SmallVec::new() })
    }

    fn finish(&self, mut out: Conclusion, proofs: &Proofs, ctx: &mut ExecutionCtx,
              mut valid: impl FnMut(&Fact) -> bool) -> VortexResult<Conclusion> {
        if out.reject.is_empty() && out.accept.is_empty() { return Ok(out) }
        for (i, prefix) in self.nullable.iter().enumerate() {
            let fact = Fact::NotNull(prefix.path.clone());
            if valid(&fact) || out.valid.iter().any(|(f, set)| *f == fact && set.len() == out.rows.end - out.rows.start) {
                continue;
            }
            out.nulls.push((fact, self.null_passes(proofs, i, ctx)?));
        }
        Ok(out)
    }

    fn null_passes(&self, proofs: &Proofs, i: usize, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
        proofs.nulls[i].get_or_init(|| {
            #[cfg(test)]
            NULL_TRIALS.set(NULL_TRIALS.get() + 1);
            let field = &self.fields[0];
            let null = ConstantArray::new(Scalar::null(field.dtype.as_nullable()), 1).into_array();
            let input = self.input.trial(field, &null, Some(self.nullable[i].path.len())).ok()?;
            #[cfg(test)]
            crate::tests::work::ENTRIES.set(crate::tests::work::ENTRIES.get() + 1);
            Some(proofs.filter(&input, ctx).ok()?.value(0))
        }).ok_or_else(|| vortex_err!("could not evaluate the null case"))
    }

    /// Bind compatible tables together. Single-field bounds describe the
    /// non-null case. Counts decide which cases can occur in each zone.
    pub fn prove(&self, rows: Range<u64>, zones: &[(&Path, &ZoneTable)], ctx: &mut ExecutionCtx) -> VortexResult<Conclusion> {
        #[cfg(test)]
        ZONE_TRIALS.set(ZONE_TRIALS.get() + 1);
        let proofs = self.proofs();
        let mut out = self.conclusion(rows.clone(), &proofs)?;
        if !proofs.is_usable { return Ok(out) }
        let root = |set: &RowSet| root_rows(set, rows.start, &rows);
        let conditional = !proofs.nulls.is_empty();
        let mut tables = SmallVec::<[_; 2]>::new();
        for &(path, table) in zones {
            let direct = self.fields().position(|p| p == path);
            let Some(field) = direct.map(|i| &self.fields[i]).or_else(|| self.nullable.iter().find(|f| f.path == *path)) else { continue };
            vortex_ensure!(field.dtype.eq_ignore_nullability(&table.dtype), "zone table of {} for a field of {}", table.dtype, field.dtype);
            if conditional && !table.valid.is_empty() {
                out.valid.push((Fact::NotNull(path.clone()), root(&table.valid)?));
            }
            if let Some(i) = direct { tables.push((i, table, field.below_nullable())); }
        }
        let Some(&(_, first, _)) = tables.first() else { return Ok(out) };
        if tables.iter().any(|(_, t, _)| t.row_ends != first.row_ends) { return Ok(out) }
        let mut run = |compiled: &Option<BoundProof>| -> VortexResult<RowSet> {
            let Some(compiled) = compiled else { return Ok(RowSet::default()) };
            #[cfg(test)]
            crate::tests::work::ENTRIES.set(crate::tests::work::ENTRIES.get() + first.row_ends.len());
            let mut inputs = compiled.inputs.iter();
            let mask = compiled.proof.evaluate_bound(&first.bounds, |slot, ctx| {
                let field = inputs.next().copied().flatten();
                let mut columns: SmallVec<[ArrayRef; 2]> = SmallVec::new();
                for &(other, table, below) in &tables {
                    if field == Some(other) && let Some(column) = table.bind(slot, conditional, below) {
                        columns.push(column);
                    }
                }
                if columns.len() <= 1 { return Ok(columns.pop()) }
                // Different tables may supply different zones, or tighter
                // bounds for the same zone. Counts agree wherever present.
                let mut out = builder_with_capacity_in(&slot.stat_dtype.as_nullable(), first.row_ends.len(), BufferAllocatorRef::static_ref());
                for i in 0..first.row_ends.len() {
                    let mut best = Scalar::null(slot.stat_dtype.as_nullable());
                    for column in &columns {
                        let value = column.execute_scalar(i, ctx)?.into_nullable();
                        if !value.is_null() && (best.is_null() || if slot.agg.is::<Max>() { value < best } else { value > best }) {
                            best = value;
                        }
                    }
                    out.append_scalar(&best)?;
                }
                Ok(Some(out.finish()))
            }, ctx)?;
            root(&first.rows(&mask))
        };
        out.reject = if let Some(clause) = self.membership()
            && tables.iter().any(|(_, t, _)| t.membership.as_ref().is_some_and(|m| m.excludes(clause)))
        {
            RowSet::from_range(rows.clone())
        } else {
            run(&proofs.falsify)?
        };
        if !self.is_advice && (conditional || tables.iter().all(|(_, _, below)| !below)) {
            out.accept = run(&proofs.satisfy)?;
        }
        if conditional {
            for (_, table, _) in tables {
                let all = root(&table.all_null)?;
                out.reject = out.reject.union(&all);
                if !self.is_advice { out.accept = out.accept.union(&all) }
            }
        }
        self.finish(out, &proofs, ctx, |_| false)
    }

    /// A superset can decide a condition only if no extra entry can make it fail with an error.
    pub fn decided_by(&self) -> Option<&Path> {
        match &self.fields[..] { [field] if !self.fallible => Some(&field.path), _ => None }
    }

    pub fn prove_values(&self, rows: Range<u64>, values: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Conclusion> {
        let Some(test) = self.test_values(values, ctx)? else { return self.conclusion(rows, &self.proofs()) };
        self.values_for(rows, &test, ctx, |_| false)
    }

    pub(crate) fn test_values(&self, values: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Option<Verdict>> {
        let proofs = self.proofs();
        if self.decided_by().is_none() || !proofs.is_usable { return Ok(None) }
        let field = &self.fields[0];
        vortex_ensure!(field.dtype.eq_ignore_nullability(values.dtype()), "values of {} for a field of {}", values.dtype(), field.dtype);
        #[cfg(test)]
        TRIALS.set(TRIALS.get() + 1);
        let valid = values.validity()?.execute_mask(values.len(), ctx)?;
        // A lone integer equality can disprove a whole dictionary without
        // building a bitmap. A raw hit (even under a null) still needs the
        // exact evaluator. Never expand an encoded array for this check.
        if let Some(clause) = self.membership()
            && let [literal] = clause.literals.as_slice()
            && self.expr.as_opt::<Compare>().is_some_and(|cmp| cmp.operator() == CompareOperator::Eq)
            && values.dtype().is_int() && values.dtype().eq_ignore_nullability(literal.dtype())
            && let Some(array) = values.as_opt::<Primitive>()
        {
            #[cfg(test)]
            crate::tests::work::ENTRIES.set(crate::tests::work::ENTRIES.get() + values.len());
            let misses = match_each_integer_ptype!(array.ptype(), |I| {
                literal.as_primitive().typed_value::<I>().is_some_and(|needle| {
                    array.as_slice::<I>().iter().fold(true, |miss, &v| miss & (v != needle))
                })
            });
            if misses {
                return Ok(Some(Verdict { proofs, hits: Mask::new_false(values.len()), none: true, all: valid.all_false() }));
            }
        }
        let input = self.input.trial(field, values, None)?;
        #[cfg(test)]
        crate::tests::work::ENTRIES.set(crate::tests::work::ENTRIES.get() + input.len());
        #[cfg(test)]
        BITMAP_EVALS.set(BITMAP_EVALS.get() + 1);
        let hits = proofs.filter(&input, ctx)?;
        let passed = (&hits & &valid).true_count();
        Ok(Some(Verdict { proofs, hits, none: passed == 0, all: passed == valid.true_count() }))
    }

    pub(crate) fn values_for(&self, rows: Range<u64>, test: &Verdict, ctx: &mut ExecutionCtx,
                            valid_on: impl FnMut(&Fact) -> bool) -> VortexResult<Conclusion> {
        let mut out = self.conclusion(rows.clone(), &test.proofs)?;
        if test.none && test.all && test.proofs.nulls.is_empty() { return Ok(out) }
        let covered = RowSet::from_range(rows);
        if test.none { out.reject = covered.clone() }
        if !self.is_advice && test.all { out.accept = covered }
        self.finish(out, &test.proofs, ctx, valid_on)
    }

    /// Exact evaluation, with null counted as not true. `rows` is a struct array holding at least
    /// [`Self::fields`] by name. See [`Self::must_follow`].
    pub fn filter(&self, rows: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Mask> {
        #[cfg(test)]
        crate::tests::work::ENTRIES.set(crate::tests::work::ENTRIES.get() + rows.len());
        self.proofs().filter(rows, ctx)
    }

    fn proofs(&self) -> Arc<Proofs> {
        // Read the generation before the values. A tighter value under an older generation is
        // still sound, but the reverse is not.
        let generation = self.generation();
        let mut proofs = self.proofs.lock();
        if proofs.generation < generation {
            *proofs = Arc::new(Proofs::compile(&self.expr, self.is_advice, generation, &self.session, &self.fields, self.nullable.len()));
        }
        Arc::clone(&proofs)
    }
}

impl Proofs {
    fn filter(&self, rows: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Mask> {
        if rows.is_empty() { return Ok(Mask::new_false(0)) }
        if !self.is_usable { return Ok(Mask::new_true(rows.len())) }
        rows.clone().apply_bound(&self.expr)?.execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)
    }

    fn compile(expr: &BoundExpression, is_advice: bool, generation: Generation, session: &VortexSession, fields: &[Arc<Binding>], nullable: usize) -> Self {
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
            nulls: (0..nullable).map(|_| OnceLock::new()).collect(),
            falsify: compile(EvidenceEvaluator::compile_falsify_with_session(&expr, session)),
            satisfy: (!is_advice).then(|| compile(EvidenceEvaluator::compile_satisfy_with_session(&expr, session))).flatten(),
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

pub(crate) fn fields_read(schema: &mut Fields, masks: Vec<FieldMask>) -> VortexResult<SmallVec<[Arc<Binding>; 2]>> {
    let mut fields = SmallVec::<[Arc<Binding>; 2]>::new();
    for mask in masks {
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

/// A negative answer rules out the entire domain. A possible hit proves nothing.
pub trait Membership: std::fmt::Debug + Send + Sync {
    fn excludes(&self, clause: &MembershipClause) -> bool;
}

/// Statistics of one field for many consecutive zones. Unsafe bounds are removed when the table is
/// built, so binding a bound to a proof is a pointer copy.
#[derive(Clone, Debug)]
pub struct ZoneTable {
    membership: Option<Arc<dyn Membership>>,
    dtype: DType,
    row_ends: Arc<[u64]>,
    bounds: ZoneBounds,
    min_exact: Mask,
    max_exact: Mask,
    sum: Option<ArrayRef>,
    distinct_count: Option<Arc<[Option<u64>]>>,
    valid: RowSet,
    all_null: RowSet,
    min: Option<ArrayRef>,
    max: Option<ArrayRef>,
    null_count: Option<Arc<[Option<u64>]>>,
    nan_count: Option<Arc<[Option<u64>]>>,
}

/// Every non-null, non-NaN value in the zone is <= this bound in column order.
/// A reader must round a truncated maximum up or omit it. For arrays this
/// guarantee applies separately to each non-null entry.
#[derive(Clone, Debug)]
pub struct InclusiveUpper<T>(pub T);

/// One array entry per zone. A null entry or a missing array is unknown. Counts are `u64`.
#[derive(Clone, Debug, Default)]
pub struct ZoneColumns {
    /// A lower bound, possibly rounded down.
    pub min: Option<ArrayRef>,
    pub upper: Option<InclusiveUpper<ArrayRef>>,
    pub null_count: Option<ArrayRef>,
    /// Without it no float comparison is proven true. Ignored for other types.
    pub nan_count: Option<ArrayRef>,
    /// Set bits certify attainment of the corresponding non-null bound.
    pub min_exact: Option<Mask>,
    pub max_exact: Option<Mask>,
    /// Exact sums only. Null for overflow, rounding or unavailable values.
    pub sum: Option<ArrayRef>,
    pub distinct_count: Option<ArrayRef>,
}

/// Statistics of one zone, for formats that hold scalars.
#[derive(Clone, Debug, Default)]
pub struct Zone {
    /// A lower bound, possibly rounded down.
    pub min: Option<Scalar>,
    pub upper: Option<InclusiveUpper<Scalar>>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
    pub min_exact: bool,
    pub max_exact: bool,
    /// Exact sum in its accumulator type, never rounded or wrapped.
    pub sum: Option<Scalar>,
    pub distinct_count: Option<u64>,
}

impl ZoneTable {
    /// Retained column and range storage, excluding shared row ends.
    pub fn weight(&self) -> usize {
        self.min.iter().chain(&self.max).chain(&self.sum).map(|a| a.nbytes() as usize).sum::<usize>()
            + self.row_ends.len() * size_of::<Range<u64>>()
            + self.null_count.iter().chain(&self.nan_count).chain(&self.distinct_count).map(|v| size_of_val(&**v)).sum::<usize>()
            + [&self.min_exact, &self.max_exact].into_iter()
                .filter(|m| !m.all_true() && !m.all_false()).map(|m| m.len().div_ceil(8)).sum::<usize>()
    }

    /// Read the facts for one zone. Unknown facts never certify an answer.
    pub fn claim(&self, i: usize, ctx: &mut ExecutionCtx) -> VortexResult<Zone> {
        vortex_ensure!(i < self.row_ends.len(), "no zone {i}");
        let mut bound = |a: &Option<ArrayRef>| -> VortexResult<Option<Scalar>> {
            Ok(a.as_ref().map(|a| a.execute_scalar(i, ctx)).transpose()?.filter(|s| !s.is_null()))
        };
        let min = bound(&self.min)?;
        let max = bound(&self.max)?;
        let nan_count = self.nan_count.as_ref().and_then(|c| c[i]);
        // Normalizing a zero for pruning can invent its sign. Float order
        // also differs across hosts in the presence of NaNs.
        let usable = |s: &Scalar| !self.dtype.is_float() || nan_count == Some(0) && s.is_zero() == Some(false);
        Ok(Zone {
            min_exact: self.min_exact.value(i) && min.as_ref().is_some_and(usable),
            max_exact: self.max_exact.value(i) && max.as_ref().is_some_and(usable),
            min, upper: max.map(InclusiveUpper),
            sum: bound(&self.sum)?,
            distinct_count: self.distinct_count.as_ref().and_then(|c| c[i]),
            null_count: self.null_count.as_ref().and_then(|c| c[i]),
            nan_count,
        })
    }

    /// The index covers all the rows of this field, including every zone.
    pub fn with_membership(mut self, index: impl Membership + 'static) -> Self {
        self.membership = Some(Arc::new(index));
        self
    }

    pub fn dtype(&self) -> &DType { &self.dtype }

    /// `row_ends` are exclusive and ascending. The first zone starts at row zero.
    pub fn try_new(
        dtype: DType,
        row_ends: Arc<[u64]>,
        columns: ZoneColumns,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let zones = row_ends.len();
        vortex_ensure!(row_ends.is_sorted(), "zone row ends must ascend");
        let ZoneColumns { min, upper, null_count, nan_count, min_exact, max_exact, sum, distinct_count } = columns;
        let mut min_exact = min_exact.unwrap_or_else(|| Mask::new_false(zones));
        let mut max_exact = max_exact.unwrap_or_else(|| Mask::new_false(zones));
        vortex_ensure!(min_exact.len() == zones && max_exact.len() == zones, "one precision bit per bound");
        let max = upper.map(|InclusiveUpper(value)| value);
        for column in [&min, &max, &null_count, &nan_count, &sum, &distinct_count].into_iter().flatten() {
            vortex_ensure!(column.len() == zones, "one statistic per zone");
        }
        for bound in [&min, &max].into_iter().flatten() {
            vortex_ensure!(
                bound.dtype().eq_ignore_nullability(&dtype),
                "bounds of {} for a field of {dtype}",
                bound.dtype()
            );
        }
        let min = min.map(|min| clean_bound(min, true, &mut min_exact, ctx)).transpose()?;
        let max = max.map(|max| clean_bound(max, false, &mut max_exact, ctx)).transpose()?;
        let null_count = null_count.map(|c| read_counts(c, ctx)).transpose()?;
        if let Some(sum) = &sum {
            let compatible = match (&dtype, sum.dtype()) {
                (DType::Decimal(d, _), DType::Decimal(total, _)) => d.scale() == total.scale(),
                (DType::Primitive(p, _), DType::Decimal(total, _)) => p.is_int() && total.scale() == 0,
                (DType::Primitive(p, _), DType::Primitive(q, _)) => p.is_int() && q.is_int(),
                (DType::Bool(_), DType::Primitive(q, _)) => q.is_int(),
                _ => false,
            };
            vortex_ensure!(compatible, "invalid sum of {} for {dtype}", sum.dtype());
        }
        let distinct_count = distinct_count.map(|c| read_counts(c, ctx)).transpose()?;
        let nan_count = nan_count.map(|c| read_counts(c, ctx)).transpose()?;
        let mut ranges = Vec::with_capacity(zones);
        let (mut valid, mut all_null) = (vec![], vec![]);
        let mut start = 0;
        for (i, &end) in row_ends.iter().enumerate() {
            ranges.push(start..end);
            let nulls = null_count.as_ref().and_then(|c| c[i]);
            #[cfg(test)]
            crate::tests::work::COUNTS.set(crate::tests::work::COUNTS.get() + 1);
            let nan = nan_count.as_ref().and_then(|c| c[i]).unwrap_or(0);
            let total = nulls.unwrap_or(0).checked_add(nan);
            vortex_ensure!(total.is_some_and(|n| n <= end - start), "invalid counts in zone {i}");
            if nulls == Some(0) { valid.push(start..end) }
            if nulls == Some(end - start) { all_null.push(start..end) }
            start = end;
        }
        Ok(Self {
            membership: None, dtype, row_ends, bounds: ZoneBounds::Ragged(ranges.into()), min, max, null_count, nan_count,
            min_exact, max_exact, sum, distinct_count,
            valid: RowSet::from_ranges(valid), all_null: RowSet::from_ranges(all_null),
        })
    }

    fn zone_len(&self, i: usize) -> u64 {
        self.row_ends[i] - i.checked_sub(1).map_or(0, |prev| self.row_ends[prev])
    }

    pub fn from_zones(
        dtype: DType,
        row_ends: Arc<[u64]>,
        zones: &[Zone],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let target = dtype.as_nullable();
        let scalars = |target: &DType, get: fn(&Zone) -> Option<&Scalar>| -> VortexResult<ArrayRef> {
            let mut out =
                builder_with_capacity_in(target, zones.len(), BufferAllocatorRef::static_ref());
            for zone in zones {
                match get(zone) {
                    Some(value) if !value.is_null() => out.append_scalar(&value.cast(target)?)?,
                    _ => out.append_null(),
                }
            }
            Ok(out.finish())
        };
        let counts = |get: fn(&Zone) -> Option<u64>| {
            PrimitiveArray::from_option_iter(zones.iter().map(get)).into_array()
        };
        let mut sums = zones.iter().filter_map(|z| z.sum.as_ref());
        let sum = if let Some(first) = sums.next() {
            let ty = first.dtype().as_nullable();
            vortex_ensure!(sums.all(|v| v.dtype().eq_ignore_nullability(&ty)), "inconsistent sum types");
            Some(scalars(&ty, |z| z.sum.as_ref())?)
        } else { None };
        let columns = ZoneColumns {
            min: Some(scalars(&target, |z| z.min.as_ref())?),
            upper: Some(InclusiveUpper(scalars(&target, |z| z.upper.as_ref().map(|b| &b.0))?)),
            null_count: Some(counts(|z| z.null_count)),
            nan_count: Some(counts(|z| z.nan_count)),
            min_exact: Some(zones.iter().map(|z| z.min_exact).collect()),
            max_exact: Some(zones.iter().map(|z| z.max_exact).collect()),
            distinct_count: zones.iter().any(|z| z.distinct_count.is_some()).then(|| counts(|z| z.distinct_count)),
            sum,
        };
        Self::try_new(dtype, row_ends, columns, ctx)
    }

    /// A table is usable only over the complete local row range it describes.
    pub fn covers(&self, rows: u64) -> bool { self.row_ends.last().copied().unwrap_or(0) == rows }

    pub fn row_ends(&self) -> &Arc<[u64]> {
        &self.row_ends
    }

    /// One count per zone, with missing entries for unknown counts.
    pub fn null_counts(&self) -> Option<&[Option<u64>]> {
        self.null_count.as_deref()
    }

    /// Summarize directional bounds for planning. Extrema need not occur in the data.
    pub fn column_facts(&self, dtype: &DType, ctx: &mut ExecutionCtx) -> ColumnFacts {
        if !self.dtype.eq_ignore_nullability(dtype) {
            return ColumnFacts::default();
        }
        let nulls = self.null_counts().and_then(|counts| {
            counts.iter().try_fold(0_u64, |sum, &n| sum.checked_add(n?))
        });
        let zones = (0..self.row_ends.len()).filter(|&i| {
            self.null_counts().and_then(|counts| counts[i]) != Some(self.zone_len(i))
        });
        ColumnFacts::from_zones(dtype, nulls, zones.map(|i| Some((
            self.min.as_ref()?.execute_scalar(i, ctx).ok()?,
            self.max.as_ref()?.execute_scalar(i, ctx).ok()?,
        ))))
    }

    /// Bounds certified by the format, with missing entries for unknown values.
    /// Float bounds require proof of no NaNs. Zero has a normalized sign.
    pub fn exact_bounds(&self) -> Option<(&ArrayRef, &ArrayRef)> {
        if !self.min_exact.all_true() || !self.max_exact.all_true() {
            return None;
        }
        if self.dtype.is_float() && !self.nan_count.as_ref()?.iter().all(|n| *n == Some(0)) {
            return None;
        }
        Some((self.min.as_ref()?, self.max.as_ref()?))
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

    fn bind(&self, slot: &CompiledStatSlot, conditional: bool, below: bool) -> Option<ArrayRef> {
        let agg = &slot.agg;
        let stat = Stat::from_aggregate_fn(agg);
        if agg.is::<Min>() || agg.is::<Max>() {
            if self.dtype.is_float() && stat.is_none() { return None }
            return if agg.is::<Min>() { self.min.clone() } else { self.max.clone() };
        }
        let nan = stat == Some(Stat::NaNCount) || agg.is::<AllNan>() || agg.is::<AllNonNan>();
        let count = matches!(stat, Some(Stat::NaNCount | Stat::NullCount));
        let none = agg.is::<AllNonNull>() || agg.is::<AllNonNan>();
        if !count && !none && !agg.is::<AllNull>() && !agg.is::<AllNan>() { return None }
        if nan && !self.dtype.is_float() || !nan && conditional {
            let zero = if count { Scalar::from(0_u64) } else { Scalar::from(none) };
            return Some(ConstantArray::new(zero.into_nullable(), self.row_ends.len()).into_array());
        }
        let counts = if nan { self.nan_count.as_ref()? } else if below { return None } else { self.null_count.as_ref()? };
        if count { return Some(PrimitiveArray::from_option_iter(counts.iter().copied()).into_array()) }
        Some(BoolArray::from_iter(counts.iter().enumerate().map(|(i, n)| n.map(|n|
            if none { n == 0 } else { n > 0 && n == self.zone_len(i) }))).into_array())
    }
}

fn read_counts(counts: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<u64>]>> {
    vortex_ensure!(matches!(counts.dtype(), DType::Primitive(vortex_array::dtype::PType::U64, _)), "counts must be u64");
    let counts = counts.execute::<PrimitiveArray>(ctx)?;
    let valid = counts.validity()?.execute_mask(counts.len(), ctx)?;
    Ok(counts.as_slice::<u64>().iter().zip(valid.iter()).map(|(&n, valid)| valid.then_some(n)).collect())
}

/// Drops NaN and widens signed zeros.
fn clean_bound(bound: ArrayRef, is_min: bool, exact: &mut Mask, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    Ok(if bound.dtype().is_float() {
        let values = bound.execute::<PrimitiveArray>(ctx)?;
        let valid = values.validity()?.execute_mask(values.len(), ctx)?;
        match_each_float_ptype!(values.ptype(), |T| {
            let zero = if is_min { -T::default() } else { T::default() };
            let source = values.as_slice::<T>();
            if exact.true_count() > 0 {
                *exact = source.iter().enumerate().map(|(i, &x)|
                    exact.value(i) && valid.value(i) && x != zero && !x.is_nan()).collect();
            }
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
thread_local! {
    pub(crate) static BITMAP_EVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static TRIALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static ZONE_TRIALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static NULL_TRIALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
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

    struct Answer { proven_true: RowSet, proven_false: RowSet }

    impl Conclusion {
        fn answer(&self, mut known: Known) -> Answer {
            for (fact, rows) in &self.valid { known.prove(fact, rows); }
            let (proven_false, proven_true) = self.decide(&known, &known.open(self.key.0), |_, _, _| {});
            Answer { proven_false, proven_true }
        }
    }

    impl Condition {
        fn zones(&self, tables: &[(&Path, &ZoneTable)], ctx: &mut ExecutionCtx) -> VortexResult<Answer> {
            let n = tables.iter().filter_map(|(_, t)| t.row_ends.last().copied()).max().unwrap_or_default();
            Ok(self.prove(0..n, tables, ctx)?.answer(Known::all(0..n)))
        }
    }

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
                        ..Zone::default()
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
        let proof = conditions.iter().next().unwrap().zones(&[(&field, &table)], &mut ctx)?;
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
        let proof = conditions.iter().next().unwrap().zones(&[(&field, &table)], &mut ctx)?;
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
                let proof = condition.zones(&zones, &mut ctx)?;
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
        let proof = condition.zones(&[(&first, &a), (&second, &b)], &mut ctx)?;
        assert_eq!(proof.proven_true.to_runs_vec(), [0..10]);
        assert_eq!(proof.proven_false.to_runs_vec(), [20..30]);
        let proof =
            condition.zones(&[(&first, &a), (&second, &moved)], &mut ctx)?;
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
                let summary = conditions.get(ConditionId(0)).prove_values(0..10, &values, &mut ctx)?;
                let prove = |valid| {
                    let mut known = Known::all(0..10);
                    if valid {
                        known.prove(&Fact::NotNull(FieldOrdinal(0).into()), &RowSet::from_range(0..10));
                    }
                    summary.answer(known)
                };
                let proof = prove(not_null);
                let got = (proof.proven_false.len() == 10, proof.proven_true.len() == 10);
                if !dtype.is_nullable() {
                    assert_eq!(got, want, "{expr}");
                } else {
                    // Statistics of the field do not speak for rows whose struct is null.
                    let claimed = prove(true);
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
            ..ZoneColumns::default()
        };
        let zones = ZoneTable::try_new(field, [10, 20, 30].into(), columns, &mut ctx)?;
        let before = condition.zones(&[(&FieldOrdinal(0).into(), &zones)], &mut ctx)?;
        assert!(before.proven_true.is_empty());
        assert!(before.proven_false.is_empty());
        bound.store(15, Atomic::SeqCst);
        let after = condition.zones(&[(&FieldOrdinal(0).into(), &zones)], &mut ctx)?;
        assert!(after.proven_true.is_empty());
        assert_eq!(after.proven_false.to_runs_vec(), [20..30]);
        Ok(())
    }
}
