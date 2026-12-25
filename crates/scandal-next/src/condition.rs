//! Exact conjuncts and their conservative evaluation over possible values.
mod domain;
mod truth;
mod zones;

pub use zones::{InclusiveUpper, Zone, ZoneColumns, ZoneTable};
#[cfg(test)]
mod tests;

pub(crate) use domain::{Facts, Runs};
use domain::{Domain, NULL};
use truth::{Test, Truth};

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use scandal::compile::membership::prepare_membership;
use scandal::compile::{DictPushdownCompiler, ScanMasks, ScanProgram};
use scandal::kernel::RowSet;
use scandal::{DynamicExprUpdates, FieldOrdinal};
use smallvec::SmallVec;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray};
use vortex_array::dtype::{DType, Field, FieldMask};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_expr::ArrayExprExt;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_functions::dynamic::DynamicComparison;
use vortex_functions::dynamic_expression::DynamicExpression;
use vortex_functions::is_null::IsNull;
use vortex_mask::Mask;
use vortex_session::VortexSession;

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
    nullable: SmallVec<[Arc<Binding>; 1]>,
    pub(crate) input: Input,
    fallible: bool,
    is_advice: bool,
    updates: Option<DynamicExprUpdates>,
    /// Proofs for the latest generation seen.
    proofs: Mutex<Arc<Proofs>>,
}

struct Proofs {
    generation: Generation,
    /// As it was in this generation.
    expr: BoundExpression,
    /// Whether advice has a value for each of its bounds, says something with them and cannot fail.
    is_usable: bool,
    test: Test,
    nulls: SmallVec<[OnceLock<Option<bool>>; 1]>,
}

/// A temporary decision over the requested range, for the reader audit.
#[derive(Default)]
pub struct Conclusion {
    pub(crate) reject: RowSet,
    pub(crate) accept: RowSet,
    values: Option<Box<Conclusion>>,
}

impl Conclusion {
    pub fn permits_value(&self, row: u64, hit: bool) -> bool {
        self.values.as_deref().unwrap_or(self).permits(row, hit)
    }

    pub fn permits(&self, row: u64, hit: bool) -> bool {
        !(if hit { &self.reject } else { &self.accept }).contains(row)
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
               is_advice: bool, _session: &VortexSession) -> VortexResult<Self> {
        let expr = prepare_membership(expr);
        let updates = DynamicExprUpdates::new(&expr);
        vortex_ensure!(is_advice || updates.is_none(), "a filter must not change, and may be given as advice instead: {expr}");
        let generation = updates.as_ref().map_or(0, DynamicExprUpdates::version);
        let fields = fields_read(schema, &expr)?;
        let validity_only = (expr.is::<IsNull>() || expr.is::<IsNotNull>()) && expr.child(0).dtype().is_struct()
            && fields.iter().any(|field| field.matches(expr.child(0)));
        let input = schema.input(&fields, validity_only)?;
        let fallible = !is_advice && may_fail(&expr);
        let mut nullable = SmallVec::<[Arc<Binding>; 1]>::new();
        for field in &fields {
            for depth in field.nulls().filter(|&d| d < field.path.len()) {
                let prefix = schema.get(&field.path[..depth])?;
                if !nullable.iter().any(|p| p.path == prefix.path) { nullable.push(prefix) }
            }
        }
        let proofs = Proofs::compile(&expr, is_advice, generation, &fields);
        Ok(Self { id, expr, input, fields, nullable, fallible, is_advice, updates,
            proofs: Mutex::new(Arc::new(proofs)) })
    }

    pub fn id(&self) -> ConditionId { self.id }

    pub fn expr(&self) -> &BoundExpression { &self.expr }

    /// Fields read, in ascending order. None is part of another.
    pub fn fields(&self) -> impl ExactSizeIterator<Item = &Path> {
        self.fields.iter().map(|f| &f.path)
    }

    pub(crate) fn bindings(&self) -> &[Arc<Binding>] { &self.fields }

    pub(crate) fn unconditional(&self) -> bool { self.proofs().test.without_evidence() || self.fields.is_empty() }

    /// Whether the host checks it again. See [`Advice`].
    pub fn is_advice(&self) -> bool { self.is_advice }

    /// Whether it says anything now, and so whether a row that it rejects stays rejected.
    pub fn is_usable(&self) -> bool { !self.is_advice || self.proofs().is_usable }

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
        self.fields().chain(self.nullable.iter().map(|f| &f.path))
    }

    pub(crate) fn dtype(&self, path: &Path) -> Option<&DType> {
        self.fields.iter().chain(&self.nullable).find(|f| f.path == *path).map(|f| &f.dtype)
    }

    pub fn decided_by(&self) -> Option<&Path> {
        match &self.fields[..] { [field] if !self.fallible => Some(&field.path), _ => None }
    }

    pub fn prove(&self, rows: Range<u64>, zones: &[(&Path, &ZoneTable)], ctx: &mut ExecutionCtx) -> VortexResult<Conclusion> {
        let mut facts = Facts::default();
        for &(path, table) in zones {
            let Some(dtype) = self.dtype(path) else { continue };
            vortex_ensure!(dtype.eq_ignore_nullability(table.dtype()), "wrong zone type");
            facts.meet(rows.clone(), &Runs::zones(path.clone(), rows.start, table, ctx)?, None);
        }
        self.judge(&facts, rows, false, ctx)
    }

    pub fn prove_values(&self, rows: Range<u64>, values: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Conclusion> {
        let Some(path) = self.decided_by() else { return Ok(Conclusion::default()) };
        vortex_ensure!(self.fields[0].dtype.eq_ignore_nullability(values.dtype()), "wrong dictionary type");
        let mut facts = Facts::default();
        facts.meet(rows.clone(), &Runs::values(path.clone(), rows.end, values, ctx)?, None);
        let mut result = self.judge(&facts, rows.clone(), false, ctx)?;
        result.values = Some(Box::new(self.judge(&facts, rows, true, ctx)?));
        Ok(result)
    }

    pub(crate) fn judge(&self, facts: &Facts, rows: Range<u64>, valid: bool, ctx: &mut ExecutionCtx) -> VortexResult<Conclusion> {
        let p = self.proofs();
        if self.fallible || !p.is_usable { return Ok(Conclusion::default()) }
        #[cfg(test)]
        ZONE_TRIALS.set(ZONE_TRIALS.get() + 1);
        let (mut no, mut yes) = (vec![], vec![]);
        let mut at = rows.start;
        while at < rows.end {
            let mut end = rows.end;
            let inputs = facts.inputs(self, at, &mut end, valid);
            #[cfg(test)]
            crate::tests::work::examine(inputs.len(), 1);
            match self.outcomes(&p, &inputs, ctx)?.decision() {
                Some(true) if !self.is_advice => yes.push(at..end),
                Some(false) => no.push(at..end),
                _ => {}
            }
            at = end;
        }
        Ok(Conclusion { reject: RowSet::from_ranges(no), accept: RowSet::from_ranges(yes), values: None })
    }

    fn outcomes(&self, p: &Proofs, inputs: &[Domain], ctx: &mut ExecutionCtx) -> VortexResult<Truth> {
        if let [d] = inputs && d.has_dictionary() && d.kinds & !NULL != 0
            && let Some(mut result) = d.dictionary(self, p, ctx)? {
            if result != Truth::BOTH && d.kinds & NULL != 0 {
                for (depth, trial) in self.fields[0].nulls().zip(&p.nulls) {
                    let pass = trial.get_or_init(|| {
                        #[cfg(test)]
                        NULL_TRIALS.set(NULL_TRIALS.get() + 1);
                        let field = &self.fields[0];
                        let null = ConstantArray::new(Scalar::null(field.dtype.as_nullable()), 1).into_array();
                        let input = self.input.trial(field, &null, Some(depth)).ok()?;
                        Some(p.filter(&input, ctx).ok()?.value(0))
                    });
                    result = result.union(pass.map_or(Truth::BOTH, Truth::boolean));
                }
            }
            return Ok(result)
        }
        let result = p.test.eval(inputs);
        if result.decision().is_some() || inputs.len() > 2 ||
            !p.test.compound() && !inputs.iter().any(Domain::has_dictionary) { return Ok(result) }
        // Preserve correlations inside one conjunct without persisting
        // expression-node masks. More than two fields keep the safe interval answer.
        let mut cuts = vec![0];
        p.test.literals(&mut cuts);
        for d in inputs { d.endpoints(&mut cuts) }
        cuts.sort_unstable();
        cuts.dedup();
        let mut choices = vec![];
        for (d, field) in inputs.iter().zip(&self.fields) {
            let values = d.witnesses(&field.dtype, &cuts, ctx)?;
            if d.has_dictionary() { for value in &values { value.endpoints(&mut cuts) } }
            choices.push(values);
        }
        if inputs.len() == 2 && inputs[1].has_dictionary() && !inputs[0].has_dictionary() {
            choices[0] = inputs[0].witnesses(&self.fields[0].dtype, &cuts, ctx)?;
        }
        let mut answer = Truth::EMPTY;
        match &choices[..] {
            [a] => for x in a {
                answer = answer.union(p.test.eval(std::slice::from_ref(x)));
                if answer.decision().is_none() { break }
            },
            [a, b] => for x in a { for y in b {
                answer = answer.union(p.test.eval(&[x.clone(), y.clone()]));
                if answer.decision().is_none() { return Ok(answer) }
            }},
            _ => return Ok(result),
        }
        Ok(answer)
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
            *proofs = Arc::new(Proofs::compile(&self.expr, self.is_advice, generation, &self.fields));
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

    fn compile(expr: &BoundExpression, is_advice: bool, generation: Generation, fields: &[Arc<Binding>]) -> Self {
        let has_values = has_values(expr);
        let expr = ScanProgram::snapshot_dynamic_expr(expr);
        Self {
            generation,
            test: Test::compile(&expr, fields),
            nulls: fields.first().into_iter().flat_map(|f| f.nulls()).map(|_| OnceLock::new()).collect(),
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

#[cfg(test)]
thread_local! {
    pub(crate) static TRIALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static ZONE_TRIALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static NULL_TRIALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
