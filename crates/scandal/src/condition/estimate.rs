//! Price the restrictions reported by the condition walk. Only the truth
//! of a predicate can override the population with a proof.
use rustc_hash::{FxHashMap, FxHashSet};
use std::collections::hash_map::Entry;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::{
    boolean::Boolean, is_not_null::IsNotNull, not::Not, operators::BooleanOperator,
};
use vortex_expr::Expression;
use vortex_functions::{between::Between, is_null::IsNull};

use super::domain::{Domain, NAN};
use super::truth::{Reader, Restriction, Truth};
use crate::kernel::cardinality::{Cardinality, ColumnFacts, ScanEstimate, Selection, unknown};
use crate::plan::{CompareOperator, FieldOrdinal};

impl Cardinality {
    /// Estimate output from the static predicates owned by this scan. Omit
    /// predicates still costed by the host and dynamic execution-time hints.
    /// The lookup receives an ordinal in the full input schema, never the
    /// projected output. Only resident, relation-wide facts are appropriate.
    #[must_use]
    pub fn filtered<'a>(
        self,
        dtype: &DType,
        predicates: impl IntoIterator<Item = &'a Expression>,
        facts: impl FnMut(FieldOrdinal) -> ColumnFacts,
    ) -> Self {
        self.estimate(dtype, predicates, facts).cardinality()
    }

    /// Cost the predicates once, retaining the restrictions on projected
    /// keys as well as the surviving population.
    #[must_use]
    pub fn estimate<'a>(
        self,
        dtype: &DType,
        predicates: impl IntoIterator<Item = &'a Expression>,
        facts: impl FnMut(FieldOrdinal) -> ColumnFacts,
    ) -> ScanEstimate {
        let mut predicates = predicates.into_iter().peekable();
        let mut estimator = Estimator {
            input: self,
            dtype,
            lookup: facts,
            cache: FxHashMap::default(),
            symbols: FxHashMap::default(),
        };
        let mut group = Group::default();
        let mut output = self;
        let mut non_null = FxHashSet::default();
        if predicates.peek().is_some() && self != Self::Exact(0) {
            let mut truth = Truth::YES;
            for predicate in predicates {
                let part = match predicate.bind(dtype) {
                    Ok(expr) => {
                        let expr = super::decimal::lower(expr);
                        required_fields(dtype, &expr, Some(true), &mut non_null);
                        estimator.read(&expr, None, false, false, &mut group)
                    }
                    Err(_) => {
                        group.include(unknown(self.rows()));
                        Truth::ANY
                    }
                };
                truth = truth.and(part);
            }
            if let Some(pass) = truth.decision() {
                return ScanEstimate {
                    input: self,
                    output: Self::Estimate(if pass { self.rows() } else { 0 }),
                    fields: FxHashMap::default(),
                    non_null,
                };
            }
            let mut rows = group.other.unwrap_or(self.rows());
            // Key counts describe each field separately. Without joint
            // counts, balance independent draws and complete correlation
            // at their geometric mean (equal multiplicative error).
            let mut draws = self.rows();
            let mut tightest = self.rows();
            for (&field, set) in &group.fields {
                let facts = estimator.facts(field);
                let marginal = set.estimate(self.rows(), facts);
                if set.counted_keys(facts).is_some() && self.rows() > 0 {
                    tightest = tightest.min(marginal);
                    draws = u64::try_from(
                        (u128::from(draws) * u128::from(marginal))
                            .div_ceil(u128::from(self.rows())),
                    )
                    .unwrap_or(draws);
                }
                rows = rows.min(marginal);
            }
            if draws < rows {
                let joint = (u128::from(draws) * u128::from(tightest)).isqrt();
                rows = rows.min(u64::try_from(joint).unwrap_or(tightest));
            }
            output = Self::Estimate(rows);
        }
        ScanEstimate {
            input: self,
            output,
            fields: group.fields,
            non_null,
        }
    }
}

/// Inputs that must be present for a particular Boolean result, or for
/// any non-null result when `value` is None. An OR proves only what both
/// arms guarantee. The limiting field chosen for costing cannot prove this.
fn required_fields(
    dtype: &DType,
    expr: &BoundExpression,
    value: Option<bool>,
    out: &mut FxHashSet<FieldOrdinal>,
) {
    if let Some(name) = expr.as_opt::<GetItem>()
        && expr.child(0).is_root()
        && let Some(i) = dtype.as_struct_fields_opt().and_then(|s| s.find(name))
    {
        out.insert(FieldOrdinal(i));
    } else if expr.is::<Not>() {
        required_fields(dtype, expr.child(0), value.map(|v| !v), out);
    } else if let Some(op @ (BooleanOperator::And | BooleanOperator::Or)) = expr.as_opt::<Boolean>()
    {
        if value == Some(*op == BooleanOperator::And) {
            for child in expr.children() {
                required_fields(dtype, child, value, out);
            }
        } else {
            let mut left = FxHashSet::default();
            let mut right = FxHashSet::default();
            required_fields(dtype, expr.child(0), value, &mut left);
            required_fields(dtype, expr.child(1), value, &mut right);
            out.extend(left.intersection(&right).copied());
        }
    } else if (expr.is::<IsNotNull>() && value == Some(true))
        || (expr.is::<IsNull>() && value == Some(false))
        || (expr.is::<Between>() && value != Some(true))
    {
        required_fields(dtype, expr.child(0), None, out);
    } else if expr.is::<Between>() || expr.as_scalar().is_some_and(|f| f.signature().is_strict()) {
        for child in expr.children() {
            required_fields(dtype, child, None, out);
        }
    }
}

struct Estimator<'a, F> {
    input: Cardinality,
    dtype: &'a DType,
    lookup: F,
    cache: FxHashMap<FieldOrdinal, ColumnFacts>,
    symbols: FxHashMap<String, i128>,
}

// Keep comparisons in field coordinates until we have combined overlapping
// constraints. Across fields we lack joint statistics, so use the smallest
// marginal for AND and the largest for OR (complete correlation).
enum Term {
    Field(FieldOrdinal, Selection),
    Rows(u64),
}

#[derive(Default)]
struct Group {
    union: bool,
    fields: FxHashMap<FieldOrdinal, Selection>,
    other: Option<u64>,
}

impl Group {
    fn include(&mut self, rows: u64) {
        self.other = Some(match self.other {
            Some(old) if self.union => old.max(rows),
            Some(old) => old.min(rows),
            None => rows,
        });
    }
}

impl<F: FnMut(FieldOrdinal) -> ColumnFacts> Estimator<'_, F> {
    fn facts(&mut self, field: FieldOrdinal) -> &ColumnFacts {
        self.cache.entry(field).or_insert_with(|| {
            let mut facts = (self.lookup)(field);
            if !self.dtype.is_nullable()
                && self
                    .dtype
                    .as_struct_fields_opt()
                    .and_then(|s| s.field_by_index(field.0))
                    .is_some_and(|f| !f.is_nullable())
            {
                facts.nulls = Some(0);
            }
            if let Some(dtype) = self
                .dtype
                .as_struct_fields_opt()
                .and_then(|s| s.field_by_index(field.0))
                && !super::is_float(&dtype)
            {
                facts.domain.kinds &= !NAN;
            }
            facts
                .domain
                .restrict_counts(facts.nulls, None, self.input.exact_rows());
            if facts.distinct.is_some() {
                facts.distinct = facts.distinct(Cardinality::Estimate(self.input.rows()));
            }
            facts
        })
    }

    fn finish(&mut self, mut group: Group) -> Term {
        let fields = std::mem::take(&mut group.fields);
        let single = fields.len() == 1 && group.other.is_none();
        // Under complete correlation the narrowest conjunct determines
        // the estimate. Keep its coordinates for an enclosing OR, so that
        // (x=1 AND ...) OR (x=2 AND ...) counts disjoint arms separately.
        // A tie between fields gives us no single limiting domain.
        let mut limiting = None;
        for (field, set) in fields {
            if single {
                return Term::Field(field, set);
            }
            let rows = set.estimate(self.input.rows(), self.facts(field));
            if !group.union && group.other.is_none_or(|n| rows <= n) {
                limiting = (group.other != Some(rows)).then_some(Term::Field(field, set));
            }
            group.include(rows);
        }
        limiting.unwrap_or(Term::Rows(group.other.unwrap_or(self.input.rows())))
    }

    fn include(group: &mut Group, term: Term) {
        match term {
            Term::Rows(n) => group.include(n),
            Term::Field(field, set) => match group.fields.entry(field) {
                Entry::Occupied(mut e) => e.get_mut().combine(set, group.union),
                Entry::Vacant(e) => {
                    e.insert(set);
                }
            },
        }
    }

    // Symbols have no lexical ordering. Only equality and membership
    // can use these coordinates.
    fn symbol(&mut self, text: &str) -> i128 {
        let id = self.symbols.len() as i128;
        *self.symbols.entry(text.to_owned()).or_insert(id)
    }

    fn selection(&mut self, field: FieldOrdinal, term: Restriction<'_>) -> Option<Selection> {
        let dtype = self.dtype.as_struct_fields_opt()?.field_by_index(field.0)?;
        let coordinate = |v: &Scalar| ColumnFacts::coordinate(&dtype, v);
        Some(match term {
            Restriction::Validity(null) => Selection::validity(null),
            Restriction::Pattern(negative) => Selection::typical(negative),
            Restriction::Between((a, lo), (b, hi), negative) => {
                let mut set = Selection::comparison(a, coordinate(lo)?);
                set.combine(Selection::comparison(b, coordinate(hi)?), negative);
                set
            }
            Restriction::Membership(keys, negative) => {
                let bounds = self.facts(field).domain.clone();
                let points = keys.coordinates(&bounds, |s| {
                    if let Some(text) = s.as_utf8_opt().and_then(|s| s.value()) {
                        return Some(self.symbol(text.as_str()));
                    }
                    coordinate(s)
                })?;
                Selection::membership(points, negative)
            }
            Restriction::Comparison(op, v) => {
                let mut point = coordinate(v);
                if matches!(op, CompareOperator::Eq | CompareOperator::NotEq)
                    && let Some(text) = v.as_utf8_opt().and_then(|s| s.value())
                    && self.facts(field).distinct.is_some()
                {
                    point = Some(self.symbol(text.as_str()));
                }
                point.map_or_else(
                    || Selection::opaque_comparison(op),
                    |x| Selection::comparison(op, x),
                )
            }
        })
    }
}

impl<F: FnMut(FieldOrdinal) -> ColumnFacts> Reader for Estimator<'_, F> {
    type Group = Group;
    fn column(&mut self, expr: &BoundExpression) -> Option<usize> {
        let name = expr.as_opt::<GetItem>()?;
        if !expr.child(0).is_root() {
            return None;
        }
        let i = self.dtype.as_struct_fields_opt()?.find(name)?;
        self.facts(FieldOrdinal(i));
        Some(i)
    }
    fn domain(&self, i: usize) -> &Domain {
        &self.cache[&FieldOrdinal(i)].domain
    }
    fn record(
        &mut self,
        group: &mut Group,
        union: bool,
        truth: Truth,
        term: Option<(usize, Restriction<'_>)>,
    ) {
        group.union = union;
        if let Some(pass) = truth.decision() {
            if pass == union {
                group.include(if pass { self.input.rows() } else { 0 });
            }
            return;
        }
        if let Some((i, term)) = term {
            let field = FieldOrdinal(i);
            let set = if truth == Truth::YES.union(Truth::NULL)
                && match &term {
                    Restriction::Comparison(..) | Restriction::Pattern(_) => true,
                    Restriction::Between((_, a), (_, b), _) => !a.is_null() && !b.is_null(),
                    _ => false,
                } {
                Some(Selection::validity(false))
            } else {
                self.selection(field, term)
            };
            if let Some(set) = set {
                Self::include(group, Term::Field(field, set));
                return;
            }
        }
        group.include(unknown(self.input.rows()));
    }
    fn merge(&mut self, group: &mut Group, union: bool, child: Group, truth: Truth) {
        group.union = union;
        if truth.decision().is_some() {
            self.record(group, union, truth, None);
        } else {
            Self::include(group, self.finish(child));
        }
    }
}

#[cfg(test)]
mod tests;
