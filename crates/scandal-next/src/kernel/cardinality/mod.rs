//! Planning cardinality in live rows. These estimates never authorize pruning,
//! change a physical row domain or consume execution-time selectivity samples.

mod domain;
mod facts;
mod group_by;
mod ranges;

pub use domain::ScanEstimate;
pub use facts::ColumnFacts;
pub use group_by::AtomicGroupByCardinalityPolicy;
#[cfg(test)]
pub use group_by::{GroupByCardinalityConfig, GroupByCardinalityPolicy};
use ranges::Selection;
use rustc_hash::FxHashMap;
use std::collections::hash_map::Entry;

use vortex_array::dtype::DType;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::not::Not;
use vortex_expr::Expression;
use vortex_functions::between::Between;
use vortex_functions::is_null::IsNull;
use vortex_functions::like::Like;
use vortex_functions::list_contains::{InList, ListContains};

use crate::plan::{BooleanOperator, CompareOperator, FieldOrdinal};

/// Live rows in the relation exposed to a query optimizer. Only an exact
/// count can also be used as an upper bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cardinality {
    /// The complete relation has this many rows.
    Exact(u64),
    /// A planning estimate. Even a very selective filter can produce rows.
    Estimate(u64),
}

impl From<u64> for Cardinality {
    /// A host-supplied row hint carries no proof of exactness.
    fn from(rows: u64) -> Self {
        Self::Estimate(rows)
    }
}

impl Cardinality {
    /// The count or planning hint, including zero for an unknown extent.
    #[must_use]
    pub const fn rows(self) -> u64 {
        match self {
            Self::Exact(n) | Self::Estimate(n) => n,
        }
    }

    /// Only a count of the live relation can justify an exact answer.
    #[must_use]
    pub const fn exact_rows(self) -> Option<u64> {
        match self {
            Self::Exact(n) => Some(n),
            Self::Estimate(_) => None,
        }
    }

    /// Combine disjoint inputs. Overflow cannot yield an exact answer.
    #[must_use]
    pub fn concat(self, other: Self) -> Self {
        if let (Self::Exact(a), Self::Exact(b)) = (self, other)
            && let Some(n) = a.checked_add(b)
        {
            return Self::Exact(n);
        }
        Self::Estimate(self.rows().saturating_add(other.rows()))
    }

    /// Extrapolate a representative input without discovering siblings.
    /// A zero count of siblings supplied by a pathless host means one root.
    #[must_use]
    pub fn extrapolate(self, inputs: u64) -> Self {
        if inputs <= 1 {
            self
        } else {
            Self::Estimate(self.rows().max(1).saturating_mul(inputs))
        }
    }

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
            rows: self.rows(),
            dtype,
            lookup: facts,
            cache: FxHashMap::default(),
            symbols: FxHashMap::default(),
        };
        let mut group = Group::default();
        let mut output = self;
        if predicates.peek().is_some() && self != Self::Exact(0) {
            for predicate in predicates {
                estimator.collect(predicate, false, &mut group);
            }
            let mut rows = group.other.unwrap_or(self.rows());
            // Repeated predicates on a key have already been combined.
            // For distinct fields with explicit population evidence model
            // independent draws. Unpriced predicates retain the tightest
            // marginal, so missing evidence cannot multiply discounts.
            let mut draws = self.rows();
            for (&field, set) in &group.fields {
                let facts = estimator.facts(field);
                let marginal = set.estimate(self.rows(), facts);
                if set.counted_keys(facts).is_some() && self.rows() > 0 {
                    draws = u64::try_from(
                        (u128::from(draws) * u128::from(marginal))
                            .div_ceil(u128::from(self.rows())),
                    )
                    .unwrap_or(draws);
                }
                rows = rows.min(marginal);
            }
            rows = rows.min(draws);
            output = Self::Estimate(rows.max(1));
        }
        ScanEstimate {
            input: self,
            output,
            fields: group.fields,
        }
    }
}

// Planning prior for a predicate without a usable domain or distribution.
fn unknown(rows: u64) -> u64 {
    rows.div_ceil(5)
}

struct Estimator<'a, F> {
    rows: u64,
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
    fn field(&self, expr: &Expression) -> Option<FieldOrdinal> {
        let name = expr.as_opt::<GetItem>()?;
        if !expr.children().first()?.is_root() {
            return None;
        }
        self.dtype
            .as_struct_fields_opt()?
            .find(name)
            .map(FieldOrdinal)
    }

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
            if facts.distinct.is_some() {
                facts.distinct = facts.distinct(Cardinality::Estimate(self.rows));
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
            let rows = set.estimate(self.rows, self.facts(field));
            if !group.union && group.other.is_none_or(|n| rows <= n) {
                limiting = (group.other != Some(rows)).then_some(Term::Field(field, set));
            }
            group.include(rows);
        }
        limiting.unwrap_or(Term::Rows(group.other.unwrap_or(self.rows)))
    }

    // Carry polarity through the expression. Complementing a row count
    // directly would turn SQL NULL into TRUE.
    fn collect(&mut self, expr: &Expression, negated: bool, group: &mut Group) {
        if expr.as_opt::<Not>().is_some()
            && let [child] = expr.children()
        {
            self.collect(child, !negated, group);
            return;
        }
        let term = if let Some(op) = expr.as_opt::<Boolean>() {
            let union = (*op == BooleanOperator::Or) ^ negated;
            if group.union == union {
                for child in expr.children() {
                    self.collect(child, negated, group);
                }
                return;
            }
            let mut nested = Group {
                union,
                ..Default::default()
            };
            for child in expr.children() {
                self.collect(child, negated, &mut nested);
            }
            self.finish(nested)
        } else {
            self.atomic(expr, negated)
                .unwrap_or(Term::Rows(unknown(self.rows)))
        };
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

    // Intern equality literals for this estimate only. The coordinates
    // have no lexical order and never participate in range comparisons.
    fn symbol(&mut self, text: &str) -> i128 {
        let id = self.symbols.len() as i128;
        *self.symbols.entry(text.to_owned()).or_insert(id)
    }

    fn atomic(&mut self, expr: &Expression, negated: bool) -> Option<Term> {
        if let Some(value) = expr.as_opt::<Literal>() {
            let keep = value.as_bool_opt()?.value() == Some(!negated);
            return Some(Term::Rows(if keep { self.rows } else { 0 }));
        }
        if let [arg] = expr.children() {
            let null = expr.as_opt::<IsNull>().is_some();
            if null || expr.as_opt::<IsNotNull>().is_some() {
                return Some(Term::Field(
                    self.field(arg)?,
                    Selection::validity(null ^ negated),
                ));
            }
        }
        if let Some(opts) = expr.as_opt::<Like>()
            && let [col, pattern] = expr.children()
        {
            let field = self.field(col)?;
            let pattern = pattern.as_opt::<Literal>()?;
            if pattern.is_null() {
                return Some(Term::Rows(0));
            }
            let negative = opts.negated ^ negated;
            if pattern.as_utf8_opt()?.value()?.as_str() == "%" {
                return Some(if negative {
                    Term::Rows(0)
                } else {
                    Term::Field(field, Selection::validity(false))
                });
            }
            return Some(Term::Field(field, Selection::typical(negative)));
        }
        let literal = |field: FieldOrdinal, expr: &Expression| {
            let dtype = self.dtype.as_struct_fields_opt()?.field_by_index(field.0)?;
            ColumnFacts::coordinate(&dtype, expr.as_opt::<Literal>()?)
        };
        if let Some(opts) = expr.as_opt::<Between>()
            && let [value, low, high] = expr.children()
        {
            let field = self.field(value)?;
            let lower = if opts.lower_strict.is_strict() {
                CompareOperator::Gt
            } else {
                CompareOperator::Gte
            };
            let upper = if opts.upper_strict.is_strict() {
                CompareOperator::Lt
            } else {
                CompareOperator::Lte
            };
            let mut set = Selection::comparison(
                if negated { lower.inverse() } else { lower },
                literal(field, low)?,
            );
            set.combine(
                Selection::comparison(
                    if negated { upper.inverse() } else { upper },
                    literal(field, high)?,
                ),
                negated,
            );
            return Some(Term::Field(field, set));
        }
        if let [a, b] = expr.children()
            && (expr.is::<InList>() || expr.is::<ListContains>())
        {
            let (needle, list) = if expr.is::<InList>() { (a, b) } else { (b, a) };
            let field = self.field(needle)?;
            let dtype = self.dtype.as_struct_fields_opt()?.field_by_index(field.0)?;
            let values = list.as_opt::<Literal>()?.as_list_opt()?.elements()?;
            if negated && values.iter().any(|v| v.is_null()) {
                return Some(Term::Rows(0));
            }
            let mut keys = Vec::with_capacity(values.len());
            for value in values.iter().filter(|v| !v.is_null()) {
                if matches!(dtype, DType::Utf8(_)) {
                    let text = value.as_utf8_opt()?.value()?;
                    if self
                        .facts(field)
                        .string_bounds()
                        .is_none_or(|(lo, hi)| lo <= text.as_str() && text.as_str() <= hi)
                    {
                        keys.push(self.symbol(text.as_str()));
                    }
                } else {
                    keys.push(ColumnFacts::coordinate(&dtype, value)?);
                }
            }
            return Some(Term::Field(field, Selection::membership(keys, negated)));
        }
        let [lhs, rhs] = expr.children() else {
            return None;
        };
        let op = expr.as_opt::<Compare>()?.operator();
        let op = if negated { op.inverse() } else { op };
        let (field, op, rhs) = if let Some(field) = self.field(lhs) {
            (field, op, rhs)
        } else {
            (self.field(rhs)?, op.swap(), lhs)
        };
        if rhs.as_opt::<Literal>().is_some_and(|v| v.is_null()) {
            return Some(Term::Rows(0));
        }
        if matches!(op, CompareOperator::Eq | CompareOperator::NotEq)
            && let Some(text) = rhs.as_opt::<Literal>().and_then(|s| s.as_utf8_opt())
            && self.facts(field).distinct.is_some()
        {
            let text = text.value()?;
            if self
                .facts(field)
                .string_bounds()
                .is_none_or(|(lo, hi)| lo < hi && lo <= text.as_str() && text.as_str() <= hi)
            {
                return Some(Term::Field(
                    field,
                    Selection::comparison(op, self.symbol(text.as_str())),
                ));
            }
        }
        if let Some(text) = rhs.as_opt::<Literal>().and_then(|s| s.as_utf8_opt())
            && let Some((lo, hi)) = self.facts(field).string_bounds()
        {
            let value = text.value()?;
            let v = value.as_str();
            let all = match op {
                CompareOperator::Eq if v < lo || v > hi => false,
                CompareOperator::NotEq if v < lo || v > hi => true,
                CompareOperator::Eq if lo == hi => true,
                CompareOperator::NotEq if lo == hi => false,
                CompareOperator::Lt if hi < v || lo >= v => hi < v,
                CompareOperator::Lte if hi <= v || lo > v => hi <= v,
                CompareOperator::Gt if lo > v || hi <= v => lo > v,
                CompareOperator::Gte if lo >= v || hi < v => lo >= v,
                _ => {
                    return Some(Term::Field(field, Selection::opaque_comparison(op)));
                }
            };
            return Some(if all {
                Term::Field(field, Selection::validity(false))
            } else {
                Term::Rows(0)
            });
        }
        Some(Term::Field(
            field,
            match literal(field, rhs) {
                Some(value) => Selection::comparison(op, value),
                None if rhs.as_opt::<Literal>().is_some() => Selection::opaque_comparison(op),
                None => return None,
            },
        ))
    }
}

#[cfg(test)]
mod tests;
