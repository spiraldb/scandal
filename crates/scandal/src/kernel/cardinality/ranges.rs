//! A union of half-open intervals on one field, plus SQL NULL membership.
//! Widen i128 coefficients before forming exclusive endpoints. A domain has
//! at most 2^128 points, so even a u64 row weight fits in the wide product.

use super::ColumnFacts;
use crate::plan::CompareOperator;
use std::ops::Range;
use vortex_array::dtype::i256;

#[derive(Debug)]
pub(crate) struct Selection {
    values: Values,
    nulls: bool,
}

// Bound normalization work for long chains of disjoint ORs or exclusions.
// On overflow discard the entire range set rather than costing a prefix.
const MAX_SPANS: usize = 64;

#[derive(Debug)]
enum Values {
    Ranges(Vec<Range<i256>>),
    Typical { negated: bool, singleton: bool },
}

fn universe() -> Range<i256> {
    i256::from_i128(i128::MIN)..i256::from_i128(i128::MAX) + i256::ONE
}

impl Selection {
    pub fn validity(want_null: bool) -> Self {
        Self {
            values: Values::Ranges(if want_null { vec![] } else { vec![universe()] }),
            nulls: want_null,
        }
    }

    pub fn comparison(op: CompareOperator, value: i128) -> Self {
        let v = i256::from_i128(value);
        let all = universe();
        let spans = match op {
            CompareOperator::Eq => vec![v..v + i256::ONE],
            CompareOperator::NotEq => vec![all.start..v, v + i256::ONE..all.end],
            CompareOperator::Gt => vec![v + i256::ONE..all.end],
            CompareOperator::Gte => vec![v..all.end],
            CompareOperator::Lt => vec![all.start..v],
            CompareOperator::Lte => vec![all.start..v + i256::ONE],
        };
        Self {
            values: Values::Ranges(spans.into_iter().filter(|s| !s.is_empty()).collect()),
            nulls: false,
        }
    }

    // Normalize a literal list once, including duplicates. Complement only
    // the non-null domain for NOT IN.
    pub fn membership(mut keys: Vec<i128>, negated: bool) -> Self {
        keys.sort_unstable();
        keys.dedup();
        let mut start = universe().start;
        let mut spans = Vec::new();
        for key in keys {
            let v = i256::from_i128(key);
            if negated {
                if start < v {
                    spans.push(start..v);
                }
                start = v + i256::ONE;
            } else {
                spans.push(v..v + i256::ONE);
            }
        }
        if negated && start < universe().end {
            spans.push(start..universe().end);
        }
        Self {
            values: Values::Ranges(spans),
            nulls: false,
        }
    }

    pub fn typical(negated: bool) -> Self {
        Self {
            values: Values::Typical {
                negated,
                singleton: false,
            },
            nulls: false,
        }
    }

    pub fn opaque_comparison(op: CompareOperator) -> Self {
        Self {
            values: Values::Typical {
                negated: op == CompareOperator::NotEq,
                singleton: op == CompareOperator::Eq,
            },
            nulls: false,
        }
    }

    pub fn combine(&mut self, other: Self, union: bool) {
        self.nulls = if union {
            self.nulls || other.nulls
        } else {
            self.nulls && other.nulls
        };
        // Empty and universal domains apply even to opaque string matches.
        if let Some(all) = self.values.constant() {
            if all != union {
                self.values = other.values;
            }
            return;
        }
        if let Some(all) = other.values.constant() {
            if all == union {
                self.values = other.values;
            }
            return;
        }
        match (&mut self.values, other.values) {
            (Values::Ranges(left), Values::Ranges(right)) => {
                // Bound growth from normalization, without discarding a literal
                // set just because the intersection still contains many keys.
                let budget = MAX_SPANS.max(left.len()).max(right.len());
                combine_ranges(left, right, union);
                if left.len() > budget {
                    self.values = Values::Typical {
                        negated: false,
                        singleton: false,
                    };
                }
            }
            (
                Values::Typical {
                    negated: a,
                    singleton,
                },
                Values::Typical {
                    negated: b,
                    singleton: other,
                },
            ) => {
                *singleton = !union && (*singleton || other);
                *a = if union { *a || b } else { *a && b };
            }
            _ => {
                self.values = Values::Typical {
                    negated: false,
                    singleton: false,
                }
            }
        }
    }

    /// Count equality and IN keys, excluding impossible numeric literals.
    /// A partial range is still priced from its coordinates.
    pub fn counted_keys(&self, facts: &ColumnFacts) -> Option<(u64, u64)> {
        let n = facts.distinct?.rows();
        let Values::Ranges(spans) = &self.values else {
            return None;
        };
        if n == 0
            || self.nulls
            || spans.is_empty()
            || !spans.iter().all(|r| r.end == r.start + i256::ONE)
        {
            return None;
        }
        let bounds = facts.bounds();
        let selected = spans
            .iter()
            .filter(|r| {
                bounds.is_none_or(|(lo, hi)| {
                    i256::from_i128(lo) <= r.start && r.start <= i256::from_i128(hi)
                })
            })
            .count() as u64;
        Some((selected.min(n), n))
    }

    pub fn distinct(&self, before: Option<u64>, facts: &ColumnFacts) -> Option<u64> {
        if let Some((keys, _)) = self.counted_keys(facts) {
            return Some(keys);
        }
        if matches!(
            self.values,
            Values::Typical {
                singleton: true,
                ..
            }
        ) {
            return Some(before.unwrap_or(1).min(1));
        }
        if let Some(n) = before
            && self.values.domain(facts).is_some()
        {
            return Some(self.values.estimate(n, facts));
        }
        // Equality and IN still constrain keys when no endpoints are known.
        let Values::Ranges(spans) = &self.values else {
            return before;
        };
        let width = spans
            .iter()
            .fold(i256::ZERO, |sum, r| sum + r.end - r.start);
        let cap = width.maybe_i128().and_then(|v| u64::try_from(v).ok());
        match (before, cap) {
            (Some(n), Some(k)) => Some(n.min(k)),
            _ => before.or(cap),
        }
    }

    pub fn estimate(&self, rows: u64, facts: &ColumnFacts) -> u64 {
        let known = facts.nulls.filter(|&n| n <= rows);
        let non_null = rows - known.unwrap_or(0);
        let count = if let Some((keys, n)) = self.counted_keys(facts) {
            u64::try_from((u128::from(non_null) * u128::from(keys)).div_ceil(u128::from(n)))
                .unwrap_or(non_null)
        } else {
            self.values.estimate(non_null, facts)
        };
        if self.nulls {
            count
                .saturating_add(known.unwrap_or_else(|| super::unknown(rows)))
                .min(rows)
        } else {
            count
        }
    }
}

impl Values {
    // Only interpolate ranges. A sparse sample gives no frequency for
    // individual keys. Equality and IN use the distinct count when known.
    fn domain(&self, facts: &ColumnFacts) -> Option<(i128, i128)> {
        facts.bounds().or_else(|| match self {
            Self::Ranges(spans) if spans.iter().any(|r| r.end != r.start + i256::ONE) => {
                facts.sampled_range
            }
            _ => None,
        })
    }

    fn constant(&self) -> Option<bool> {
        match self {
            Self::Ranges(spans) if spans.is_empty() => Some(false),
            Self::Ranges(spans) if spans == &[universe()] => Some(true),
            _ => None,
        }
    }

    fn estimate(&self, non_null: u64, facts: &ColumnFacts) -> u64 {
        if let Some(all) = self.constant() {
            return if all { non_null } else { 0 };
        }
        let fallback = |negated: bool| {
            let positive = super::unknown(non_null);
            if negated && facts.nulls.is_some() {
                non_null - positive
            } else {
                positive
            }
        };
        let spans = match self {
            Self::Typical { negated, .. } => return fallback(*negated),
            Self::Ranges(spans) => spans,
        };
        let Some((lo, hi)) = self.domain(facts) else {
            let all = universe();
            return fallback(
                spans.first().is_some_and(|r| r.start == all.start)
                    && spans.last().is_some_and(|r| r.end == all.end),
            );
        };
        let start = i256::from_i128(lo);
        let end = i256::from_i128(hi) + i256::ONE;
        let width = end - start;
        let overlap = spans.iter().fold(i256::ZERO, |total, r| {
            total + (r.end.min(end) - r.start.max(start)).max(i256::ZERO)
        });
        debug_assert!(overlap <= width);
        if overlap == i256::ZERO && facts.bounds().is_none() {
            // A sample cannot rule out the unseen part of a listing.
            return non_null.min(1);
        }
        let product = overlap * i256::from_i128(i128::from(non_null));
        ((product + width - i256::ONE) / width)
            .maybe_i128()
            .and_then(|n| u64::try_from(n).ok())
            .unwrap_or(non_null)
    }
}

fn combine_ranges(left: &mut Vec<Range<i256>>, right: Vec<Range<i256>>, union: bool) {
    if union {
        left.extend(right);
        left.sort_unstable_by_key(|r| r.start);
        left.dedup_by(|later, earlier| {
            // Adjacent equalities retain their identity when priced by key count.
            if earlier.end <= later.start {
                return false;
            }
            earlier.end = earlier.end.max(later.end);
            true
        });
    } else {
        let mut spans = Vec::new();
        let mut rhs = right.iter().peekable();
        for left in left.iter() {
            while let Some(right) = rhs.peek() {
                if right.start >= left.end {
                    break;
                }
                let intersection = left.start.max(right.start)..left.end.min(right.end);
                if !intersection.is_empty() {
                    spans.push(intersection);
                }
                if right.end > left.end {
                    break;
                }
                rhs.next();
            }
        }
        *left = spans;
    }
}
