//! Distinct non-null keys. An inferred population may affect join order,
//! but it never supplies bounds, proves uniqueness or authorizes pruning.

use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;

use super::{Cardinality, ColumnFacts, Selection};
use crate::plan::FieldOrdinal;

impl Cardinality {
    /// Extrapolate the mean of both ends without rounding each file.
    #[must_use]
    pub fn listing(first: u64, last: u64, files: u64) -> Self {
        let total = (u128::from(first) + u128::from(last))
            .saturating_mul(u128::from(files))
            .div_ceil(2);
        Self::Estimate(u64::try_from(total).unwrap_or(u64::MAX).max(1))
    }
}

impl ColumnFacts {
    /// One count covering the entire field. Counts from overlapping
    /// zones cannot be added.
    #[must_use]
    pub fn with_distinct(mut self, count: Option<u64>) -> Self {
        self.distinct = count.map(Cardinality::Exact);
        self
    }

    /// Keep physical key counts as estimates when the snapshot can
    /// hide records. Only a zero null count survives arbitrary deletes.
    #[must_use]
    pub fn after_deletes(mut self) -> Self {
        self.distinct = self.distinct.map(|n| Cardinality::Estimate(n.rows()));
        self.nulls = self.nulls.filter(|n| *n == 0);
        self.exact_extrema = false;
        self
    }

    /// Combine measured counts only across disjoint domains. Missing
    /// counts leave the range available for inference.
    #[must_use]
    pub fn from_counted_zones(
        dtype: &DType,
        nulls: Option<u64>,
        zones: impl IntoIterator<Item = (Option<u64>, Option<u64>, Option<(Scalar, Scalar)>)>,
    ) -> Self {
        let mut facts = zones
            .into_iter()
            .map(|(count, hint, pair)| {
                let mut zone = Self::from_zones(dtype, None, [pair]).with_distinct(count);
                if count.is_none() {
                    // Dictionaries can repeat entries across chunks. Even a
                    // hinted population must fit in its own interval before
                    // the overlap with another zone can be estimated.
                    zone.distinct = hint.filter(|&n| n > 0).map(|n| {
                        let capacity = zone.bounds.and_then(Self::span).unwrap_or(u64::MAX);
                        Cardinality::Estimate(n.min(capacity))
                    });
                }
                zone
            })
            .reduce(Self::concat)
            .unwrap_or_default();
        facts.nulls = if dtype.is_nullable() { nulls } else { Some(0) };
        facts
    }

    /// The ends of an ordered listing observe growth directly. Recurring
    /// keys share an envelope. The span informs selectivity but
    /// supplies no proof, even for a listing of just two files.
    #[must_use]
    pub fn sample(self, last: Self, files: u64) -> Self {
        let separate = self.disjoint(&last);
        let pair = self.concat(last);
        let keys = match pair.distinct {
            Some(n) if separate => Some(n.rows().saturating_mul(files).div_ceil(2)),
            Some(n) => Some(n.rows()),
            None => pair.bounds.and_then(Self::span),
        };
        Self {
            distinct: keys.map(Cardinality::Estimate),
            sampled_range: pair.bounds,
            ..Self::default()
        }
    }

    pub(super) fn span((lo, hi): (i128, i128)) -> Option<u64> {
        u64::try_from(hi.checked_sub(lo)?).ok()?.checked_add(1)
    }

    /// Non-null keys before selection. Only a measured count on an
    /// exact input is exact. A sparse span is not evidence of uniqueness.
    #[must_use]
    pub fn distinct(&self, input: Cardinality) -> Option<Cardinality> {
        let rows = input.rows();
        if rows == 0 {
            return input.exact_rows().map(Cardinality::Exact);
        }
        let values = rows.checked_sub(self.nulls.unwrap_or(0))?;
        if values == 0 {
            return Some(Cardinality::Estimate(0));
        }
        if let Some(count) = self.distinct {
            return match (count, input) {
                (Cardinality::Exact(n), Cardinality::Exact(_)) if n <= values => Some(count),
                (Cardinality::Exact(n), _) => Some(Cardinality::Estimate(n.min(values))),
                (Cardinality::Estimate(n), _) => (n <= values).then_some(count),
            };
        }
        if self.string_bounds().is_some_and(|(lo, hi)| lo == hi) {
            return Some(Cardinality::Estimate(1));
        }
        self.estimated_integer_distinct(rows)
            .map(Cardinality::Estimate)
    }

    /// Estimate distinct integer keys by the population of a contiguous
    /// domain. This also covers the dimension side of a join, where there
    /// can be one row per key. If the range cannot be populated, leave the
    /// estimate unknown. Clamping a sparse range to the number of rows
    /// would suggest uniqueness. This estimate never proves uniqueness.
    #[must_use]
    pub fn estimated_integer_distinct(&self, rows: u64) -> Option<u64> {
        let span = Self::span(self.bounds?)?;
        let values = rows.checked_sub(self.nulls.unwrap_or(0))?;
        (span != 0 && span <= values).then_some(span)
    }
}

/// The scan population and per-key restrictions after static pushdown.
pub struct ScanEstimate {
    pub(super) input: Cardinality,
    pub(super) output: Cardinality,
    pub(super) fields: FxHashMap<FieldOrdinal, Selection>,
}

impl ScanEstimate {
    /// Surviving rows before any host limit.
    #[must_use]
    pub fn cardinality(&self) -> Cardinality {
        self.output
    }

    /// Non-null output keys. A condition on this field restricts its
    /// coordinates. Other predicates and a limit cap the population.
    #[must_use]
    pub fn distinct(
        &self,
        field: FieldOrdinal,
        facts: &ColumnFacts,
        limit: Option<u64>,
    ) -> Option<Cardinality> {
        let before = facts.distinct(self.input);
        let rows = self.output.rows().min(limit.unwrap_or(u64::MAX));
        if self.input == self.output && self.fields.is_empty() && rows == self.input.rows() {
            return before;
        }
        let keys = match self.fields.get(&field) {
            Some(set) => set.distinct(before.map(Cardinality::rows), facts)?,
            None => before?.rows(),
        };
        Some(Cardinality::Estimate(rows.min(keys)))
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, Nullability, PType, StructFields};
    use vortex_expr::{and, col, eq, gt_eq, lit, lt, or};
    use vortex_functions::expr::is_null;

    use super::Cardinality::{Estimate, Exact};
    use super::{ColumnFacts, FieldOrdinal};
    use crate::kernel::cardinality::tests::{bounds, schema};

    #[test]
    fn output_domains_match_distinct_non_null_keys() {
        let schema = schema();
        let field = FieldOrdinal(0);
        for copies in [1, 2, 11] {
            let data = (0_i64..17)
                .flat_map(|x| std::iter::repeat_n(Some(x), copies))
                .chain([None; 3])
                .collect::<Vec<_>>();
            let input = Exact(data.len() as u64);
            let facts = ColumnFacts {
                nulls: Some(3),
                ..bounds(0, 16)
            };
            for lo in -1_i64..=17 {
                for hi in -1_i64..=17 {
                    let keep = or(
                        is_null(col("x")),
                        and(gt_eq(col("x"), lit(lo)), lt(col("x"), lit(hi))),
                    );
                    let estimate = input.estimate(&schema, [&keep], |_| facts.clone());
                    let mut keys = data
                        .iter()
                        .flatten()
                        .copied()
                        .filter(|&x| lo <= x && x < hi)
                        .collect::<Vec<_>>();
                    let expected = keys.len() as u64 + 3;
                    keys.dedup();
                    assert_eq!(estimate.cardinality(), Estimate(expected));
                    assert_eq!(facts.distinct(input), Some(Estimate(17)));
                    assert_eq!(
                        estimate.distinct(field, &facts, None),
                        Some(Estimate(keys.len() as u64))
                    );
                    assert_eq!(
                        estimate.distinct(FieldOrdinal(1), &facts, None),
                        Some(Estimate(expected.min(17)))
                    );
                }
            }
        }
    }

    #[test]
    fn listing_ends_supply_counts_but_cannot_authorize_pruning() {
        assert_eq!(super::Cardinality::listing(5, 2, 5), Estimate(18));
        let recurring = bounds(1, 9).sample(bounds(2, 10), 5);
        assert_eq!(recurring.distinct(Estimate(40)), Some(Estimate(10)));
        assert_eq!(recurring.distinct(Estimate(9)), None);
        assert_eq!(recurring.integer_bounds(), None);
        assert_eq!(recurring.null_count(), None);
        let window = and(gt_eq(col("x"), lit(3_i64)), lt(col("x"), lit(6_i64)));
        let scan = Estimate(40).estimate(&schema(), [&window], |_| recurring.clone());
        assert_eq!(scan.cardinality(), Estimate(12));
        assert_eq!(
            scan.distinct(FieldOrdinal(0), &recurring, None),
            Some(Estimate(3))
        );
        let nullable = or(eq(col("x"), lit(5_i64)), is_null(col("x")));
        let scan = Estimate(40).estimate(&schema(), [&nullable], |_| recurring.clone());
        assert_eq!(
            scan.distinct(FieldOrdinal(0), &recurring, None),
            Some(Estimate(1))
        );
        let growing = bounds(1, 4).sample(bounds(17, 20), 5);
        assert_eq!(growing.distinct(Estimate(40)), Some(Estimate(20)));
        let missing = bounds(1, 4).sample(ColumnFacts::default(), 5);
        assert_eq!(missing.distinct(Estimate(40)), None);
        let sparse = bounds(1, 1000).with_distinct(Some(7));
        assert_eq!(sparse.distinct(Exact(20)), Some(Exact(7)));
        let scan = Exact(20).estimate(&schema(), [&eq(col("x"), lit(1_i64))], |_| sparse.clone());
        assert_eq!(
            scan.distinct(FieldOrdinal(0), &sparse, None),
            Some(Estimate(1))
        );
    }

    #[test]
    fn shared_keys_cannot_outnumber_the_intersection() {
        // Enumerate actual sets, including holes. The estimated union is
        // the smallest compatible with both counts and both intervals.
        let facts = |mask: u8| {
            let lo = i128::from(mask.trailing_zeros());
            let hi = i128::from(u8::BITS - 1 - mask.leading_zeros());
            bounds(lo, hi).with_distinct(Some(u64::from(mask.count_ones())))
        };
        for a in 1_u8..64 {
            for b in 1_u8..64 {
                let union = facts(a).concat(facts(b)).distinct(Exact(12)).unwrap();
                let actual = u64::from((a | b).count_ones());
                assert!(union.rows() <= actual);
                let dense = |x: u8| (x >> x.trailing_zeros()).wrapping_add(1).is_power_of_two();
                if dense(a) && dense(b) || union.exact_rows().is_some() {
                    assert_eq!(union.rows(), actual);
                }
            }
        }
    }

    #[test]
    fn repeated_dictionary_entries_cannot_expand_the_key_interval() {
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let zone = |lo: i64| (None, Some(20), Some((lo.into(), (lo + 9).into())));
        for start in 0_u32..=10 {
            let facts =
                ColumnFacts::from_counted_zones(&dtype, None, [zone(0), zone(i64::from(start))]);
            assert_eq!(
                facts.distinct(Exact(100)),
                Some(Estimate(10 + u64::from(start)))
            );
        }
    }

    #[test]
    fn only_live_disjoint_measurements_add_exactly() {
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let pair = |a: i64, b: i64| (Some(2), None, Some((a.into(), b.into())));
        let distinct =
            ColumnFacts::from_counted_zones(&dtype, Some(1), [pair(1, 100), pair(101, 200)]);
        assert_eq!(distinct.distinct(Exact(200)), Some(Exact(4)));
        let surviving = distinct.after_deletes();
        assert_eq!(surviving.distinct(Exact(199)), Some(Estimate(4)));
        assert_eq!(surviving.null_count(), None);
        let overlap = ColumnFacts::from_counted_zones(&dtype, None, [pair(1, 100), pair(100, 200)]);
        assert_ne!(overlap.distinct(Exact(200)), Some(Exact(4)));
    }

    #[test]
    fn text_equality_limits_keys_even_without_extrema() {
        let predicate = eq(col("x"), lit("Alice"));
        let name = FieldOrdinal(0);
        let dtype = DType::Struct(
            StructFields::new(
                ["x"].into_iter().collect(),
                vec![DType::Utf8(Nullability::Nullable)],
            ),
            Nullability::NonNullable,
        );
        for facts in [
            ColumnFacts::default(),
            ColumnFacts::default().with_distinct(Some(8)),
        ] {
            let scan = Exact(100).estimate(&dtype, [&predicate], |_| facts.clone());
            assert_eq!(scan.distinct(name, &facts, None), Some(Estimate(1)));
        }
    }
}
