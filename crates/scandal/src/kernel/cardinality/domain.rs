//! Distinct non-null keys. An inferred population may affect join order,
//! but it never supplies bounds, proves uniqueness or authorizes pruning.

use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;

use super::{Cardinality, ColumnFacts, Selection};
use crate::plan::FieldOrdinal;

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
        zones: impl IntoIterator<Item = (Option<u64>, Option<(Scalar, Scalar)>)>,
    ) -> Self {
        let mut facts = zones
            .into_iter()
            .map(|(count, pair)| Self::from_zones(dtype, None, [pair]).with_distinct(count))
            .reduce(Self::concat)
            .unwrap_or_default();
        facts.nulls = if dtype.is_nullable() { nulls } else { Some(0) };
        facts
    }

    /// A schema file samples a directory. If the sum of group diameters
    /// exceeds the diameter of their envelope, the ranges must overlap.
    /// Model that envelope as a recurring domain. Using diameters excludes
    /// runs that merely share the key at a group boundary. Extrapolate a
    /// growing range only if the groups can jointly populate it. A group
    /// can contribute at most its non-null rows or its width, whichever
    /// is smaller. This rejects sparse runs even when other groups have
    /// enough duplicate rows to mask the gaps in a file-wide count.
    /// Nothing from this sample can certify table bounds or nullability.
    #[must_use]
    pub fn from_sample(
        dtype: &DType,
        files: u64,
        zones: impl IntoIterator<Item = (u64, Option<(Scalar, Scalar)>)>,
    ) -> Self {
        let mut covered = 0_u128;
        let mut envelope = (i128::MAX, i128::MIN);
        let mut capacity = 0_u64;
        let mut groups = 0_usize;
        for (rows, zone) in zones {
            let Some((lo, hi)) = zone
                .and_then(|(a, b)| Self::coordinate(dtype, &a).zip(Self::coordinate(dtype, &b)))
            else {
                return Self::default();
            };
            // Overlap elsewhere cannot fill a gap in an ordered run.
            if lo > hi
                || (groups > 0
                    && (lo > envelope.1.saturating_add(1) || hi < envelope.0.saturating_sub(1)))
            {
                return Self::default();
            }
            envelope = (envelope.0.min(lo), envelope.1.max(hi));
            let diameter = hi.abs_diff(lo);
            covered = covered.saturating_add(diameter);
            let width = Self::span((lo, hi)).unwrap_or(u64::MAX);
            capacity = capacity.saturating_add(rows.min(width));
            groups += 1;
        }
        let Some(span) = Self::span(envelope) else {
            return Self::default();
        };
        let distinct = if covered > u128::from(span - 1) {
            Some(span)
        } else if groups > 1 && span > 1 && span <= capacity {
            span.checked_mul(files)
        } else {
            None
        };
        Self {
            distinct: distinct.map(Cardinality::Estimate),
            ..Self::default()
        }
    }

    fn span((lo, hi): (i128, i128)) -> Option<u64> {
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
    fn sample_overlap_and_capacity_distinguish_recurring_and_sparse_runs() {
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let group = |a: i64, b: i64| (4, Some((a.into(), b.into())));
        let facts = ColumnFacts::from_sample(&dtype, 5, [group(1, 9), group(2, 10)]);
        assert_eq!(facts.distinct(Estimate(40)), Some(Estimate(10)));
        assert_eq!(facts.distinct(Estimate(9)), None);
        assert_eq!(facts.integer_bounds(), None);
        assert_eq!(facts.null_count(), None);
        for next in [(4, None), group(9, 15), group(10, 20)] {
            let runs = ColumnFacts::from_sample(&dtype, 5, [group(1, 9), next]);
            assert_eq!(runs.distinct(Estimate(40)), None);
        }
        // Several passes over smaller ranges can reveal the same
        // population without any one key common to every group.
        let cycle = [group(1, 3), group(3, 6), group(6, 9)];
        let repeated = ColumnFacts::from_sample(&dtype, 5, cycle.iter().cloned().cycle().take(6));
        assert_eq!(repeated.distinct(Estimate(40)), Some(Estimate(9)));
        let runs = ColumnFacts::from_sample(&dtype, 5, [group(1, 4), group(4, 7)]);
        assert_eq!(runs.distinct(Estimate(40)), Some(Estimate(35)));
        // Even with 14 rows the two groups cannot supply 12 keys.
        let gap = ColumnFacts::from_sample(&dtype, 5, [group(1, 10), (10, group(11, 12).1)]);
        assert_eq!(gap.distinct(Estimate(70)), None);
        let hidden_gap =
            ColumnFacts::from_sample(&dtype, 5, [group(1, 2), group(1, 2), group(4, 5)]);
        assert_eq!(hidden_gap.distinct(Estimate(60)), None);
        let sparse = bounds(1, 1000).with_distinct(Some(7));
        assert_eq!(sparse.distinct(Exact(20)), Some(Exact(7)));
        let scan = Exact(20).estimate(&schema(), [&eq(col("x"), lit(1_i64))], |_| sparse.clone());
        assert_eq!(
            scan.distinct(FieldOrdinal(0), &sparse, None),
            Some(Estimate(1))
        );
    }

    #[test]
    fn only_live_disjoint_measurements_add_exactly() {
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let pair = |a: i64, b: i64| (Some(2), Some((a.into(), b.into())));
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
