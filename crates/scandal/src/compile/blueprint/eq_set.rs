// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Normalized single-column equality / membership set ([`EqSet`]) for prepared index pruning.
//!
//! Normalizes `col = lit`, `lit = col`, `InList(col, lit_list)`, `ListContains(col, lit)`,
//! and same-column `OR`-of-`Eq` trees into a single deduplicated [`EqSet`] on
//! [`crate::compile::CompiledConjunct`].

use vortex_array::dtype::{Field, FieldPath};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::{BooleanOperator, CompareOperator};
use vortex_functions::list_contains::{InList, ListContains};

/// Normalized single-column equality or list-membership set extracted from a filter conjunct.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EqSet {
    /// Target column [`FieldPath`] (e.g. `[Field::Name("id")]` or nested `a.b`).
    pub path: FieldPath,
    /// Deduplicated non-null candidate values in deterministic order.
    pub values: Vec<Scalar>,
    /// `true` when the predicate is `ListContains(col, lit)` (existential membership on a list
    /// column) rather than scalar equality `col = lit` / `col IN (...)`.
    pub is_list_contains: bool,
}

impl EqSet {
    /// Attempts to extract a normalized [`EqSet`] from `expr`.
    ///
    /// Supports:
    /// - `col = lit` / `lit = col` (`CompareOperator::Eq`)
    /// - `InList(col, lit_list)`
    /// - `ListContains(col, lit)`
    /// - Same-column `OR` trees of any of the above (e.g. `col = 1 OR col = 2 OR col IN (3, 4)`).
    #[must_use]
    pub fn extract(expr: &BoundExpression) -> Option<Self> {
        if let Some(opts) = expr.as_opt::<Compare>() {
            if opts.operator() != CompareOperator::Eq {
                return None;
            }
            let lhs = expr.child(0);
            let rhs = expr.child(1);
            if let Some(path) = extract_field_path(lhs)
                && let Some(lit_scalar) = rhs.as_opt::<Literal>()
            {
                return Self::from_single_value(path, lit_scalar.clone(), false);
            }
            if let Some(path) = extract_field_path(rhs)
                && let Some(lit_scalar) = lhs.as_opt::<Literal>()
            {
                return Self::from_single_value(path, lit_scalar.clone(), false);
            }
            return None;
        }

        if expr.as_opt::<InList>().is_some() {
            let needle = expr.child(0);
            let list_expr = expr.child(1);
            let path = extract_field_path(needle)?;
            let list_scalar = list_expr.as_opt::<Literal>()?;
            let list_val = list_scalar.as_list_opt()?;
            let elems = list_val.elements()?;
            #[allow(clippy::mutable_key_type)]
            let mut seen =
                rustc_hash::FxHashSet::with_capacity_and_hasher(elems.len(), Default::default());
            let mut values = Vec::with_capacity(elems.len());
            for elem in elems {
                if !elem.is_null() && seen.insert(elem.clone()) {
                    values.push(elem);
                }
            }
            if values.is_empty() {
                return None;
            }
            return Some(Self {
                path,
                values,
                is_list_contains: false,
            });
        }

        if expr.as_opt::<ListContains>().is_some() {
            let list_col = expr.child(0);
            let needle = expr.child(1);
            let path = extract_field_path(list_col)?;
            let lit_scalar = needle.as_opt::<Literal>()?;
            return Self::from_single_value(path, lit_scalar.clone(), true);
        }

        if let Some(op) = expr.as_opt::<Boolean>()
            && *op == BooleanOperator::Or
        {
            let mut left = Self::extract(expr.child(0))?;
            let right = Self::extract(expr.child(1))?;
            if left.path != right.path || left.is_list_contains != right.is_list_contains {
                return None;
            }
            #[allow(clippy::mutable_key_type)]
            let mut seen: rustc_hash::FxHashSet<Scalar> = left.values.iter().cloned().collect();
            for v in right.values {
                if seen.insert(v.clone()) {
                    left.values.push(v);
                }
            }
            return Some(left);
        }

        None
    }

    fn from_single_value(path: FieldPath, value: Scalar, is_list_contains: bool) -> Option<Self> {
        if value.is_null() {
            return None;
        }
        Some(Self {
            path,
            values: vec![value],
            is_list_contains,
        })
    }
}

fn extract_field_path(expr: &BoundExpression) -> Option<FieldPath> {
    let mut parts = Vec::new();
    let mut cur = expr;
    loop {
        if cur.is_root() {
            parts.reverse();
            return Some(FieldPath::from(parts));
        }
        if let Some(field_name) = cur.as_opt::<GetItem>() {
            parts.push(Field::Name(field_name.clone()));
            cur = cur.child(0);
            continue;
        }
        return None;
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::BoxFuture;
    use vortex_array::dtype::{DType, Field, FieldPath, Nullability, PType, StructFields};
    use vortex_array::scalar::Scalar;
    use vortex_error::VortexResult;

    use super::EqSet;
    use crate::compile::{Blueprint, CompiledConjunct, ZoneStats};
    use crate::format::ScanSpec;
    use crate::io::{MetadataCache, ObjectIdentity};
    use crate::plan::{
        EvidenceCost, EvidenceSource, IndexEvidence, IoCx, LazyLayout, LazyNode, Plan,
        PreparedIndex, PruneDecision, ScanQuery, ZoneBounds, col, eq, in_list, lit, or,
    };

    fn test_schema() -> DType {
        DType::Struct(
            StructFields::new(
                ["id", "tag"].into(),
                vec![
                    DType::Primitive(PType::I32, Nullability::NonNullable),
                    DType::Utf8(Nullability::NonNullable),
                ],
            ),
            Nullability::NonNullable,
        )
    }

    #[test]
    fn eq_set_normalizes_eq_in_list_and_or_of_eq() {
        let dt = test_schema();
        let e1 = eq(col("id"), lit(42i32)).bind(&dt).unwrap();
        let s1 = EqSet::extract(&e1).expect("Eq extracts EqSet");
        assert_eq!(s1.path, FieldPath::from(vec![Field::Name("id".into())]));
        assert_eq!(s1.values, vec![Scalar::from(42i32)]);
        assert!(!s1.is_list_contains);

        let e_or = or(
            eq(col("id"), lit(10i32)),
            or(eq(lit(20i32), col("id")), eq(col("id"), lit(10i32))),
        )
        .bind(&dt)
        .unwrap();
        let s_or = EqSet::extract(&e_or).expect("OR-of-Eq extracts deduplicated EqSet");
        assert_eq!(s_or.values, vec![Scalar::from(10i32), Scalar::from(20i32)]);

        let list_scalar = Scalar::list(
            Arc::new(DType::Primitive(PType::I32, Nullability::NonNullable)),
            vec![Scalar::from(1i32), Scalar::from(2i32), Scalar::from(1i32)],
            Nullability::NonNullable,
        );
        let e_in = in_list(col("id"), lit(list_scalar)).bind(&dt).unwrap();
        let s_in = EqSet::extract(&e_in).expect("InList extracts EqSet");
        assert_eq!(s_in.values, vec![Scalar::from(1i32), Scalar::from(2i32)]);
    }

    #[test]
    fn zone_stats_from_raw_bounds_sanitizes_floats_and_non_floats() {
        let f64_dt = DType::Primitive(PType::F64, Nullability::Nullable);
        let st = ZoneStats::from_raw_bounds(
            Some(Scalar::from(0.0f64)),
            Some(Scalar::from(-0.0f64)),
            Some(0),
            Some(0),
            true,
            &f64_dt,
        );
        assert!(!st.is_exact, "signed-zero widening must clear is_exact");
        assert_eq!(
            st.min
                .unwrap()
                .as_primitive()
                .as_::<f64>()
                .unwrap()
                .to_bits(),
            (-0.0f64).to_bits()
        );
        assert_eq!(
            st.max
                .unwrap()
                .as_primitive()
                .as_::<f64>()
                .unwrap()
                .to_bits(),
            (0.0f64).to_bits()
        );

        let nan_st = ZoneStats::from_raw_bounds(
            Some(Scalar::from(f64::NAN)),
            Some(Scalar::from(10.0f64)),
            Some(0),
            None,
            true,
            &f64_dt,
        );
        assert!(nan_st.min.is_none());
        assert!(!nan_st.is_exact);

        let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
        let int_st = ZoneStats::from_raw_bounds(
            Some(Scalar::from(1i32)),
            Some(Scalar::from(5i32)),
            Some(0),
            None,
            true,
            &i32_dt,
        );
        assert_eq!(int_st.nan_count, Some(0));
        assert!(int_st.is_exact);
    }

    #[test]
    fn metadata_cache_typed_slots_per_object() {
        let cache = MetadataCache::new();
        let id = ObjectIdentity::named("s3://bucket/file.vortex");
        let v1 = cache.get_or_insert_with(&id, || Arc::new(123u64));
        let v2 = cache.get_or_insert_with(&id, || Arc::new("footer".to_string()));
        assert_eq!(*v1, 123u64);
        assert_eq!(v2.as_str(), "footer");
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.get::<u64>(&id).as_deref(), Some(&123u64));
        assert!(cache.remove::<u64>(&id).is_some());
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn plan_empty_and_compaction_allowed_ergonomics() {
        let dt = test_schema();
        let empty = Plan::Empty { dtype: dt.clone() };
        assert_eq!(empty.row_count(), 0);
        assert_eq!(empty.dtype(), &dt);
        assert!(empty.cache_identity().is_none());

        let q = ScanSpec::new(Arc::new(Blueprint::project_all(&dt, None)))
            .into_request(crate::compile::EvidenceEvaluator::default_session())
            .query_for(&dt);
        assert!(q.compaction_allowed());
        assert!(
            !Arc::unwrap_or_clone(q.clone())
                .preserve_positions()
                .compaction_allowed()
        );
        let elem_q =
            q.narrow_list_elements(&DType::Primitive(PType::I32, Nullability::NonNullable));
        assert!(!elem_q.compaction_allowed());
    }

    #[derive(Debug)]
    struct CountingPreparedIndex {
        eval_calls: Arc<AtomicUsize>,
    }

    impl PreparedIndex for CountingPreparedIndex {
        fn eval(
            &self,
            _row_range: Range<u64>,
            _io: &mut IoCx<'_>,
        ) -> BoxFuture<'_, VortexResult<IndexEvidence>> {
            self.eval_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(IndexEvidence::Unknown) })
        }
    }

    #[derive(Debug)]
    struct PrepEvidence {
        prep_calls: Arc<AtomicUsize>,
        eval_calls: Arc<AtomicUsize>,
    }

    impl EvidenceSource for PrepEvidence {
        fn zone_bounds(&self) -> ZoneBounds {
            ZoneBounds::Fixed {
                zone_len: 100,
                row_count: 100,
            }
        }

        fn prepare_index(
            &self,
            conjunct: &CompiledConjunct,
        ) -> Option<(EvidenceCost, Box<dyn PreparedIndex>)> {
            conjunct.eq_set.as_ref()?;
            self.prep_calls.fetch_add(1, Ordering::Relaxed);
            Some((
                EvidenceCost::InMemory,
                Box::new(CountingPreparedIndex {
                    eval_calls: Arc::clone(&self.eval_calls),
                }),
            ))
        }
    }

    #[test]
    fn prepared_index_receives_compiled_eq_set() {
        let dt = test_schema();
        let pred = or(eq(col("id"), lit(7i32)), eq(col("id"), lit(9i32)))
            .bind(&dt)
            .unwrap();
        let bp = Blueprint::compile(&dt, Some(pred), crate::plan::ColMask::all()).unwrap();
        let prep_calls = Arc::new(AtomicUsize::new(0));
        let eval_calls = Arc::new(AtomicUsize::new(0));
        let src = PrepEvidence {
            prep_calls: Arc::clone(&prep_calls),
            eval_calls,
        };
        let prepared = src.prepare_index(&bp.conjuncts[0]);
        assert!(prepared.is_some());
        assert_eq!(prep_calls.load(Ordering::Relaxed), 1);
    }

    #[derive(Debug)]
    struct PrunableLazy(DType);

    impl LazyNode for PrunableLazy {
        fn layout(&self) -> LazyLayout<'_> {
            LazyLayout::Opaque
        }

        fn row_count(&self) -> u64 {
            100
        }
        fn dtype(&self) -> &DType {
            &self.0
        }
        fn prune(&self, query: &ScanQuery) -> PruneDecision {
            if !query.row_predicates().is_empty() {
                PruneDecision::CannotMatch
            } else {
                PruneDecision::MayMatch
            }
        }
        fn expand(
            &self,
            _request: &crate::format::ScanRequest,
            _io: &mut IoCx<'_>,
        ) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
            panic!("expand must not be called when prune() returns Prune");
        }
    }

    #[test]
    fn lazy_node_prune_hook_decides_before_expand() {
        let dt = test_schema();
        let node = PrunableLazy(dt.clone());
        let empty_q = ScanSpec::new(Arc::new(Blueprint::project_all(&dt, None)))
            .into_request(crate::compile::EvidenceEvaluator::default_session())
            .query_for(&dt);
        assert_eq!(node.prune(&empty_q), PruneDecision::MayMatch);
        let filtered_q = ScanSpec::new(Arc::new(Blueprint::project_all(
            &dt,
            Some(eq(col("id"), lit(1i32)).bind(&dt).unwrap()),
        )))
        .into_request(crate::compile::EvidenceEvaluator::default_session())
        .query_for(&dt);
        assert_eq!(node.prune(&filtered_q), PruneDecision::CannotMatch);
    }
}
