//! Price the same path predicate that will run, including its dynamic snapshot.

use std::sync::Arc;

use vortex_array::expr::BoundExpression;

use super::{EvidencePlan, IndexAction, IndexSkip};
use crate::plan::{EvidenceCost, PreparedIndex};
use crate::scan::EvidencePolicy;
use crate::scan::planner::EvidenceBinding;
use crate::scan::scheduling::Opportunity;

impl EvidenceBinding {
    /// Zone statistics and index probes are independent alternatives. For
    /// two cold inputs, start with the cheaper one. A true tie goes to the
    /// index, which can also establish an exact row selection.
    pub(in crate::scan) fn plan_acquisition(
        mut self,
        zones: EvidenceCost,
        index: Option<EvidenceCost>,
        prepared: Option<Arc<dyn PreparedIndex>>,
        opportunity: impl FnOnce(&BoundExpression, &crate::plan::ColMask) -> Opportunity,
    ) -> EvidencePlan {
        let offer = std::cell::LazyCell::new(|| opportunity(&self.predicate, &self.columns));
        let price = || *offer;
        let mut action = IndexAction::choose(index, price);
        let mut zone_bytes = None;
        if let EvidenceCost::IoIndex { estimated_bytes } = zones {
            let needed = self.falsify.is_some() || self.satisfy.is_some();
            let wait = offer.policy == EvidencePolicy::AlwaysWait;
            let cheaper_index = !wait
                && (action == IndexAction::Probe
                    || matches!(action, IndexAction::Defer { estimated_bytes: bytes } if bytes <= estimated_bytes));
            if !needed || cheaper_index || !IndexAction::choose(Some(zones), price).should_probe() {
                self.falsify = None;
                self.satisfy = None;
            } else {
                zone_bytes = Some(estimated_bytes);
                if !wait && matches!(action, IndexAction::Defer { .. }) {
                    action = IndexAction::Skip(IndexSkip::Bypassed);
                }
            }
        }
        let feedback =
            (zone_bytes.is_some() || matches!(action, IndexAction::Defer { .. })).then(price);
        let mut plan = self.evaluate(action, prepared);
        plan.opportunity = feedback;
        if let Some(bytes) = zone_bytes {
            plan.zone_bytes = bytes;
            plan.deferred_bytes =
                Some(bytes.saturating_add(plan.deferred_bytes.unwrap_or_default()));
        }
        plan
    }

    pub(in crate::scan) fn plan_path(
        self,
        zones: EvidenceCost,
        index_cost: impl FnOnce(&BoundExpression) -> Option<EvidenceCost>,
        opportunity: impl FnOnce() -> Opportunity,
    ) -> Option<EvidencePlan> {
        let index = index_cost(&self.predicate);
        let plan = self.plan_acquisition(zones, index, None, |_, _| opportunity());
        (plan.index.is_some() || plan.falsify.is_some() || plan.satisfy.is_some()).then_some(plan)
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_error::VortexResult;

    use crate::compile::Blueprint;
    use crate::plan::{EvidenceCost, col, lit, lt};
    use crate::scan::planner::EvidenceScope;
    use crate::scan::scheduling::IndexProbe;
    use crate::scan::scheduling::Opportunity;

    #[test]
    fn declining_a_remote_probe_preserves_inline_zones_only() -> VortexResult<()> {
        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["k"]),
                vec![DType::Primitive(PType::I64, Nullability::Nullable)],
            ),
            Nullability::NonNullable,
        );
        let bp = Blueprint::project_all(&dtype, Some(lt(col("k"), lit(7_i64)).bind(&dtype)?));
        let conjunct = &bp.conjuncts[0];
        let predicate = &conjunct.single_path_expr.as_ref().unwrap().1;
        let plan = |zones, remote| {
            EvidenceScope::Path {
                conjunct: 0,
                nullable_parent: false,
            }
            .bind(0, conjunct, None, &[])
            .unwrap()
            .plan_path(
                zones,
                |expr| {
                    assert_eq!(expr, predicate);
                    Some(EvidenceCost::IoIndex {
                        estimated_bytes: 16,
                    })
                },
                || Opportunity::test(4096, remote),
            )
        };
        let deferred = EvidenceCost::IoIndex {
            estimated_bytes: 64,
        };
        assert!(plan(deferred, true).is_none());
        let inline = plan(EvidenceCost::InMemory, true).unwrap();
        assert!(inline.falsify.is_some());
        assert!(inline.index.is_none());
        assert_eq!(inline.deferred_bytes, None);
        let binding = EvidenceScope::Path {
            conjunct: 0,
            nullable_parent: false,
        }
        .bind(0, conjunct, None, &[])
        .unwrap();
        let only_map = binding
            .plan_path(deferred, |_| None, || Opportunity::test(4096, false))
            .unwrap();
        assert!(only_map.index.is_none());
        assert!(only_map.falsify.is_some());
        assert_eq!(only_map.deferred_bytes, Some(64));
        for (zones, bytes) in [(deferred, 16), (EvidenceCost::InMemory, 16)] {
            let approved = plan(zones, false).unwrap();
            assert_eq!(approved.deferred_bytes, Some(bytes));
            assert!(
                matches!(approved.index, Some(IndexProbe::Direct(ref expr)) if expr == predicate)
            );
        }
        Ok(())
    }
}
