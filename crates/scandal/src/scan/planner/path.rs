//! Price the same path predicate that will run, including its dynamic snapshot.

use vortex_array::expr::BoundExpression;

use super::{EvidenceBinding, EvidencePlan, IndexAction};
use crate::plan::EvidenceCost;
use crate::scan::scheduling::Opportunity;

impl EvidenceBinding {
    /// An I/O-backed zone map only rides along with an approved probe. Keep
    /// inline zone results even if the secondary index was declined.
    pub(in crate::scan) fn plan_path(
        self,
        zones: EvidenceCost,
        index_cost: impl FnOnce(&BoundExpression) -> Option<EvidenceCost>,
        opportunity: impl FnOnce() -> Opportunity,
    ) -> Option<EvidencePlan> {
        let action = IndexAction::choose(index_cost(&self.predicate), opportunity);
        if zones != EvidenceCost::InMemory && !action.should_probe() {
            return None;
        }
        let mut plan = self.evaluate(action, None);
        if let EvidenceCost::IoIndex { estimated_bytes } = zones {
            // The zone estimate already accounts for the source's deferred read.
            plan.deferred_bytes = Some(estimated_bytes);
        }
        Some(plan)
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_error::VortexResult;

    use super::super::{EvidenceScope, IndexProbe};
    use crate::compile::Blueprint;
    use crate::plan::{EvidenceCost, col, lit, lt};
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
        for (zones, bytes) in [(deferred, 64), (EvidenceCost::InMemory, 16)] {
            let approved = plan(zones, false).unwrap();
            assert_eq!(approved.deferred_bytes, Some(bytes));
            assert!(
                matches!(approved.index, Some(IndexProbe::Direct(ref expr)) if expr == predicate)
            );
        }
        Ok(())
    }
}
