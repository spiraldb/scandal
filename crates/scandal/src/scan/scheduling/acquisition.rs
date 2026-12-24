//! Price the same path predicate that will run, including its dynamic snapshot.

use super::observe::{EvidenceEvent, EvidenceObserver};
use super::{EvidenceAction, EvidencePlan, EvidenceSkip};

use crate::plan::{BoundIndex, EvidenceCost};
use crate::scan::EvidencePolicy;
use crate::scan::planner::EvidenceBinding;
use crate::scan::scheduling::EvidenceCostInputs;
use std::sync::Arc;

pub(in crate::scan) struct BindingTrace<'a> {
    pub evidence_observer: &'a EvidenceObserver,
    pub conjunct: usize,
    pub generation: Option<u64>,
    pub field_path: bool,
    pub policy: EvidencePolicy,
}

/// An unissued predicate can be resolved by optional facts or by its
/// normal input. Bind the latter only when the worker needs it, as a
/// sibling's answer may have discharged it by then.
pub(in crate::scan) enum Acquisition {
    Probe(EvidencePlan),
    Evaluate,
}

impl EvidenceBinding {
    pub(in crate::scan) fn needs_preview(
        &self,
        policy: EvidencePolicy,
        zones: Option<EvidenceCost>,
        index: Option<EvidenceCost>,
    ) -> bool {
        policy == EvidencePolicy::Adaptive
            && (matches!(index, Some(EvidenceCost::RequiresIo { .. }))
                || ((self.falsify.is_some() || self.satisfy.is_some())
                    && matches!(zones, Some(EvidenceCost::RequiresIo { .. }))))
    }

    /// Zone statistics and index probes are independent alternatives. For
    /// two cold inputs, start with the cheaper one. A true tie goes to the
    /// index, which can also establish an exact row selection.
    pub(in crate::scan) fn plan_acquisition(
        mut self,
        zones: Option<EvidenceCost>,
        lookup: Option<(EvidenceCost, Arc<dyn BoundIndex>)>,
        trace: Option<BindingTrace<'_>>,
        cost_inputs: EvidenceCostInputs,
    ) -> Acquisition {
        let index = lookup.as_ref().map(|(cost, _)| *cost);
        let get_cost_inputs = || cost_inputs;
        let zones = zones.filter(|_| self.falsify.is_some() || self.satisfy.is_some());
        let mut index_action = EvidenceAction::choose(index, get_cost_inputs);
        let mut zone_action = EvidenceAction::choose(zones, get_cost_inputs);
        if let EvidenceAction::Defer { estimated_bytes } = zone_action
            && cost_inputs.policy != EvidencePolicy::WaitForEvidence
        {
            match index_action {
                EvidenceAction::Probe => {
                    zone_action = EvidenceAction::Skip(EvidenceSkip::CheaperAlternative)
                }
                EvidenceAction::Defer {
                    estimated_bytes: probe,
                } if probe <= estimated_bytes => {
                    zone_action = EvidenceAction::Skip(EvidenceSkip::CheaperAlternative);
                }
                EvidenceAction::Defer { .. } => {
                    index_action = EvidenceAction::Skip(EvidenceSkip::CheaperAlternative)
                }
                EvidenceAction::Skip(_) => {}
            }
        }
        let id = trace.map_or(0, |trace| {
            trace.evidence_observer.start(|id| EvidenceEvent::Planned {
                id,
                conjunct: trace.conjunct,
                generation: trace.generation,
                field_path: trace.field_path,
                policy: trace.policy,
                cost_snapshot: self
                    .needs_preview(trace.policy, zones, index)
                    .then(|| get_cost_inputs().into()),
                index,
                zones,
                index_action,
                zone_action,
            })
        });
        let deferred_cost_inputs = (matches!(zone_action, EvidenceAction::Defer { .. })
            || matches!(index_action, EvidenceAction::Defer { .. }))
        .then(get_cost_inputs);
        if !zone_action.should_probe() {
            self.falsify = None;
            self.satisfy = None;
        }
        let mut plan = self.evaluate(index_action, lookup.map(|(_, probe)| probe));
        plan.decision_id = id;
        plan.evidence_cost_inputs = deferred_cost_inputs;
        if let EvidenceAction::Defer { estimated_bytes } = zone_action {
            plan.zone_bytes = Some(estimated_bytes);
        }
        if plan.index.is_some() || plan.falsify.is_some() || plan.satisfy.is_some() {
            Acquisition::Probe(plan)
        } else {
            Acquisition::Evaluate
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::future::BoxFuture;
    use std::ops::Range;
    use std::sync::Arc;
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_error::VortexResult;

    #[derive(Debug)]
    struct Lookup(EvidenceCost);
    impl crate::plan::BoundIndex for Lookup {
        fn cost(&self) -> Option<EvidenceCost> {
            Some(self.0)
        }
        fn eval<'a>(
            &'a self,
            _: Range<u64>,
            _: &'a mut crate::plan::IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<crate::plan::IndexEvidence>> {
            Box::pin(async { Ok(crate::plan::IndexEvidence::Unknown) })
        }
    }

    use super::Acquisition;
    use crate::compile::ScanProgram;
    use crate::plan::{BoundIndex, EvidenceCost, col, lit, lt};
    use crate::scan::planner::EvidenceScope;
    use crate::scan::scheduling::EvidenceCostInputs;

    #[test]
    fn declining_a_remote_probe_preserves_inline_zones_only() -> VortexResult<()> {
        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["k"]),
                vec![DType::Primitive(PType::I64, Nullability::Nullable)],
            ),
            Nullability::NonNullable,
        );
        let program =
            ScanProgram::project_all(&dtype, Some(lt(col("k"), lit(7_i64)).bind(&dtype)?));
        let conjunct = &program.conjuncts[0];
        let predicate = &conjunct.single_path_expr.as_ref().unwrap().1;
        let plan = |zones, remote| {
            let binding = EvidenceScope::Path {
                conjunct: 0,
                nullable_parent: false,
            }
            .bind(0, conjunct, None, &[])
            .unwrap();
            assert_eq!(&binding.predicate, predicate);
            let cost = EvidenceCost::RequiresIo {
                estimated_bytes: 16,
            };
            let lookup: Arc<dyn BoundIndex> = Arc::new(Lookup(cost));
            binding.plan_acquisition(
                Some(zones),
                Some((cost, lookup)),
                None,
                EvidenceCostInputs::test(4096, remote),
            )
        };
        let deferred = EvidenceCost::RequiresIo {
            estimated_bytes: 64,
        };
        assert!(matches!(plan(deferred, true), Acquisition::Evaluate));
        let Acquisition::Probe(inline) = plan(EvidenceCost::InMemory, true) else {
            panic!("resident proof skipped")
        };
        assert!(inline.falsify.is_some());
        assert!(inline.index.is_none());
        assert_eq!(inline.deferred_bytes(), None);
        let binding = EvidenceScope::Path {
            conjunct: 0,
            nullable_parent: false,
        }
        .bind(0, conjunct, None, &[])
        .unwrap();
        let Acquisition::Probe(only_map) = binding.plan_acquisition(
            Some(deferred),
            None,
            None,
            EvidenceCostInputs::test(4096, false),
        ) else {
            panic!("zone proof skipped")
        };
        assert!(only_map.index.is_none());
        assert!(only_map.falsify.is_some());
        assert_eq!(only_map.deferred_bytes(), Some(64));
        for (zones, bytes) in [(deferred, 16), (EvidenceCost::InMemory, 16)] {
            let Acquisition::Probe(approved) = plan(zones, false) else {
                panic!("index skipped")
            };
            assert_eq!(approved.deferred_bytes(), Some(bytes));
            assert!(approved.index.is_some());
        }
        Ok(())
    }
}
