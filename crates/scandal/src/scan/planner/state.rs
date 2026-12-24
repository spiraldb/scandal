//! Incremental planning state. Its inputs are the request, metadata and dynamic
//! generations. No frontier, worker, scheduler or pending operation is needed.

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::sync::Arc;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_expr::bound::lit as bound_lit;
use vortex_session::VortexSession;

use crate::compile::program::ResidualConjuncts;
use crate::compile::{EvidenceEvaluator, ScanProgram};
use crate::format::{ExpansionRequest, OpenSnapshot, SubtreeRequest};
use crate::plan::{
    BoundIndex, ConjunctSatisfaction, DynamicExprUpdates, PinnedArcKey, SecondaryIndex,
};

use super::CachedDynamicProofs;
use super::fields::FieldDemand;
use super::metadata_aggregates::ResidualAggregateRows;

type PreparedKey = (PinnedArcKey<dyn SecondaryIndex>, usize);

/// One independent cursor over a scan's request. Reuse is local to the driver
/// advancing it, so dynamic snapshot changes require no global coordination.
pub(in crate::scan) struct Planner {
    pub(in crate::scan) request: Arc<ExpansionRequest>,
    pub(in crate::scan) ordered_reduction: bool,
    pub(in crate::scan) updates: Arc<[Option<DynamicExprUpdates>]>,
    pub(in crate::scan) proofs: Vec<Option<CachedDynamicProofs>>,
    open_snapshot: Option<(DType, Vec<Option<u64>>, OpenSnapshot)>,
    /// Prepared static indexes live only for this cursor.
    pub(in crate::scan) prepared_indexes: Arc<PreparedIndexes>,
}

impl Planner {
    pub(in crate::scan) fn new(
        request: Arc<ExpansionRequest>,
        session: &VortexSession,
        ctx: &mut ExecutionCtx,
    ) -> Self {
        let updates = Arc::clone(request.program().dyn_updates());
        let mut planner = Self {
            ordered_reduction: request.requires_ordered_reduction(),
            request,
            proofs: vec![None; updates.len()],
            updates,
            open_snapshot: None,
            prepared_indexes: Arc::default(),
        };
        planner.refresh(session, ctx, |_, _| {});
        planner
    }

    #[inline]
    pub(in crate::scan) fn has_any_dynamic_conjunct(&self) -> bool {
        self.updates.iter().any(Option::is_some)
    }

    pub(in crate::scan) fn current_dyn_gens_vec(&self) -> Vec<Option<u64>> {
        self.updates
            .iter()
            .map(|opt| opt.as_ref().map(DynamicExprUpdates::version))
            .collect()
    }

    pub(in crate::scan) fn current_dyn_gens_arc(&self) -> Option<Arc<[Option<u64>]>> {
        if !self.has_any_dynamic_conjunct() {
            return None;
        }
        Some(Arc::from(self.current_dyn_gens_vec()))
    }

    pub(in crate::scan) fn refresh(
        &mut self,
        session: &VortexSession,
        ctx: &mut ExecutionCtx,
        mut changed: impl FnMut(usize, u64),
    ) {
        if !self.has_any_dynamic_conjunct() {
            return;
        }
        let compile_falsify = |expr: &BoundExpression, session: &VortexSession| {
            if let Some(sc) = expr.as_opt::<Literal>()
                && let Some(b) = sc.as_bool_opt()
            {
                return match b.value() {
                    Some(true) => None,
                    Some(false) | None => Some(bound_lit(true)),
                };
            }
            EvidenceEvaluator::compile_falsify_with_session(expr, session)
        };
        for (c_idx, upd_opt) in self.updates.iter().enumerate() {
            let Some(upd) = upd_opt.as_ref() else {
                continue;
            };
            let cur_gen = upd.version();
            if self
                .proofs
                .get(c_idx)
                .and_then(Option::as_ref)
                .is_some_and(|p| p.dyn_gen == cur_gen)
            {
                continue;
            }
            changed(c_idx, cur_gen);
            self.proofs[c_idx] = Some(CachedDynamicProofs::snapshot(
                &self.request.program().conjuncts[c_idx],
                cur_gen,
                ctx,
                |expr| compile_falsify(expr, session),
            ));
        }
    }

    pub(in crate::scan) fn residuals<'a>(
        &'a self,
        proofs: &'a [ConjunctSatisfaction],
    ) -> ResidualConjuncts<'a> {
        self.request.program().residuals(proofs).live(&self.updates)
    }

    /// A false or null snapshot rejects the entire morsel. A true snapshot
    /// discharges its predicate for the lifetime of this generation.
    pub(in crate::scan) fn apply_dynamic_literals(
        &self,
        satisfaction: &mut [ConjunctSatisfaction],
    ) -> bool {
        for (c_idx, upd_opt) in self.updates.iter().enumerate() {
            if upd_opt.is_none() {
                continue;
            }
            let Some(cached) = self.proofs.get(c_idx).and_then(Option::as_ref) else {
                continue;
            };
            if let Some(sc) = cached.snap_eval.as_opt::<Literal>()
                && let Some(b) = sc.as_bool_opt()
            {
                match b.value() {
                    Some(true) => {
                        if let Some(slot) = satisfaction.get_mut(c_idx)
                            && !slot.is_all()
                        {
                            *slot = ConjunctSatisfaction::AllAtGen(cached.dyn_gen);
                        }
                    }
                    Some(false) | None => return false,
                }
            }
        }
        true
    }

    #[inline]
    pub(in crate::scan) fn has_expired_proof(&self, proofs: &[ConjunctSatisfaction]) -> bool {
        self.has_any_dynamic_conjunct()
            && proofs
                .iter()
                .enumerate()
                .any(|(idx, proof)| self.expired(idx, proof))
    }

    /// An omitted term can expire too, but only a positive proof contributes
    /// a generation to the evidence observer.
    pub(in crate::scan) fn revalidate(
        &self,
        proofs: &mut [ConjunctSatisfaction],
        mut on_expired: impl FnMut(usize, u64),
    ) -> bool {
        if !self.has_any_dynamic_conjunct() {
            return false;
        }
        let mut invalidated = false;
        for (idx, proof) in proofs.iter_mut().enumerate() {
            if self.expired(idx, proof) {
                if let ConjunctSatisfaction::AllAtGen(generation) = proof {
                    on_expired(idx, *generation);
                }
                *proof = ConjunctSatisfaction::None;
                invalidated = true;
            }
        }
        invalidated
    }

    pub(in crate::scan) fn expired(&self, idx: usize, proof: &ConjunctSatisfaction) -> bool {
        // Advisory dynamic filters (e.g. Top-K cutoffs) are re-checked by the host.
        // Never invalidate an already-evaluated pass on an in-flight morsel when
        // the cutoff ticks mid-scan.
        if matches!(proof, ConjunctSatisfaction::AllAtGen(_))
            && self
                .request
                .program()
                .conjuncts
                .get(idx)
                .is_some_and(crate::compile::CompiledConjunct::is_advisory)
        {
            return false;
        }
        matches!(
            proof,
            ConjunctSatisfaction::AllAtGen(_) | ConjunctSatisfaction::Omitted(Some(_))
        ) && !proof.covers_at(|| {
            self.updates
                .get(idx)?
                .as_ref()
                .map(DynamicExprUpdates::version)
        })
    }

    pub(in crate::scan) fn subtree_request(
        &mut self,
        lazy_dtype: &DType,
        satisfaction_by_slot: &[ConjunctSatisfaction],
        has_row_restriction: bool,
        demand: &ResidualAggregateRows,
    ) -> SubtreeRequest {
        let has_row_restriction = has_row_restriction
            || satisfaction_by_slot
                .iter()
                .any(|proof| matches!(proof, ConjunctSatisfaction::Partial(_)));
        let mut cur_gens = if self.has_any_dynamic_conjunct() {
            self.current_dyn_gens_vec()
        } else {
            Vec::new()
        };
        // Element updates invalidate layout hints only. Keep their versions
        // outside the row proof domain even if there are no dynamic rows.
        let row_versions = cur_gens.len();
        cur_gens.extend(
            self.request
                .program()
                .compiled_unnest()
                .into_iter()
                .flat_map(|u| u.updates())
                .map(|update| Some(update.version())),
        );
        let residuals = self
            .request
            .program()
            .residuals(satisfaction_by_slot)
            .snapshot(&cur_gens[..row_versions]);
        let (dtype, generations, base) = self.open_snapshot.get_or_insert_with(|| {
            (
                lazy_dtype.clone(),
                cur_gens.clone(),
                OpenSnapshot::snapshot(&self.request, lazy_dtype),
            )
        });
        if dtype != lazy_dtype || *generations != cur_gens {
            *dtype = lazy_dtype.clone();
            generations.clone_from(&cur_gens);
            *base = OpenSnapshot::snapshot(&self.request, lazy_dtype);
        }
        let program = self.request.program();
        if demand.uses_common_selection() || !program.is_scalar_aggregate() {
            return base.residual(&residuals, has_row_restriction);
        }
        let slots: Vec<_> = (0..program.aggregates().len())
            .filter(|&i| demand.outstanding(i))
            .collect();
        let partial = slots.iter().any(|&i| !demand.needs_whole(i));
        let inputs = (slots.len() != program.aggregates().len()).then(|| {
            let payload = FieldDemand::payload_for(program, base.root_dtype(lazy_dtype), demand);
            (slots, payload.into_owned())
        });
        base.residual_for(&residuals, has_row_restriction || partial, inputs)
    }
}

/// Independent offers from one cursor may execute concurrently. A source
/// callback must never run while the bound-index map is locked.
///
/// Only the bound handle (never its [`crate::plan::EvidenceCost`]) is cached,
/// so repricing always queries [`BoundIndex::cost`] live.
#[derive(Default)]
pub(in crate::scan) struct PreparedIndexes {
    entries: Mutex<FxHashMap<PreparedKey, Option<Arc<dyn BoundIndex>>>>,
}

impl PreparedIndexes {
    const MAX_PREPARED: usize = 256;

    pub(in crate::scan) fn get_or_bind(
        &self,
        program: &ScanProgram,
        evidence: &Arc<dyn SecondaryIndex>,
        idx: usize,
    ) -> Option<Arc<dyn BoundIndex>> {
        let key = (PinnedArcKey::new(Arc::clone(evidence)), idx);
        if let Some(cached) = self.entries.lock().get(&key) {
            return cached.clone();
        }
        let bound = evidence
            .bind_index(&program.conjuncts.get(idx)?.eval)
            .map(Arc::<dyn BoundIndex>::from);
        let mut entries = self.entries.lock();
        if let Some(cached) = entries.get(&key) {
            return cached.clone();
        }
        // A pinned source can own a whole file. Drop evicted providers
        // outside the lock, just as for a concurrent losing preparation.
        let retired = (entries.len() >= Self::MAX_PREPARED).then(|| std::mem::take(&mut *entries));
        entries.insert(key, bound.clone());
        drop(entries);
        drop(retired);
        bound
    }
}
