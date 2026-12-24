//! A split may retain resident column facts but must discard whole-source
//! proofs and lookups. Acquire and clip only when a consumer asks for zones.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::compile::evidence::{ProofColumn, ZoneFacts};
use crate::plan::{BoundExpression, EvidenceCost, MetadataRequest, Plan, ZoneBounds, ZoneSource};

type FactsByInputCache = RwLock<FxHashMap<BoundExpression, Arc<ZoneFacts>>>;

#[derive(Clone, Debug)]
pub(super) struct WindowedZones {
    source: Arc<dyn ZoneSource>,
    window: Range<u64>,
    rows: u64,
    bounds: Arc<OnceLock<ZoneBounds>>,
    facts_none: Arc<OnceLock<Arc<ZoneFacts>>>,
    facts_by_input: Arc<OnceLock<FactsByInputCache>>,
}

impl WindowedZones {
    pub(super) fn attach(field: &Plan, sliced: Arc<Plan>, window: &Range<u64>) -> Arc<Plan> {
        let Some((data, source)) = field.zone_partition() else {
            return sliced;
        };
        let Some(rows) = data.row_domain().exact_rows() else {
            return sliced;
        };
        if sliced.zone_partition().is_some() || sliced.row_domain() == field.row_domain() {
            return sliced;
        }
        match Self::clipped(Arc::clone(source), rows, window) {
            Some(zones) => Arc::new(Plan::zoned(sliced, zones)),
            None => sliced,
        }
    }

    pub(super) fn clipped(
        source: Arc<dyn ZoneSource>,
        rows: u64,
        window: &Range<u64>,
    ) -> Option<Arc<dyn ZoneSource>> {
        if window.end > rows || source.zone_stat_cost_all() != Some(EvidenceCost::InMemory) {
            return None;
        }
        Some(Arc::new(Self {
            source,
            window: window.clone(),
            rows,
            bounds: Arc::default(),
            facts_none: Arc::default(),
            facts_by_input: Arc::default(),
        }))
    }
}

impl ZoneSource for WindowedZones {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds
            .get_or_init(|| {
                let bounds = self.source.zone_bounds();
                if !bounds.covers(self.rows) {
                    return ZoneBounds::Ragged(Arc::from([]));
                }
                bounds.window(&self.window)
            })
            .clone()
    }

    fn requires_fine_zones(&self) -> bool {
        self.source.requires_fine_zones()
    }

    fn zone_ranking_hints(
        &self,
        request: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        // Only ask a warm source for its cuts. Remember them so a stack
        // of windows checks readiness once per level.
        if self.bounds.get().is_none() {
            self.source.zone_ranking_hints(request, &[0])?;
        }
        let local = self.zone_bounds();
        let bounds = self.source.zone_bounds();
        let first = bounds.overlapping(self.window.clone()).next()?;
        let parent: Vec<_> = zones.iter().map(|z| first.saturating_add(*z)).collect();
        let mut scores = self.source.zone_ranking_hints(request, &parent)?;
        if scores.len() != zones.len() {
            return None;
        }
        for ((score, &z), index) in scores.iter_mut().zip(zones).zip(parent) {
            // A bound still holds over a subrange. A count need not.
            if z >= local.len()
                || (matches!(request, MetadataRequest::Exact(_))
                    && bounds.zone_row_range(index).is_none_or(|span| {
                        span.start < self.window.start || span.end > self.window.end
                    }))
            {
                *score = None;
            }
        }
        Some(scores)
    }

    fn resident_snapshot(&self) -> Option<Arc<dyn ZoneSource>> {
        Some(Arc::new(self.clone()))
    }

    fn resident_proof_column(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<ProofColumn>> {
        match input {
            None => {
                if let Some(cached) = self.facts_none.get() {
                    return Ok(Some(ProofColumn::Facts(Arc::clone(cached))));
                }
                let Some(facts) = self.source.resident_zone_facts(None)? else {
                    return Ok(None);
                };
                if !facts.covers(&self.source.zone_bounds(), self.rows) {
                    return Ok(None);
                }
                let windowed = Arc::new(facts.window(&self.window));
                let _ = self.facts_none.set(Arc::clone(&windowed));
                Ok(Some(ProofColumn::Facts(
                    self.facts_none.get().map_or(windowed, Arc::clone),
                )))
            }
            Some(expr) => {
                if let Some(map) = self.facts_by_input.get()
                    && let Some(cached) = map.read().get(expr)
                {
                    return Ok(Some(ProofColumn::Facts(Arc::clone(cached))));
                }
                let Some(facts) = self.source.resident_zone_facts(Some(expr))? else {
                    return Ok(None);
                };
                if !facts.covers(&self.source.zone_bounds(), self.rows) {
                    return Ok(None);
                }
                let windowed = Arc::new(facts.window(&self.window));
                let map = self.facts_by_input.get_or_init(Default::default);
                let mut guard = map.write();
                let entry = guard
                    .entry(expr.clone())
                    .or_insert_with(|| Arc::clone(&windowed));
                Ok(Some(ProofColumn::Facts(Arc::clone(entry))))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile::EvidenceEvaluator;
    use crate::plan::AggRequest;
    use std::thread;
    use vortex_array::ExecutionCtx;
    use vortex_error::vortex_err;

    #[derive(Debug)]
    struct Parent(thread::ThreadId);

    impl ZoneSource for Parent {
        fn zone_bounds(&self) -> ZoneBounds {
            ZoneBounds::Fixed {
                rows_per_zone: 4,
                row_count: 12,
            }
        }

        fn resident_proof_column(
            &self,
            _: Option<&BoundExpression>,
        ) -> VortexResult<Option<ProofColumn>> {
            assert_ne!(
                self.0,
                thread::current().id(),
                "acquired parent facts on driver"
            );
            Ok(Some(ProofColumn::Facts(Arc::new(ZoneFacts::rows(
                self.zone_bounds(),
            )))))
        }
    }

    #[test]
    fn clipped_partials_acquire_parent_facts_only_when_executed() -> VortexResult<()> {
        let parent = Arc::new(Parent(thread::current().id()));
        let source = WindowedZones::clipped(parent, 12, &(1..10))
            .ok_or_else(|| vortex_err!("expected window"))?;
        let selected = [true, false, true].into_iter().collect();
        let job = source
            .resident_aggregates(&[AggRequest::row_count()], &selected)
            .ok_or_else(|| vortex_err!("expected resident kernel"))?;
        let columns = thread::spawn(move || {
            let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
            job(&mut ctx)
        })
        .join()
        .unwrap_or_else(|e| std::panic::resume_unwind(e))?;
        assert_eq!(
            columns,
            [vec![Some(Scalar::from(3_u64)), Some(Scalar::from(2_u64))]]
        );
        Ok(())
    }

    #[test]
    fn windowed_zone_facts_memoize_across_calls_and_snapshots() -> VortexResult<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct CountingParent(AtomicUsize);

        impl ZoneSource for CountingParent {
            fn zone_bounds(&self) -> ZoneBounds {
                ZoneBounds::Fixed {
                    rows_per_zone: 4,
                    row_count: 12,
                }
            }

            fn resident_proof_column(
                &self,
                _: Option<&BoundExpression>,
            ) -> VortexResult<Option<ProofColumn>> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(Some(ProofColumn::Facts(Arc::new(ZoneFacts::rows(
                    self.zone_bounds(),
                )))))
            }
        }

        let parent = Arc::new(CountingParent(AtomicUsize::new(0)));
        let source = WindowedZones::clipped(Arc::clone(&parent) as _, 12, &(1..10))
            .ok_or_else(|| vortex_err!("expected window"))?;
        let snap = source.resident_snapshot().unwrap();

        let f1 = source.resident_zone_facts(None)?.unwrap();
        let f2 = source.resident_zone_facts(None)?.unwrap();
        let f3 = snap.resident_zone_facts(None)?.unwrap();
        assert!(Arc::ptr_eq(&f1, &f2));
        assert!(Arc::ptr_eq(&f1, &f3));
        assert_eq!(parent.0.load(Ordering::Relaxed), 1);
        Ok(())
    }
}
