//! A split may retain resident column facts but must discard whole-source
//! proofs and lookups. Acquire and clip only when a consumer asks for zones.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::compile::evidence::ZoneFacts;
use crate::plan::{
    AggRequest, BoundExpression, EvidenceCost, IoCx, MetadataRequest, Plan, ResidentAggregates,
    ZoneBounds, ZoneSelection, ZoneSource, ZoneStatRequest,
};

#[derive(Clone, Debug)]
pub(super) struct WindowedZones {
    source: Arc<dyn ZoneSource>,
    window: Range<u64>,
    rows: u64,
    bounds: Arc<OnceLock<ZoneBounds>>,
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
        if window.end > rows || source.zone_stat_cost() != Some(EvidenceCost::InMemory) {
            return None;
        }
        Some(Arc::new(Self {
            source,
            window: window.clone(),
            rows,
            bounds: Arc::default(),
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

    fn resident_aggregates(
        self: Arc<Self>,
        requests: &[AggRequest],
        live: &ZoneSelection,
    ) -> Option<ResidentAggregates> {
        Some(ZoneFacts::aggregate_job(self, requests, live))
    }

    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        // Validating the parent and clipping the facts can both walk many
        // pages, even if the result fits in one zone.
        let view = self.clone();
        let input = input.clone();
        let agg = agg.clone();
        let dtype = stat_dtype.clone();
        Box::pin(async move {
            io.compute(move |_| {
                let Some(facts) = view.resident_zone_facts(Some(&input))? else {
                    return Ok(None);
                };
                if !facts.matches_bounds(&view.zone_bounds()) {
                    return Ok(None);
                }
                facts.bind(ZoneStatRequest {
                    input: &input,
                    agg: &agg,
                    stat_dtype: &dtype,
                })
            })
            .await
        })
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(facts) = self.source.resident_zone_facts(input)? else {
            return Ok(None);
        };
        if !facts.covers(&self.source.zone_bounds(), self.rows) {
            return Ok(None);
        }
        Ok(Some(Arc::new(facts.window(&self.window))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile::EvidenceEvaluator;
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

        fn resident_zone_facts(
            &self,
            _: Option<&BoundExpression>,
        ) -> VortexResult<Option<Arc<ZoneFacts>>> {
            assert_ne!(
                self.0,
                thread::current().id(),
                "acquired parent facts on driver"
            );
            Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))))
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
}
