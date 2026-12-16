//! A proof may consume several different physical partitions. Only its own
//! inputs contribute boundaries. No ordinal or exact partial crosses a cut.

use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::{CompiledProof, EvidenceEvaluator, ZoneFacts};
use crate::kernel::zone_set::ZoneSet;
use crate::plan::{RowSet, ZoneBounds, ZoneStatRequest};

/// Proven intervals for one proof in its owner's physical coordinates.
#[derive(Debug)]
pub struct ResidentProof {
    pub(crate) bounds: ZoneBounds,
    pub(crate) mask: Mask,
}

impl ResidentProof {
    #[must_use]
    pub fn rows(self) -> RowSet {
        ZoneSet::from_mask(self.mask).rows(&self.bounds)
    }
}

impl CompiledProof {
    /// Bind a resident snapshot per distinct statistics input. Missing inputs
    /// stay unknown. A caller can independently subtract each falsification
    /// from its candidate rows without aligning unrelated conjuncts.
    pub fn evaluate_resident(
        &self,
        rows: u64,
        mut resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<Arc<ZoneFacts>>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ResidentProof>> {
        let mut inputs = Vec::new();
        for slot in &*self.stat_slots {
            if !slot.shareable || inputs.iter().any(|(key, _)| key == &slot.input) {
                continue;
            }
            let facts = resolve(&slot.input)?
                .filter(|facts| facts.describes(&slot.input) && facts.bounds.covers(rows));
            inputs.push((slot.input.clone(), facts));
        }
        let Some(bounds) = ZoneBounds::refinement(
            inputs
                .iter()
                .filter_map(|(_, f)| f.as_ref().map(|v| v.bounds())),
        ) else {
            return Ok(None);
        };
        for facts in inputs.iter_mut().filter_map(|(_, f)| f.as_mut()) {
            if !facts.matches_bounds(&bounds) {
                *facts = Arc::new(facts.refine(&bounds)?);
            }
        }
        let mask = EvidenceEvaluator::eval_compiled_proof_in_memory(
            self,
            &bounds,
            |input, agg, stat_dtype| match inputs
                .iter()
                .find(|(key, _)| key == input)
                .and_then(|(_, facts)| facts.as_ref())
            {
                Some(facts) => facts.bind(ZoneStatRequest {
                    input,
                    agg,
                    stat_dtype,
                }),
                None => Ok(None),
            },
            ctx,
        )?;
        Ok(Some(ResidentProof { bounds, mask }))
    }
}
