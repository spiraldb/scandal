//! The consumer of a stream of scalar states from one reduction.

use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::kernel::AccumulatorSet;
use crate::plan::AggRequest;

/// Merge partial rows from disjoint batches. Hosts must explicitly accept
/// any additional functions whose partials they permit in arbitrary order.
pub struct PartialMerger(AccumulatorSet);

impl PartialMerger {
    pub fn new(
        requests: &[AggRequest],
        accepts: impl Fn(&AggRequest) -> bool,
    ) -> VortexResult<Self> {
        for req in requests {
            vortex_ensure!(
                req.permits_reordered_partials() || accepts(req),
                "aggregate does not permit parallel merge: {:?}",
                req.func()
            );
        }
        Ok(Self(AccumulatorSet::try_new(requests)?))
    }

    pub fn merge(&mut self, batch: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        vortex_ensure!(batch.len() == 1, "expected a single scalar partial");
        let row = batch.execute_scalar(0, ctx)?;
        let states = row
            .as_struct_opt()
            .ok_or_else(|| vortex_err!("expected a state row"))?;
        let fields = states
            .fields_iter()
            .ok_or_else(|| vortex_err!("expected a row of partials"))?;
        vortex_ensure!(fields.len() == self.0.slot_count(), "invalid state row");
        for (slot, partial) in fields.enumerate() {
            self.0.merge_planned_partial(slot, &partial)?;
        }
        Ok(())
    }

    pub fn finish(self) -> VortexResult<Vec<Scalar>> {
        let mut state = self.0;
        state.finish()
    }
}
