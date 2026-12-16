//! The model knows a bound across *all* splits and windows that the scan
//! does not. See operation::fold: at most 1024 i32s or small half-integers.
//! Reduce those SUM states with Vortex under that host-owned contract.

use scandal::operator::scan::AccumulatorSet;
use scandal::plan::{AccumulatorRef, AggRequest};
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use super::Case;

pub(super) struct Reduction {
    state: AccumulatorSet,
    sums: Vec<Option<AccumulatorRef>>,
}

impl Reduction {
    pub(super) fn new(case: &Case, requests: &[AggRequest]) -> VortexResult<Self> {
        let external = case.split.is_some()
            || case
                .aggregate
                .as_ref()
                .is_some_and(|a| a.partials.is_some());
        let sums = requests
            .iter()
            .map(|req| {
                (external && req.func().is::<SumV2>())
                    .then(|| req.func().accumulator(&req.input_dtype()))
                    .transpose()
            })
            .collect::<VortexResult<Vec<_>>>()?;
        Ok(Self {
            state: AccumulatorSet::try_new(requests)?,
            sums,
        })
    }

    pub(super) fn merge_partial(&mut self, slot: usize, value: &Scalar) -> VortexResult<()> {
        match &mut self.sums[slot] {
            Some(sum) => sum.combine_partials(value),
            None => self.state.merge_partial(slot, value),
        }
    }

    pub(super) fn merge_from(&mut self, worker: &mut AccumulatorSet) -> VortexResult<()> {
        if self.sums.iter().all(Option::is_none) {
            return self.state.merge_from(worker);
        }
        let partials = worker.export_partials()?;
        for (slot, sum) in self.sums.iter_mut().enumerate() {
            if let Some(sum) = sum {
                sum.combine_partials(
                    partials[slot]
                        .as_ref()
                        .ok_or_else(|| vortex_err!("missing sum state"))?,
                )?;
            } else {
                self.state.merge_slot_from(slot, worker, slot)?;
            }
        }
        Ok(())
    }

    pub(super) fn finish(&mut self) -> VortexResult<Vec<Scalar>> {
        let mut out = self.state.finish()?;
        for (slot, sum) in self.sums.iter_mut().enumerate() {
            if let Some(sum) = sum {
                out[slot] = sum.finish()?;
            }
        }
        Ok(out)
    }
}
