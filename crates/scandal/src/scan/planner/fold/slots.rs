//! Post-filter aggregate demand. Each slot consumes either all its selected
//! physical zones in source order or its input expression on the exact selection.
//! No partial is published while a sibling can still fail to read or decode.

use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;

use super::ZoneFold;
use crate::compile::QueryMasks;
use crate::plan::{AggRequest, ColMask};

#[derive(Debug)]
pub(crate) struct AggregateInputs {
    // A selected lease is nonempty. An empty vector means this slot still
    // needs its expression evaluated on the decoded batch.
    partials: Vec<Vec<Scalar>>,
    pub(in crate::scan) columns: ColMask,
}

impl AggregateInputs {
    pub(in crate::scan) fn new(slot_count: usize) -> Self {
        Self {
            partials: vec![Vec::new(); slot_count],
            columns: ColMask::from_indices(Vec::new()),
        }
    }

    pub(in crate::scan) fn count(&mut self, slot: usize, rows: u64) {
        self.partials[slot].push(Scalar::from(rows));
    }

    pub(in crate::scan) fn offer(
        &mut self,
        slot: usize,
        fold: &ZoneFold<'_>,
        column: Vec<Option<Scalar>>,
    ) {
        let live = &fold.mask().live;
        if !fold.possible(true) || column.len() != live.len() {
            return;
        }
        let selected = live
            .iter()
            .zip(column)
            .filter_map(|(&keep, value)| keep.then_some(value));
        if let Some(values) = selected.collect::<Option<Vec<_>>>() {
            self.partials[slot] = values;
        }
    }

    pub(in crate::scan) fn values(&self, slot: usize) -> &[Scalar] {
        &self.partials[slot]
    }

    pub(in crate::scan) fn complete(&self) -> bool {
        self.partials.iter().all(|values| !values.is_empty())
    }

    /// A residual expression can be constant, so its field mask alone
    /// cannot tell us whether this lease still needs evaluation.
    pub(in crate::scan) fn residual(
        mut self,
        requests: &[AggRequest],
        dtype: &DType,
    ) -> Option<Box<Self>> {
        // A synthetic COUNT(*) saves no field reads by itself.
        if !self
            .partials
            .iter()
            .zip(requests)
            .any(|(values, req)| !values.is_empty() && !req.is_row_count())
        {
            return None;
        }
        self.columns = QueryMasks::aggregate_columns(
            requests
                .iter()
                .zip(&self.partials)
                .filter_map(|(req, values)| values.is_empty().then_some(req)),
            dtype,
        );
        Some(Box::new(self))
    }
}
