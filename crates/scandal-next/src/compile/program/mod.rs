//! Conjunct splitting, dynamic snapshots and prepared list expansion.
mod dict_projection;
mod dynamic;
mod intervals;

use vortex_array::expr::BoundExpression;

use super::mask::{ScanMasks, UnnestMaskSplit};
use super::membership::prepare_membership;
use crate::plan::{DynamicExprUpdates, UnnestSpec};

pub(crate) struct CompiledUnnest {
    pub masks: UnnestMaskSplit,
    pub elem_conjuncts: Vec<BoundExpression>,
    updates: Vec<DynamicExprUpdates>,
}

impl CompiledUnnest {
    pub(crate) fn updates(&self) -> impl Iterator<Item = &DynamicExprUpdates> {
        self.updates.iter()
    }
}

/// Compiled expressions for expanding a list.
pub struct ScanProgram {
    spec: UnnestSpec,
    unnest: CompiledUnnest,
}

impl ScanProgram {
    pub(crate) fn compile_emit_with_session(spec: UnnestSpec) -> Self {
        let unnest = CompiledUnnest {
            masks: ScanMasks::split_unnest_masks(&spec),
            elem_conjuncts: Self::split_conjuncts(spec.element_filter.as_ref(), None)
                .0
                .into_iter()
                .map(prepare_membership)
                .collect(),
            updates: spec
                .element_filter
                .iter()
                .chain(&spec.post_filter)
                .chain([&spec.projection])
                .filter_map(DynamicExprUpdates::new)
                .collect(),
        };
        Self { spec, unnest }
    }
    pub(crate) fn compiled_unnest(&self) -> &CompiledUnnest {
        &self.unnest
    }
    pub(crate) fn unnest_spec(&self) -> &UnnestSpec {
        &self.spec
    }
}
