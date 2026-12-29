//! Conjunct splitting, dynamic snapshots and prepared list expansion.
mod dict_projection;
mod dynamic;
mod intervals;

use vortex_array::expr::BoundExpression;
use vortex_session::VortexSession;
use crate::plan::{DynamicExprUpdates, Emit, UnnestSpec};
use super::mask::{ScanMasks, UnnestMaskSplit};
use super::membership::prepare_membership;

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
    pub(crate) fn compile_emit_with_session(_: Option<BoundExpression>, emit: Emit, _: &VortexSession) -> Self {
        let Emit::Unnest(spec) = emit else { unreachable!() };
        let unnest = CompiledUnnest {
            masks: ScanMasks::split_unnest_masks(&spec),
            elem_conjuncts: Self::split_conjuncts(spec.element_filter.as_ref(), None).0
                .into_iter().map(prepare_membership).collect(),
            updates: spec.element_filter.iter().chain(&spec.post_filter).chain([&spec.projection])
                .filter_map(DynamicExprUpdates::new).collect(),
        };
        Self { spec: *spec, unnest }
    }
    pub(crate) fn compiled_unnest(&self) -> Option<&CompiledUnnest> {Some(&self.unnest)}
    pub(crate) fn unnest_spec(&self) -> Option<&UnnestSpec> {Some(&self.spec)}
}
