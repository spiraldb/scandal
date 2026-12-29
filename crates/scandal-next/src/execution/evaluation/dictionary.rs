//! One scan's decisions and computed values for an encoded domain.
//! A plan dictionary is shared by its code pages. For encodings inside an
//! opaque leaf, only slices of the decoded page can share the result.
use super::{ArrayRef, ConditionId, VortexResult, scheduler::Backing};
use crate::kernel::project::Evaluated;
use vortex_array::ExecutionCtx;

#[derive(Default)]
pub(super) struct Dictionary {
    // Exact conditions only. The verdict must hold for every code page.
    tests: Vec<(ConditionId, bool)>,
    projected: Vec<(Evaluated, Vec<Backing>)>,
}

impl Dictionary {
    pub(super) fn rejects(&self, id: ConditionId) -> Option<bool> {
        self.tests
            .iter()
            .find(|(test, _)| *test == id)
            .map(|(_, reject)| *reject)
    }

    pub(super) fn record(&mut self, id: ConditionId, reject: bool) -> bool {
        if self.rejects(id).is_some() {
            return false;
        }
        self.tests.push((id, reject));
        true
    }

    /// Keep the physical result and its charge together. The expression
    /// includes the identity of its operands, even across chunk boundaries.
    pub(super) fn project(
        &mut self,
        expr: &ArrayRef,
        ctx: &mut ExecutionCtx,
        inputs: &mut Vec<Backing>,
        fund: impl FnOnce(&ArrayRef, &[Backing]) -> Option<Vec<Backing>>,
    ) -> VortexResult<Evaluated> {
        if let Some((result, paid)) = self.projected.iter().find(|(v, _)| v.matches(expr)) {
            inputs.extend_from_slice(paid);
            return Ok(result.clone());
        }
        let result = Evaluated::new(expr, ctx)?;
        if let Some(paid) = fund(result.result(), inputs) {
            inputs.extend_from_slice(&paid);
            self.projected.push((result.clone(), paid));
        }
        Ok(result)
    }
}
