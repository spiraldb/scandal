//! A dictionary can omit a codes read only with evidence for both children.
use super::{Plan, ShareId};
use std::sync::{Arc, Weak};

/// A full-domain coverage assertion tied to the identity of both plans.
/// The default makes no claim about unreferenced dictionary values.
#[derive(Clone, Debug, Default)]
pub struct DictionaryCoverage {
    codes: Weak<Plan>,
    values: Weak<Plan>,
}

impl DictionaryCoverage {
    #[must_use]
    pub fn covers(&self, codes: &Arc<Plan>, values: &Arc<Plan>) -> bool {
        std::ptr::eq(self.codes.as_ptr(), Arc::as_ptr(codes))
            && std::ptr::eq(self.values.as_ptr(), Arc::as_ptr(values))
    }
}

impl Plan {
    /// Bind a dictionary without assuming every value occurs in its codes.
    ///
    /// Defaults to `shared_values: true` so formats that share dictionary values across
    /// multiple morsels opt in safely; formats with single-morsel unretained dictionaries
    /// should call [`Self::with_shared_values`] with `false`.
    #[must_use]
    pub fn dict(codes: Arc<Plan>, values: Arc<Plan>, share_id: ShareId) -> Self {
        let dtype = values
            .dtype()
            .union_nullability(codes.dtype().nullability());
        Self::Dict {
            dtype,
            codes,
            values,
            coverage: DictionaryCoverage::default(),
            share_id,
            shared_values: true,
        }
    }

    /// Declares whether a [`Plan::Dict`]'s `values` may be shared across multiple morsels.
    #[must_use]
    pub fn with_shared_values(mut self, shared: bool) -> Self {
        if let Self::Dict { shared_values, .. } = &mut self {
            *shared_values = shared;
        }
        self
    }

    /// A dictionary backed by a trusted guarantee of complete coverage.
    ///
    /// # Safety
    /// Every value position must be referenced by at least one valid code
    /// across this exact codes plan. Consumers can skip reading codes for
    /// DISTINCT and forward the assertion to Vortex on complete reads.
    #[must_use]
    pub unsafe fn dict_with_full_coverage(
        codes: Arc<Plan>,
        values: Arc<Plan>,
        share_id: ShareId,
    ) -> Self {
        let mut plan = Self::dict(codes, values, share_id);
        if let Self::Dict {
            codes,
            values,
            coverage,
            ..
        } = &mut plan
        {
            *coverage = DictionaryCoverage {
                codes: Arc::downgrade(codes),
                values: Arc::downgrade(values),
            };
        }
        plan
    }
}
