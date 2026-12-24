//! A proof may consume several different physical partitions. Only its own
//! inputs contribute boundaries. No ordinal or exact partial crosses a cut.

use std::sync::Arc;

use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::expr::BoundExpression;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::{CompiledProof, ZoneFacts};
use crate::compile::ZoneStats;
use crate::kernel::zone_set::ZoneSet;
use crate::plan::{RowSet, ZoneBounds, ZoneStatRequest};

/// A resident physical table in its original zone order. Implementations may
/// expose individual statistics without unpacking a row for every zone.
pub trait ZoneTable: Send + Sync {
    fn zones(&self) -> usize;

    /// Conservative per-zone facts for refinement and scalar fallback.
    fn stats(&self, ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<ZoneStats>]>>;

    /// Return one value per zone, with nulls for unknowns, or None to fall
    /// back to facts. Directional bounds are for proofs only, never exact
    /// aggregate partials. Apply the same safety checks as for scalar facts.
    fn proof_column(
        &self,
        _agg: &AggregateFnRef,
        _ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        Ok(None)
    }
}

/// Proof evidence for one physical input in the owner's coordinates.
#[derive(Clone)]
pub enum ProofColumn {
    Facts(Arc<ZoneFacts>),
    Table {
        input: BoundExpression,
        bounds: ZoneBounds,
        table: Arc<dyn ZoneTable>,
    },
}

impl ProofColumn {
    #[must_use]
    pub fn bounds(&self) -> &ZoneBounds {
        match self {
            Self::Facts(facts) => facts.bounds(),
            Self::Table { bounds, .. } => bounds,
        }
    }

    #[must_use]
    pub(crate) fn describes(&self, key: &BoundExpression) -> bool {
        match self {
            Self::Facts(facts) => facts.describes(key),
            Self::Table {
                input,
                bounds,
                table,
            } => input == key && bounds.len() == table.zones(),
        }
    }

    #[must_use]
    pub(crate) fn matches_bounds(&self, bounds: &ZoneBounds) -> bool {
        match self {
            Self::Facts(facts) => facts.matches_bounds(bounds),
            Self::Table {
                bounds: own, table, ..
            } => {
                table.zones() == bounds.len()
                    && match (own, bounds) {
                        (ZoneBounds::Ragged(lhs), ZoneBounds::Ragged(rhs)) => {
                            Arc::ptr_eq(lhs, rhs) || lhs == rhs
                        }
                        (lhs, rhs) => lhs == rhs,
                    }
            }
        }
    }

    #[must_use]
    pub(crate) fn for_field(&self, input: &BoundExpression) -> Self {
        match self {
            Self::Facts(facts) => Self::Facts(Arc::new(facts.for_field(input))),
            Self::Table { bounds, table, .. } => Self::Table {
                input: input.clone(),
                bounds: bounds.clone(),
                table: Arc::clone(table),
            },
        }
    }

    pub(crate) fn facts(&self, ctx: &mut ExecutionCtx) -> VortexResult<Arc<ZoneFacts>> {
        match self {
            Self::Facts(facts) => Ok(Arc::clone(facts)),
            Self::Table {
                input,
                bounds,
                table,
            } => Ok(Arc::new(ZoneFacts::shared_column(
                bounds.clone(),
                input.clone(),
                table.stats(ctx)?,
            )?)),
        }
    }

    pub(crate) fn bind(
        &self,
        request: ZoneStatRequest<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        match self {
            Self::Facts(facts) => facts.bind(request),
            Self::Table { table, .. } => match table.proof_column(request.agg, ctx)? {
                Some(column) => Ok(Some(column)),
                None => self.facts(ctx)?.bind(request),
            },
        }
    }
}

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
    pub(crate) fn evaluate_columns(
        &self,
        rows: u64,
        mut resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<ProofColumn>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ResidentProof>> {
        let mut inputs = Vec::new();
        for slot in &*self.stat_slots {
            if !slot.shareable || inputs.iter().any(|(key, _)| key == &slot.input) {
                continue;
            }
            let facts = resolve(&slot.input)?
                .filter(|facts| facts.describes(&slot.input) && facts.bounds().covers(rows));
            inputs.push((slot.input.clone(), facts));
        }
        let Some(bounds) = ZoneBounds::refinement(
            inputs
                .iter()
                .filter_map(|(_, f)| f.as_ref().map(|v| v.bounds())),
        ) else {
            return Ok(None);
        };
        for column in inputs.iter_mut().filter_map(|(_, f)| f.as_mut()) {
            // A split zone can inherit bounds but not counts or exact partials.
            if column.bounds() != &bounds {
                *column = ProofColumn::Facts(Arc::new(column.facts(ctx)?.refine(&bounds)?));
            }
        }
        let mask = self.evaluate_bound(
            &bounds,
            |slot, ctx| {
                let Some(column) = inputs
                    .iter()
                    .find(|(key, _)| key == &slot.input)
                    .and_then(|(_, column)| column.as_ref())
                else {
                    return Ok(None);
                };
                column.bind(
                    ZoneStatRequest {
                        input: &slot.input,
                        agg: &slot.agg,
                        stat_dtype: &slot.stat_dtype,
                    },
                    ctx,
                )
            },
            ctx,
        )?;
        Ok(Some(ResidentProof { bounds, mask }))
    }
}
