use crate::plan::AggRequest;
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_bail};

/// Output of a scan, including row projection, ungrouped scalar aggregation,
/// streaming partial grouped aggregation (`GROUP BY` / `DISTINCT`), or fused `UNNEST`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Emit {
    /// Emit batches transformed by an open Vortex [`BoundExpression`] (`root()`, `select(...)`, `pack(...)`, or custom `ScalarFnVTable`).
    Project(BoundExpression),
    /// No keys means one global group, even over empty input. Otherwise emit
    /// partial states only for observed keys. An empty measure list with
    /// keys requests DISTINCT. Consumers merge states per key (or deduplicate
    /// keys) across batches and workers before finalization.
    Aggregate {
        keys: Vec<BoundExpression>,
        measures: Vec<AggRequest>,
    },
    /// Fused `UNNEST` over one or more `List` / `FixedSizeList` column paths with two-phase element
    /// zone pruning + filtering, struct subfield pruning, and `RunEnd`-encoded parent columns.
    Unnest(Box<super::UnnestSpec>),
}

impl Emit {
    /// Reduce to a single global group. By default each worker retains its state.
    #[must_use]
    pub const fn scalar_aggregate(measures: Vec<AggRequest>) -> Self {
        Self::Aggregate {
            keys: Vec::new(),
            measures,
        }
    }

    /// Emit batches of keys and [partial states](AggRequest::partial_dtype)
    /// in columns `[k0, ..., a0, ...]`. Keys may repeat across batches or rows.
    pub fn grouped_aggregate(
        keys: Vec<BoundExpression>,
        measures: Vec<AggRequest>,
    ) -> VortexResult<Self> {
        if keys.is_empty() {
            vortex_bail!("grouped aggregation requires at least one key");
        }
        Ok(Self::Aggregate { keys, measures })
    }

    /// Measures in output order for scalar or grouped reductions.
    #[must_use]
    pub fn aggregates(&self) -> &[AggRequest] {
        match self {
            Self::Aggregate { measures, .. } => measures,
            Self::Project(_) | Self::Unnest(_) => &[],
        }
    }

    /// Grouping expressions and measures for keyed output only.
    #[must_use]
    pub fn group_by(&self) -> Option<(&[BoundExpression], &[AggRequest])> {
        match self {
            Self::Aggregate { keys, measures } if !keys.is_empty() => Some((keys, measures)),
            _ => None,
        }
    }

    #[must_use]
    pub const fn is_scalar_aggregate(&self) -> bool {
        matches!(self, Self::Aggregate { keys, .. } if keys.is_empty())
    }

    #[must_use]
    pub const fn is_grouped_aggregate(&self) -> bool {
        matches!(self, Self::Aggregate { keys, .. } if !keys.is_empty())
    }

    /// Wraps an [`super::UnnestSpec`] into [`Emit::Unnest`].
    #[must_use]
    pub fn unnest(spec: super::UnnestSpec) -> Self {
        Self::Unnest(Box::new(spec))
    }
}
