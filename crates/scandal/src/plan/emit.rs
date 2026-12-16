use crate::plan::{AggRequest, ColumnSelection, FieldMaskOps};
use vortex_array::dtype::{DType, Field, FieldMask, FieldName, FieldNames, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::{Expression, Lambda, get_item, is_not_null, mask, pack, root, var};
use vortex_functions::expr::{list_transform, select};

/// Output mode of a [`crate::operator::scan::Scan`]: row projection, ungrouped scalar aggregation,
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
    /// Fused `UNNEST` over a single `List` / `FixedSizeList` column path with two-phase element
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

    /// Both aggregate shapes bypass per-row LIMIT and row ordering.
    #[must_use]
    pub const fn is_aggregate(&self) -> bool {
        matches!(self, Self::Aggregate { .. })
    }

    #[must_use]
    pub const fn is_scalar_aggregate(&self) -> bool {
        matches!(self, Self::Aggregate { keys, .. } if keys.is_empty())
    }

    #[must_use]
    pub const fn is_grouped_aggregate(&self) -> bool {
        matches!(self, Self::Aggregate { keys, .. } if !keys.is_empty())
    }

    /// Projects the entire `root_dtype` unchanged (`BoundExpression::new_root(root_dtype.clone())`).
    #[must_use]
    pub fn project_all(root_dtype: &DType) -> Self {
        Self::Project(BoundExpression::new_root(root_dtype.clone()))
    }

    /// Wraps an already-bound projection expression into [`Emit::Project`].
    #[must_use]
    pub const fn project_expr(expr: BoundExpression) -> Self {
        Self::Project(expr)
    }

    /// Wraps an [`super::UnnestSpec`] into [`Emit::Unnest`].
    #[must_use]
    pub fn unnest(spec: super::UnnestSpec) -> Self {
        Self::Unnest(Box::new(spec))
    }

    /// Projects named top-level struct fields from `root_dtype` via `vortex.select`.
    pub fn project_fields(root_dtype: &DType, names: impl Into<FieldNames>) -> VortexResult<Self> {
        let names = names.into();
        ColumnSelection::from_paths(
            names
                .iter()
                .cloned()
                .map(vortex_array::dtype::FieldPath::from_name),
        )
        .bind(root_dtype)?;
        select(names, root()).bind(root_dtype).map(Self::Project)
    }

    /// Projects `root_dtype` under explicit [`FieldMask`]s (handling flat `Select`, nested `Struct`
    /// paths, and `List<Struct>` element pruning via `ListTransform`).
    pub fn project_masks(root_dtype: &DType, masks: &[FieldMask]) -> VortexResult<Self> {
        Self::project_columns(root_dtype, &ColumnSelection::from_masks(masks.to_vec()))
    }

    /// Bind ordinals and named paths before constructing an output expression.
    pub fn project_columns(root_dtype: &DType, cols: &ColumnSelection) -> VortexResult<Self> {
        cols.bind(root_dtype)?.emit()
    }
}

impl crate::plan::BoundProjection<'_> {
    pub(crate) fn emit(&self) -> VortexResult<Emit> {
        let expr = build_projection_expr(self.schema(), self.masks(), root(), 0)?;
        expr.bind(self.schema()).map(Emit::Project)
    }
}

fn build_projection_expr(
    dtype: &DType,
    masks: &[FieldMask],
    child: Expression,
    depth: usize,
) -> VortexResult<Expression> {
    if masks.iter().any(FieldMask::matches_all) {
        return Ok(child);
    }
    match dtype {
        DType::Struct(sf, nullability) => {
            let indices = FieldMaskOps::resolve_struct_indices(dtype, masks);
            let mut all_flat = true;
            for &idx in &indices {
                if let Some(name) = sf.field_name(idx) {
                    let sub = FieldMaskOps::step(masks, &Field::Name(name.clone()));
                    if !sub.iter().any(FieldMask::matches_all) {
                        all_flat = false;
                        break;
                    }
                }
            }
            if all_flat {
                let names: FieldNames = indices
                    .iter()
                    .filter_map(|&idx| sf.field_name(idx).cloned())
                    .collect();
                return Ok(select(names, child));
            }
            let mut entries = Vec::with_capacity(indices.len());
            for idx in indices {
                if let (Some(name), Some(ft)) = (sf.field_name(idx), sf.field_by_index(idx)) {
                    let sub = FieldMaskOps::step(masks, &Field::Name(name.clone()));
                    let field_child = get_item(name.clone(), child.clone());
                    let sub_expr = build_projection_expr(&ft, &sub, field_child, depth + 1)?;
                    entries.push((name.clone(), sub_expr));
                }
            }
            let packed = pack(entries, Nullability::NonNullable);
            if nullability.is_nullable() {
                Ok(mask(packed, is_not_null(child)))
            } else {
                Ok(packed)
            }
        }
        DType::List(elem, _) => {
            let sub = FieldMaskOps::step(masks, &Field::ElementType);
            if sub.is_empty() || sub.iter().any(FieldMask::matches_all) {
                return Ok(child);
            }
            let param_name = FieldName::from(format!("__scandal_elem_{depth}"));
            let body = build_projection_expr(elem, &sub, var(param_name.clone()), depth + 1)?;
            let lambda = Lambda::new([param_name], body)?;
            Ok(list_transform(child, lambda))
        }
        DType::FixedSizeList(..) => {
            let sub = FieldMaskOps::step(masks, &Field::ElementType);
            if !sub.is_empty() && !sub.iter().any(FieldMask::matches_all) {
                vortex_bail!("scan expressions cannot project inside fixed-size list elements");
            }
            Ok(child)
        }
        _ => Ok(child),
    }
}
