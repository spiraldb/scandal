//! Validate a file schema once, then adapt its expanded partitions on demand.

mod lazy;
mod zones;

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use rustc_hash::FxHashSet;
use vortex_array::dtype::{DType, Field, FieldPath};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::compile::{CompiledConjunct, DictPushdownEligibility, ScanMasks};
use crate::format::SubtreeDemand;
use crate::plan::{
    BoundExpression, BoundFieldExt, ColumnOrdering, EvidenceCost, FieldOrdinal, IndexEvidence,
    IoContext, LazyNode, MetadataRequest, PartitionRowIndex, PartitionSequence, PartitionSource,
    Plan, PreparedIndex, SecondaryIndex,
};

use super::{
    CastLeaf, FieldMapping, FileDefault, RemapFieldSource, SchemaEvolution, translate_masks,
};
use zones::ProjectedZoneSource;

/// How a table column's ordering relates to physical file order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OrderingMapping {
    /// Monotonically preserves the ordering of a physical column (exact or safe widening).
    Physical(FieldOrdinal),
    /// Constant value across all rows (sorted in any direction).
    Constant,
    /// Strictly ascending row IDs (`base + row_ordinal`, sorted ascending only).
    AscendingRowId,
    /// Ordering cannot be guaranteed from physical order (e.g., coalesced file default).
    Unordered,
}

/// Authoritative per-field resolution for one table column under a [`SchemaProjection`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedFieldMapping {
    table: FieldOrdinal,
    mapping: FieldMapping,
    unchanged_physical: Option<FieldOrdinal>,
    ordering: OrderingMapping,
}

impl ResolvedFieldMapping {
    fn resolve(
        table_ord: FieldOrdinal,
        mapping: FieldMapping,
        table: &DType,
        physical: &DType,
    ) -> Self {
        let unchanged_physical = if !table.is_nullable() && !physical.is_nullable() {
            match &mapping {
                FieldMapping::Physical(phys_id) => {
                    let from = physical
                        .as_struct_fields_opt()
                        .and_then(|sf| sf.field_by_index(phys_id.0));
                    let to = table
                        .as_struct_fields_opt()
                        .and_then(|sf| sf.field_by_index(table_ord.0));
                    from.zip(to)
                        .and_then(|(from, to)| (from == to).then_some(*phys_id))
                }
                _ => None,
            }
        } else {
            None
        };

        let ordering = if physical.is_nullable() {
            match &mapping {
                FieldMapping::Constant(v) if v.is_null() => OrderingMapping::Constant,
                _ => OrderingMapping::Unordered,
            }
        } else {
            match &mapping {
                FieldMapping::Physical(phys_id) => OrderingMapping::Physical(*phys_id),
                FieldMapping::Constant(_)
                | FieldMapping::FileDefault {
                    source: None,
                    default: FileDefault::Constant(_),
                } => OrderingMapping::Constant,
                FieldMapping::FileDefault {
                    source: None,
                    default: FileDefault::RowId(_),
                } => OrderingMapping::AscendingRowId,
                FieldMapping::RowId { .. }
                | FieldMapping::FileDefault {
                    source: Some(_), ..
                } => OrderingMapping::Unordered,
            }
        };

        Self {
            table: table_ord,
            mapping,
            unchanged_physical,
            ordering,
        }
    }

    /// Physical input column read from the underlying file, if any.
    #[must_use]
    pub(crate) const fn physical_input(&self) -> Option<FieldOrdinal> {
        match self.mapping {
            FieldMapping::Physical(id)
            | FieldMapping::FileDefault {
                source: Some(id), ..
            } => Some(id),
            FieldMapping::FileDefault { source: None, .. }
            | FieldMapping::Constant(_)
            | FieldMapping::RowId { .. } => None,
        }
    }

    /// Physical column with identical non-nullable parent and exact field `DType`.
    #[must_use]
    pub(crate) const fn unchanged_physical(&self) -> Option<FieldOrdinal> {
        self.unchanged_physical
    }

    /// Physical column eligible for zone statistics and ranking hints.
    #[must_use]
    pub(crate) const fn stats_column(&self) -> Option<FieldOrdinal> {
        self.unchanged_physical
    }

    /// Physical column eligible for dictionary-encoding hints.
    #[must_use]
    pub(crate) const fn dict_column(&self) -> Option<FieldOrdinal> {
        self.unchanged_physical
    }

    /// Ordering relationship between this table column and physical file order.
    #[must_use]
    pub(crate) const fn ordering(&self) -> OrderingMapping {
        self.ordering
    }

    /// Underlying [`FieldMapping`].
    #[must_use]
    pub(crate) const fn mapping(&self) -> &FieldMapping {
        &self.mapping
    }

    /// Constant scalar value in the table column's `DType`, when every row in the
    /// file yields the same constant value (`Constant` or sourceless `FileDefault::Constant`).
    #[must_use]
    pub(crate) fn constant_scalar(&self, table: &DType, physical: &DType) -> Option<Scalar> {
        if table.is_nullable() || physical.is_nullable() {
            return None;
        }
        let target_dt = table.as_struct_fields_opt()?.field_by_index(self.table.0)?;
        match &self.mapping {
            FieldMapping::Constant(val) => {
                if val.dtype() == &target_dt {
                    Some(val.clone())
                } else {
                    val.cast(&target_dt).ok()
                }
            }
            FieldMapping::FileDefault {
                source: None,
                default: FileDefault::Constant(v),
            } => Scalar::from(*v).cast(&target_dt).ok(),
            _ => None,
        }
    }
}

#[derive(Debug)]
struct StructMapping {
    raw: Arc<[FieldMapping]>,
    resolved: Arc<[ResolvedFieldMapping]>,
}

#[derive(Debug)]
pub(crate) struct SchemaProjection {
    physical: DType,
    table: DType,
    mappings: Option<StructMapping>,
}

impl SchemaProjection {
    /// Resolve names and types before any file I/O. Equal schemas keep the
    /// original format's evidence and request pushdown path.
    pub(crate) fn try_new(table: &DType, physical: &DType) -> VortexResult<Option<Arc<Self>>> {
        if table == physical {
            return Ok(None);
        }
        Self::resolve(&SchemaEvolution::new(table.clone())?, physical, None)
    }

    pub(crate) fn resolve(
        schema: &SchemaEvolution,
        physical: &DType,
        ids: Option<&[Option<i32>]>,
    ) -> VortexResult<Option<Arc<Self>>> {
        let mappings = schema.resolve_mappings(physical, ids)?;
        Ok(Self::from_mappings(
            schema.table_dtype(),
            physical,
            mappings,
        ))
    }

    pub(crate) fn from_mappings(
        table: &DType,
        physical: &DType,
        mappings: Vec<FieldMapping>,
    ) -> Option<Arc<Self>> {
        if table == physical
            && mappings
                .iter()
                .enumerate()
                .all(|(i, m)| *m == FieldMapping::Physical(FieldOrdinal(i)))
        {
            return None;
        }
        let resolved: Vec<ResolvedFieldMapping> = mappings
            .iter()
            .enumerate()
            .map(|(i, m)| {
                ResolvedFieldMapping::resolve(FieldOrdinal(i), m.clone(), table, physical)
            })
            .collect();
        Some(Arc::new(Self {
            physical: physical.clone(),
            table: table.clone(),
            mappings: Some(StructMapping {
                raw: mappings.into(),
                resolved: resolved.into(),
            }),
        }))
    }

    pub(super) fn compatible(from: &DType, to: &DType) -> bool {
        if from == to {
            return true;
        }
        if from.is_nested() || to.is_nested() || (from.is_nullable() && !to.is_nullable()) {
            return false;
        }
        if from.as_nullable() == *to {
            return true;
        }
        if let (DType::Decimal(a, _), DType::Decimal(b, _)) = (from, to) {
            return a.scale() == b.scale() && a.precision() <= b.precision();
        }
        let (DType::Primitive(src, _), DType::Primitive(dst, _)) = (from, to) else {
            return false;
        };
        src.byte_width() < dst.byte_width()
            && ((src.is_unsigned_int() && dst.is_int())
                || (src.is_signed_int() && dst.is_signed_int())
                || (src.is_float() && dst.is_float()))
    }

    /// Authoritative per-field resolution for `table` column ordinal.
    #[must_use]
    pub(crate) fn field_mapping(&self, table: FieldOrdinal) -> Option<&ResolvedFieldMapping> {
        self.mappings.as_ref()?.resolved.get(table.0)
    }

    /// All resolved per-field mappings in table column order.
    #[must_use]
    pub(crate) fn resolved_mappings(&self) -> Option<&[ResolvedFieldMapping]> {
        self.mappings.as_ref().map(|m| m.resolved.as_ref())
    }

    /// Supply the physical inputs, keeping the output and any residual
    /// predicate above the projection. Missing fields are constants.
    pub(crate) fn input_demand(&self, demand: &SubtreeDemand, prune: bool) -> SubtreeDemand {
        let raw_mappings = self
            .mappings
            .as_ref()
            .map(|m| m.raw.as_ref())
            .unwrap_or_default();
        let masks = translate_masks(
            &self.table,
            &self.physical,
            raw_mappings,
            demand.field_masks(),
            true,
        );
        let predicates = demand
            .row_predicates()
            .iter()
            .filter(|_| prune)
            .filter_map(|p| {
                self.rebind_expr_to_physical(&p.expression)
                    .map(|expr| p.rebind(expr))
            })
            .collect();
        demand.inputs(masks.into(), predicates)
    }

    /// Translate a table-bound expression into physical coordinates whenever
    /// every referenced column is an unchanged physical column (supporting
    /// reordered and field-ID-renamed columns).
    pub(crate) fn rebind_expr_to_physical(
        &self,
        expr: &BoundExpression,
    ) -> Option<BoundExpression> {
        if self.mappings.is_none() || self.table.is_nullable() || self.physical.is_nullable() {
            return None;
        }
        self.rebind_expr_inner(expr)
    }

    fn rebind_expr_inner(&self, expr: &BoundExpression) -> Option<BoundExpression> {
        if expr.is_root() {
            return None;
        }
        if let Some(table_col) = expr.physical_field(&self.table) {
            let phys_col = self.unchanged_column(table_col)?;
            return phys_col.bind_input(&self.physical).ok();
        }
        if expr.children().iter().any(BoundExpression::is_root) {
            return None;
        }
        if expr.children().is_empty() {
            return Some(expr.clone());
        }
        let scalar_fn = expr.as_scalar()?;
        let children = expr
            .children()
            .iter()
            .map(|child| self.rebind_expr_inner(child))
            .collect::<Option<Vec<_>>>()?;
        BoundExpression::try_new(scalar_fn.clone(), children).ok()
    }

    pub(super) fn translate_unchanged_path(&self, path: &FieldPath) -> Option<FieldPath> {
        let (Field::Name(name), tail) = path.parts().split_first()? else {
            return None;
        };
        let table_idx = self.table.as_struct_fields_opt()?.find(name)?;
        let phys_ord = self.unchanged_column(FieldOrdinal(table_idx))?;
        let phys_name = self
            .physical
            .as_struct_fields_opt()?
            .field_name(phys_ord.0)?;
        let mut parts = Vec::with_capacity(path.parts().len());
        parts.push(Field::Name(phys_name.clone()));
        parts.extend_from_slice(tail);
        Some(FieldPath::from(parts))
    }

    /// Rebind a table-bound [`CompiledConjunct`] into physical coordinates for
    /// secondary-index preparation when all referenced columns are unchanged.
    pub(crate) fn rebind_conjunct(&self, conjunct: &CompiledConjunct) -> Option<CompiledConjunct> {
        let eval = self.rebind_expr_to_physical(&conjunct.eval)?;
        let masks = ScanMasks::referenced_field_masks(&eval);
        let filter_cols = ScanMasks::masks_to_column_selection(&masks, Some(&self.physical));
        let single_col_expr = conjunct
            .single_col_expr
            .as_ref()
            .and_then(|(col, expr)| Some((self.unchanged_column(*col)?, expr.clone())));
        let single_path_expr = conjunct
            .single_path_expr
            .as_ref()
            .and_then(|(path, expr)| Some((self.translate_unchanged_path(path)?, expr.clone())));
        let dict_pushdown = match conjunct.dict_pushdown {
            DictPushdownEligibility::Eligible(col) => {
                DictPushdownEligibility::Eligible(self.unchanged_column(col)?)
            }
            ineligible => ineligible,
        };
        let dict_pushdown_non_nullable = match conjunct.dict_pushdown_non_nullable {
            DictPushdownEligibility::Eligible(col) => {
                DictPushdownEligibility::Eligible(self.unchanged_column(col)?)
            }
            ineligible => ineligible,
        };
        let dict_pushdown_path = match &conjunct.dict_pushdown_path {
            DictPushdownEligibility::Eligible(path) => {
                DictPushdownEligibility::Eligible(self.translate_unchanged_path(path)?)
            }
            DictPushdownEligibility::Ineligible(reason) => {
                DictPushdownEligibility::Ineligible(*reason)
            }
        };
        let dict_pushdown_path_non_nullable = match &conjunct.dict_pushdown_path_non_nullable {
            DictPushdownEligibility::Eligible(path) => {
                DictPushdownEligibility::Eligible(self.translate_unchanged_path(path)?)
            }
            DictPushdownEligibility::Ineligible(reason) => {
                DictPushdownEligibility::Ineligible(*reason)
            }
        };
        let (single_col_falsify, single_col_satisfy) = if single_col_expr.is_some() {
            (
                conjunct.single_col_falsify.clone(),
                conjunct.single_col_satisfy.clone(),
            )
        } else {
            (None, None)
        };
        let (single_path_falsify, single_path_satisfy) = if single_path_expr.is_some() {
            (
                conjunct.single_path_falsify.clone(),
                conjunct.single_path_satisfy.clone(),
            )
        } else {
            (None, None)
        };
        Some(CompiledConjunct {
            eval,
            falsify_proof: None,
            satisfy_proof: None,
            filter_cols,
            dict_pushdown,
            dict_pushdown_non_nullable,
            dict_pushdown_path,
            dict_pushdown_path_non_nullable,
            single_col_expr,
            single_col_falsify,
            single_col_satisfy,
            single_path_expr,
            single_path_falsify,
            single_path_satisfy,
            single_path_null_can_satisfy: conjunct.single_path_null_can_satisfy,
            advisory: conjunct.advisory,
            is_infallible: conjunct.is_infallible,
            sub_struct_expr: None,
        })
    }

    pub(crate) fn constant_column_for_expr(
        &self,
        input: &BoundExpression,
    ) -> Option<(Scalar, DType)> {
        let col = input.physical_field(&self.table)?;
        let scalar = self
            .field_mapping(col)?
            .constant_scalar(&self.table, &self.physical)?;
        Some((scalar, input.dtype().clone()))
    }

    pub(crate) fn constant_column_for_request(
        &self,
        request: &MetadataRequest,
    ) -> Option<(Scalar, DType)> {
        self.constant_column_for_expr(request.input()?)
    }

    pub(crate) fn translate_physical_ordering(
        &self,
        ordering: Vec<ColumnOrdering>,
    ) -> Option<Vec<ColumnOrdering>> {
        let resolved = self.resolved_mappings()?;
        let phys_fields = self.physical.as_struct_fields_opt()?;
        let table_fields = self.table.as_struct_fields_opt()?;
        let mut out = Vec::with_capacity(ordering.len());
        for key in ordering {
            let Some(phys_idx) = phys_fields.find(key.column.as_str()) else {
                break;
            };
            let phys_ord = FieldOrdinal(phys_idx);
            let Some(entry) = resolved
                .iter()
                .find(|m| m.unchanged_physical() == Some(phys_ord))
            else {
                break;
            };
            let Some(table_name) = table_fields.field_name(entry.table.0) else {
                break;
            };
            out.push(ColumnOrdering {
                column: table_name.to_string(),
                order: key.order,
            });
        }
        (!out.is_empty()).then_some(out)
    }

    pub(crate) fn translate_field_ids(&self, phys_ids: &[Option<i32>]) -> Option<Vec<Option<i32>>> {
        let resolved = self.resolved_mappings()?;
        let phys_nfields = self.physical.as_struct_fields_opt()?.nfields();
        if phys_ids.len() != phys_nfields {
            return None;
        }
        let mut seen = FxHashSet::default();
        let mut out = Vec::with_capacity(resolved.len());
        for entry in resolved {
            let id = match entry.mapping() {
                FieldMapping::Physical(phys_ord) => phys_ids.get(phys_ord.0).copied().flatten(),
                FieldMapping::Constant(_)
                | FieldMapping::RowId { .. }
                | FieldMapping::FileDefault { .. } => None,
            };
            if let Some(id) = id
                && !seen.insert(id)
            {
                return None;
            }
            out.push(id);
        }
        Some(out)
    }

    pub(crate) const fn table_dtype(&self) -> &DType {
        &self.table
    }

    pub(crate) const fn physical_dtype(&self) -> &DType {
        &self.physical
    }

    /// Share the traversal for explicit casts and validated table fields.
    pub(super) fn cast(physical: &DType, table: DType) -> Arc<Self> {
        Arc::new(Self {
            physical: physical.clone(),
            table,
            mappings: None,
        })
    }

    pub(crate) fn apply(self: &Arc<Self>, plan: &Arc<Plan>) -> VortexResult<Arc<Plan>> {
        if plan.dtype() != &self.physical {
            vortex_bail!(
                "file expanded to {}, expected {}",
                plan.dtype(),
                self.physical
            );
        }
        match plan.as_ref() {
            Plan::Lazy(node) if self.mappings.is_some() => {
                Ok(Arc::new(Plan::Lazy(self.project_node(Arc::clone(node)))))
            }
            Plan::Struct { row_count, fields } => Ok(RemapFieldSource {
                physical_fields: Arc::clone(fields),
                row_count: *row_count,
                table_dtype: self.table.clone(),
                mappings: self
                    .mappings
                    .as_ref()
                    .map(|m| Arc::clone(&m.raw))
                    .ok_or_else(|| vortex_err!("cannot cast struct to {}", self.table))?,
            }
            .into_plan()),
            Plan::Zoned { data, zones } => {
                let Some(source) = zones.partition(data) else {
                    return self.apply(data);
                };
                let projected_data = self.apply(data)?;
                if self.mappings.is_none() {
                    return Ok(projected_data);
                }
                Ok(Arc::new(Plan::zoned(
                    projected_data,
                    Arc::new(ProjectedZoneSource::new(
                        Arc::clone(source),
                        Arc::clone(self),
                    )),
                )))
            }
            Plan::Indexed {
                data,
                index: evidence,
            } => {
                let Some(evidence) = evidence.source(data) else {
                    return self.apply(data);
                };
                let data = self.apply(data)?;
                if self.mappings.is_none() || !evidence.supports_projected_index() {
                    return Ok(data);
                }
                Ok(Arc::new(Plan::indexed(
                    data,
                    Arc::new(ProjectedIndex {
                        source: Arc::clone(evidence),
                        projection: Arc::clone(self),
                    }),
                )))
            }
            Plan::Visibility { data, visibility } => Ok(Arc::new(Plan::Visibility {
                data: self.apply(data)?,
                visibility: visibility.clone(),
            })),
            Plan::Empty { .. } => Ok(Arc::new(Plan::Empty {
                dtype: self.table.clone(),
            })),
            Plan::Concat(PartitionSequence::Stored(children)) => {
                let children = children
                    .iter()
                    .map(|child| self.apply(child))
                    .collect::<VortexResult<_>>()?;
                Plan::try_from_partitions(self.table.clone(), children)
            }
            Plan::Concat(PartitionSequence::OnDemand(sequence)) => {
                Ok(Plan::from_partition_source(Arc::new(ProjectedPartitions {
                    source: Arc::clone(sequence),
                    projection: Arc::clone(self),
                })))
            }
            Plan::Dict {
                codes,
                values,
                coverage,
                share_id,
                shared_values,
                ..
            } => {
                let covered = coverage.covers(codes, values);
                // Nullable codes can make the dictionary nullable even when its values are required.
                let values = if values.dtype() == &self.physical {
                    self.apply(values)?
                } else {
                    let mappings = self.mappings.as_ref().map(|m| {
                        let resolved: Vec<ResolvedFieldMapping> = m
                            .raw
                            .iter()
                            .enumerate()
                            .map(|(i, raw)| {
                                ResolvedFieldMapping::resolve(
                                    FieldOrdinal(i),
                                    raw.clone(),
                                    &self.table,
                                    values.dtype(),
                                )
                            })
                            .collect();
                        StructMapping {
                            raw: Arc::clone(&m.raw),
                            resolved: resolved.into(),
                        }
                    });
                    Arc::new(Self {
                        physical: values.dtype().clone(),
                        table: self.table.clone(),
                        mappings,
                    })
                    .apply(values)?
                };
                let dict = if covered {
                    // SAFETY: the original binding was checked above. A schema
                    // remap changes value types, never value count or positions.
                    unsafe { Plan::dict_with_full_coverage(Arc::clone(codes), values, *share_id) }
                } else {
                    Plan::dict(Arc::clone(codes), values, *share_id)
                };
                Ok(Arc::new(dict.with_shared_values(*shared_values)))
            }
            Plan::Leaf(leaf) if self.mappings.is_none() => Ok(Arc::new(Plan::Leaf(Arc::new(
                CastLeaf::new(Arc::clone(leaf), self.table.clone()),
            )))),
            _ => vortex_bail!(
                "cannot adapt unexpanded or opaque {} to {}",
                plan.dtype(),
                self.table
            ),
        }
    }
}

/// The projection preserves row coordinates. Unchanged field references
/// (including reordered and field-ID-renamed columns) are translated into
/// physical coordinates before consulting the underlying index.
#[derive(Debug)]
struct ProjectedIndex {
    source: Arc<dyn SecondaryIndex>,
    projection: Arc<SchemaProjection>,
}

impl SecondaryIndex for ProjectedIndex {
    fn has_membership_index(&self, column: FieldOrdinal) -> bool {
        self.projection
            .unchanged_column(column)
            .is_some_and(|physical| self.source.has_membership_index(physical))
    }

    fn supports_projected_index(&self) -> bool {
        self.source.supports_projected_index()
    }

    fn index_cost(&self, predicate: &BoundExpression) -> Option<EvidenceCost> {
        let physical = self.projection.rebind_expr_to_physical(predicate)?;
        self.source.index_cost(&physical)
    }

    fn eval_index<'a>(
        &'a self,
        predicate: &'a BoundExpression,
        rows: Range<u64>,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        let Some(physical) = self.projection.rebind_expr_to_physical(predicate) else {
            return Box::pin(async { Ok(IndexEvidence::Unknown) });
        };
        Box::pin(async move { self.source.eval_index(&physical, rows, io).await })
    }

    fn prepare_index(
        &self,
        conjunct: &CompiledConjunct,
    ) -> Option<(EvidenceCost, Box<dyn PreparedIndex>)> {
        let rebound = self.projection.rebind_conjunct(conjunct)?;
        self.source.prepare_index(&rebound)
    }
}

#[derive(Debug)]
struct ProjectedPartitions {
    source: Arc<dyn PartitionSource>,
    projection: Arc<SchemaProjection>,
}

impl PartitionSource for ProjectedPartitions {
    fn is_reusable_metadata(&self) -> bool {
        self.source.is_reusable_metadata()
    }

    fn is_chunk_sequence(&self) -> bool {
        self.source.is_chunk_sequence()
    }

    fn may_need_expansion_permit(&self) -> bool {
        self.source.may_need_expansion_permit()
    }

    fn partition_count(&self) -> usize {
        self.source.partition_count()
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        self.source.row_index()
    }

    fn proves_all_rows_visible(&self) -> bool {
        self.source.proves_all_rows_visible()
    }

    fn partition_descriptor(&self, ordinal: usize) -> Option<Arc<dyn LazyNode>> {
        self.projection.mappings.as_ref()?;
        let desc = self.source.partition_descriptor(ordinal)?;
        (desc.dtype() == &self.projection.physical).then(|| self.projection.project_node(desc))
    }

    fn dtype(&self) -> &DType {
        &self.projection.table
    }

    fn partition_ranking_hints(
        &self,
        request: &MetadataRequest,
        ordinals: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.source
            .partition_ranking_hints(&self.projection.rebind(request)?, ordinals)
    }

    fn partition_plan(
        &self,
        idx: usize,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        let projection = &self.projection;
        let input = demand
            .filter(|_| projection.mappings.is_some())
            .map(|demand| projection.input_demand(demand, true));
        projection.apply(&self.source.partition_plan(idx, input.as_ref())?)
    }
}

#[cfg(test)]
mod tests;
