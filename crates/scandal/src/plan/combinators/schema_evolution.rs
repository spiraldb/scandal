//! Declarative schema evolution: field-ID resolution, safe type promotion, and missing defaults.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, FieldName, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

use super::{ConstantEvidenceSource, FieldMapping, RemapFieldSource};
use crate::plan::Plan;
use crate::plan::traits::{FieldOrdinal, FieldSource};

/// Target column specification for [`SchemaEvolution`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetField {
    /// Logical column name in the target table schema.
    pub name: FieldName,
    /// Target logical [`DType`].
    pub dtype: DType,
    /// Optional Parquet/Iceberg field ID for ID-first resolution.
    pub field_id: Option<i32>,
    /// Optional Iceberg v3 `initial-default` for missing columns.
    pub initial_default: Option<Scalar>,
}

impl TargetField {
    /// Creates a [`TargetField`] with no field ID or initial default.
    #[must_use]
    pub fn new(name: impl Into<FieldName>, dtype: DType) -> Self {
        Self {
            name: name.into(),
            dtype,
            field_id: None,
            initial_default: None,
        }
    }

    /// Attaches a Parquet/Iceberg field ID.
    #[must_use]
    pub const fn with_field_id(mut self, field_id: i32) -> Self {
        self.field_id = Some(field_id);
        self
    }

    /// Attaches an `initial-default` scalar for missing-column synthesis.
    #[must_use]
    pub fn with_initial_default(mut self, default: Scalar) -> Self {
        self.initial_default = Some(default);
        self
    }
}

/// Aligns a physical file schema (`StructFields` + optional field IDs) to a target logical
/// table schema:
/// - Matches columns by `field_id` first (when present), else by name.
/// - Validates safe type promotions (`I32 -> I64`, `U32 -> U64`, `F32 -> F64`, `Decimal`
///   widening, `NonNullable -> Nullable`), delegating casts to [`super::CastLeaf`] via
///   [`RemapFieldSource`].
/// - Synthesizes missing columns using [`super::ConstantLeaf`] + [`ConstantEvidenceSource`]
///   with caller-supplied `initial-default` (or `Scalar::null`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaEvolution {
    table_dtype: DType,
    fields: Vec<TargetField>,
}

impl SchemaEvolution {
    /// Creates a [`SchemaEvolution`] from a target `DType::Struct`.
    pub fn new(table_dtype: DType) -> VortexResult<Self> {
        let DType::Struct(struct_fields, _) = &table_dtype else {
            vortex_bail!(
                "SchemaEvolution requires DType::Struct table_dtype, got {:?}",
                table_dtype
            );
        };
        let fields = struct_fields
            .names()
            .iter()
            .zip(struct_fields.fields())
            .map(|(name, dtype)| TargetField::new(name.clone(), dtype))
            .collect();
        Ok(Self {
            table_dtype,
            fields,
        })
    }

    /// Creates a [`SchemaEvolution`] from explicit [`TargetField`]s and struct [`Nullability`].
    #[must_use]
    pub fn from_fields(fields: Vec<TargetField>, nullability: Nullability) -> Self {
        let names = fields.iter().map(|f| f.name.clone()).collect::<Vec<_>>();
        let dtypes = fields.iter().map(|f| f.dtype.clone()).collect::<Vec<_>>();
        let struct_fields = StructFields::new(names.into(), dtypes);
        Self {
            table_dtype: DType::Struct(struct_fields, nullability),
            fields,
        }
    }

    /// Returns the target logical `DType::Struct`.
    #[must_use]
    pub const fn table_dtype(&self) -> &DType {
        &self.table_dtype
    }

    /// Returns the target field specifications.
    #[must_use]
    pub fn fields(&self) -> &[TargetField] {
        &self.fields
    }

    /// Returns `true` if `from` can be safely promoted to `to` without data loss.
    #[must_use]
    pub fn is_safe_promotion(from: &DType, to: &DType) -> bool {
        if from == to {
            return true;
        }
        if from.is_nullable() && !to.is_nullable() {
            return false;
        }
        match (from, to) {
            (DType::Primitive(p1, _), DType::Primitive(p2, _)) => {
                p1 == p2
                    || matches!(
                        (p1, p2),
                        (PType::I32, PType::I64)
                            | (PType::U32, PType::U64)
                            | (PType::F32, PType::F64)
                    )
            }
            (DType::Decimal(d1, _), DType::Decimal(d2, _)) => {
                d1.scale() == d2.scale() && d1.precision() <= d2.precision()
            }
            _ => from.as_nonnullable() == to.as_nonnullable(),
        }
    }

    /// Resolves per-field [`FieldMapping`]s from `physical_dtype` and optional `physical_field_ids`.
    pub fn resolve_mappings(
        &self,
        physical_dtype: &DType,
        physical_field_ids: Option<&[Option<i32>]>,
    ) -> VortexResult<Vec<FieldMapping>> {
        let Some(phys_fields) = physical_dtype.as_struct_fields_opt() else {
            vortex_bail!(
                "SchemaEvolution requires DType::Struct physical_dtype, got {:?}",
                physical_dtype
            );
        };

        let mut id_to_ordinal = FxHashMap::default();
        if let Some(ids) = physical_field_ids {
            for (idx, maybe_id) in ids.iter().enumerate() {
                if let Some(id) = maybe_id {
                    id_to_ordinal.insert(*id, FieldOrdinal(idx));
                }
            }
        }

        let mut name_to_ordinal = FxHashMap::default();
        for (idx, name) in phys_fields.names().iter().enumerate() {
            name_to_ordinal.insert(name.as_ref(), FieldOrdinal(idx));
        }

        let mut mappings = Vec::with_capacity(self.fields.len());
        for target in &self.fields {
            let matched = target
                .field_id
                .and_then(|id| id_to_ordinal.get(&id).copied())
                .or_else(|| name_to_ordinal.get(target.name.as_ref()).copied());

            if let Some(phys_ord) = matched {
                let phys_dt = phys_fields.field_by_index(phys_ord.0).ok_or_else(|| {
                    vortex_error::vortex_err!("missing physical field {phys_ord:?}")
                })?;
                if !Self::is_safe_promotion(&phys_dt, &target.dtype) {
                    vortex_bail!(
                        "unsafe schema evolution for column '{}': cannot promote {:?} to {:?}",
                        target.name,
                        phys_dt,
                        target.dtype
                    );
                }
                mappings.push(FieldMapping::Physical(phys_ord));
            } else if let Some(default) = &target.initial_default {
                let cast_default = if default.dtype() == &target.dtype {
                    default.clone()
                } else {
                    default.cast(&target.dtype)?
                };
                mappings.push(FieldMapping::Constant(cast_default));
            } else if target.dtype.is_nullable() {
                mappings.push(FieldMapping::Constant(Scalar::null(target.dtype.clone())));
            } else {
                vortex_bail!(
                    "missing required non-nullable column '{}' with no initial-default",
                    target.name
                );
            }
        }

        Ok(mappings)
    }

    /// Builds a [`RemapFieldSource`] aligning `physical_fields` to `self.table_dtype`.
    pub fn apply(
        &self,
        physical_fields: Arc<dyn FieldSource>,
        row_count: u64,
        physical_field_ids: Option<&[Option<i32>]>,
    ) -> VortexResult<RemapFieldSource> {
        let mappings = self.resolve_mappings(physical_fields.dtype(), physical_field_ids)?;
        RemapFieldSource::new(
            physical_fields,
            row_count,
            self.table_dtype.clone(),
            mappings,
        )
    }

    /// Builds a [`Plan::Struct`] backed by [`RemapFieldSource`], wrapping any synthesized
    /// constant columns in [`ConstantEvidenceSource`] for 0-I/O zone pruning.
    pub fn wrap_plan(
        &self,
        physical_fields: Arc<dyn FieldSource>,
        row_count: u64,
        physical_field_ids: Option<&[Option<i32>]>,
    ) -> VortexResult<Arc<Plan>> {
        let remap = self.apply(physical_fields, row_count, physical_field_ids)?;
        let constant_cols: Vec<(FieldOrdinal, Scalar)> = remap
            .mappings
            .iter()
            .enumerate()
            .filter_map(|(idx, m)| match m {
                FieldMapping::Constant(s) => Some((FieldOrdinal(idx), s.clone())),
                _ => None,
            })
            .collect();
        let plan = remap.into_plan();
        if constant_cols.is_empty() {
            Ok(plan)
        } else {
            Ok(ConstantEvidenceSource::wrap(plan, constant_cols))
        }
    }

    /// Recursively applies [`Self::wrap_plan`] across `Plan::Struct`, `Plan::Zoned`,
    /// `Plan::Deleted`, `Plan::Concat`, and `Plan::Empty`.
    pub fn evolve_plan(
        &self,
        plan: Arc<Plan>,
        physical_field_ids: Option<&[Option<i32>]>,
    ) -> VortexResult<Arc<Plan>> {
        match plan.as_ref() {
            Plan::Struct { row_count, fields } => {
                self.wrap_plan(Arc::clone(fields), *row_count, physical_field_ids)
            }
            Plan::Zoned { data, .. } => self.evolve_plan(Arc::clone(data), physical_field_ids),
            Plan::Deleted { data, deletes } => {
                let evolved = self.evolve_plan(Arc::clone(data), physical_field_ids)?;
                Ok(Arc::new(Plan::Deleted {
                    data: evolved,
                    deletes: Arc::clone(deletes),
                }))
            }
            Plan::Concat(crate::plan::PartitionSequence::Stored(parts)) => {
                let evolved_parts = parts
                    .iter()
                    .map(|p| self.evolve_plan(Arc::clone(p), physical_field_ids))
                    .collect::<VortexResult<Vec<_>>>()?;
                Plan::try_from_partitions(self.table_dtype.clone(), evolved_parts)
            }
            Plan::Concat(crate::plan::PartitionSequence::OnDemand(source)) => {
                let evolved = Arc::new(EvolvedPartitionSource {
                    inner: Arc::clone(source),
                    evolution: self.clone(),
                    physical_field_ids: physical_field_ids.map(|ids| ids.to_vec()),
                });
                Ok(Arc::new(Plan::Concat(
                    crate::plan::PartitionSequence::OnDemand(evolved),
                )))
            }
            Plan::Empty { .. } => Ok(Arc::new(Plan::Empty {
                dtype: self.table_dtype.clone(),
            })),
            _ => Ok(plan),
        }
    }

    /// Materializes `initial_default` masked by `parent_validity` (`S3` nullable parent masking),
    /// ensuring `NULL` parent rows never emit non-null `initial-default` values.
    pub fn mask_default_for_parent(
        initial_default: &Scalar,
        parent_validity: &[bool],
    ) -> VortexResult<ArrayRef> {
        let len = parent_validity.len();
        let base = ConstantArray::new(initial_default.clone(), len).into_array();
        let target_dtype = initial_default.dtype().as_nullable();
        let nullable_base = if base.dtype() == &target_dtype {
            base
        } else {
            vortex_array::builtins::ArrayBuiltins::cast(&base, target_dtype)?
        };
        if parent_validity.iter().all(|&v| v) {
            return Ok(nullable_base);
        }
        let mask = vortex_array::mask::Mask::from_iter(parent_validity.iter().copied());
        vortex_array::builtins::ArrayBuiltins::mask(&nullable_base, &mask)
    }
}

#[derive(Clone, Debug)]
struct EvolvedPartitionSource {
    inner: Arc<dyn crate::plan::PartitionSource>,
    evolution: SchemaEvolution,
    physical_field_ids: Option<Vec<Option<i32>>>,
}

impl crate::plan::PartitionSource for EvolvedPartitionSource {
    fn dtype(&self) -> &DType {
        self.evolution.table_dtype()
    }

    fn partition_count(&self) -> usize {
        self.inner.partition_count()
    }

    fn row_index(&self) -> Option<&dyn crate::plan::PartitionRowIndex> {
        self.inner.row_index()
    }

    fn partition_plan(
        &self,
        index: usize,
        _demand: Option<&crate::format::SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        let plan = self.inner.partition_plan(index, None)?;
        self.evolution
            .evolve_plan(plan, self.physical_field_ids.as_deref())
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};

    use super::*;

    #[test]
    fn safe_promotion_rules() {
        let i32_nn = DType::Primitive(PType::I32, Nullability::NonNullable);
        let i64_n = DType::Primitive(PType::I64, Nullability::Nullable);
        let u32_nn = DType::Primitive(PType::U32, Nullability::NonNullable);
        let u64_nn = DType::Primitive(PType::U64, Nullability::NonNullable);
        let f32_nn = DType::Primitive(PType::F32, Nullability::NonNullable);
        let f64_n = DType::Primitive(PType::F64, Nullability::Nullable);

        assert!(SchemaEvolution::is_safe_promotion(&i32_nn, &i64_n));
        assert!(SchemaEvolution::is_safe_promotion(&u32_nn, &u64_nn));
        assert!(SchemaEvolution::is_safe_promotion(&f32_nn, &f64_n));
        assert!(!SchemaEvolution::is_safe_promotion(&i64_n, &i32_nn));

        let dec_narrow = DType::Decimal(DecimalDType::new(10, 2), Nullability::NonNullable);
        let dec_wide = DType::Decimal(DecimalDType::new(18, 2), Nullability::Nullable);
        assert!(SchemaEvolution::is_safe_promotion(&dec_narrow, &dec_wide));
        assert!(!SchemaEvolution::is_safe_promotion(&dec_wide, &dec_narrow));
    }

    #[test]
    fn resolve_mappings_field_id_first_and_defaults() -> VortexResult<()> {
        let phys_dtype = DType::Struct(
            StructFields::new(
                ["old_name", "keep"].into(),
                vec![
                    DType::Primitive(PType::I32, Nullability::NonNullable),
                    DType::Primitive(PType::F32, Nullability::NonNullable),
                ],
            ),
            Nullability::NonNullable,
        );
        let evol = SchemaEvolution::from_fields(
            vec![
                TargetField::new(
                    "renamed",
                    DType::Primitive(PType::I64, Nullability::Nullable),
                )
                .with_field_id(10),
                TargetField::new(
                    "added_default",
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                )
                .with_initial_default(Scalar::from(99_i64)),
                TargetField::new(
                    "added_null",
                    DType::Primitive(PType::I32, Nullability::Nullable),
                ),
            ],
            Nullability::NonNullable,
        );
        let mappings = evol.resolve_mappings(&phys_dtype, Some(&[Some(10), Some(20)]))?;
        assert_eq!(mappings.len(), 3);
        assert_eq!(mappings[0], FieldMapping::Physical(FieldOrdinal(0)));
        assert_eq!(mappings[1], FieldMapping::Constant(Scalar::from(99_i64)));
        assert_eq!(
            mappings[2],
            FieldMapping::Constant(Scalar::null(DType::Primitive(
                PType::I32,
                Nullability::Nullable
            )))
        );
        Ok(())
    }
}
