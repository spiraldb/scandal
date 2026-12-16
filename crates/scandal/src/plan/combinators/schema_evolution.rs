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
                let phys_dt = phys_fields
                    .field_by_index(phys_ord.0)
                    .ok_or_else(|| vortex_error::vortex_err!("missing physical field {phys_ord:?}"))?;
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
        RemapFieldSource::new(physical_fields, row_count, self.table_dtype.clone(), mappings)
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

    /// Materializes `initial_default` masked by `parent_validity` (`S3` nullable parent masking),
    /// ensuring `NULL` parent rows never emit non-null `initial-default` values.
    pub fn mask_default_for_parent(
        initial_default: &Scalar,
        parent_validity: &[bool],
    ) -> VortexResult<ArrayRef> {
        let len = parent_validity.len();
        let base = ConstantArray::new(initial_default.clone(), len).into_array();
        if parent_validity.iter().all(|&v| v) {
            return Ok(base);
        }
        let target_dtype = initial_default.dtype().as_nullable();
        let nullable_base = if base.dtype() == &target_dtype {
            base
        } else {
            vortex_array::builtins::ArrayBuiltins::cast(&base, target_dtype)?
        };
        let validity = Validity::from_iter(parent_validity.iter().copied());
        Ok(vortex_array::arrays::MaskedArray::try_new(nullable_base, validity)?.into_array())
    }
}
