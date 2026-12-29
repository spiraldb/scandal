//! Declarative schema evolution: field-ID resolution, safe type promotion, and missing defaults.

use rustc_hash::FxHashMap;
use std::sync::Arc;
use vortex_array::arrays::{BoolArray, ConstantArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldName, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

use crate::plan::FieldOrdinal;

/// Resolution of a logical column against a file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldMapping {
    Physical(FieldOrdinal),
    FileDefault { source: Option<FieldOrdinal>, default: FileDefault },
    Constant(Scalar),
    RowId { base_row_id: u64 },
}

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
/// - When the file carries IDs, requested IDs are authoritative, including missing fields.
///   Name resolution is used for ID-less files or targets without IDs.
/// - Validates safe type promotions (`I32 -> I64`, `U32 -> U64`, `F32 -> F64`, `Decimal`
///   widening, `NonNullable -> Nullable`), delegating casts to [`super::CastLeaf`] via
///   [`super::RemapFieldSource`].
/// - Synthesizes missing columns using [`super::ConstantLeaf`] + [`super::ConstantEvidenceSource`]
///   with caller-supplied `initial-default` (or `Scalar::null`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaEvolution {
    file_defaults: FxHashMap<i32, FieldOverride>,
    table_dtype: DType,
    fields: Arc<[TargetField]>,
}

/// File-specific replacement for missing or null signed 64-bit values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileDefault {
    /// Add the original file row position to this base.
    RowId(u64),
    /// Use the same value throughout the file.
    Constant(i64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum FieldOverride {
    Suppress,
    FillNulls(FileDefault),
    Missing(Scalar),
}

impl SchemaEvolution {
    /// Override the initial default for this file only. Stored values, including nulls,
    /// are preserved whenever the physical field is present.
    pub fn set_missing_default(&mut self, field_id: i32, value: Scalar) {
        self.file_defaults
            .insert(field_id, FieldOverride::Missing(value));
    }

    /// A file-specific value supplied for a field without a physical identity.
    pub fn missing_default(&self, field_id: i32) -> Option<&Scalar> {
        match self.file_defaults.get(&field_id) {
            Some(FieldOverride::Missing(value)) => Some(value),
            _ => None,
        }
    }

    /// Apply a file-specific default after field identity resolution.
    pub fn set_file_default(&mut self, field_id: i32, default: FileDefault) {
        self.file_defaults
            .insert(field_id, FieldOverride::FillNulls(default));
    }

    /// Suppress a stored column and expose nulls for this file.
    pub fn set_file_null(&mut self, field_id: i32) {
        self.file_defaults.insert(field_id, FieldOverride::Suppress);
    }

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
            .collect::<Vec<_>>();
        Ok(Self {
            file_defaults: FxHashMap::default(),
            table_dtype,
            fields: fields.into(),
        })
    }

    /// Creates a [`SchemaEvolution`] from explicit [`TargetField`]s and struct [`Nullability`].
    #[must_use]
    pub fn from_fields(fields: Vec<TargetField>, nullability: Nullability) -> Self {
        let names = fields.iter().map(|f| f.name.clone()).collect::<Vec<_>>();
        let dtypes = fields.iter().map(|f| f.dtype.clone()).collect::<Vec<_>>();
        let struct_fields = StructFields::new(names.into(), dtypes);
        Self {
            file_defaults: FxHashMap::default(),
            table_dtype: DType::Struct(struct_fields, nullability),
            fields: fields.into(),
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
        // Widening only the outer validity preserves even a nested
        // value's entire layout, including the nullability of its children.
        if from == to || from.as_nullable() == *to {
            return true;
        }
        if from.is_nested() || to.is_nested() || (from.is_nullable() && !to.is_nullable()) {
            return false;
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

    /// Resolves fields by ID when available, otherwise by name.
    pub fn resolve_mappings(
        &self,
        physical_dtype: &DType,
        physical_field_ids: Option<&[Option<i32>]>,
    ) -> VortexResult<Vec<FieldMapping>> {
        self.resolve_fields(physical_dtype, physical_field_ids, false)
    }

    pub(crate) fn resolve_fields(
        &self,
        physical_dtype: &DType,
        physical_field_ids: Option<&[Option<i32>]>,
        authoritative: bool,
    ) -> VortexResult<Vec<FieldMapping>> {
        let Some(phys_fields) = physical_dtype.as_struct_fields_opt() else {
            vortex_bail!(
                "SchemaEvolution requires DType::Struct physical_dtype, got {:?}",
                physical_dtype
            );
        };

        if physical_dtype.is_nullable() && !self.table_dtype.is_nullable() {
            vortex_bail!("nullable file rows cannot satisfy a required table struct");
        }
        let mut id_to_ordinal = FxHashMap::default();
        if let Some(ids) = physical_field_ids {
            if ids.len() != phys_fields.nfields() {
                vortex_bail!("physical field ID count does not match schema");
            }
            for (idx, maybe_id) in ids.iter().enumerate() {
                if let Some(id) = maybe_id
                    && id_to_ordinal.insert(*id, FieldOrdinal(idx)).is_some()
                {
                    vortex_bail!("duplicate physical field ID {id}");
                }
            }
        }

        let mut name_to_ordinal = FxHashMap::default();
        for (idx, name) in phys_fields.names().iter().enumerate() {
            if name_to_ordinal
                .insert(name.as_ref(), FieldOrdinal(idx))
                .is_some()
            {
                vortex_bail!("ambiguous file field {name}");
            }
        }

        let mut names = rustc_hash::FxHashSet::default();
        let mut ids = rustc_hash::FxHashSet::default();
        let mut mappings = Vec::with_capacity(self.fields.len());
        for target in self.fields.iter() {
            if !names.insert(&target.name) {
                vortex_bail!("ambiguous table field {}", target.name);
            }
            if let Some(id) = target.field_id
                && !ids.insert(id)
            {
                vortex_bail!("duplicate table field ID {id}");
            }
            let default = target.field_id.and_then(|id| self.file_defaults.get(&id));
            if matches!(default, Some(FieldOverride::Suppress)) {
                if !target.dtype.is_nullable() {
                    vortex_bail!("cannot suppress a required field");
                }
                mappings.push(FieldMapping::Constant(Scalar::null(target.dtype.clone())));
                continue;
            }
            let matched = match target.field_id {
                Some(id) if authoritative || !id_to_ordinal.is_empty() => {
                    id_to_ordinal.get(&id).copied()
                }
                _ => name_to_ordinal.get(target.name.as_ref()).copied(),
            };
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
            }
            if let Some(FieldOverride::FillNulls(default)) = default {
                mappings.push(FieldMapping::FileDefault {
                    source: matched,
                    default: *default,
                });
            } else if let Some(phys_ord) = matched {
                mappings.push(FieldMapping::Physical(phys_ord));
            } else if let Some(default) = match default {
                Some(FieldOverride::Missing(value)) => Some(value),
                _ => target.initial_default.as_ref(),
            } {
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
        nullable_base.mask(BoolArray::from_iter(parent_validity.iter().copied()).into_array())
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};

    use super::*;

    #[test]
    fn reused_names_never_override_field_identity() -> VortexResult<()> {
        let int = DType::Primitive(PType::I32, Nullability::Nullable);
        let schema = SchemaEvolution::from_fields(
            vec![
                TargetField::new("x", int.clone()).with_field_id(1),
                TargetField::new("y", int.clone()).with_field_id(2),
            ],
            Nullability::NonNullable,
        );
        let dtype = schema.table_dtype();
        let absent: Option<&[Option<i32>]> = Some(&[None, None]);
        assert_eq!(
            schema.resolve_mappings(dtype, absent)?,
            [
                FieldMapping::Physical(FieldOrdinal(0)),
                FieldMapping::Physical(FieldOrdinal(1))
            ]
        );
        assert_eq!(
            schema.resolve_fields(dtype, absent, true)?,
            [
                FieldMapping::Constant(Scalar::null(int.clone())),
                FieldMapping::Constant(Scalar::null(int.clone()))
            ]
        );
        assert_eq!(
            schema.resolve_mappings(dtype, Some(&[Some(2), Some(3)]))?,
            [
                FieldMapping::Constant(Scalar::null(int)),
                FieldMapping::Physical(FieldOrdinal(0))
            ]
        );
        assert!(
            schema
                .resolve_mappings(dtype, Some(&[Some(2), Some(2)]))
                .is_err()
        );
        assert!(schema.resolve_mappings(dtype, Some(&[Some(2)])).is_err());
        Ok(())
    }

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
