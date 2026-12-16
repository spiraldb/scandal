use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{FieldMapping, RemapFieldSource};
use crate::plan::{FieldOrdinal, FieldSource, Plan};

/// Declarative schema-evolution specification aligning physical file schemas to a target
/// logical table schema.
///
/// Resolution rules:
/// 1. Matches columns by `field_id` first (when both target and physical field IDs are present).
/// 2. Falls back to case-sensitive column name matching.
/// 3. Validates that physical-to-target type changes are safe promotions (`I32 -> I64`,
///    `U32 -> U64`, `F32 -> F64`, `Decimal` widening, `NonNullable -> Nullable`), which
///    [`RemapFieldSource`] wraps in [`CastLeaf`](super::CastLeaf) on demand.
/// 4. Synthesizes missing columns using caller-supplied `initial-default` scalars or
///    `Scalar::null`, which [`RemapFieldSource`] materializes in zero I/O via
///    [`ConstantLeaf`](super::ConstantLeaf).
#[derive(Clone, Debug)]
pub struct SchemaEvolution {
    target_dtype: DType,
    target_field_ids: Option<Vec<Option<i32>>>,
    initial_defaults: FxHashMap<usize, Scalar>,
}

impl SchemaEvolution {
    /// Creates a [`SchemaEvolution`] for `target_dtype` (must be [`DType::Struct`]).
    pub fn new(target_dtype: DType) -> VortexResult<Self> {
        if !matches!(target_dtype, DType::Struct(_, _)) {
            vortex_bail!(
                "SchemaEvolution requires DType::Struct target_dtype, got {:?}",
                target_dtype
            );
        }
        Ok(Self {
            target_dtype,
            target_field_ids: None,
            initial_defaults: FxHashMap::default(),
        })
    }

    /// Attaches optional Parquet/Iceberg field IDs for each column in `target_dtype`.
    pub fn with_field_ids(mut self, field_ids: Vec<Option<i32>>) -> VortexResult<Self> {
        let DType::Struct(fields, _) = &self.target_dtype else {
            vortex_bail!("SchemaEvolution target_dtype is not Struct");
        };
        if field_ids.len() != fields.nfields() {
            vortex_bail!(
                "SchemaEvolution field_ids length {} != struct field count {}",
                field_ids.len(),
                fields.nfields()
            );
        }
        self.target_field_ids = Some(field_ids);
        Ok(self)
    }

    /// Registers an `initial-default` [`Scalar`] for a missing column identified by `field_name`.
    pub fn with_initial_default(mut self, field_name: &str, default: Scalar) -> VortexResult<Self> {
        let DType::Struct(fields, _) = &self.target_dtype else {
            vortex_bail!("SchemaEvolution target_dtype is not Struct");
        };
        let ordinal = fields
            .find(field_name)
            .ok_or_else(|| vortex_err!("unknown target field {field_name:?} in SchemaEvolution"))?;
        self.initial_defaults.insert(ordinal, default);
        Ok(self)
    }

    /// Registers an `initial-default` [`Scalar`] for a missing column by target `ordinal`.
    pub fn with_initial_default_by_ordinal(
        mut self,
        ordinal: usize,
        default: Scalar,
    ) -> VortexResult<Self> {
        let DType::Struct(fields, _) = &self.target_dtype else {
            vortex_bail!("SchemaEvolution target_dtype is not Struct");
        };
        if ordinal >= fields.nfields() {
            vortex_bail!(
                "SchemaEvolution ordinal {} out of bounds ({})",
                ordinal,
                fields.nfields()
            );
        }
        self.initial_defaults.insert(ordinal, default);
        Ok(self)
    }

    /// Returns the target logical [`DType`].
    #[must_use]
    pub const fn target_dtype(&self) -> &DType {
        &self.target_dtype
    }

    /// Resolves `physical_fields` (and optional `physical_field_ids`) into a [`SchemaEvolutionPlan`].
    pub fn resolve(
        &self,
        physical_fields: &StructFields,
        physical_field_ids: Option<&[Option<i32>]>,
    ) -> VortexResult<SchemaEvolutionPlan> {
        let DType::Struct(target_fields, _) = &self.target_dtype else {
            vortex_bail!("SchemaEvolution target_dtype is not Struct");
        };

        if let Some(phys_ids) = physical_field_ids
            && phys_ids.len() != physical_fields.nfields()
        {
            vortex_bail!(
                "physical_field_ids length {} != physical_fields count {}",
                phys_ids.len(),
                physical_fields.nfields()
            );
        }

        let mut phys_by_id: FxHashMap<i32, usize> = FxHashMap::default();
        if let Some(phys_ids) = physical_field_ids {
            for (idx, maybe_id) in phys_ids.iter().enumerate() {
                if let Some(id) = maybe_id {
                    phys_by_id.insert(*id, idx);
                }
            }
        }

        let mut mappings = Vec::with_capacity(target_fields.nfields());
        for (t_idx, (t_name, t_dt)) in target_fields
            .names()
            .iter()
            .zip(target_fields.fields())
            .enumerate()
        {
            let target_id = self
                .target_field_ids
                .as_ref()
                .and_then(|ids| ids.get(t_idx).copied().flatten());

            let matched_phys_idx = target_id
                .and_then(|id| phys_by_id.get(&id).copied())
                .or_else(|| physical_fields.find(t_name.as_ref()));

            if let Some(p_idx) = matched_phys_idx {
                let p_dt = physical_fields
                    .field_by_index(p_idx)
                    .ok_or_else(|| vortex_err!("missing physical field {p_idx}"))?;
                if !is_safe_promotion(&p_dt, &t_dt) {
                    vortex_bail!(
                        "unsafe schema evolution for column {:?}: cannot promote {:?} to {:?}",
                        t_name,
                        p_dt,
                        t_dt
                    );
                }
                mappings.push(FieldMapping::Physical(FieldOrdinal(p_idx)));
            } else if let Some(default_scalar) = self.initial_defaults.get(&t_idx) {
                let cast_scalar = if default_scalar.dtype() == &t_dt {
                    default_scalar.clone()
                } else {
                    default_scalar.cast(&t_dt)?
                };
                mappings.push(FieldMapping::Constant(cast_scalar));
            } else if t_dt.is_nullable() {
                mappings.push(FieldMapping::Constant(Scalar::null(t_dt)));
            } else {
                vortex_bail!(
                    "missing non-nullable column {:?} with no initial-default",
                    t_name
                );
            }
        }

        Ok(SchemaEvolutionPlan {
            table_dtype: self.target_dtype.clone(),
            mappings,
        })
    }
}

/// Resolved per-column [`FieldMapping`]s ready to wrap a physical [`FieldSource`] in
/// [`RemapFieldSource`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaEvolutionPlan {
    table_dtype: DType,
    mappings: Vec<FieldMapping>,
}

impl SchemaEvolutionPlan {
    /// Returns the target logical [`DType`].
    #[must_use]
    pub const fn table_dtype(&self) -> &DType {
        &self.table_dtype
    }

    /// Returns the resolved [`FieldMapping`]s.
    #[must_use]
    pub fn mappings(&self) -> &[FieldMapping] {
        &self.mappings
    }

    /// Consumes `self` and returns the resolved [`FieldMapping`]s.
    #[must_use]
    pub fn into_mappings(self) -> Vec<FieldMapping> {
        self.mappings
    }

    /// Wraps `physical_fields` in a [`RemapFieldSource`] using this plan's mappings.
    pub fn wrap_field_source(
        &self,
        physical_fields: Arc<dyn FieldSource>,
        row_count: u64,
    ) -> VortexResult<RemapFieldSource> {
        RemapFieldSource::new(
            physical_fields,
            row_count,
            self.table_dtype.clone(),
            self.mappings.clone(),
        )
    }

    /// Wraps `physical_fields` in `Arc<Plan::Struct>` via [`RemapFieldSource`].
    pub fn wrap_plan(
        &self,
        physical_fields: Arc<dyn FieldSource>,
        row_count: u64,
    ) -> VortexResult<Arc<Plan>> {
        self.wrap_field_source(physical_fields, row_count)?
            .into_plan()
    }
}

/// Returns `true` if `from` can be safely promoted to `to` without loss of precision or
/// unexpected nullability narrowing.
#[must_use]
pub fn is_safe_promotion(from: &DType, to: &DType) -> bool {
    if from == to {
        return true;
    }

    // Never allow Nullable -> NonNullable.
    if from.nullability() == Nullability::Nullable && to.nullability() == Nullability::NonNullable {
        return false;
    }

    // Same underlying type with NonNullable -> Nullable widening.
    if from.as_nonnullable() == to.as_nonnullable() {
        return true;
    }

    match (from, to) {
        (DType::Primitive(p1, _), DType::Primitive(p2, _)) => matches!(
            (p1, p2),
            (PType::I32, PType::I64) | (PType::U32, PType::U64) | (PType::F32, PType::F64)
        ),
        (DType::Decimal(d1, _), DType::Decimal(d2, _)) => {
            let int1 = i16::from(d1.precision()) - i16::from(d1.scale());
            let int2 = i16::from(d2.precision()) - i16::from(d2.scale());
            d2.scale() >= d1.scale() && int2 >= int1
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, DecimalDType, FieldNames, Nullability, PType, StructFields};
    use vortex_array::scalar::Scalar;

    use super::{SchemaEvolution, is_safe_promotion};
    use crate::plan::FieldOrdinal;
    use crate::plan::combinators::FieldMapping;

    fn struct_dtype(fields: &[(&str, DType)]) -> DType {
        let names: FieldNames = fields.iter().map(|(n, _)| *n).collect();
        let dtypes: Vec<DType> = fields.iter().map(|(_, d)| d.clone()).collect();
        DType::Struct(StructFields::new(names, dtypes), Nullability::NonNullable)
    }

    #[test]
    fn field_id_takes_precedence_over_name_and_handles_renames() {
        let target = struct_dtype(&[
            ("renamed_a", DType::Primitive(PType::I64, Nullability::Nullable)),
            ("b", DType::Primitive(PType::F64, Nullability::Nullable)),
        ]);
        let phys = StructFields::new(
            ["b", "old_a"].into_iter().collect(),
            vec![
                DType::Primitive(PType::F32, Nullability::NonNullable),
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ],
        );

        let evol = SchemaEvolution::new(target)
            .expect("valid struct")
            .with_field_ids(vec![Some(10), Some(20)])
            .expect("valid ids");
        let plan = evol
            .resolve(&phys, Some(&[Some(20), Some(10)]))
            .expect("resolve");

        assert_eq!(
            plan.mappings(),
            &[
                FieldMapping::Physical(FieldOrdinal(1)),
                FieldMapping::Physical(FieldOrdinal(0)),
            ]
        );
    }

    #[test]
    fn missing_columns_use_initial_default_or_null() {
        let target = struct_dtype(&[
            ("id", DType::Primitive(PType::I32, Nullability::NonNullable)),
            ("v3_col", DType::Primitive(PType::I64, Nullability::NonNullable)),
            ("opt_col", DType::Utf8(Nullability::Nullable)),
        ]);
        let phys = StructFields::new(
            ["id"].into_iter().collect(),
            vec![DType::Primitive(PType::I32, Nullability::NonNullable)],
        );

        let evol = SchemaEvolution::new(target)
            .expect("valid struct")
            .with_initial_default("v3_col", Scalar::from(42_i64))
            .expect("default");
        let plan = evol.resolve(&phys, None).expect("resolve");

        assert_eq!(
            plan.mappings(),
            &[
                FieldMapping::Physical(FieldOrdinal(0)),
                FieldMapping::Constant(Scalar::from(42_i64)),
                FieldMapping::Constant(Scalar::null(DType::Utf8(Nullability::Nullable))),
            ]
        );
    }

    #[test]
    fn unsafe_promotions_are_rejected() {
        assert!(!is_safe_promotion(
            &DType::Primitive(PType::I64, Nullability::NonNullable),
            &DType::Primitive(PType::I32, Nullability::NonNullable),
        ));
        assert!(!is_safe_promotion(
            &DType::Primitive(PType::I32, Nullability::Nullable),
            &DType::Primitive(PType::I64, Nullability::NonNullable),
        ));
        assert!(is_safe_promotion(
            &DType::Decimal(DecimalDType::new(10, 2), Nullability::NonNullable),
            &DType::Decimal(DecimalDType::new(18, 4), Nullability::Nullable),
        ));
    }
}
