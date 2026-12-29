//! Lower identity transforms to missing-column constants in the selected table schema.

use apache_avro::types::Value;
use rustc_hash::FxHashMap;
use scandal_next::plan::SchemaEvolution;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
#[cfg(test)]
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};
#[cfg(test)]
use vortex_session::VortexSession;

use crate::metadata::{DataFile, Schema};

#[derive(Clone, Debug)]
enum PartitionFieldSpec {
    Primitive {
        kind: String,
        required: bool,
        dtype: DType,
    },
    Unsupported,
}

/// Precomputed per-column identity-partition metadata hoisted once per Iceberg [`Schema`],
/// avoiding per-file schema scans, Arrow field allocations, and `ExecutionCtx` construction.
#[derive(Clone, Debug)]
pub struct IdentityPartitionLowerer {
    fields: FxHashMap<i32, PartitionFieldSpec>,
}

impl Schema {
    /// Builds a reusable [`IdentityPartitionLowerer`] from `self` and its already-lowered
    /// [`SchemaEvolution`], hoisting field-ID lookup and Arrow-to-Vortex dtype conversion out
    /// of per-file registration loops.
    pub fn identity_partition_lowerer(
        &self,
        evolution: &SchemaEvolution,
    ) -> IdentityPartitionLowerer {
        let mut dtypes: FxHashMap<i32, DType> = evolution
            .fields()
            .iter()
            .filter_map(|f| Some((f.field_id?, f.dtype.clone())))
            .collect();
        let mut fields = FxHashMap::default();
        for field in &self.fields {
            if field.field_type == "unknown" {
                continue;
            }
            match field.field_type.as_str() {
                Some(kind) => {
                    if let Some(dtype) = dtypes.remove(&field.id) {
                        fields.insert(
                            field.id,
                            PartitionFieldSpec::Primitive {
                                kind: kind.to_owned(),
                                required: field.required,
                                dtype,
                            },
                        );
                    }
                }
                None => {
                    fields.insert(field.id, PartitionFieldSpec::Unsupported);
                }
            }
        }
        IdentityPartitionLowerer { fields }
    }
}

impl IdentityPartitionLowerer {
    /// Applies all identity-partition constants of `file` onto `evolution` without rebuilding
    /// Arrow fields, Vortex dtypes, or temporary arrays.
    pub fn apply(&self, file: &DataFile, evolution: &mut SchemaEvolution) -> VortexResult<()> {
        for (&id, value) in &file.identity_partitions {
            let Some(spec) = self.fields.get(&id) else {
                continue;
            };
            let PartitionFieldSpec::Primitive {
                kind,
                required,
                dtype,
            } = spec
            else {
                return Err(vortex_err!(
                    "invalid or unsupported identity partition for field {id}"
                ));
            };
            let scalar = partition_scalar(id, kind, *required, dtype, value)?;
            evolution.set_missing_default(id, scalar);
        }
        Ok(())
    }
}

#[cfg(test)]
impl DataFile {
    /// Embedded IDs take precedence over partition values, which in turn
    /// take precedence over name mappings and table defaults.
    pub fn apply_identity_partitions(
        &self,
        schema: &Schema,
        evolution: &mut SchemaEvolution,
        session: &VortexSession,
    ) -> VortexResult<()> {
        for (&id, value) in &self.identity_partitions {
            let Some(field) = schema.fields.iter().find(|field| field.id == id) else {
                continue;
            };
            if field.field_type == "unknown" {
                continue;
            }
            let kind = field.field_type.as_str().ok_or_else(|| {
                vortex_err!("invalid or unsupported identity partition for field {id}")
            })?;
            // Reuse the pre-converted Vortex `DType` already stored on `evolution` instead
            // of rebuilding `ArrowField` + `from_arrow_field` on every file.
            let dtype = match evolution.fields().iter().find(|f| f.field_id == Some(id)) {
                Some(target) => target.dtype.clone(),
                None => {
                    let arrow_field = field.arrow_field()?;
                    session.arrow().from_arrow_field(&arrow_field)?
                }
            };
            let scalar = partition_scalar(id, kind, field.required, &dtype, value)?;
            evolution.set_missing_default(id, scalar);
        }
        Ok(())
    }
}

fn partition_scalar(
    id: i32,
    kind: &str,
    required: bool,
    dtype: &DType,
    value: &Value,
) -> VortexResult<Scalar> {
    let invalid = || vortex_err!("invalid or unsupported identity partition for field {id}");
    let value = match value {
        Value::Union(_, inner) => inner.as_ref(),
        other => other,
    };
    match (kind, value) {
        (_, Value::Null) if !required => Ok(Scalar::null(dtype.clone())),
        ("boolean", Value::Boolean(v)) => Scalar::from(*v).cast(dtype),
        ("int" | "long", Value::Int(v)) => Scalar::from(*v).cast(dtype),
        ("long", Value::Long(v)) => Scalar::from(*v).cast(dtype),
        ("float" | "double", Value::Float(v)) => Scalar::from(*v).cast(dtype),
        ("double", Value::Double(v)) => Scalar::from(*v).cast(dtype),
        ("string", Value::String(v)) => Scalar::from(v.clone()).cast(dtype),
        ("binary", Value::Bytes(v)) => Scalar::from(v.clone()).cast(dtype),
        ("date", Value::Date(v) | Value::Int(v)) => {
            let DType::Extension(ext) = dtype else {
                return Err(invalid());
            };
            let DType::Primitive(PType::I32, nullability) = ext.storage_dtype() else {
                return Err(invalid());
            };
            let storage = Scalar::primitive(*v, *nullability);
            Scalar::try_new(dtype.clone(), storage.into_value())
        }
        ("time", Value::TimeMicros(v) | Value::Long(v))
        | (
            "timestamp" | "timestamptz",
            Value::TimestampMicros(v) | Value::LocalTimestampMicros(v) | Value::Long(v),
        )
        | (
            "timestamp_ns" | "timestamptz_ns",
            Value::TimestampNanos(v) | Value::LocalTimestampNanos(v) | Value::Long(v),
        ) => {
            let DType::Extension(ext) = dtype else {
                return Err(invalid());
            };
            let DType::Primitive(PType::I64, nullability) = ext.storage_dtype() else {
                return Err(invalid());
            };
            let storage = Scalar::primitive(*v, *nullability);
            Scalar::try_new(dtype.clone(), storage.into_value())
        }
        _ => Err(invalid()),
    }
}
