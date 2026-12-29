//! Lower identity transforms to missing-column constants in the selected table schema.

use apache_avro::types::Value;
use rustc_hash::FxHashMap;
use scandal::plan::SchemaEvolution;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use crate::metadata::{DataFile, Schema};

/// Resolve an identity partition's ID once for the whole snapshot.
pub struct IdentityPartitionLowerer<'a> {
    fields: FxHashMap<i32, (&'a str, &'a DType)>,
}

impl Schema {
    pub fn identity_partition_lowerer<'a>(
        &'a self,
        evolution: &'a SchemaEvolution,
    ) -> IdentityPartitionLowerer<'a> {
        let fields = evolution
            .row_fields()
            .into_iter()
            .filter_map(|(path, field)| {
                let kind = self.field_type(&path)?.as_str()?;
                (kind != "unknown").then_some((field.field_id?, (kind, &field.dtype)))
            })
            .collect();
        IdentityPartitionLowerer { fields }
    }
}

impl IdentityPartitionLowerer<'_> {
    pub fn apply(&self, file: &DataFile, evolution: &mut SchemaEvolution) -> VortexResult<()> {
        for (&id, value) in &file.identity_partitions {
            if let Some(&(kind, dtype)) = self.fields.get(&id) {
                evolution.set_missing_default(id, partition_scalar(id, kind, dtype, value)?);
            }
        }
        Ok(())
    }
}

fn partition_scalar(id: i32, kind: &str, dtype: &DType, value: &Value) -> VortexResult<Scalar> {
    let invalid = || vortex_err!("invalid or unsupported identity partition for field {id}");
    let value = match value {
        Value::Union(_, inner) => inner.as_ref(),
        other => other,
    };
    match (kind, value) {
        (_, Value::Null) if dtype.is_nullable() => Ok(Scalar::null(dtype.clone())),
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
