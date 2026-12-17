//! Lower identity transforms to missing-column constants in the selected table schema.
use std::sync::Arc;

use apache_avro::types::Value;
use arrow_array::{
    ArrayRef, Date32Array, Time64MicrosecondArray, TimestampMicrosecondArray,
    TimestampNanosecondArray,
};
use scandal::plan::SchemaEvolution;
use vortex_array::{ExecutionCtx, scalar::Scalar};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::metadata::{DataFile, Field, Schema};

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
            evolution.set_missing_default(id, field.partition_scalar(value, session)?);
        }
        Ok(())
    }
}

impl Field {
    fn partition_scalar(&self, value: &Value, session: &VortexSession) -> VortexResult<Scalar> {
        let invalid = || {
            vortex_err!(
                "invalid or unsupported identity partition for field {}",
                self.id
            )
        };
        let field = self.arrow_field()?;
        let dtype = session.arrow().from_arrow_field(&field)?;
        let value = match value {
            Value::Union(_, inner) => inner.as_ref(),
            other => other,
        };
        let kind = self.field_type.as_str().ok_or_else(invalid)?;
        let temporal: ArrayRef = match (kind, value) {
            (_, Value::Null) if !self.required => return Ok(Scalar::null(dtype)),
            ("boolean", Value::Boolean(v)) => return Scalar::from(*v).cast(&dtype),
            ("int" | "long", Value::Int(v)) => return Scalar::from(*v).cast(&dtype),
            ("long", Value::Long(v)) => return Scalar::from(*v).cast(&dtype),
            ("float" | "double", Value::Float(v)) => return Scalar::from(*v).cast(&dtype),
            ("double", Value::Double(v)) => return Scalar::from(*v).cast(&dtype),
            ("string", Value::String(v)) => return Scalar::from(v.clone()).cast(&dtype),
            ("binary", Value::Bytes(v)) => return Scalar::from(v.clone()).cast(&dtype),
            ("date", Value::Date(v) | Value::Int(v)) => Arc::new(Date32Array::from(vec![*v])),
            ("time", Value::TimeMicros(v) | Value::Long(v)) => {
                Arc::new(Time64MicrosecondArray::from(vec![*v]))
            }
            (
                "timestamp" | "timestamptz",
                Value::TimestampMicros(v) | Value::LocalTimestampMicros(v) | Value::Long(v),
            ) => Arc::new(
                TimestampMicrosecondArray::from(vec![*v])
                    .with_timezone_opt((kind == "timestamptz").then_some("UTC")),
            ),
            (
                "timestamp_ns" | "timestamptz_ns",
                Value::TimestampNanos(v) | Value::LocalTimestampNanos(v) | Value::Long(v),
            ) => Arc::new(
                TimestampNanosecondArray::from(vec![*v])
                    .with_timezone_opt((kind == "timestamptz_ns").then_some("UTC")),
            ),
            _ => return Err(invalid()),
        };
        session
            .arrow()
            .from_arrow_array(temporal, &field)?
            .execute_scalar(0, &mut ExecutionCtx::new(session.clone()))
    }
}
