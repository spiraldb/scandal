//! Iceberg logical schema and byte-encoded manifest metrics in table coordinates.
mod defaults;
mod partition;
#[cfg(test)]
mod tests;

pub use partition::IdentityPartitionLowerer;

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, FixedSizeBinaryArray, StringArray};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema, SchemaRef, TimeUnit};
use rustc_hash::FxHashMap;
use scandal::compile::ZoneStats;
use scandal::plan::{FieldOrdinal, SchemaEvolution, TargetField};
use serde_json::Value;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::metadata::{DataFile, Field, Schema};

impl Schema {
    /// Logical schema including field identities for Arrow consumers.
    pub fn arrow_schema(&self) -> VortexResult<SchemaRef> {
        let fields = self
            .fields
            .iter()
            .map(Field::arrow_field)
            .collect::<VortexResult<Vec<_>>>()?;
        Ok(Arc::new(ArrowSchema::new(fields)))
    }

    /// Resolve table IDs against physical file IDs only when a footer is opened.
    pub fn evolution(&self, session: &VortexSession) -> VortexResult<SchemaEvolution> {
        let mut targets = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            let arrow = field.arrow_field()?;
            let dtype = session.arrow().from_arrow_field(&arrow)?;
            let mut target = TargetField::new(field.name.as_str(), dtype).with_field_id(field.id);
            if let Some(value) = &field.initial_default {
                let scalar = field.default_scalar(value, &arrow, session)?;
                target = target.with_initial_default(scalar);
            }
            targets.push(target);
        }
        let mut evolution = SchemaEvolution::from_fields(targets, Nullability::NonNullable);
        for field in &self.fields {
            if field.field_type == "unknown" {
                evolution.set_file_null(field.id);
            }
        }
        Ok(evolution)
    }
}

impl Field {
    fn arrow_field(&self) -> VortexResult<ArrowField> {
        if self.initial_default.is_some() && self.forbids_default() {
            return Err(vortex_err!("non-null default forbidden for {}", self.name));
        }
        let dtype = logical_type(&self.field_type)?;
        let mut field = ArrowField::new(&self.name, dtype, !self.required);
        let metadata = field.metadata_mut();
        metadata.insert("PARQUET:field_id", self.id.to_string());
        match self.field_type.as_str() {
            Some("unknown") if self.required || self.initial_default.is_some() => {
                return Err(vortex_err!(
                    "Iceberg unknown must be optional with no non-null default"
                ));
            }
            Some("uuid") => {
                metadata.insert("ARROW:extension:name", "arrow.uuid");
            }
            Some("variant") => {
                metadata.insert("ARROW:extension:name", "arrow.parquet.variant");
            }
            Some(name) if spatial(name) => {
                metadata.insert("iceberg.type", name);
            }
            _ => {
                if let Some(size) = fixed_length(&self.field_type) {
                    metadata.insert("scandal.parquet.fixed_length", size.to_string());
                }
            }
        }
        Ok(field)
    }

    fn default_scalar(
        &self,
        value: &Value,
        field: &ArrowField,
        session: &VortexSession,
    ) -> VortexResult<Scalar> {
        let invalid = || vortex_err!("invalid Iceberg initial-default for {}", self.name);
        if self.forbids_default() {
            return Err(invalid());
        }
        let array: ArrayRef = match field.data_type() {
            DataType::Struct(_) | DataType::List(_) | DataType::Map(..) => {
                return self.complex_default(value, field, session);
            }
            DataType::Binary | DataType::FixedSizeBinary(_) => {
                let encoded = value.as_str().ok_or_else(invalid)?;
                let hex = if self.field_type == "uuid" {
                    encoded.replace('-', "")
                } else {
                    encoded.to_owned()
                };
                if !hex.is_ascii() || hex.len() % 2 != 0 {
                    return Err(invalid());
                }
                let bytes = (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).map_err(|_| invalid()))
                    .collect::<VortexResult<Vec<_>>>()?;
                if fixed_length(&self.field_type).is_some_and(|n| n != bytes.len()) {
                    return Err(invalid());
                }
                if self.field_type == "uuid" {
                    Arc::new(
                        FixedSizeBinaryArray::try_from_iter(std::iter::once(bytes))
                            .map_err(|_| invalid())?,
                    )
                } else {
                    Arc::new(BinaryArray::from(vec![bytes.as_slice()]))
                }
            }
            dt => {
                let text = match (dt, value) {
                    (DataType::Boolean, Value::Bool(_))
                    | (DataType::Int32 | DataType::Int64, Value::Number(_))
                        if value.is_boolean() || value.is_i64() =>
                    {
                        value.to_string()
                    }
                    (DataType::Float32 | DataType::Float64, Value::Number(_)) => value.to_string(),
                    (
                        DataType::Utf8
                        | DataType::Decimal128(..)
                        | DataType::Timestamp(..)
                        | DataType::Time64(_)
                        | DataType::Date32,
                        Value::String(text),
                    ) => text.clone(),
                    _ => return Err(invalid()),
                };
                cast_with_options(
                    &StringArray::from(vec![text]),
                    dt,
                    &CastOptions {
                        safe: false,
                        ..Default::default()
                    },
                )
                .map_err(|e| vortex_err!("invalid Iceberg default for {}: {e}", self.name))?
            }
        };
        session
            .arrow()
            .from_arrow_array(array, field)?
            .execute_scalar(0, &mut ExecutionCtx::new(session.clone()))
    }
}

fn spatial(name: &str) -> bool {
    ["geometry", "geography"].into_iter().any(|kind| {
        name == kind
            || name
                .strip_prefix(kind)
                .and_then(|s| s.strip_prefix('('))
                .and_then(|s| s.strip_suffix(')'))
                .is_some_and(|params| !params.trim().is_empty())
    })
}

fn fixed_length(value: &Value) -> Option<usize> {
    match value.as_str()? {
        "uuid" => Some(16),
        name => name
            .strip_prefix("fixed[")?
            .strip_suffix(']')?
            .trim()
            .parse()
            .ok()
            .filter(|n| *n > 0 && i32::try_from(*n).is_ok()),
    }
}

fn logical_type(value: &Value) -> VortexResult<DataType> {
    let invalid = || vortex_err!("unsupported Iceberg type {value}");
    let child = |name: &str, required: bool| -> VortexResult<Arc<ArrowField>> {
        let id = value[format!("{name}-id")]
            .as_i64()
            .and_then(|id| i32::try_from(id).ok())
            .filter(|id| *id > 0)
            .ok_or_else(invalid)?;
        Ok(Arc::new(
            Field {
                id,
                name: name.into(),
                required,
                field_type: value[name].clone(),
                initial_default: None,
            }
            .arrow_field()?,
        ))
    };
    let name = value
        .as_str()
        .or_else(|| value["type"].as_str())
        .ok_or_else(invalid)?;
    Ok(match name {
        "boolean" => DataType::Boolean,
        "int" => DataType::Int32,
        "long" => DataType::Int64,
        "float" => DataType::Float32,
        "double" => DataType::Float64,
        "string" => DataType::Utf8,
        "binary" => DataType::Binary,
        "unknown" => DataType::Null,
        "uuid" => DataType::FixedSizeBinary(16),
        "variant" => DataType::Struct(
            vec![
                ArrowField::new("metadata", DataType::BinaryView, true),
                ArrowField::new("value", DataType::BinaryView, true),
            ]
            .into(),
        ),
        _ if spatial(name) => DataType::Binary,
        _ if fixed_length(value).is_some() => DataType::Binary,
        "date" => DataType::Date32,
        "time" => DataType::Time64(TimeUnit::Microsecond),
        "timestamp" | "timestamptz" | "timestamp_ns" | "timestamptz_ns" => {
            let unit = if name.ends_with("_ns") {
                TimeUnit::Nanosecond
            } else {
                TimeUnit::Microsecond
            };
            DataType::Timestamp(unit, name.starts_with("timestamptz").then(|| "UTC".into()))
        }
        "struct" => {
            let fields: Vec<Field> =
                serde_json::from_value(value["fields"].clone()).map_err(|_| invalid())?;
            DataType::Struct(
                fields
                    .iter()
                    .map(Field::arrow_field)
                    .collect::<VortexResult<Vec<_>>>()?
                    .into(),
            )
        }
        "list" => DataType::List(child(
            "element",
            value["element-required"].as_bool().ok_or_else(invalid)?,
        )?),
        "map" => {
            let entries = vec![
                child("key", true)?,
                child(
                    "value",
                    value["value-required"].as_bool().ok_or_else(invalid)?,
                )?,
            ];
            DataType::Map(
                Arc::new(ArrowField::new_struct("entries", entries, false)),
                false,
            )
        }
        _ => {
            let (p, s) = name
                .strip_prefix("decimal(")
                .and_then(|n| n.strip_suffix(')'))
                .and_then(|n| n.split_once(','))
                .ok_or_else(invalid)?;
            let precision: u8 = p.trim().parse().map_err(|_| invalid())?;
            let scale: i8 = s.trim().parse().map_err(|_| invalid())?;
            if !(1..=38).contains(&precision) || scale < 0 || scale.cast_unsigned() > precision {
                return Err(invalid());
            }
            DataType::Decimal128(precision, scale)
        }
    })
}

impl DataFile {
    /// Decode only unambiguous metrics. A bound may be truncated and never proves an exact extremum.
    ///
    /// Fails closed on [`DType::Binary`] because [`SchemaEvolution`] does not preserve whether a
    /// binary column is an Iceberg v3 `geometry`/`geography` type (whose manifest bounds are
    /// bounding-box coordinates rather than lexicographic WKB bounds). Use
    /// [`Self::column_bounds_for_schema`] when the Iceberg [`Schema`] is available.
    pub fn column_bounds(&self, schema: &SchemaEvolution) -> FxHashMap<FieldOrdinal, ZoneStats> {
        self.column_bounds_impl(schema, None)
    }

    /// Decode unambiguous manifest metrics using the Iceberg [`Schema`] to safely distinguish
    /// lexicographic `binary`/`fixed[N]` bounds from spatial `geometry`/`geography` bounding boxes.
    pub fn column_bounds_for_schema(
        &self,
        schema: &SchemaEvolution,
        iceberg: &Schema,
    ) -> FxHashMap<FieldOrdinal, ZoneStats> {
        self.column_bounds_impl(schema, Some(iceberg))
    }

    fn column_bounds_impl(
        &self,
        schema: &SchemaEvolution,
        iceberg: Option<&Schema>,
    ) -> FxHashMap<FieldOrdinal, ZoneStats> {
        (0..schema.fields().len())
            .filter_map(|i| {
                let ordinal = FieldOrdinal(i);
                self.column_bound(schema, iceberg, ordinal)
                    .map(|stats| (ordinal, stats))
            })
            .collect()
    }

    /// Decode just the requested field, with the same checks as the full manifest.
    pub fn column_bound(
        &self,
        schema: &SchemaEvolution,
        iceberg: Option<&Schema>,
        FieldOrdinal(i): FieldOrdinal,
    ) -> Option<ZoneStats> {
        let field = schema.fields().get(i)?;
        if field.dtype == DType::Null {
            return None;
        }
        let id = field.field_id?;
        if self.identity_partitions.contains_key(&id) {
            return None;
        }
        let allow_binary = matches!(field.dtype, DType::Binary(_))
            && iceberg.is_some_and(|s| {
                s.fields
                    .get(i)
                    .filter(|f| f.id == id)
                    .or_else(|| s.fields.iter().find(|f| f.id == id))
                    .is_some_and(|f| {
                        f.field_type == "binary" || fixed_length(&f.field_type).is_some()
                    })
            });
        let decode = |bytes: &Vec<u8>| decode_bound(&field.dtype, bytes, allow_binary);
        let min = self.lower_bounds.get(&id).and_then(decode);
        let max = self.upper_bounds.get(&id).and_then(decode);
        let nulls = self
            .null_counts
            .get(&id)
            .copied()
            .filter(|n| *n <= self.row_count);
        let nans = if field.dtype.is_float() {
            self.nan_counts
                .get(&id)
                .copied()
                .filter(|n| *n <= self.row_count)
        } else {
            None
        };
        let (nulls, nans) = match (nulls, nans) {
            (Some(nc), Some(nn)) if nc.checked_add(nn).is_none_or(|sum| sum > self.row_count) => {
                (None, None)
            }
            pair => pair,
        };
        if min.is_none() && max.is_none() && nulls.is_none() && nans.is_none() {
            return None;
        }
        Some(ZoneStats::from_raw_bounds(
            min,
            max,
            nulls,
            nans,
            false,
            &field.dtype,
        ))
    }
}

fn decode_decimal_be(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let sign_byte = if bytes[0] & 0x80 != 0 { 0xFF } else { 0x00 };
    let mut buf = [sign_byte; 16];
    let offset = 16 - bytes.len();
    buf[offset..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(buf))
}

pub fn decode_bound(dtype: &DType, bytes: &[u8], allow_binary: bool) -> Option<Scalar> {
    let scalar = match dtype {
        DType::Bool(_) if matches!(bytes, [0] | [1]) => Scalar::from(bytes == [1]),
        DType::Primitive(PType::I32, _) => Scalar::from(i32::from_le_bytes(bytes.try_into().ok()?)),
        DType::Primitive(PType::I64, _) if bytes.len() == 4 => {
            Scalar::from(i64::from(i32::from_le_bytes(bytes.try_into().ok()?)))
        }
        DType::Primitive(PType::I64, _) => Scalar::from(i64::from_le_bytes(bytes.try_into().ok()?)),
        DType::Primitive(PType::F32, _) => Scalar::from(f32::from_le_bytes(bytes.try_into().ok()?)),
        DType::Primitive(PType::F64, _) if bytes.len() == 4 => {
            Scalar::from(f64::from(f32::from_le_bytes(bytes.try_into().ok()?)))
        }
        DType::Primitive(PType::F64, _) => Scalar::from(f64::from_le_bytes(bytes.try_into().ok()?)),
        DType::Utf8(_) => Scalar::from(std::str::from_utf8(bytes).ok()?.to_owned()),
        DType::Binary(nullability) if allow_binary => {
            Scalar::binary(ByteBuffer::copy_from(bytes), *nullability)
        }
        DType::Decimal(dec_dtype, nullability) => {
            let value = DecimalValue::I128(decode_decimal_be(bytes)?);
            Scalar::try_decimal(value, *dec_dtype, *nullability).ok()?
        }
        DType::Extension(ext) => {
            // Decode temporal extensions strictly at Iceberg Appendix D byte widths without
            // delegating to `int -> long` promotion widening.
            let storage = match (ext.id().as_ref(), ext.storage_dtype()) {
                ("vortex.date", DType::Primitive(PType::I32, nullability)) => {
                    let days = i32::from_le_bytes(bytes.try_into().ok()?);
                    Scalar::primitive(days, *nullability)
                }
                ("vortex.time" | "vortex.timestamp", DType::Primitive(PType::I64, nullability)) => {
                    let value = i64::from_le_bytes(bytes.try_into().ok()?);
                    Scalar::primitive(value, *nullability)
                }
                _ => return None,
            };
            return Scalar::try_new(dtype.clone(), storage.into_value()).ok();
        }
        _ => return None,
    };
    scalar.cast(dtype).ok()
}
