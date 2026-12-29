//! Iceberg logical schema and byte-encoded manifest metrics in table coordinates.

mod partition;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, FixedSizeBinaryArray, StringArray};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Field as ArrowField, TimeUnit};
#[cfg(test)]
use rustc_hash::FxHashMap;
use scandal::condition::{InclusiveUpper, Zone};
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
    pub(crate) fn field_type(&self, path: &[FieldOrdinal]) -> Option<&Value> {
        let (root, rest) = path.split_first()?;
        let mut kind = &self.fields.get(root.0)?.field_type;
        for i in rest {
            kind = kind.get("fields")?.get(i.0)?.get("type")?;
        }
        Some(kind)
    }

    /// Resolve table IDs against physical file IDs only when a footer is opened.
    pub fn evolution(&self, session: &VortexSession) -> VortexResult<SchemaEvolution> {
        let mut seen = BTreeSet::new();
        let targets = self
            .fields
            .iter()
            .map(|field| field.target(session, &mut seen))
            .collect::<VortexResult<_>>()?;
        Ok(SchemaEvolution::from_fields(
            targets,
            Nullability::NonNullable,
        ))
    }
}

impl Field {
    fn target(
        &self,
        session: &VortexSession,
        seen: &mut BTreeSet<i32>,
    ) -> VortexResult<TargetField> {
        if self.id <= 0 || !seen.insert(self.id) {
            return Err(vortex_err!(
                "invalid or duplicate Iceberg field ID {}",
                self.id
            ));
        }
        let kind = &self.field_type;
        let name = self.name.as_str();
        let n = (!self.required).into();
        let mut children = self
            .children()?
            .into_iter()
            .map(|child| child.target(session, seen));
        let invalid = || vortex_err!("invalid Iceberg container default for {name}");
        let mut next = || children.next().ok_or_else(invalid)?;
        let mut field = match kind["type"].as_str() {
            Some("struct") => {
                TargetField::structure(name, children.collect::<VortexResult<_>>()?, n)
            }
            Some("list") => TargetField::list(name, next()?, n),
            Some("map") => TargetField::map(name, next()?, next()?, n)?,
            _ => {
                let arrow = self.arrow_field()?;
                let mut target = TargetField::new(name, session.arrow().from_arrow_field(&arrow)?)
                    .with_field_id(self.id);
                if let Some(value) = &self.initial_default {
                    target.initial_default = Some(self.default_scalar(value, &arrow, session)?);
                }
                return Ok(target);
            }
        }
        .with_field_id(self.id);
        if let Some(value) = &self.initial_default {
            let empty = |v: &Value| v.as_array().is_some_and(Vec::is_empty);
            let dtype = field.dtype.clone();
            field.initial_default = Some(match &dtype {
                DType::List(item, _) if empty(value) => Scalar::list_empty(Arc::clone(item), n),
                DType::Map(..)
                    if value.as_object().is_some_and(|m| {
                        m.len() == 2 && empty(&value["keys"]) && empty(&value["values"])
                    }) =>
                {
                    Scalar::try_map(dtype, [])?
                }
                DType::Struct(..) if value.as_object().is_some_and(serde_json::Map::is_empty) => {
                    let values = field
                        .children
                        .iter()
                        .map(|child| {
                            child
                                .initial_default
                                .clone()
                                .map_or_else(|| SchemaEvolution::missing(&child.dtype), Ok)
                        })
                        .collect::<VortexResult<Vec<_>>>()?;
                    Scalar::struct_(dtype, values)
                }
                _ => return Err(invalid()),
            });
        }
        Ok(field)
    }

    pub(crate) fn children(&self) -> VortexResult<Vec<Self>> {
        let ty = &self.field_type;
        let invalid = || vortex_err!("invalid Iceberg children of {}", self.name);
        let child = |name: &str| -> VortexResult<Self> {
            Ok(Self {
                id: ty[format!("{name}-id")]
                    .as_i64()
                    .and_then(|i| i32::try_from(i).ok())
                    .filter(|i| *i > 0)
                    .ok_or_else(invalid)?,
                name: name.into(),
                required: name == "key"
                    || ty[format!("{name}-required")]
                        .as_bool()
                        .ok_or_else(invalid)?,
                field_type: ty[name].clone(),
                initial_default: None,
            })
        };
        match ty["type"].as_str() {
            Some("struct") => serde_json::from_value(ty["fields"].clone()).map_err(|_| invalid()),
            Some("list") => Ok(vec![child("element")?]),
            Some("map") => Ok(vec![child("key")?, child("value")?]),
            _ if ty.is_string() => Ok(vec![]),
            _ => Err(invalid()),
        }
    }

    fn arrow_field(&self) -> VortexResult<ArrowField> {
        if self.initial_default.is_some()
            && self
                .field_type
                .as_str()
                .is_some_and(|v| matches!(v, "variant" | "unknown") || spatial(v))
        {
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
        let array: ArrayRef = match field.data_type() {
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

#[cfg(test)]
impl DataFile {
    /// Decode only unambiguous metrics. A bound may be truncated and never proves an exact extremum.
    ///
    /// Fails closed on [`DType::Binary`] because [`SchemaEvolution`] does not preserve whether a
    /// binary column is an Iceberg v3 `geometry`/`geography` type (whose manifest bounds are
    /// bounding-box coordinates rather than lexicographic WKB bounds). Use
    /// [`Self::column_bounds_for_schema`] when the Iceberg [`Schema`] is available.
    pub fn column_bounds(&self, schema: &SchemaEvolution) -> FxHashMap<FieldOrdinal, Zone> {
        self.column_bounds_impl(schema, None)
    }

    /// Decode unambiguous manifest metrics using the Iceberg [`Schema`] to safely distinguish
    /// lexicographic `binary`/`fixed[N]` bounds from spatial `geometry`/`geography` bounding boxes.
    pub fn column_bounds_for_schema(
        &self,
        schema: &SchemaEvolution,
        iceberg: &Schema,
    ) -> FxHashMap<FieldOrdinal, Zone> {
        self.column_bounds_impl(schema, Some(iceberg))
    }

    fn column_bounds_impl(
        &self,
        schema: &SchemaEvolution,
        iceberg: Option<&Schema>,
    ) -> FxHashMap<FieldOrdinal, Zone> {
        (0..schema.fields().len())
            .filter_map(|i| {
                let ordinal = FieldOrdinal(i);
                self.column_bound(
                    &schema.fields()[i],
                    iceberg.and_then(|s| s.field_type(&[ordinal])),
                )
                .map(|stats| (ordinal, stats))
            })
            .collect()
    }
}

impl DataFile {
    /// Decode the requested field’s manifest metrics.
    pub(crate) fn column_bound(&self, field: &TargetField, kind: Option<&Value>) -> Option<Zone> {
        if field.dtype == DType::Null {
            return None;
        }
        let id = field.field_id?;
        if self.identity_partitions.contains_key(&id) {
            return None;
        }
        let allow_binary = matches!(field.dtype, DType::Binary(_))
            && kind.is_some_and(|ty| ty == "binary" || fixed_length(ty).is_some());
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
        Some(Zone {
            min,
            upper: max.map(InclusiveUpper),
            null_count: nulls,
            nan_count: if field.dtype.is_float() {
                nans
            } else {
                Some(0)
            },
            ..Zone::default()
        })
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
