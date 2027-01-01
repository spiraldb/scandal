//! Decode log values in the table's types, preserving decimal tokens verbatim.
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::types::{Date32Type, Decimal128Type};
use arrow_cast::parse::{Parser, parse_decimal, string_to_datetime};
use chrono::Utc;
use scandal::condition::{InclusiveUpper, Zone};
use scandal::plan::{Directory, FieldOrdinal};
use serde::Deserialize;
use serde_json::{Value, value::RawValue};
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_error::{VortexResult, vortex_err};
use vortex_temporal::datetime::{TimeUnit, Timestamp};

use super::{Column, Schema};

pub(crate) struct Metrics {
    pub rows: Option<u64>,
    stats: Arc<Stats>,
    deleted: u64,
    pub(super) constants: Vec<(usize, Scalar)>,
}

type Values = BTreeMap<String, Token>;

#[derive(Clone, Deserialize)]
#[serde(from = "Box<RawValue>")]
enum Token {
    Json(Box<RawValue>),
    Struct(Values),
    Typed(Scalar),
}

impl From<Box<RawValue>> for Token {
    fn from(raw: Box<RawValue>) -> Self {
        if raw.get().starts_with('{')
            && let Ok(fields) = serde_json::from_str(raw.get())
        {
            return Self::Struct(fields);
        }
        Self::Json(raw)
    }
}

#[derive(Default)]
pub(crate) struct Parsed {
    partitions: BTreeMap<String, Scalar>,
    stats: Arc<Stats>,
}

impl Parsed {
    // JSON takes precedence over typed statistics when both are present.
    // Keep only the parsed tokens in the checkpoint. Type conversion
    // still belongs to the snapshot schema.
    pub fn take_stats(add: &mut Value, parsed: &mut Option<Self>) -> usize {
        let Some(Value::String(json)) = add
            .as_object_mut()
            .and_then(|fields| fields.remove("stats"))
        else {
            return 0;
        };
        let Ok(stats) = serde_json::from_str::<Stats>(&json) else {
            return 0;
        };
        let weight = stats.weight();
        parsed.get_or_insert_with(Self::default).stats = Arc::new(stats);
        weight
    }

    pub fn insert(&mut self, group: &str, path: &[String], name: &str, value: Scalar) {
        let stats = Arc::make_mut(&mut self.stats);
        let target = match group {
            "partitionValues_parsed" => {
                self.partitions.insert(name.to_owned(), value);
                return;
            }
            "stats_parsed" => {
                match name {
                    "numRecords" => stats.num_records = value.as_primitive().as_::<u64>(),
                    "tightBounds" => stats.tight_bounds = value.as_bool().value(),
                    _ => (),
                }
                return;
            }
            "minValues" => &mut stats.min_values,
            "maxValues" => &mut stats.max_values,
            "nullCount" => &mut stats.null_count,
            _ => return,
        };
        let mut fields = target.get_or_insert_with(Values::new);
        for part in path {
            let Token::Struct(child) = fields
                .entry(part.clone())
                .or_insert_with(|| Token::Struct(Values::new()))
            else {
                return;
            };
            fields = child;
        }
        fields.insert(name.to_owned(), Token::Typed(value));
    }
}

#[derive(Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct Stats {
    num_records: Option<u64>,
    tight_bounds: Option<bool>,
    min_values: Option<Values>,
    max_values: Option<Values>,
    null_count: Option<Values>,
}

impl Schema {
    pub fn file(&self, add: &Value, parsed: Option<&Parsed>) -> VortexResult<Metrics> {
        let stats = add["stats"]
            .as_str()
            .and_then(|s| serde_json::from_str(s).ok())
            .map(Arc::new)
            .or_else(|| parsed.map(|p| Arc::clone(&p.stats)))
            .unwrap_or_default();
        let deleted = add["deletionVector"]["cardinality"].as_u64().unwrap_or(0);
        let mut constants = Vec::new();
        for (path, column) in &self.columns {
            if column.partition {
                let value = column.partition_value(add, parsed).ok_or_else(|| {
                    vortex_err!(
                        "missing or invalid Delta partition value for {}",
                        column.physical[0]
                    )
                })?;
                constants.push((path[0].0, value));
            }
        }
        Ok(Metrics {
            rows: stats.num_records,
            stats,
            deleted,
            constants,
        })
    }
}

impl Metrics {
    pub fn available(&self, column: &Column) -> bool {
        column.partition
            || [
                &self.stats.min_values,
                &self.stats.max_values,
                &self.stats.null_count,
            ]
            .into_iter()
            .flatten()
            .any(|values| column.token(values).is_some())
    }

    // Keep the original numeric tokens until a query needs this field.
    pub fn zone(&self, schema: &Schema, path: &[FieldOrdinal]) -> Zone {
        let column = &schema.columns[path];
        if column.partition
            && let Some((_, value)) = self.constants.iter().find(|(index, _)| *index == path[0].0)
        {
            return Zone::from_constant(value, Directory::STRIDE);
        }
        self.stats.zone(column, self.deleted)
    }
}

impl Stats {
    fn weight(&self) -> usize {
        fn fields(values: &Values) -> usize {
            values
                .iter()
                .map(|(key, token)| {
                    size_of::<(String, Token)>()
                        + key.len()
                        + match token {
                            Token::Json(raw) => raw.get().len(),
                            Token::Struct(child) => fields(child),
                            Token::Typed(_) => 0,
                        }
                })
                .sum()
        }
        size_of::<Self>()
            + [&self.min_values, &self.max_values, &self.null_count]
                .into_iter()
                .flatten()
                .map(fields)
                .sum::<usize>()
    }

    fn zone(&self, column: &Column, deleted: u64) -> Zone {
        let tight = self.tight_bounds.unwrap_or(deleted == 0);
        let null_count = self
            .null_count
            .as_ref()
            .and_then(|counts| column.token(counts))
            .and_then(|n| match n {
                Token::Json(raw) => raw.get().parse().ok(),
                Token::Struct(_) => None,
                Token::Typed(s) => s.as_primitive().as_::<u64>(),
            })
            .and_then(|n| {
                // A wide count can only prove that every live value is
                // null, or none is. Directory addresses include holes.
                if n == 0 {
                    Some(0)
                } else if self.num_records == Some(n)
                    || (tight && self.num_records?.checked_sub(deleted)? == n)
                {
                    Some(Directory::STRIDE)
                } else {
                    (tight && deleted == 0).then_some(n)
                }
            });
        let bound = |values: &Option<Values>, upper| {
            let token = match column.token(values.as_ref()?)? {
                Token::Struct(_) => return None,
                Token::Typed(value) => return column.typed(value, upper),
                Token::Json(raw) => raw.get(),
            };
            let text = match token {
                "null" => return None,
                _ if token.starts_with('"') => {
                    Cow::Owned(serde_json::from_str::<String>(token).ok()?)
                }
                _ => Cow::Borrowed(token),
            };
            column.scalar(&text, upper)
        };
        let min = bound(&self.min_values, false);
        let upper = bound(&self.max_values, true).map(InclusiveUpper);
        // Writers round string prefixes outwards. Neither these nor the
        // millisecond bounds on microsecond timestamps certify attainment.
        let exact = tight
            && deleted == 0
            && !column.dtype.is_float()
            && !matches!(
                column.dtype,
                DType::Utf8(_) | DType::Binary(_) | DType::Extension(_)
            );
        Zone {
            min_exact: exact && min.is_some(),
            max_exact: exact && upper.is_some(),
            min,
            upper,
            null_count,
            ..Zone::default()
        }
    }
}

impl Column {
    fn token<'a>(&self, values: &'a Values) -> Option<&'a Token> {
        let mut token = values.get(&self.physical[0])?;
        for part in &self.physical[1..] {
            let Token::Struct(children) = token else {
                return None;
            };
            token = children.get(part)?;
        }
        Some(token)
    }

    // Even microsecond and INT96 checkpoint columns can inherit a
    // millisecond-truncated maximum from the original JSON statistics.
    fn timestamp(&self, units: i64, unit: TimeUnit, upper: bool) -> Option<Scalar> {
        let nanos = unit.nanos_per_unit();
        let last = if upper {
            nanos.max(TimeUnit::Milliseconds.nanos_per_unit()) - 1
        } else {
            0
        };
        let time = (i128::from(units) * i128::from(nanos) + i128::from(last))
            .div_euclid(i128::from(TimeUnit::Microseconds.nanos_per_unit()));
        Scalar::try_new(
            self.dtype.clone(),
            Scalar::from(i64::try_from(time).ok()?).into_value(),
        )
        .ok()
    }

    fn typed(&self, value: &Scalar, upper: bool) -> Option<Scalar> {
        if value.is_null() {
            return self
                .dtype
                .is_nullable()
                .then(|| Scalar::null(self.dtype.clone()));
        }
        if let DType::Extension(ext) = value.dtype()
            && let Some(source) = ext.metadata_opt::<Timestamp>()
        {
            let units = value
                .as_extension()
                .to_storage_scalar()
                .as_primitive()
                .as_::<i64>()?;
            return self.timestamp(units, source.unit, upper);
        }
        // Checkpoint writers may omit DATE or TIMESTAMP annotations.
        if let DType::Extension(ext) = &self.dtype
            && ext.storage_dtype().eq_ignore_nullability(value.dtype())
        {
            if ext.is::<Timestamp>() {
                return self.timestamp(
                    value.as_primitive().as_::<i64>()?,
                    TimeUnit::Microseconds,
                    upper,
                );
            }
            return Scalar::try_new(self.dtype.clone(), value.clone().into_value()).ok();
        }
        value.cast(&self.dtype).ok()
    }

    fn partition_value(&self, add: &Value, parsed: Option<&Parsed>) -> Option<Scalar> {
        if let Some(value) = parsed.and_then(|p| p.partitions.get(&self.physical[0])) {
            return self.typed(value, false);
        }
        let value = &add["partitionValues"][&self.physical[0]];
        if value.is_null()
            || (value == "" && !matches!(self.dtype, DType::Utf8(_) | DType::Binary(_)))
        {
            return self
                .dtype
                .is_nullable()
                .then(|| Scalar::null(self.dtype.clone()));
        }
        if let Some(text) = value.as_str() {
            self.scalar(text, false)
        } else {
            self.scalar(&value.to_string(), false)
        }
    }

    fn scalar(&self, text: &str, upper: bool) -> Option<Scalar> {
        let scalar = match &self.dtype {
            DType::Bool(_) => Scalar::from(text.to_ascii_lowercase().parse::<bool>().ok()?),
            DType::Primitive(PType::F32, _) => Scalar::from(text.parse::<f32>().ok()?),
            DType::Primitive(PType::F64, _) => {
                let value = text.parse::<f64>().ok()?;
                // Shortest-roundtrip text written for a float may not
                // enclose that float when parsed directly as a double.
                let value = if self.widened_float && !self.partition {
                    let float = f64::from(text.parse::<f32>().ok()?);
                    if upper {
                        value.max(float)
                    } else {
                        value.min(float)
                    }
                } else {
                    value
                };
                Scalar::from(value)
            }
            DType::Primitive(_, _) => Scalar::from(text.parse::<i64>().ok()?),
            DType::Utf8(_) => Scalar::from(text.to_owned()),
            DType::Binary(_) if self.partition => Scalar::from(text.as_bytes().to_vec()),
            DType::Decimal(ty, nullability) => {
                let unscaled =
                    parse_decimal::<Decimal128Type>(text, ty.precision(), ty.scale()).ok()?;
                return Scalar::try_decimal(DecimalValue::I128(unscaled), *ty, *nullability).ok();
            }
            DType::Extension(ext) => {
                let storage = match ext.storage_dtype() {
                    DType::Primitive(PType::I32, n) => {
                        let days = Date32Type::parse(text)?;
                        Scalar::primitive(days, *n)
                    }
                    DType::Primitive(PType::I64, _) => {
                        let micros = string_to_datetime(&Utc, text).ok()?.timestamp_micros();
                        return self.timestamp(micros, TimeUnit::Microseconds, upper);
                    }
                    _ => return None,
                };
                return Scalar::try_new(self.dtype.clone(), storage.into_value()).ok();
            }
            _ => return None,
        };
        scalar.cast(&self.dtype).ok()
    }
}

#[cfg(test)]
mod tests {
    use scandal::session::new_scan_session;
    use serde_json::json;

    use super::*;

    #[test]
    fn nested_checkpoint_and_json_stats_use_the_same_storage_path() -> VortexResult<()> {
        let leaf = json!({"name":"b","type":"long","nullable":true,"metadata":{
            "delta.columnMapping.id":2,"delta.columnMapping.physicalName":"a.b",
            "delta.typeChanges":[{"fromType":"integer","toType":"long"}]
        }});
        let field = json!({"name":"record","nullable":true,"type":{"type":"struct","fields":[leaf]},
            "metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"stored"}});
        let schema = json!({"type":"struct","fields":[field]}).to_string();
        let session = new_scan_session();
        let protocol =
            json!({"minReaderVersion":3,"readerFeatures":["columnMapping","typeWidening"]});
        let mut parsed = Parsed::default();
        parsed.insert("minValues", &["stored".into()], "a.b", Scalar::from(-10i32));
        let stats = json!({"minValues":{"stored":{"a.b":-10,"b":44},"stored.a.b":37}});
        for mode in ["name", "id"] {
            let schema = Schema::new(
                &json!({"schemaString":schema,"configuration":{"delta.columnMapping.mode":mode}}),
                &session,
                &protocol,
            )?;
            for file in [
                schema.file(&json!({"stats":stats.to_string()}), None)?,
                schema.file(&Value::Null, Some(&parsed))?,
            ] {
                let zone = file.zone(&schema, &[FieldOrdinal(0), FieldOrdinal(0)]);
                assert_eq!(
                    zone.min.and_then(|v| v.as_primitive().typed_value::<i64>()),
                    Some(-10)
                );
            }
        }
        Ok(())
    }

    #[test]
    fn stats_keep_decimal_digits_and_bound_live_rows() -> VortexResult<()> {
        let fields = json!([
            {"name": "amount", "type": "decimal(25,2)"},
            {"name": "at", "type": "timestamp"},
            {"name": "description", "type": "string"},
        ]);
        let schema = Schema::new(
            &json!({
                "schemaString": json!({"type":"struct", "fields": fields}).to_string()
            }),
            &new_scan_session(),
            &Value::Null,
        )?;
        let stats = r#"{
            "numRecords": 9, "tightBounds": false,
            "minValues": {"amount": 9007199254740993.01},
            "maxValues": {"at": "1970-01-01T00:00:00.001Z", "description":"zy"},
            "nullCount": {"amount": 7, "at": 0, "description": 9}
        }"#;
        let mut add = json!({"stats":stats, "deletionVector":{"cardinality":2}});
        let wide = schema.file(&add, None)?;
        let [amount, at, description] = [0, 1, 2].map(|i| wide.zone(&schema, &[FieldOrdinal(i)]));
        assert_eq!(
            amount
                .min
                .as_ref()
                .and_then(|v| v.as_decimal().decimal_value()?.cast::<i128>()),
            Some(900719925474099301)
        );
        assert_eq!(
            at.upper.as_ref().and_then(|v| v
                .0
                .as_extension()
                .to_storage_scalar()
                .as_primitive()
                .typed_value::<i64>()),
            Some(1999)
        );
        assert!(!amount.min_exact && !description.max_exact && !at.max_exact);
        assert_eq!(amount.null_count, None);
        assert_eq!(at.null_count, Some(0));
        assert_eq!(description.null_count, Some(Directory::STRIDE));
        add["stats"] = json!(r#"{"numRecords":9,"tightBounds":true,"nullCount":{"amount":7}}"#);
        assert_eq!(
            schema
                .file(&add, None)?
                .zone(&schema, &[FieldOrdinal(0)])
                .null_count,
            Some(Directory::STRIDE)
        );
        Ok(())
    }
}
