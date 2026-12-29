//! Decode log values in the table's types, preserving decimal tokens verbatim.
use std::borrow::Cow;
use std::collections::BTreeMap;

use arrow_array::types::{Date32Type, Decimal128Type};
use arrow_cast::parse::{Parser, parse_decimal, string_to_datetime};
use chrono::Utc;
use scandal_next::condition::{InclusiveUpper, Zone};
use scandal_next::plan::Directory;
use serde::Deserialize;
use serde_json::{Value, value::RawValue};
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_error::{VortexResult, vortex_err};

use super::{Column, Schema};

pub(crate) struct Metrics {
    pub rows: Option<u64>,
    stats: Stats,
    deleted: u64,
    pub(super) constants: Vec<(usize, Scalar)>,
}

type Values = BTreeMap<String, Box<RawValue>>;

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct Stats {
    num_records: Option<u64>,
    tight_bounds: Option<bool>,
    min_values: Option<Values>,
    max_values: Option<Values>,
    null_count: Option<Values>,
}

impl Schema {
    pub fn file(&self, add: &Value) -> VortexResult<Metrics> {
        let parsed;
        let text = if let Some(stats) = add["stats"].as_str() {
            stats
        } else if add["stats_parsed"].is_object() {
            parsed = add["stats_parsed"].to_string();
            &parsed
        } else {
            "{}"
        };
        let stats: Stats = serde_json::from_str(text).unwrap_or_default();
        let deleted = add["deletionVector"]["cardinality"].as_u64().unwrap_or(0);
        let mut constants = Vec::new();
        for (index, column) in self.columns.iter().enumerate() {
            if column.partition {
                let value = column.partition_value(add).ok_or_else(|| {
                    vortex_err!(
                        "missing or invalid Delta partition value for {}",
                        column.physical
                    )
                })?;
                constants.push((index, value));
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
    pub fn available(&self, schema: &Schema, i: usize) -> bool {
        let column = &schema.columns[i];
        column.partition
            || [
                &self.stats.min_values,
                &self.stats.max_values,
                &self.stats.null_count,
            ]
            .into_iter()
            .flatten()
            .any(|values| values.contains_key(&column.physical))
    }

    // Keep the original numeric tokens until a query needs this field.
    pub fn zone(&self, schema: &Schema, i: usize) -> Zone {
        let column = &schema.columns[i];
        if column.partition
            && let Some((_, value)) = self.constants.iter().find(|(index, _)| *index == i)
        {
            return Zone::from_constant(value, Directory::STRIDE);
        }
        self.stats.zone(column, self.deleted)
    }
}

impl Stats {
    fn zone(&self, column: &Column, deleted: u64) -> Zone {
        let tight = self.tight_bounds.unwrap_or(true);
        let null_count = self
            .null_count
            .as_ref()
            .and_then(|counts| counts.get(&column.physical))
            .and_then(|n| n.get().parse::<u64>().ok())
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
            let token = values.as_ref()?.get(&column.physical)?.get();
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
    fn partition_value(&self, add: &Value) -> Option<Scalar> {
        let value = add["partitionValues"]
            .get(&self.physical)
            .or_else(|| add["partitionValues_parsed"].get(&self.physical))?;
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
                        let days = Date32Type::parse(text).or_else(|| text.parse().ok())?;
                        Scalar::primitive(days, *n)
                    }
                    DType::Primitive(PType::I64, n) => {
                        let micros = string_to_datetime(&Utc, text)
                            .ok()
                            .map(|dt| dt.timestamp_micros())
                            .or_else(|| text.parse::<i64>().ok())?;
                        let value = if upper {
                            micros.checked_add(999)?
                        } else {
                            micros
                        };
                        Scalar::primitive(value, *n)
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
        )?;
        let stats = r#"{
            "numRecords": 9, "tightBounds": false,
            "minValues": {"amount": 9007199254740993.01},
            "maxValues": {"at": "1970-01-01T00:00:00.001Z", "description":"zy"},
            "nullCount": {"amount": 7, "at": 0, "description": 9}
        }"#;
        let mut add = json!({"stats":stats, "deletionVector":{"cardinality":2}});
        let wide = schema.file(&add)?;
        let [amount, at, description] = [0, 1, 2].map(|i| wide.zone(&schema, i));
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
            schema.file(&add)?.zone(&schema, 0).null_count,
            Some(Directory::STRIDE)
        );
        Ok(())
    }
}
