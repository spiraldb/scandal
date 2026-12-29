//! A single logical schema for the log's physical statistics and Parquet fields.
mod metrics;

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_schema::{DataType, Field, TimeUnit};
use scandal::plan::{FieldMapping, SchemaEvolution, TargetField};
use scandal_next::plan::Plan;
use serde_json::Value;
use vortex_array::dtype::{DType, FieldName, Nullability, StructFields};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

pub(crate) use metrics::{Metrics, Parsed};

pub(crate) struct Schema {
    pub dtype: DType,
    columns: Vec<Column>,
    stored: SchemaEvolution,
    by_id: bool,
}

struct Column {
    physical: String,
    dtype: DType,
    partition: bool,
    widened_float: bool,
}

impl Schema {
    pub fn new(metadata: &Value, session: &VortexSession, protocol: &Value) -> VortexResult<Self> {
        let schema: Value = serde_json::from_str(
            metadata["schemaString"]
                .as_str()
                .ok_or_else(|| vortex_err!("missing Delta schemaString"))?,
        )
        .map_err(|e| vortex_err!("invalid Delta schemaString: {e}"))?;
        let version = protocol["minReaderVersion"].as_u64();
        let enabled = |name: &str| {
            version == Some(3)
                && protocol["readerFeatures"]
                    .as_array()
                    .is_some_and(|features| features.iter().any(|f| f == name))
        };
        let widening = ["typeWidening", "typeWidening-preview"]
            .into_iter()
            .find(|name| enabled(name));
        // Properties and field annotations may outlive a protocol feature.
        let mode = metadata["configuration"]["delta.columnMapping.mode"]
            .as_str()
            .filter(|_| version == Some(2) || enabled("columnMapping"))
            .unwrap_or("none")
            .to_ascii_lowercase();
        vortex_ensure!(
            matches!(mode.as_str(), "none" | "name" | "id"),
            "unsupported Delta column mapping mode {mode}"
        );
        let mut partitions = metadata["partitionColumns"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|p| {
                p.as_str()
                    .ok_or_else(|| vortex_err!("invalid Delta partition column"))
            })
            .collect::<VortexResult<BTreeSet<_>>>()?;
        let mut names = Vec::new();
        let mut columns = Vec::new();
        let mut targets = Vec::new();
        let mut physical_names = BTreeSet::new();
        let mut ids = BTreeSet::new();
        for field in fields(&schema)? {
            let arrow = arrow_field(field, widening)?;
            let name = arrow.name().as_str();
            let dtype = session.arrow().from_arrow_field(&arrow)?;
            let meta = &field["metadata"];
            let physical = if mode == "none" {
                name
            } else {
                vortex_ensure!(
                    !dtype.is_nested(),
                    "Delta column mapping on nested field {name} is unsupported"
                );
                meta["delta.columnMapping.physicalName"]
                    .as_str()
                    .ok_or_else(|| vortex_err!("missing physical name for Delta field {name}"))?
            };
            vortex_ensure!(
                physical_names.insert(physical.to_owned()),
                "duplicate Delta physical name {physical}"
            );
            let mut target = TargetField::new(physical, dtype.clone());
            if mode == "id" {
                let id = meta["delta.columnMapping.id"]
                    .as_u64()
                    .and_then(|v| i32::try_from(v).ok())
                    .ok_or_else(|| vortex_err!("invalid Delta field id for {name}"))?;
                vortex_ensure!(ids.insert(id), "duplicate Delta field id {id}");
                target = target.with_field_id(id);
            }
            let partition = partitions.remove(name);
            if !partition {
                targets.push(target);
            }
            names.push(FieldName::from(name));
            let widened_float = match widening {
                Some(feature) => validate_changes(feature, field, &dtype, session)?,
                None => false,
            };
            columns.push(Column {
                physical: physical.to_owned(),
                dtype,
                partition,
                widened_float,
            });
        }
        vortex_ensure!(
            partitions.is_empty(),
            "unknown Delta partition columns {partitions:?}"
        );
        let types = columns.iter().map(|c| c.dtype.clone()).collect();
        Ok(Self {
            dtype: DType::Struct(
                StructFields::try_new(names.into(), types)?,
                Nullability::NonNullable,
            ),
            columns,
            stored: SchemaEvolution::from_fields(targets, Nullability::NonNullable),
            by_id: mode == "id",
        })
    }

    pub fn bind(
        &self,
        file: &Arc<Plan>,
        metrics: &Metrics,
        session: &VortexSession,
    ) -> VortexResult<Arc<Plan>> {
        let mut mapping = if self.by_id {
            // Parquet supplies its field IDs in the same slot used by Iceberg.
            // With no IDs, no field matches, even if its physical name agrees.
            if let Some(fields) = file
                .iceberg_ids()
                .filter(|f| f.iter().any(|f| f.id.is_some()))
            {
                let ids = fields.iter().map(|f| f.id).collect::<Vec<_>>();
                self.stored.resolve_mappings(file.dtype(), Some(&ids))?
            } else {
                self.stored.resolve_mappings(
                    &DType::Struct(StructFields::empty(), Nullability::NonNullable),
                    None,
                )?
            }
        } else {
            self.stored.resolve_mappings(file.dtype(), None)?
        };
        for (index, value) in &metrics.constants {
            mapping.insert(*index, FieldMapping::Constant(value.clone()));
        }
        file.project_file(&self.dtype, mapping, session)
    }
}

fn changes<'a>(feature: &str, field: &'a Value) -> VortexResult<&'a [Value]> {
    match field["metadata"].get("delta.typeChanges") {
        None => Ok(&[]),
        Some(Value::Array(changes)) => Ok(changes),
        Some(_) => vortex_bail!(
            "invalid Delta {feature} delta.typeChanges on {}",
            field["name"]
        ),
    }
}

// Resolve the declared history at bind, including changes to files that a
// query may never open. The same promotion check governs the physical plan.
fn validate_changes(
    feature: &str,
    field: &Value,
    target: &DType,
    session: &VortexSession,
) -> VortexResult<bool> {
    let mut widened_float = false;
    for change in changes(feature, field)? {
        let name = &field["name"];
        let dtype = |value: &Value| {
            let ty = logical_type(value, None)
                .map_err(|e| e.with_context(format!("invalid Delta {feature} change on {name}")))?;
            session
                .arrow()
                .from_arrow_field(&Field::new("", ty, target.is_nullable()))
        };
        let from = dtype(&change["fromType"])?;
        let to = dtype(&change["toType"])?;
        vortex_ensure!(
            !target.is_nested()
                && change["fieldPath"].as_str().is_none_or(str::is_empty)
                && from != to
                && SchemaEvolution::is_safe_promotion(&from, &to)
                && SchemaEvolution::is_safe_promotion(&to, target),
            "unsupported Delta {feature} on {name}: {} -> {}",
            change["fromType"],
            change["toType"]
        );
        widened_float |= change["fromType"] == "float";
    }
    Ok(widened_float)
}

fn fields(schema: &Value) -> VortexResult<&[Value]> {
    vortex_ensure!(schema["type"] == "struct", "expected Delta struct");
    schema["fields"]
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| vortex_err!("missing Delta fields"))
}

fn arrow_field(field: &Value, widening: Option<&str>) -> VortexResult<Field> {
    let name = field["name"]
        .as_str()
        .ok_or_else(|| vortex_err!("missing Delta field name"))?;
    Ok(Field::new(
        name,
        logical_type(&field["type"], widening)?,
        field["nullable"].as_bool().unwrap_or(true),
    ))
}

fn logical_type(value: &Value, widening: Option<&str>) -> VortexResult<DataType> {
    let name = value
        .as_str()
        .or_else(|| value["type"].as_str())
        .unwrap_or_default();
    let child = |name, key: &str, nullable| -> VortexResult<Arc<Field>> {
        Ok(Arc::new(Field::new(
            name,
            logical_type(&value[key], widening)?,
            nullable,
        )))
    };
    Ok(match name {
        "byte" => DataType::Int8,
        "short" => DataType::Int16,
        "integer" => DataType::Int32,
        "long" => DataType::Int64,
        "float" => DataType::Float32,
        "double" => DataType::Float64,
        "boolean" => DataType::Boolean,
        "string" => DataType::Utf8,
        "binary" => DataType::Binary,
        "date" => DataType::Date32,
        "timestamp" | "timestamp_ntz" => DataType::Timestamp(
            TimeUnit::Microsecond,
            (name == "timestamp").then(|| "UTC".into()),
        ),
        "struct" => DataType::Struct(
            fields(value)?
                .iter()
                .map(|field| {
                    if let Some(feature) = widening {
                        vortex_ensure!(
                            changes(feature, field)?.is_empty(),
                            "unsupported Delta {feature} on nested field {}",
                            field["name"]
                        );
                    }
                    arrow_field(field, widening)
                })
                .collect::<VortexResult<Vec<_>>>()?
                .into(),
        ),
        "array" => DataType::List(child(
            "element",
            "elementType",
            value["containsNull"].as_bool().unwrap_or(true),
        )?),
        "map" => {
            let entries = vec![
                child("key", "keyType", false)?,
                child(
                    "value",
                    "valueType",
                    value["valueContainsNull"].as_bool().unwrap_or(true),
                )?,
            ];
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(entries.into()),
                    false,
                )),
                false,
            )
        }
        _ if name.starts_with("decimal(") => {
            let (precision, scale) = name
                .strip_prefix("decimal(")
                .and_then(|s| s.strip_suffix(')'))
                .and_then(|s| s.split_once(','))
                .and_then(|(p, s)| {
                    Some((p.trim().parse::<u8>().ok()?, s.trim().parse::<i8>().ok()?))
                })
                .filter(|(p, s)| (1..=38).contains(p) && (0..=*p as i8).contains(s))
                .ok_or_else(|| vortex_err!("invalid Delta decimal {name}"))?;
            DataType::Decimal128(precision, scale)
        }
        _ => vortex_bail!("unsupported Delta type {value}"),
    })
}
