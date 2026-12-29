//! A single logical schema for the log's physical statistics and Parquet fields.
mod metrics;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, TimeUnit};
use scandal::plan::{FieldOrdinal, Names, Plan, SchemaEvolution, TargetField};
use serde_json::Value;
use vortex_array::dtype::{DType, Nullability};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

pub(crate) use metrics::{Metrics, Parsed};

pub(crate) struct Schema {
    pub table: SchemaEvolution,
    pub columns: BTreeMap<Vec<FieldOrdinal>, Column>,
}

pub(crate) struct Column {
    physical: Vec<String>,
    pub dtype: DType,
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
        let mut mapping = Mapping {
            mode: &mode,
            widening,
            session,
            ids: BTreeSet::new(),
            columns: BTreeMap::new(),
        };
        let mut targets = Vec::new();
        let mut physical_names = BTreeSet::new();
        for (i, field) in fields(&schema)?.iter().enumerate() {
            let arrow = arrow_field(field)?;
            let name = arrow.name().as_str();
            let dtype = session.arrow().from_arrow_field(&arrow)?;
            let partition = partitions.remove(name);
            let mut target = TargetField::new(name, dtype);
            mapping.field(
                field,
                &mut target,
                partition,
                &mut vec![FieldOrdinal(i)],
                &mut vec![],
            )?;
            vortex_ensure!(
                physical_names.insert(target.storage_name().clone()),
                "duplicate Delta physical name {}",
                target.storage_name()
            );
            targets.push(target);
        }
        vortex_ensure!(
            partitions.is_empty(),
            "unknown Delta partition columns {partitions:?}"
        );

        Ok(Self {
            columns: mapping.columns,
            table: SchemaEvolution::from_fields(targets, Nullability::NonNullable),
        })
    }

    pub fn bind(&self, file: &Arc<Plan>, metrics: &Metrics) -> VortexResult<Arc<Plan>> {
        self.table.bind_file(file, Names::Exact, &metrics.constants)
    }
}

struct Mapping<'a> {
    mode: &'a str,
    widening: Option<&'a str>,
    session: &'a VortexSession,
    ids: BTreeSet<i32>,
    columns: BTreeMap<Vec<FieldOrdinal>, Column>,
}

impl Mapping<'_> {
    fn field(
        &mut self,
        field: &Value,
        target: &mut TargetField,
        partition: bool,
        path: &mut Vec<FieldOrdinal>,
        physical: &mut Vec<String>,
    ) -> VortexResult<()> {
        let meta = &field["metadata"];
        if self.mode != "none" {
            target.physical_name = Some(
                meta["delta.columnMapping.physicalName"]
                    .as_str()
                    .ok_or_else(|| {
                        vortex_err!("missing physical name for Delta field {}", target.name)
                    })?
                    .into(),
            );
        }
        if self.mode == "id" {
            let id = meta["delta.columnMapping.id"]
                .as_u64()
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(|| vortex_err!("invalid Delta field ID for {}", target.name))?;
            vortex_ensure!(self.ids.insert(id), "duplicate Delta field id {id}");
            target.field_id = Some(id);
        }
        let widened_float = match self.widening {
            Some(feature) => validate_changes(feature, field, &target.dtype, self.session)?,
            None => false,
        };
        physical.push(target.storage_name().as_ref().to_owned());
        if path.len() == physical.len() && !target.dtype.is_nested() {
            self.columns.insert(
                path.clone(),
                Column {
                    physical: physical.clone(),
                    dtype: target.dtype.clone(),
                    partition,
                    widened_float,
                },
            );
        }
        self.children(&field["type"], target, path, physical)?;
        physical.pop();
        Ok(())
    }

    fn children(
        &mut self,
        ty: &Value,
        target: &mut TargetField,
        path: &mut Vec<FieldOrdinal>,
        physical: &mut Vec<String>,
    ) -> VortexResult<()> {
        if ty["type"] == "struct" {
            let mut names = BTreeSet::new();
            for (i, (child, field)) in target.children.iter_mut().zip(fields(ty)?).enumerate() {
                path.push(FieldOrdinal(i));
                self.field(field, child, false, path, physical)?;
                vortex_ensure!(
                    names.insert(child.storage_name().clone()),
                    "duplicate Delta physical name {}",
                    child.storage_name()
                );
                path.pop();
            }
        } else {
            for child in &mut target.children {
                path.push(FieldOrdinal(0));
                self.children(&ty[format!("{}Type", child.name)], child, path, physical)?;
                path.pop();
            }
        }
        Ok(())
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
        let mut target = target.clone();
        for part in change["fieldPath"]
            .as_str()
            .unwrap_or("")
            .split('.')
            .filter(|p| !p.is_empty())
        {
            target = match (part, &target) {
                ("element", DType::List(item, _)) => item.as_ref().clone(),
                ("key", DType::Map(map, _)) => map.key_dtype(),
                ("value", DType::Map(map, _)) => map.value_dtype(),
                _ => vortex_bail!("invalid Delta {feature} fieldPath on {name}"),
            };
        }
        let dtype = |value: &Value| {
            let ty = logical_type(value)
                .map_err(|e| e.with_context(format!("invalid Delta {feature} change on {name}")))?;
            session
                .arrow()
                .from_arrow_field(&Field::new("", ty, target.is_nullable()))
        };
        let from = dtype(&change["fromType"])?;
        let to = dtype(&change["toType"])?;
        vortex_ensure!(
            !target.is_nested()
                && from != to
                && SchemaEvolution::is_safe_promotion(&from, &to)
                && SchemaEvolution::is_safe_promotion(&to, &target),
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

fn arrow_field(field: &Value) -> VortexResult<Field> {
    let name = field["name"]
        .as_str()
        .ok_or_else(|| vortex_err!("missing Delta field name"))?;
    Ok(Field::new(
        name,
        logical_type(&field["type"])?,
        field["nullable"].as_bool().unwrap_or(true),
    ))
}

fn logical_type(value: &Value) -> VortexResult<DataType> {
    let name = value
        .as_str()
        .or_else(|| value["type"].as_str())
        .unwrap_or_default();
    let child = |name, key: &str, nullable| -> VortexResult<Arc<Field>> {
        Ok(Arc::new(Field::new(
            name,
            logical_type(&value[key])?,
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
                .map(arrow_field)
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
