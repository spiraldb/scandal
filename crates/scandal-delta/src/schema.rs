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
        let partitions = metadata["partitionColumns"]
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
            partitions,
            path: vec![],
            physical: vec![],
        };
        let targets = mapping.fields(&schema)?;
        vortex_ensure!(
            mapping.partitions.is_empty(),
            "unknown Delta partition columns {:?}",
            mapping.partitions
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
    partitions: BTreeSet<&'a str>,
    path: Vec<FieldOrdinal>,
    physical: Vec<String>,
}

impl Mapping<'_> {
    fn fields(&mut self, schema: &Value) -> VortexResult<Vec<TargetField>> {
        vortex_ensure!(schema["type"] == "struct", "expected Delta struct");
        let fields = schema["fields"]
            .as_array()
            .ok_or_else(|| vortex_err!("missing Delta fields"))?;
        let mut names = BTreeSet::new();
        let mut out = Vec::with_capacity(fields.len());
        for (i, field) in fields.iter().enumerate() {
            let name = field["name"]
                .as_str()
                .ok_or_else(|| vortex_err!("missing Delta field name"))?;
            let meta = &field["metadata"];
            let stored = if self.mode == "none" {
                name
            } else {
                meta["delta.columnMapping.physicalName"]
                    .as_str()
                    .ok_or_else(|| vortex_err!("missing physical name for Delta field {name}"))?
            };
            vortex_ensure!(
                names.insert(stored),
                "duplicate Delta physical name {stored}"
            );
            let partition = self.path.is_empty() && self.partitions.remove(name);
            self.path.push(FieldOrdinal(i));
            self.physical.push(stored.into());
            let mut target = self.target(
                name,
                &field["type"],
                field["nullable"].as_bool().unwrap_or(true),
            )?;
            if stored != name {
                target.physical_name = Some(stored.into());
            }
            if self.mode == "id" {
                let id = meta["delta.columnMapping.id"]
                    .as_u64()
                    .and_then(|v| i32::try_from(v).ok())
                    .ok_or_else(|| vortex_err!("invalid Delta field ID for {name}"))?;
                vortex_ensure!(self.ids.insert(id), "duplicate Delta field id {id}");
                target.field_id = Some(id);
            }
            let widened_float = match self.widening {
                Some(feature) => validate_changes(feature, field, &target.dtype, self.session)?,
                None => false,
            };
            if self.path.len() == self.physical.len() && !target.dtype.is_nested() {
                self.columns.insert(
                    self.path.clone(),
                    Column {
                        physical: self.physical.clone(),
                        dtype: target.dtype.clone(),
                        partition,
                        widened_float,
                    },
                );
            }
            self.physical.pop();
            self.path.pop();
            out.push(target);
        }
        Ok(out)
    }

    fn target(&mut self, name: &str, ty: &Value, nullable: bool) -> VortexResult<TargetField> {
        let n = nullable.into();
        let mut child = |role: &str, nullable| {
            self.path.push(FieldOrdinal(0));
            let target = self.target(role, &ty[format!("{role}Type")], nullable);
            self.path.pop();
            target
        };
        Ok(match ty["type"].as_str() {
            Some("struct") => TargetField::structure(name, self.fields(ty)?, n),
            Some("array") => TargetField::list(
                name,
                child("element", ty["containsNull"].as_bool().unwrap_or(true))?,
                n,
            ),
            Some("map") => TargetField::map(
                name,
                child("key", false)?,
                child("value", ty["valueContainsNull"].as_bool().unwrap_or(true))?,
                n,
            )?,
            _ => TargetField::new(
                name,
                self.session.arrow().from_arrow_field(&Field::new(
                    name,
                    logical_type(ty)?,
                    nullable,
                ))?,
            ),
        })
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

fn logical_type(value: &Value) -> VortexResult<DataType> {
    let name = value
        .as_str()
        .or_else(|| value["type"].as_str())
        .unwrap_or_default();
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
