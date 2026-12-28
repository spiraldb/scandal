//! Bind manifest partition field IDs to source columns and physical Avro names.
use apache_avro::Schema;
use serde::Deserialize;
use std::collections::BTreeMap;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::SelectedSnapshot;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct PartitionSpec {
    pub spec_id: i32,
    fields: Vec<PartitionField>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct PartitionField {
    source_id: Option<i32>,
    field_id: i32,
    transform: String,
    name: String,
}

pub(super) fn physical_ids(schema: &Schema) -> VortexResult<BTreeMap<i32, String>> {
    let mut ids = BTreeMap::new();
    let mut schema = schema;
    for name in ["data_file", "partition"] {
        let Schema::Record(record) = schema else {
            return Ok(ids);
        };
        let Some(field) = record.fields.iter().find(|field| field.name == name) else {
            return Ok(ids);
        };
        schema = &field.schema;
    }
    if let Schema::Record(record) = schema {
        for field in &record.fields {
            if let Some(id) = field.custom_attributes.get("field-id") {
                let id = id
                    .as_i64()
                    .and_then(|v| i32::try_from(v).ok())
                    .ok_or_else(|| vortex_err!("invalid partition field ID"))?;
                if ids.insert(id, field.name.clone()).is_some() {
                    vortex_bail!("duplicate partition field ID {id}");
                }
            }
        }
    }
    Ok(ids)
}

impl SelectedSnapshot {
    pub fn sources(&self, spec: i32) -> Option<Vec<(Option<i32>, &str)>> {
        let spec = self.partition_specs.iter().find(|s| s.spec_id == spec)?;
        Some(
            spec.fields
                .iter()
                .map(|f| (f.source_id, f.transform.as_str()))
                .collect(),
        )
    }

    pub(super) fn transforms(
        &self,
        spec: i32,
        physical: &BTreeMap<i32, String>,
    ) -> Vec<(i32, String, String)> {
        let Some(spec) = self.partition_specs.iter().find(|s| s.spec_id == spec) else {
            return vec![];
        };
        spec.fields
            .iter()
            .filter_map(|f| {
                let t = f.transform.as_str();
                if !(matches!(t, "day" | "month" | "year" | "hour")
                    || t.starts_with("truncate[")
                    || t.starts_with("bucket["))
                {
                    return None;
                }
                let name = if physical.is_empty() {
                    &f.name
                } else {
                    physical.get(&f.field_id)?
                };
                Some((f.source_id?, f.transform.clone(), name.clone()))
            })
            .collect()
    }

    pub(super) fn identity_fields(
        &self,
        id: i32,
        physical: &BTreeMap<i32, String>,
    ) -> VortexResult<BTreeMap<i32, String>> {
        let mut result = BTreeMap::new();
        let Some(spec) = self.partition_specs.iter().find(|spec| spec.spec_id == id) else {
            if id == 0 && self.partition_specs.is_empty() && physical.is_empty() {
                return Ok(result);
            }
            vortex_bail!("unknown Iceberg partition spec {id}");
        };
        for field in &spec.fields {
            if field.transform != "identity" {
                continue;
            }
            let source_id = field.source_id.ok_or_else(|| {
                vortex_err!("identity partition {} requires source-id", field.field_id)
            })?;
            let name = if physical.is_empty() {
                &field.name
            } else {
                physical.get(&field.field_id).ok_or_else(|| {
                    vortex_err!("missing identity partition field ID {}", field.field_id)
                })?
            };
            if result.insert(source_id, name.clone()).is_some() {
                vortex_bail!(
                    "duplicate identity partition for source field {}",
                    source_id
                );
            }
        }
        Ok(result)
    }
}
