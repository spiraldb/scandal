//! Iceberg v2 and v3 snapshot discovery from caller-supplied object bytes.
//!
//! Selection pins the schema and manifest list. Decode each listed manifest independently,
//! then resolve the complete set before exposing files or scheduling delete reads.

mod manifest;
mod mapping;
mod partition;
mod resolve;
#[cfg(test)]
mod tests;

use flate2::read::MultiGzDecoder;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

pub use manifest::{DecodedManifest, Manifest};
pub use mapping::NameMapping;
pub use resolve::{DataFile, DeletionVector, PositionDelete, ResolvedSnapshot};

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct TableMetadata {
    format_version: i32,
    #[serde(default)]
    properties: mapping::Properties,
    #[serde(default)]
    partition_specs: Vec<partition::PartitionSpec>,
    table_uuid: String,
    current_schema_id: i32,
    last_column_id: Option<i32>,
    schemas: Vec<Schema>,
    next_row_id: Option<i64>,
    current_snapshot_id: Option<i64>,
    #[serde(default)]
    snapshots: Vec<Snapshot>,
    #[serde(default)]
    snapshot_log: Vec<LogEntry>,
    #[serde(default)]
    refs: BTreeMap<String, Reference>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Reference {
    snapshot_id: i64,
    #[serde(rename = "type")]
    kind: ReferenceKind,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
enum ReferenceKind {
    Branch,
    Tag,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct LogEntry {
    timestamp_ms: i64,
    snapshot_id: i64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Snapshot {
    snapshot_id: i64,
    summary: Option<Summary>,
    schema_id: Option<i32>,
    sequence_number: i64,
    manifest_list: String,
    first_row_id: Option<i64>,
    added_rows: Option<i64>,
    key_id: Option<String>,
}

/// Snapshot summary properties are optional strings supplied by the writer.
/// Keep only planning hints. Position records can repeat or reference stale files.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, rename_all = "kebab-case")]
struct Summary {
    total_records: Value,
    total_position_deletes: Value,
}

impl Summary {
    fn estimated_rows(&self) -> Option<u64> {
        let records = self.total_records.as_str()?.parse::<u64>().ok()?;
        let positions = self
            .total_position_deletes
            .as_str()
            .and_then(|s| s.parse().ok());
        Some(records.saturating_sub(positions.unwrap_or(0)))
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Schema {
    pub schema_id: i32,
    pub fields: Vec<Field>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Field {
    pub id: i32,
    pub name: String,
    pub required: bool,
    #[serde(rename = "type")]
    pub field_type: Value,
    pub initial_default: Option<Value>,
}

#[derive(Clone, Copy, Debug)]
pub enum SnapshotSelector<'a> {
    Current,
    Id(i64),
    Ref(&'a str),
}

#[derive(Clone, Debug)]
pub struct SelectedSnapshot {
    /// Writer hint for planning before manifest resolution, never an exact count.
    pub estimated_rows: Option<u64>,
    pub table_uuid: String,
    pub name_mapping: Option<Arc<NameMapping>>,
    /// Physical bindings including the current-name fallback for ID-less imports.
    pub file_mapping: Arc<NameMapping>,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub manifest_list: String,
    pub schema: Schema,
    pub first_row_id: Option<i64>,
    pub added_rows: Option<i64>,
    next_row_id: Option<i64>,
    pruned: bool,
    expected: Option<Vec<Manifest>>,
    partition_specs: Vec<partition::PartitionSpec>,
}

impl TableMetadata {
    /// Use the log of the main branch, excluding staged and rolled-back commits.
    pub fn as_of(&self, millis: i64) -> VortexResult<SelectedSnapshot> {
        let entry = self
            .snapshot_log
            .iter()
            .rev()
            .find(|e| e.timestamp_ms <= millis)
            .ok_or_else(|| vortex_err!("no Iceberg snapshot at {millis}"))?;
        self.select(SnapshotSelector::Id(entry.snapshot_id))
    }

    pub fn has_current_snapshot(&self) -> bool {
        self.current_snapshot_id.is_some_and(|id| id >= 0)
    }
    pub fn current_schema(&self) -> VortexResult<&Schema> {
        self.schemas
            .iter()
            .find(|s| s.schema_id == self.current_schema_id)
            .ok_or_else(|| vortex_err!("missing current Iceberg schema"))
    }
    pub fn parse(bytes: &[u8]) -> VortexResult<Self> {
        let mut json = Vec::new();
        let bytes = if bytes.starts_with(&[0x1f, 0x8b]) {
            MultiGzDecoder::new(bytes)
                .read_to_end(&mut json)
                .map_err(|e| vortex_err!("invalid Iceberg gzip metadata: {e}"))?;
            json.as_slice()
        } else {
            bytes
        };
        let table: Self = serde_json::from_slice(bytes)
            .map_err(|e| vortex_err!("invalid Iceberg table metadata: {e}"))?;
        if !matches!(table.format_version, 2 | 3) {
            vortex_bail!(
                "expected Iceberg format v2 or v3, got {}",
                table.format_version
            );
        }
        if table.table_uuid.is_empty()
            || table.next_row_id.is_some_and(|n| n < 0)
            || (table.format_version == 3) != table.next_row_id.is_some()
        {
            vortex_bail!("invalid Iceberg table UUID or next-row-id");
        }
        let mut spec_ids = BTreeSet::new();
        for spec in &table.partition_specs {
            if !spec_ids.insert(spec.spec_id) {
                vortex_bail!("duplicate Iceberg partition spec {}", spec.spec_id);
            }
        }
        let mut snapshot_ids = BTreeSet::new();
        for snapshot in &table.snapshots {
            if snapshot.snapshot_id < 0 || !snapshot_ids.insert(snapshot.snapshot_id) {
                vortex_bail!("invalid or duplicate Iceberg snapshot ID");
            }
        }
        let mut schemas = BTreeSet::new();
        for schema in &table.schemas {
            let mut ids = BTreeSet::new();
            let mut names = BTreeSet::new();
            if !schemas.insert(schema.schema_id)
                || schema.fields.iter().any(|field| {
                    field.id <= 0 || !ids.insert(field.id) || !names.insert(&field.name)
                })
            {
                vortex_bail!("invalid or ambiguous Iceberg schema {}", schema.schema_id);
            }
        }
        if let Some(main) = table.refs.get("main")
            && (!matches!(main.kind, ReferenceKind::Branch)
                || Some(main.snapshot_id) != table.current_snapshot_id)
        {
            vortex_bail!("Iceberg main branch disagrees with current snapshot");
        }
        Ok(table)
    }

    /// Branches track the current table schema. Time travel and tags use the snapshot schema.
    pub fn select(&self, selector: SnapshotSelector<'_>) -> VortexResult<SelectedSnapshot> {
        let (id, branch) = match selector {
            SnapshotSelector::Current | SnapshotSelector::Ref("main") => (
                self.current_snapshot_id
                    .ok_or_else(|| vortex_err!("no current Iceberg snapshot"))?,
                true,
            ),
            SnapshotSelector::Id(id) => (id, false),
            SnapshotSelector::Ref(name) => {
                let reference = self
                    .refs
                    .get(name)
                    .ok_or_else(|| vortex_err!("unknown Iceberg ref {name}"))?;
                (
                    reference.snapshot_id,
                    matches!(reference.kind, ReferenceKind::Branch),
                )
            }
        };
        let snapshot = self
            .snapshots
            .iter()
            .find(|s| s.snapshot_id == id)
            .ok_or_else(|| vortex_err!("unknown Iceberg snapshot {id}"))?;
        let schema_id = if branch {
            self.current_schema_id
        } else {
            snapshot
                .schema_id
                .ok_or_else(|| vortex_err!("snapshot {id} lacks a schema ID"))?
        };
        let schema = self
            .schemas
            .iter()
            .find(|s| s.schema_id == schema_id)
            .ok_or_else(|| vortex_err!("unknown Iceberg schema {schema_id}"))?;
        if snapshot.manifest_list.is_empty()
            || snapshot.sequence_number < 0
            || snapshot.key_id.is_some()
        {
            vortex_bail!("invalid or encrypted Iceberg snapshot {id}");
        }
        match (snapshot.first_row_id, snapshot.added_rows) {
            (None, None) => {} // Snapshot retained across a v2 upgrade.
            (Some(first), Some(count))
                if first >= 0
                    && count >= 0
                    && first
                        .checked_add(count)
                        .is_some_and(|end| self.next_row_id.is_some_and(|n| end <= n)) => {}
            _ => vortex_bail!("invalid row lineage for snapshot {id}"),
        }
        Ok(SelectedSnapshot {
            estimated_rows: snapshot.summary.as_ref().and_then(Summary::estimated_rows),
            table_uuid: self.table_uuid.clone(),
            name_mapping: self.properties.mapping.as_ref().map(Arc::clone),
            file_mapping: NameMapping::for_files(self, schema)?,
            snapshot_id: id,
            sequence_number: snapshot.sequence_number,
            schema: schema.clone(),
            manifest_list: snapshot.manifest_list.clone(),
            first_row_id: snapshot.first_row_id,
            added_rows: snapshot.added_rows,
            next_row_id: self.next_row_id,
            pruned: false,
            expected: None,
            partition_specs: self.partition_specs.clone(),
        })
    }
}
