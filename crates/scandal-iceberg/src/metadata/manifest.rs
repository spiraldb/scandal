use std::collections::{BTreeMap, BTreeSet};

use apache_avro::{Reader, from_value, types::Value};
use serde::{Deserialize, de::DeserializeOwned};
use serde_bytes::ByteBuf;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::SelectedSnapshot;

/// Descriptor from a snapshot's manifest list. Object paths retain the original URIs.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Manifest {
    pub manifest_path: String,
    pub manifest_length: i64,
    pub partition_spec_id: i32,
    pub content: i32,
    pub sequence_number: i64,
    pub added_snapshot_id: i64,
    pub first_row_id: Option<i64>,
    key_metadata: Option<ByteBuf>,
    pub partitions: Option<Vec<Summary>>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Summary {
    pub contains_null: bool,
    pub contains_nan: Option<bool>,
    pub lower_bound: Option<ByteBuf>,
    pub upper_bound: Option<ByteBuf>,
}

#[derive(Clone, Debug)]
pub struct DecodedManifest {
    pub(super) descriptor: Manifest,
    pub(super) entries: Vec<Entry>,
    pub(super) partition_ids: BTreeMap<i32, String>,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct Entry {
    pub status: i32,
    pub snapshot_id: Option<i64>,
    pub sequence_number: Option<i64>,
    pub file_sequence_number: Option<i64>,
    pub data_file: File,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct Metric<T> {
    pub key: i32,
    pub value: T,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct File {
    #[serde(skip)]
    pub partition: std::collections::BTreeMap<String, Value>,
    pub content: i32,
    pub file_path: String,
    pub file_format: String,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    pub first_row_id: Option<i64>,
    pub referenced_data_file: Option<String>,
    pub content_offset: Option<i64>,
    pub content_size_in_bytes: Option<i64>,
    pub key_metadata: Option<ByteBuf>,
    pub lower_bounds: Option<Vec<Metric<ByteBuf>>>,
    pub upper_bounds: Option<Vec<Metric<ByteBuf>>>,
    pub null_value_counts: Option<Vec<Metric<i64>>>,
    pub nan_value_counts: Option<Vec<Metric<i64>>>,
    pub value_counts: Option<Vec<Metric<i64>>>,
}

fn reader<'a>(bytes: &'a [u8], path: &str) -> VortexResult<Reader<'a, &'a [u8]>> {
    Reader::new(bytes).map_err(|e| vortex_err!("invalid Avro header in {path}: {e}"))
}

fn records<T: DeserializeOwned>(reader: Reader<'_, &[u8]>, path: &str) -> VortexResult<Vec<T>> {
    reader
        .map(|record| {
            record
                .and_then(|v| from_value(&v))
                .map_err(|e| vortex_err!("invalid Avro record in {path}: {e}"))
        })
        .collect()
}

fn is_deleted_entry(value: &Value) -> bool {
    let Value::Record(fields) = value else {
        return false;
    };
    fields
        .iter()
        .find(|(key, _)| key == "status")
        .is_some_and(|(_, value)| matches!(value, Value::Int(2)))
}

impl SelectedSnapshot {
    /// Register the required subset before scheduling reads. Delete manifests
    /// can still reference files in an excluded data manifest.
    pub fn matching_manifests(
        &mut self,
        bytes: &[u8],
        mut keep: impl FnMut(&Manifest) -> bool,
    ) -> VortexResult<Vec<Manifest>> {
        let mut manifests = self.manifests(bytes)?;
        let total = manifests.len();
        manifests.retain(|m| m.content != 0 || keep(m));
        self.pruned = total != manifests.len();
        if !manifests.iter().any(|m| m.content == 0) {
            manifests.clear();
        }
        self.expected = Some(manifests.clone());
        Ok(manifests)
    }

    /// Register the full set of prerequisites before scheduling individual manifest reads.
    pub fn manifests(&mut self, bytes: &[u8]) -> VortexResult<Vec<Manifest>> {
        let manifests: Vec<Manifest> =
            records(reader(bytes, &self.manifest_list)?, &self.manifest_list)?;
        let mut paths = BTreeSet::new();
        for m in &manifests {
            if self.first_row_id.is_some() && m.content == 0 && m.first_row_id.is_none() {
                vortex_bail!("missing first_row_id for data manifest {}", m.manifest_path);
            }
            if m.manifest_path.is_empty()
                || !paths.insert(&m.manifest_path)
                || m.manifest_length <= 0
                || !matches!(m.content, 0 | 1)
                || !(0..=self.sequence_number).contains(&m.sequence_number)
                || m.first_row_id.is_some_and(|id| id < 0 || m.content != 0)
                || m.key_metadata.is_some()
            {
                vortex_bail!(
                    "duplicate, invalid or encrypted manifest {}",
                    m.manifest_path
                );
            }
        }
        if self
            .expected
            .as_ref()
            .is_some_and(|list| list != &manifests)
        {
            vortex_bail!("manifest list changed for snapshot {}", self.snapshot_id);
        }
        self.expected = Some(manifests.clone());
        Ok(manifests)
    }
}

impl Manifest {
    pub fn decode(&self, bytes: &[u8]) -> VortexResult<DecodedManifest> {
        if usize::try_from(self.manifest_length).ok() != Some(bytes.len()) {
            vortex_bail!("manifest length mismatch for {}", self.manifest_path);
        }
        let reader = reader(bytes, &self.manifest_path)?;
        let partition_ids = super::partition::physical_ids(reader.writer_schema())?;
        let mut entries = Vec::new();
        for record in reader {
            let value = record
                .map_err(|e| vortex_err!("invalid Avro record in {}: {e}", self.manifest_path))?;
            if is_deleted_entry(&value) {
                continue;
            }
            let mut entry: Entry = from_value(&value)
                .map_err(|e| vortex_err!("invalid Avro record in {}: {e}", self.manifest_path))?;
            // Preserve logical and binary partition values without a JSON conversion.
            if let Some(Value::Record(partition)) =
                field(value, "data_file").and_then(|f| field(f, "partition"))
            {
                entry.data_file.partition = partition.into_iter().collect();
            }
            entries.push(entry);
        }
        Ok(DecodedManifest {
            partition_ids,
            descriptor: self.clone(),
            entries,
        })
    }
}
fn field(value: Value, name: &str) -> Option<Value> {
    let Value::Record(fields) = value else {
        return None;
    };
    fields
        .into_iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value)
}
