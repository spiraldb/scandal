#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use apache_avro::types::Value;
use serde_bytes::ByteBuf;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::manifest::{File, Metric};
use super::{DecodedManifest, SelectedSnapshot};

#[derive(Clone, Debug)]
pub struct ResolvedSnapshot {
    pub snapshot: SelectedSnapshot,
    pub files: Vec<DataFile>,
}

#[derive(Clone, Debug)]
pub struct DataFile {
    /// Manifest format identifier, preserved for host dispatch.
    pub file_format: String,
    pub path: String,
    pub file_size: u64,
    pub row_count: u64,
    pub first_row_id: Option<i64>,
    pub sequence_number: i64,
    pub file_sequence_number: i64,
    pub snapshot_id: i64,
    pub partition_spec_id: i32,
    pub partition: BTreeMap<String, Value>,
    /// Source id, transform and physical partition name, shared by a manifest.
    pub transforms: std::sync::Arc<[(i32, String, String)]>,
    /// Identity partition values keyed by the original table field ID.
    pub identity_partitions: BTreeMap<i32, Value>,
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
    pub null_counts: BTreeMap<i32, u64>,
    pub nan_counts: BTreeMap<i32, u64>,
    pub value_counts: BTreeMap<i32, u64>,
    pub dv: Option<DeletionVector>,
}

#[derive(Clone, Debug)]
pub struct DeletionVector {
    pub path: String,
    pub file_size: u64,
    pub row_count: u64,
    pub offset: u64,
    pub length: u64,
    pub sequence_number: i64,
    pub partition_spec_id: i32,
    pub partition: BTreeMap<String, Value>,
}

// Union ordinals are local to each Avro schema. Iceberg groups all NaNs
// together but distinguishes positive and negative zero.
fn same_value(left: &Value, right: &Value) -> bool {
    // Distinct manifest generations may use either side of a legal type
    // promotion. Widen first so comparisons never discard low bits.
    let same_float = |a: f64, b: f64| a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan());
    match (left, right) {
        (Value::Union(_, value), _) => same_value(value, right),
        (_, Value::Union(_, value)) => same_value(left, value),
        (Value::Int(a), Value::Long(b)) | (Value::Long(b), Value::Int(a)) => i64::from(*a) == *b,
        (Value::Float(a), Value::Float(b)) => same_float(f64::from(*a), f64::from(*b)),
        (Value::Float(a), Value::Double(b)) | (Value::Double(b), Value::Float(a)) => {
            same_float(f64::from(*a), *b)
        }
        (Value::Double(a), Value::Double(b)) => same_float(*a, *b),
        _ => left == right,
    }
}

/// Compare every transform result by partition field ID without rewriting
/// the original records. Only two entirely ID-less records can use names.
fn matches_partition(
    spec: i32,
    partition: &BTreeMap<String, Value>,
    ids: &BTreeMap<i32, String>,
    data: &DataFile,
    data_ids: &BTreeMap<i32, String>,
) -> bool {
    if spec != data.partition_spec_id || partition.len() != data.partition.len() {
        return false;
    }
    if ids.is_empty() && data_ids.is_empty() {
        return partition.iter().all(|(name, value)| {
            data.partition
                .get(name)
                .is_some_and(|other| same_value(value, other))
        });
    }
    ids.len() == partition.len()
        && data_ids.len() == data.partition.len()
        && ids.iter().all(|(id, name)| {
            let other = data_ids.get(id).and_then(|key| data.partition.get(key));
            partition
                .get(name)
                .zip(other)
                .is_some_and(|(a, b)| same_value(a, b))
        })
}

fn metrics<T, U: TryFrom<T>>(pairs: Option<Vec<Metric<T>>>) -> VortexResult<BTreeMap<i32, U>> {
    let mut result = BTreeMap::new();
    for pair in pairs.unwrap_or_default() {
        let value = U::try_from(pair.value)
            .map_err(|_| vortex_err!("invalid metric for field {}", pair.key))?;
        if result.insert(pair.key, value).is_some() {
            vortex_bail!("duplicate metric for field {}", pair.key);
        }
    }
    Ok(result)
}

fn bounds(pairs: Option<Vec<Metric<ByteBuf>>>) -> VortexResult<BTreeMap<i32, Vec<u8>>> {
    let mut result = BTreeMap::new();
    for pair in pairs.unwrap_or_default() {
        if result.insert(pair.key, pair.value.into_vec()).is_some() {
            vortex_bail!("duplicate metric for field {}", pair.key);
        }
    }
    Ok(result)
}

impl File {
    fn deletion_vector(
        self,
        sequence_number: i64,
        partition_spec_id: i32,
    ) -> VortexResult<(String, DeletionVector)> {
        if !self.file_format.eq_ignore_ascii_case("puffin") {
            vortex_bail!(
                "unsupported Iceberg position delete file {}",
                self.file_path
            );
        }
        let (Some(target), Some(offset), Some(length)) = (
            self.referenced_data_file,
            self.content_offset,
            self.content_size_in_bytes,
        ) else {
            vortex_bail!("missing Puffin deletion vector reference or byte range")
        };
        if target.is_empty()
            || offset < 4
            || length <= 0
            || offset
                .checked_add(length)
                .is_none_or(|end| end > self.file_size_in_bytes)
        {
            vortex_bail!("invalid Puffin deletion vector range in {}", self.file_path);
        }
        Ok((
            target,
            DeletionVector {
                path: self.file_path,
                file_size: self.file_size_in_bytes as u64,
                row_count: self.record_count as u64,
                offset: offset as u64,
                length: length as u64,
                sequence_number,
                partition_spec_id,
                partition: self.partition,
            },
        ))
    }
}

/// A whole position-delete file and the data file ordinals it can affect.
#[derive(Clone, Debug)]
pub struct PositionDelete {
    pub file_format: String,
    pub path: String,
    pub file_size: u64,
    pub row_count: u64,
    pub targets: Vec<usize>,
}

impl ResolvedSnapshot {
    /// Restore manifest-list order independently of completion order. A missing delete
    /// manifest must never look like a snapshot without deletes.
    pub fn resolve(
        snapshot: SelectedSnapshot,
        decoded: Vec<DecodedManifest>,
    ) -> VortexResult<Self> {
        let (snapshot, positions) = Self::resolve_with_positions(snapshot, decoded)?;
        if !positions.is_empty() {
            vortex_bail!(
                "unsupported Iceberg position delete file {}",
                positions[0].path
            );
        }
        Ok(snapshot)
    }

    /// Resolve retained position deletes as well as Puffin vectors.
    pub fn resolve_with_positions(
        mut snapshot: SelectedSnapshot,
        mut decoded: Vec<DecodedManifest>,
    ) -> VortexResult<(Self, Vec<PositionDelete>)> {
        let mut positions = BTreeMap::new();
        let expected = snapshot
            .expected
            .take()
            .ok_or_else(|| vortex_err!("missing manifest list"))?;
        if expected.len() != decoded.len() {
            vortex_bail!("incomplete Iceberg manifest set");
        }
        // Keep one field-ID map per manifest, shared by all of its files.
        let mut manifests: BTreeMap<_, _> = decoded
            .iter_mut()
            .map(|m| (m.descriptor.manifest_path.clone(), m))
            .collect();
        let mut files = Vec::new();
        let mut data_ids = BTreeMap::new();
        let mut deletes = BTreeMap::new();
        for descriptor in expected {
            let manifest = manifests
                .remove(&descriptor.manifest_path)
                .filter(|m| m.descriptor == descriptor)
                .ok_or_else(|| {
                    vortex_err!(
                        "missing or mismatched manifest {}",
                        descriptor.manifest_path
                    )
                })?;
            let identities =
                snapshot.identity_fields(descriptor.partition_spec_id, &manifest.partition_ids)?;
            let transforms = std::sync::Arc::from(
                snapshot.transforms(descriptor.partition_spec_id, &manifest.partition_ids),
            );
            let mut next = descriptor.first_row_id;
            for entry in std::mem::take(&mut manifest.entries) {
                let added = match entry.status {
                    0 => false,
                    1 => true,
                    2 => continue,
                    other => vortex_bail!("unknown Iceberg entry status {other}"),
                };
                let f = entry.data_file;
                if f.file_path.is_empty()
                    || f.file_size_in_bytes <= 0
                    || f.record_count < 0
                    || f.key_metadata.is_some()
                {
                    vortex_bail!("invalid or encrypted Iceberg file {}", f.file_path);
                }
                if f.content == 2 {
                    vortex_bail!("unsupported Iceberg equality deletes");
                }
                if f.content != descriptor.content {
                    vortex_bail!("manifest content mismatch for {}", f.file_path);
                }
                let inherit = |number: Option<i64>| {
                    number
                        .or_else(|| added.then_some(descriptor.sequence_number))
                        .filter(|n| (0..=descriptor.sequence_number).contains(n))
                        .ok_or_else(|| {
                            vortex_err!("missing or invalid sequence number for {}", f.file_path)
                        })
                };
                let sequence_number = inherit(entry.sequence_number)?;
                let file_sequence_number = inherit(entry.file_sequence_number)?;
                let snapshot_id = entry
                    .snapshot_id
                    .or_else(|| added.then_some(descriptor.added_snapshot_id))
                    .ok_or_else(|| {
                        vortex_err!("missing snapshot ID for existing file {}", f.file_path)
                    })?;
                if f.content == 1 && !f.file_format.eq_ignore_ascii_case("puffin") {
                    let info = (
                        sequence_number,
                        descriptor.partition_spec_id,
                        &manifest.partition_ids,
                    );
                    if f.file_format.trim().is_empty()
                        || f.content_offset.is_some()
                        || f.content_size_in_bytes.is_some()
                        || f.referenced_data_file.as_deref() == Some("")
                        || positions.insert(f.file_path.clone(), (f, info)).is_some()
                    {
                        vortex_bail!("invalid or duplicate Iceberg position delete");
                    }
                    continue;
                }
                if f.content == 1 {
                    if snapshot.next_row_id.is_none() {
                        vortex_bail!("Iceberg v2 does not support Puffin deletion vectors")
                    }
                    let (target, dv) =
                        f.deletion_vector(sequence_number, descriptor.partition_spec_id)?;
                    if deletes
                        .insert(target, (dv, &manifest.partition_ids))
                        .is_some()
                    {
                        vortex_bail!("duplicate Iceberg deletion vector");
                    }
                    continue;
                }
                if f.file_format.trim().is_empty()
                    || f.referenced_data_file.is_some()
                    || f.content_offset.is_some()
                    || f.content_size_in_bytes.is_some()
                    || data_ids
                        .insert(f.file_path.clone(), &manifest.partition_ids)
                        .is_some()
                {
                    vortex_bail!("duplicate or unsupported Iceberg data file {}", f.file_path);
                }
                let first_row_id = f.first_row_id.or(next);
                if let Some(first) = first_row_id {
                    let end = first
                        .checked_add(f.record_count)
                        .filter(|&end| first >= 0 && snapshot.next_row_id.is_some_and(|n| end <= n))
                        .ok_or_else(|| vortex_err!("invalid row lineage for {}", f.file_path))?;
                    if f.first_row_id.is_none() {
                        next = Some(end);
                    }
                }
                files.push(DataFile {
                    file_format: f.file_format,
                    path: f.file_path,
                    file_size: f.file_size_in_bytes as u64,
                    row_count: f.record_count as u64,
                    first_row_id,
                    sequence_number,
                    file_sequence_number,
                    snapshot_id,
                    partition_spec_id: descriptor.partition_spec_id,
                    transforms: std::sync::Arc::clone(&transforms),
                    identity_partitions: identities
                        .iter()
                        .map(|(source, name)| {
                            let value = f
                                .partition
                                .get(name)
                                .ok_or_else(|| vortex_err!("missing identity partition {name}"))?;
                            Ok((*source, value.clone()))
                        })
                        .collect::<VortexResult<_>>()?,
                    partition: f.partition,
                    lower_bounds: bounds(f.lower_bounds)?,
                    upper_bounds: bounds(f.upper_bounds)?,
                    null_counts: metrics(f.null_value_counts)?,
                    nan_counts: metrics(f.nan_value_counts)?,
                    value_counts: metrics(f.value_counts)?,
                    dv: None,
                });
            }
        }
        for file in &mut files {
            if let Some((dv, ids)) = deletes.remove(&file.path) {
                if dv.sequence_number < file.sequence_number
                    || data_ids.get(&file.path).is_none_or(|data| {
                        !matches_partition(dv.partition_spec_id, &dv.partition, ids, file, data)
                    })
                    || dv.row_count > file.row_count
                {
                    vortex_bail!("invalid deletion vector for {}", file.path);
                }
                file.dv = Some(dv);
            }
        }
        if !snapshot.pruned && !deletes.is_empty() {
            vortex_bail!("orphan Iceberg deletion vector");
        }
        let mut resolved = Vec::with_capacity(positions.len());
        for (path, (delete, (seq, spec, ids))) in positions {
            let mut targets = Vec::new();
            for (index, file) in files.iter().enumerate() {
                if file.sequence_number <= seq
                    && delete
                        .referenced_data_file
                        .as_ref()
                        .is_none_or(|p| p == &file.path)
                    && matches_partition(spec, &delete.partition, ids, file, data_ids[&file.path])
                {
                    if file.dv.is_some() {
                        vortex_bail!("position deletes and deletion vector for {}", file.path);
                    }
                    targets.push(index);
                }
            }
            resolved.push(PositionDelete {
                file_format: delete.file_format,
                path,
                file_size: delete.file_size_in_bytes as u64,
                row_count: delete.record_count as u64,
                targets,
            });
        }
        Ok((Self { snapshot, files }, resolved))
    }
}
