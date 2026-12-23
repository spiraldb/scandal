//! Host-agnostic Iceberg v3 snapshot opener: URI authority validation, concurrent
//! manifest fetching, v3 row lineage, format dispatch, and [`IcebergDataFile`] assembly.

use std::future::Future;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use rustc_hash::FxHashMap;
use scandal::compile::ZoneStats;
use scandal::format::FileFormat;
use scandal::io::ObjectSpec;
use scandal::plan::{FieldOrdinal, FileDefault, SchemaEvolution};
use url::{Position, Url};
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use crate::metadata::{
    Field, NameMapping, ResolvedSnapshot, Schema, SnapshotSelector, TableMetadata,
};
use crate::{IcebergDataFile, IcebergDeletes, IcebergManifestEntry, PuffinDvLocation};

/// Iceberg v3 reserved field ID for `_row_id`.
pub const ROW_ID_FIELD_ID: i32 = 2_147_483_540;
/// Iceberg v3 reserved field ID for `_last_updated_sequence_number`.
pub const LAST_UPDATED_SEQ_FIELD_ID: i32 = 2_147_483_539;

/// Validates that all Iceberg snapshot URIs share one authority and normalizes object keys.
#[derive(Clone, Debug)]
pub struct IcebergLocations(Option<String>);

impl IcebergLocations {
    /// Pins the expected URI authority from the snapshot's manifest-list location.
    pub fn new(list: &str) -> VortexResult<Self> {
        Ok(Self(
            Self::parse_url(list)?.map(|url| url[..Position::BeforePath].to_owned()),
        ))
    }

    fn parse_url(location: &str) -> VortexResult<Option<Url>> {
        if !location.contains("://") && !location.starts_with("file:/") {
            return Ok(None);
        }
        let url = Url::parse(location).map_err(|e| vortex_err!("invalid Iceberg location: {e}"))?;
        if url.query().is_some()
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            vortex_bail!("unsupported Iceberg URI components");
        }
        Ok(Some(url))
    }

    /// Validates `location` against this snapshot's authority and returns its normalized path.
    pub fn path(&self, location: &str) -> VortexResult<String> {
        let url = Self::parse_url(location)?;
        if url.as_ref().map(|u| &u[..Position::BeforePath]) != self.0.as_deref() {
            vortex_bail!("Iceberg locations must share one object store");
        }
        match url {
            // Decode file URI escapes once, except encoded separators (%2F in partition values).
            Some(url) if url.scheme() == "file" => {
                let raw = url.path().replace("%2F", "%252F").replace("%2f", "%252f");
                normalize_segments(&raw, true)
            }
            // Use the parsed URL for authority checks only; object keys are literal UTF-8.
            Some(_) => {
                let (_, key) = location
                    .split_once("://")
                    .and_then(|(_, rest)| rest.split_once('/'))
                    .filter(|(authority, key)| !authority.is_empty() && !key.is_empty())
                    .ok_or_else(|| vortex_err!("missing Iceberg bucket or key"))?;
                normalize_segments(key, false)
            }
            None => normalize_segments(location, false),
        }
    }
}

fn normalize_segments(raw: &str, percent_decode: bool) -> VortexResult<String> {
    let trimmed = raw.trim_matches('/');
    if trimmed.is_empty() {
        vortex_bail!("empty Iceberg path");
    }
    let mut parts = Vec::new();
    for seg in trimmed.split('/') {
        if seg.is_empty() {
            vortex_bail!("empty segment in Iceberg path: {raw}");
        }
        let decoded = if percent_decode {
            let bytes = seg.as_bytes();
            let mut out = Vec::with_capacity(bytes.len());
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i] == b'%' {
                    let hex = seg
                        .get(i + 1..i + 3)
                        .filter(|s| s.len() == 2 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                        .and_then(|s| u8::from_str_radix(s, 16).ok())
                        .ok_or_else(|| {
                            vortex_err!("invalid percent escape in Iceberg path: {seg}")
                        })?;
                    out.push(hex);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            String::from_utf8(out).map_err(|e| vortex_err!("invalid UTF-8 in Iceberg path: {e}"))?
        } else {
            seg.to_owned()
        };
        if decoded.is_empty() || decoded == "." || decoded == ".." {
            vortex_bail!("invalid Iceberg path segment: {seg}");
        }
        parts.push(decoded);
    }
    Ok(parts.join("/"))
}

/// Appends Iceberg v3 nullable Int64 `_row_id` and `_last_updated_sequence_number` columns.
pub fn include_lineage(schema: &mut Schema) -> VortexResult<()> {
    for (id, name) in [
        (ROW_ID_FIELD_ID, "_row_id"),
        (LAST_UPDATED_SEQ_FIELD_ID, "_last_updated_sequence_number"),
    ] {
        if schema.fields.iter().any(|f| f.name == name || f.id == id) {
            vortex_bail!("reserved Iceberg lineage field {name}");
        }
        schema.fields.push(Field {
            id,
            name: name.into(),
            required: false,
            field_type: "long".into(),
            initial_default: None,
        });
    }
    Ok(())
}

/// Puffin deletion vector metadata attached to an [`OpenedIcebergFile`].
#[derive(Clone, Debug)]
pub struct OpenedPuffinDv {
    pub path: String,
    pub offset: u64,
    pub length: u32,
    pub object_size: Option<u64>,
    pub cardinality: Option<u64>,
}

/// One resolved data file in an [`OpenedIcebergSnapshot`].
#[derive(Clone, Debug)]
pub struct OpenedIcebergFile {
    pub path: String,
    pub file_size: u64,
    pub immutable_token: Option<String>,
    pub row_count: u64,
    pub format: Arc<dyn FileFormat>,
    pub schema_evolution: Option<Arc<SchemaEvolution>>,
    pub name_mapping: Option<Arc<NameMapping>>,
    pub bounds: FxHashMap<FieldOrdinal, ZoneStats>,
    pub deletion_vector: Option<OpenedPuffinDv>,
}

impl OpenedIcebergFile {
    /// Assembles a lazy [`IcebergDataFile`] bound to `data` (and `dv_object` if present).
    pub fn into_data_file(
        self,
        data: ObjectSpec,
        dv_object: Option<ObjectSpec>,
        dtype: &DType,
    ) -> VortexResult<IcebergDataFile> {
        let mut manifest = IcebergManifestEntry::new(self.row_count);
        for (column, stats) in self.bounds {
            manifest = manifest.with_column_bounds(column, stats);
        }
        let mut dv_cardinality = None;
        if let Some(dv) = self.deletion_vector {
            let object = dv_object
                .ok_or_else(|| vortex_err!("missing Iceberg deletion vector descriptor"))?;
            dv_cardinality = dv.cardinality;
            manifest = manifest.with_deletes(IcebergDeletes::PuffinDv(PuffinDvLocation {
                object,
                offset: dv.offset,
                length: dv.length,
            }));
        }
        let mut file = IcebergDataFile::new(data, manifest, dtype.clone(), self.format);
        if let Some(schema) = self.schema_evolution {
            file = file.with_schema_evolution(schema);
        }
        if let Some(mapping) = self.name_mapping {
            file = file.with_name_mapping(mapping);
        }
        if let Some(count) = dv_cardinality {
            file = file.with_dv_cardinality(count);
        }
        Ok(file)
    }
}

/// Output of [`IcebergSnapshotOpener::open`]: table schema and resolved manifest files.
#[derive(Debug)]
pub struct OpenedIcebergSnapshot {
    pub schema: SchemaRef,
    pub files: Vec<OpenedIcebergFile>,
}

/// Host-agnostic Iceberg v3 snapshot opener parameterized by async byte fetching
/// and format resolution.
#[derive(Clone, Debug)]
pub struct IcebergSnapshotOpener {
    session: VortexSession,
    concurrency: usize,
    lineage: bool,
}

impl IcebergSnapshotOpener {
    #[must_use]
    pub const fn new(session: VortexSession) -> Self {
        Self {
            session,
            concurrency: 16,
            lineage: false,
        }
    }

    #[must_use]
    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency.max(1);
        self
    }

    #[must_use]
    pub const fn with_lineage(mut self, lineage: bool) -> Self {
        self.lineage = lineage;
        self
    }

    /// Reads table metadata, manifest list, and manifests via `fetch`, resolving each
    /// distinct format via `resolve_format`. Data and Puffin files remain unopened.
    pub async fn open<Fetch, Fut, Resolve>(
        &self,
        metadata_path: &str,
        selector: SnapshotSelector<'_>,
        fetch: Fetch,
        resolve_format: Resolve,
    ) -> VortexResult<OpenedIcebergSnapshot>
    where
        Fetch: Fn(String) -> Fut,
        Fut: Future<Output = VortexResult<Bytes>>,
        Resolve: Fn(&str, &SchemaRef, &VortexSession) -> VortexResult<Arc<dyn FileFormat>>,
    {
        let table = TableMetadata::parse(&fetch(metadata_path.to_owned()).await?)?;
        if !table.has_current_snapshot()
            && matches!(
                selector,
                SnapshotSelector::Current | SnapshotSelector::Ref("main")
            )
        {
            let mut schema = table.current_schema()?.clone();
            if self.lineage {
                include_lineage(&mut schema)?;
            }
            return Ok(OpenedIcebergSnapshot {
                schema: schema.arrow_schema()?,
                files: Vec::new(),
            });
        }

        let mut selected = table.select(selector)?;
        if self.lineage {
            include_lineage(&mut selected.schema)?;
        }
        let locations = IcebergLocations::new(&selected.manifest_list)?;
        let list = fetch(locations.path(&selected.manifest_list)?).await?;
        let manifests = selected.manifests(&list)?;
        let decoded = stream::iter(manifests)
            .map(|manifest| {
                let path = locations.path(&manifest.manifest_path);
                let fetch = &fetch;
                async move { manifest.decode(&fetch(path?).await?) }
            })
            .buffered(self.concurrency.max(1))
            .try_collect()
            .await?;

        let resolved = ResolvedSnapshot::resolve(selected, decoded)?;
        let schema = resolved.snapshot.schema.arrow_schema()?;
        let evolution = Arc::new(resolved.snapshot.schema.evolution(&self.session)?);
        let mut formats: FxHashMap<String, Arc<dyn FileFormat>> = FxHashMap::default();
        let mut files = Vec::with_capacity(resolved.files.len());
        for file in resolved.files {
            let path = locations.path(&file.path)?;
            let format = match formats.get(&file.file_format) {
                Some(format) => Arc::clone(format),
                None => {
                    let format = resolve_format(&file.file_format, &schema, &self.session)?;
                    formats.insert(file.file_format.clone(), Arc::clone(&format));
                    format
                }
            };
            let mut bounds = file.column_bounds(&evolution);
            let mut file_schema = Arc::clone(&evolution);
            if !file.identity_partitions.is_empty() {
                file.apply_identity_partitions(
                    &resolved.snapshot.schema,
                    Arc::make_mut(&mut file_schema),
                    &self.session,
                )?;
            }
            if self.lineage {
                bounds.retain(|index, _| index.0 + 2 < evolution.fields().len());
                let per_file = Arc::make_mut(&mut file_schema);
                if let Some(first) = file.first_row_id {
                    per_file.set_file_default(
                        ROW_ID_FIELD_ID,
                        FileDefault::RowId(first.cast_unsigned()),
                    );
                    per_file.set_file_default(
                        LAST_UPDATED_SEQ_FIELD_ID,
                        FileDefault::Constant(file.sequence_number),
                    );
                } else {
                    per_file.set_file_null(ROW_ID_FIELD_ID);
                    per_file.set_file_null(LAST_UPDATED_SEQ_FIELD_ID);
                }
            }
            let deletion_vector = file
                .dv
                .map(|dv| {
                    Ok::<_, vortex_error::VortexError>(OpenedPuffinDv {
                        path: locations.path(&dv.path)?,
                        offset: dv.offset,
                        length: u32::try_from(dv.length)
                            .map_err(|_| vortex_err!("Iceberg deletion vector exceeds 4 GiB"))?,
                        object_size: Some(dv.file_size),
                        cardinality: Some(dv.row_count),
                    })
                })
                .transpose()?;
            files.push(OpenedIcebergFile {
                path,
                file_size: file.file_size,
                immutable_token: Some(format!("{}:{}", resolved.snapshot.table_uuid, file.path)),
                row_count: file.row_count,
                format,
                schema_evolution: Some(file_schema),
                name_mapping: resolved.snapshot.name_mapping.clone(),
                bounds,
                deletion_vector,
            });
        }
        Ok(OpenedIcebergSnapshot { schema, files })
    }
}

#[cfg(test)]
mod tests {
    use super::IcebergLocations;
    use vortex_error::VortexResult;

    #[test]
    fn locations_keep_literal_partition_escapes_and_accept_local_file_uris() -> VortexResult<()> {
        let bucket = IcebergLocations::new("s3://bucket/list.avro")?;
        assert_eq!(
            bucket.path("s3://bucket/p=a%2Fb/file.parquet")?,
            "p=a%2Fb/file.parquet"
        );
        assert!(bucket.path("s3://other/p=a%2Fb/file.parquet").is_err());
        assert_eq!(
            bucket.path("s3://bucket/東京/events 1/p=a%2Fb/part.parquet")?,
            "東京/events 1/p=a%2Fb/part.parquet"
        );
        assert!(bucket.path("s3://bucket/../file.parquet").is_err());
        let local = IcebergLocations::new("file:/tmp/list.avro")?;
        for uri in [
            "file:/tmp/p=a%2Fb/part.parquet",
            "file:///tmp/p=a%2Fb/part.parquet",
            "file:///tmp/p=a%252Fb/part.parquet",
        ] {
            assert_eq!(local.path(uri)?, "tmp/p=a%2Fb/part.parquet");
        }
        assert_eq!(local.path("file:///tmp/a%20b.avro")?, "tmp/a b.avro");
        assert!(bucket.path("s3://bucket/a//b.parquet").is_err());
        assert!(local.path("file:///tmp//b.parquet").is_err());
        assert!(local.path("file:///tmp/%+a.parquet").is_err());
        Ok(())
    }
}
