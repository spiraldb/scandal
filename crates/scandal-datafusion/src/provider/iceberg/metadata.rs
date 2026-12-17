//! Host-side snapshot discovery. Data files and deletion vectors remain unopened.
use std::sync::Arc;

use datafusion::common::{DataFusionError, Result};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use scandal::plan::FileDefault;
use scandal_iceberg::metadata::{Field, ResolvedSnapshot, Schema, SnapshotSelector, TableMetadata};
use url::{Position, Url};

use super::{ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider, vortex_to_df_err};
use crate::{IcebergDataFormat, IcebergPartitionEntry, IcebergPuffinLocation};

/// One supplied store serves one URI authority. Never silently combine buckets.
struct Locations(Option<String>);

impl Locations {
    fn new(list: &str) -> Result<Self> {
        Ok(Self(
            Self::url(list)?.map(|url| url[..Position::BeforePath].to_owned()),
        ))
    }

    fn url(location: &str) -> Result<Option<Url>> {
        if !location.contains("://") && !location.starts_with("file:/") {
            return Ok(None);
        }
        let url = Url::parse(location)
            .map_err(|e| DataFusionError::Plan(format!("invalid Iceberg location: {e}")))?;
        if url.query().is_some()
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(DataFusionError::Plan(
                "unsupported Iceberg URI components".into(),
            ));
        }
        Ok(Some(url))
    }

    fn path(&self, location: &str) -> Result<Path> {
        let url = Self::url(location)?;
        if url.as_ref().map(|u| &u[..Position::BeforePath]) != self.0.as_deref() {
            return Err(DataFusionError::Plan(
                "Iceberg locations must share one object store".into(),
            ));
        }
        match url {
            Some(url) if url.scheme() == "file" => Path::from_url_path(url.path()),
            // Iceberg partition escapes in object keys are literal bytes.
            Some(url) => Path::parse(url.path()),
            None => Path::parse(location),
        }
        .map_err(|e| DataFusionError::Plan(format!("invalid Iceberg path: {e}")))
    }
}

const ROW_ID: i32 = 2_147_483_540;
const LAST_UPDATED: i32 = 2_147_483_539;

fn include_lineage(schema: &mut Schema) -> Result<()> {
    for (id, name) in [
        (ROW_ID, "_row_id"),
        (LAST_UPDATED, "_last_updated_sequence_number"),
    ] {
        if schema.fields.iter().any(|f| f.name == name || f.id == id) {
            return Err(DataFusionError::Plan(format!(
                "reserved Iceberg lineage field {name}"
            )));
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

impl ScandalTableProvider {
    /// Pin a read-only Iceberg v3 snapshot from its metadata JSON object.
    ///
    /// Supply a store rooted at the bucket (or filesystem root for file URLs).
    /// All snapshot locations must use that store. Manifest reads are bounded by
    /// `lazy_footer_concurrency`. Data and Puffin objects remain lazy and must be
    /// immutable, as required by Iceberg. Parquet fields must have IDs.
    pub async fn try_from_iceberg_metadata(
        store: Arc<dyn ObjectStore>,
        metadata_path: impl Into<Path>,
        selector: SnapshotSelector<'_>,
        config: ScandalTableConfig,
    ) -> Result<Self> {
        Self::open_snapshot(store, metadata_path.into(), selector, config, false).await
    }

    /// As [Self::try_from_iceberg_metadata], with nullable Int64 `_row_id` and
    /// `_last_updated_sequence_number`. Stored lineage takes precedence over
    /// inherited file defaults. Older files without lineage have null defaults.
    pub async fn try_from_iceberg_metadata_with_lineage(
        store: Arc<dyn ObjectStore>,
        metadata_path: impl Into<Path>,
        selector: SnapshotSelector<'_>,
        config: ScandalTableConfig,
    ) -> Result<Self> {
        Self::open_snapshot(store, metadata_path.into(), selector, config, true).await
    }

    async fn open_snapshot(
        store: Arc<dyn ObjectStore>,
        metadata_path: Path,
        selector: SnapshotSelector<'_>,
        config: ScandalTableConfig,
        lineage: bool,
    ) -> Result<Self> {
        let bytes = store.get(&metadata_path).await?.bytes().await?;
        let table = TableMetadata::parse(&bytes).map_err(vortex_to_df_err)?;
        let (schema, entries, evolution) = if !table.has_current_snapshot()
            && matches!(
                selector,
                SnapshotSelector::Current | SnapshotSelector::Ref("main")
            ) {
            let mut schema = table.current_schema().map_err(vortex_to_df_err)?.clone();
            if lineage {
                include_lineage(&mut schema)?;
            }
            (
                schema.arrow_schema().map_err(vortex_to_df_err)?,
                Vec::new(),
                Vec::new(),
            )
        } else {
            let mut selected = table.select(selector).map_err(vortex_to_df_err)?;
            if lineage {
                include_lineage(&mut selected.schema)?;
            }
            let locations = Locations::new(&selected.manifest_list)?;
            let list = store
                .get(&locations.path(&selected.manifest_list)?)
                .await?
                .bytes()
                .await?;
            let manifests = selected.manifests(&list).map_err(vortex_to_df_err)?;
            let decoded = stream::iter(manifests)
                .map(|manifest| {
                    let store = &store;
                    let locations = &locations;
                    async move {
                        let bytes = store
                            .get(&locations.path(&manifest.manifest_path)?)
                            .await?
                            .bytes()
                            .await?;
                        manifest.decode(&bytes).map_err(vortex_to_df_err)
                    }
                })
                .buffered(config.lazy_footer_concurrency.max(1))
                .try_collect()
                .await?;
            let resolved =
                ResolvedSnapshot::resolve(selected, decoded).map_err(vortex_to_df_err)?;
            let schema = resolved
                .snapshot
                .schema
                .arrow_schema()
                .map_err(vortex_to_df_err)?;
            let evolution = resolved
                .snapshot
                .schema
                .evolution(&config.session())
                .map_err(vortex_to_df_err)?;
            let evolution = Arc::new(evolution);
            let mut schemas = Vec::with_capacity(resolved.files.len());
            let mut entries = Vec::with_capacity(resolved.files.len());
            for file in resolved.files {
                let object =
                    ScandalObjectEntry::with_size(locations.path(&file.path)?, file.file_size)
                        .with_immutable_token(format!(
                            "{}:{}",
                            resolved.snapshot.table_uuid, file.path
                        ));
                let mut entry =
                    IcebergPartitionEntry::new(IcebergDataFormat::Parquet, object, file.row_count);
                entry.bounds = file.column_bounds(&evolution);
                let mut schema = Arc::clone(&evolution);
                if lineage {
                    // Stored column metrics do not describe values filled from file defaults.
                    entry
                        .bounds
                        .retain(|index, _| index.0 + 2 < evolution.fields().len());
                    let per_file = Arc::make_mut(&mut schema);
                    if let Some(first) = file.first_row_id {
                        per_file
                            .set_file_default(ROW_ID, FileDefault::RowId(first.cast_unsigned()));
                        per_file.set_file_default(
                            LAST_UPDATED,
                            FileDefault::Constant(file.sequence_number),
                        );
                    } else {
                        per_file.set_file_null(ROW_ID);
                        per_file.set_file_null(LAST_UPDATED);
                    }
                }
                schemas.push(schema);
                if let Some(dv) = file.dv {
                    entry.puffin_dv = Some(IcebergPuffinLocation {
                        path: locations.path(&dv.path)?,
                        offset: dv.offset,
                        length: u32::try_from(dv.length).map_err(|_| {
                            DataFusionError::Plan("Iceberg deletion vector exceeds 4 GiB".into())
                        })?,
                        object_size: Some(dv.file_size),
                    });
                }
                entries.push(entry);
            }
            (schema, entries, schemas)
        };
        if config
            .arrow_schema
            .as_ref()
            .is_some_and(|expected| expected.fields() != schema.fields())
        {
            return Err(DataFusionError::Plan(
                "configured schema disagrees with Iceberg metadata".into(),
            ));
        }
        Self::register_iceberg(
            store,
            entries,
            config.with_arrow_schema(schema),
            Some(evolution),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::Locations;
    use datafusion::common::Result;

    #[test]
    fn locations_keep_literal_partition_escapes_and_accept_local_file_uris() -> Result<()> {
        let bucket = Locations::new("s3://bucket/list.avro")?;
        assert_eq!(
            bucket.path("s3://bucket/p=a%2Fb/file.parquet")?.as_ref(),
            "p=a%2Fb/file.parquet"
        );
        assert!(bucket.path("s3://other/p=a%2Fb/file.parquet").is_err());
        let local = Locations::new("file:/tmp/list.avro")?;
        assert_eq!(
            local.path("file:///tmp/a%20b.avro")?.as_ref(),
            "tmp/a b.avro"
        );
        Ok(())
    }
}
