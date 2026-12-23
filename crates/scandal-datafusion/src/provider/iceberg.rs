//! DataFusion registration glue for Apache Iceberg v3 tables backed by [`scandal_iceberg`].

use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::common::{DataFusionError, Result as DFResult};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use scandal::format::FileFormat;
use scandal::plan::{LazyNode, Plan};
use scandal_datafusion_adapter::provider::{
    ScandalTableProvider as Provider, exposed_schema, join_format_names, resolve_entry_size,
};
use scandal_iceberg::metadata::SnapshotSelector;
use scandal_iceberg::{IcebergSnapshotOpener, IcebergTable, OpenedIcebergFile, OpenedPuffinDv};
use scandal_parquet::ParquetFormat;
use scandal_vortex::VortexFormat;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexError, vortex_err};
use vortex_session::VortexSession;

use super::{
    ScandalObjectEntry, ScandalStorage, ScandalTable, ScandalTableConfig, ScandalTableProvider,
};
use crate::{IcebergPartitionEntry, ScandalFormat};

fn vortex_to_df_err(err: VortexError) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

fn builtin_format(
    name: &str,
    schema: &SchemaRef,
    session: &VortexSession,
) -> DFResult<Arc<dyn FileFormat>> {
    if name.eq_ignore_ascii_case("parquet") {
        Ok(Arc::new(
            ParquetFormat::new(session.clone()).with_nested_field_ids(Arc::clone(schema)),
        ))
    } else if name.eq_ignore_ascii_case("vortex") {
        Ok(Arc::new(VortexFormat::new(session.clone())))
    } else {
        Err(DataFusionError::Plan(format!(
            "unsupported Iceberg data file format {name}"
        )))
    }
}

fn parse_obj_path(path: &str) -> DFResult<Path> {
    Path::parse(path).map_err(|e| DataFusionError::Plan(format!("invalid Iceberg path: {e}")))
}

fn dv_entry(dv: &OpenedPuffinDv) -> DFResult<ScandalObjectEntry> {
    let path = parse_obj_path(&dv.path)?;
    Ok(match dv.object_size {
        Some(size) => ScandalObjectEntry::with_size(path, size),
        None => ScandalObjectEntry::new(path),
    })
}

async fn pin_data_files<F>(
    entries: &mut [IcebergPartitionEntry],
    concurrency: usize,
    resolve: impl Fn(ScandalObjectEntry) -> F,
) -> DFResult<()>
where
    F: Future<Output = DFResult<ScandalObjectEntry>>,
{
    let pending = entries
        .iter_mut()
        .map(|entry| &mut entry.data_file)
        .filter(|file| !file.revision().is_pinned());
    stream::iter(pending)
        .map(Ok)
        .try_for_each_concurrent(concurrency.max(1), |file| {
            let resolved = resolve(file.clone());
            async move {
                *file = resolved.await?;
                Ok(())
            }
        })
        .await
}

impl ScandalTableProvider {
    /// Pin a read-only Iceberg v3 snapshot from its metadata JSON object using bundled readers.
    pub async fn try_from_iceberg_metadata(
        store: Arc<dyn ObjectStore>,
        metadata_path: impl Into<Path>,
        selector: SnapshotSelector<'_>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        Self::open_iceberg_snapshot(
            store,
            metadata_path.into(),
            selector,
            config,
            false,
            builtin_format,
        )
        .await
    }

    /// As [`Self::try_from_iceberg_metadata`], exposing nullable Int64 `_row_id` and
    /// `_last_updated_sequence_number`.
    pub async fn try_from_iceberg_metadata_with_lineage(
        store: Arc<dyn ObjectStore>,
        metadata_path: impl Into<Path>,
        selector: SnapshotSelector<'_>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        Self::open_iceberg_snapshot(
            store,
            metadata_path.into(),
            selector,
            config,
            true,
            builtin_format,
        )
        .await
    }

    /// As [`Self::try_from_iceberg_metadata`], resolving each manifest format via `resolve`.
    pub async fn try_from_iceberg_metadata_with_formats(
        store: Arc<dyn ObjectStore>,
        metadata_path: impl Into<Path>,
        selector: SnapshotSelector<'_>,
        config: ScandalTableConfig,
        resolve: impl Fn(&str, &SchemaRef, &VortexSession) -> DFResult<Arc<dyn FileFormat>>,
    ) -> DFResult<Self> {
        Self::open_iceberg_snapshot(
            store,
            metadata_path.into(),
            selector,
            config,
            false,
            resolve,
        )
        .await
    }

    async fn open_iceberg_snapshot(
        store: Arc<dyn ObjectStore>,
        metadata_path: Path,
        selector: SnapshotSelector<'_>,
        config: ScandalTableConfig,
        lineage: bool,
        resolve: impl Fn(&str, &SchemaRef, &VortexSession) -> DFResult<Arc<dyn FileFormat>>,
    ) -> DFResult<Self> {
        let opener = IcebergSnapshotOpener::new(config.resolve_session())
            .with_concurrency(config.lazy_footer_concurrency)
            .with_lineage(lineage);
        let opened = opener
            .open(
                metadata_path.as_ref(),
                selector,
                |path| {
                    let store = Arc::clone(&store);
                    async move {
                        let obj = Path::parse(&path)
                            .map_err(|e| vortex_err!("invalid Iceberg path: {e}"))?;
                        store
                            .get(&obj)
                            .await
                            .map_err(|e| vortex_err!("{e}"))?
                            .bytes()
                            .await
                            .map_err(|e| vortex_err!("{e}"))
                    }
                },
                |name, schema, session| {
                    resolve(name, schema, session).map_err(|e| vortex_err!("{e}"))
                },
            )
            .await
            .map_err(vortex_to_df_err)?;

        if config
            .arrow_schema
            .as_ref()
            .is_some_and(|e| e.fields() != opened.schema.fields())
        {
            return Err(DataFusionError::Plan(
                "configured schema disagrees with Iceberg metadata".into(),
            ));
        }
        let files = opened
            .files
            .into_iter()
            .map(|file| {
                let mut object =
                    ScandalObjectEntry::with_size(parse_obj_path(&file.path)?, file.file_size);
                if let Some(token) = &file.immutable_token {
                    object = object.with_immutable_token(token.clone());
                }
                Ok((object, file))
            })
            .collect::<DFResult<Vec<_>>>()?;
        Self::register_iceberg(store, files, config.with_arrow_schema(opened.schema)).await
    }

    /// Opens an Apache Iceberg v3 snapshot from manifest entries as one [`IcebergTable`].
    pub async fn try_from_iceberg_partitions(
        store: Arc<dyn ObjectStore>,
        entries: impl IntoIterator<Item = IcebergPartitionEntry>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let mut entries = entries.into_iter().collect::<Vec<_>>();
        pin_data_files(&mut entries, config.lazy_footer_concurrency, |file| {
            resolve_entry_size(&store, file)
        })
        .await?;
        let session = config.resolve_session();
        let files = entries
            .into_iter()
            .map(|entry| {
                let format =
                    ScandalFormat::from(entry.data_format).file_format(&session, &config)?;
                Ok(entry.into_opened(format))
            })
            .collect::<DFResult<Vec<_>>>()?;
        Self::register_iceberg(store, files, config).await
    }

    async fn register_iceberg(
        store: Arc<dyn ObjectStore>,
        entries: Vec<(ScandalObjectEntry, OpenedIcebergFile)>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let session = config.resolve_session();
        let data_entries: Vec<_> = entries.iter().map(|(object, _)| object.clone()).collect();
        let dv_entries = entries
            .iter()
            .filter_map(|(_, file)| file.deletion_vector.as_ref())
            .map(dv_entry)
            .collect::<DFResult<Vec<_>>>()?;
        let has_deletion_vectors = !dv_entries.is_empty();
        let storage = ScandalStorage::object_store(store, data_entries)
            .with_sidecars(dv_entries.into())
            .map_err(vortex_to_df_err)?;

        let dtype = match &config.arrow_schema {
            Some(schema) => session
                .arrow()
                .from_arrow_schema(schema)
                .map_err(vortex_to_df_err)?,
            None => match entries.first() {
                Some((_, file)) => storage.infer_dtype(file.format.as_ref(), &config).await?,
                None => {
                    return Err(DataFusionError::Plan(
                        "an Iceberg table with no data files needs its schema".into(),
                    ));
                }
            },
        };
        let schema = exposed_schema(&config, &dtype)?;
        let format_names = join_format_names(entries.iter().map(|(_, file)| file.format.name()));
        let files = {
            let mut sidecars = storage.sidecar_specs();
            entries
                .into_iter()
                .zip(storage.object_specs())
                .map(|((_, file), object)| {
                    let dv = file
                        .deletion_vector
                        .is_some()
                        .then(|| sidecars.next())
                        .flatten();
                    file.into_data_file(object, dv, &dtype)
                        .map(Arc::new)
                        .map_err(vortex_to_df_err)
                })
                .collect::<DFResult<Vec<_>>>()?
        };
        let node: Arc<dyn LazyNode> =
            Arc::new(IcebergTable::try_new(dtype, files).map_err(vortex_to_df_err)?);
        let mut table =
            ScandalTable::from_metadata(Arc::new(Plan::Lazy(node)))?.with_formats(format_names);
        if config.has_deletes || has_deletion_vectors {
            table = table.with_deletes(true);
        }
        Provider::try_from_root(table, storage, schema, config.into()).map(Self)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt};

    use super::{pin_data_files, resolve_entry_size};
    use crate::{IcebergDataFormat, IcebergPartitionEntry, ScandalObjectEntry};

    #[tokio::test]
    async fn manifest_heads_are_bounded_and_preserve_snapshot_order()
    -> Result<(), Box<dyn std::error::Error>> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut entries = Vec::new();
        let mut expected = Vec::new();
        for path in ["first", "pinned", "second", "third", "fourth"] {
            let file = ScandalObjectEntry::with_size(path, 4);
            let file = if path == "pinned" {
                let pinned = file.with_immutable_token("snapshot");
                expected.push(pinned.clone());
                pinned
            } else {
                store.put(file.path(), "data".into()).await?;
                expected.push(ScandalObjectEntry::from(store.head(file.path()).await?));
                file
            };
            entries.push(IcebergPartitionEntry::new(
                IcebergDataFormat::Parquet,
                file,
                1,
            ));
        }

        let active = Cell::new(0);
        let peak = Cell::new(0);
        pin_data_files(&mut entries, 2, |file| async {
            assert!(!file.revision().is_pinned());
            active.set(active.get() + 1);
            peak.set(peak.get().max(active.get()));
            tokio::task::yield_now().await;
            if file.path().as_ref() == "first" {
                tokio::task::yield_now().await;
            }
            let result = resolve_entry_size(&store, file).await;
            active.set(active.get() - 1);
            result
        })
        .await?;
        assert_eq!(peak.get(), 2);
        for (entry, expected) in entries.iter().zip(expected) {
            assert_eq!(entry.data_file, expected);
        }

        entries[0].data_file = ScandalObjectEntry::with_size("first", 3);
        let Err(error) =
            pin_data_files(&mut entries, 2, |file| resolve_entry_size(&store, file)).await
        else {
            return Err("accepted stale manifest size".into());
        };
        assert!(error.to_string().contains("object size changed for first"));
        Ok(())
    }
}
