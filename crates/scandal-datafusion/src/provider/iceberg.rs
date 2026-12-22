//! Registering an Apache Iceberg table: its manifest entries become one [`IcebergTable`] node,
//! described by the manifests alone.

mod metadata;

use std::sync::Arc;

use datafusion::common::{DataFusionError, Result as DFResult};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::ObjectStore;

use crate::formats::ManifestFile;
use scandal::plan::{LazyNode, Plan};
use scandal_iceberg::IcebergTable;
use vortex_arrow::ArrowSessionExt;

use super::{
    ScandalObjectEntry, ScandalStorage, ScandalTable, ScandalTableConfig, ScandalTableProvider,
};
use crate::{IcebergPartitionEntry, ScandalFormat};
use scandal_datafusion_adapter::provider::{
    ScandalTableProvider as Provider, exposed_schema, join_format_names, resolve_entry_size,
};
use vortex_error::VortexError;

fn vortex_to_df_err(err: VortexError) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

// Resolve in place so a slow HEAD neither blocks later requests nor reorders the manifest.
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
    /// Opens an Apache Iceberg v3 snapshot from its manifest entries as one [`IcebergTable`].
    /// The caller must resolve Iceberg field IDs to table columns before registration. This
    /// adapter does not handle column renames or reuse of a name for a different field ID.
    ///
    /// Registration issues HEAD only for unpinned files to capture store validators and
    /// check any declared size. [`ScandalTableConfig::with_lazy_footer_concurrency`] limits
    /// these requests. Pinned files of unknown length discover it on the first footer read.
    /// Supplying the table schema avoids opening the first file's footer
    /// and is required for an empty table. Scans read deletion vectors only for kept files.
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
        let entries = entries
            .into_iter()
            .map(|entry| {
                let format =
                    ScandalFormat::from(entry.data_format).file_format(&session, &config)?;
                Ok(entry.with_format(ManifestFile {
                    format,
                    schema: None,
                    name_mapping: None,
                    dv_cardinality: None,
                }))
            })
            .collect::<DFResult<Vec<_>>>()?;
        Self::register_iceberg(store, entries, config).await
    }

    async fn register_iceberg(
        store: Arc<dyn ObjectStore>,
        entries: Vec<IcebergPartitionEntry<ManifestFile>>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let session = config.resolve_session();
        let storage = ScandalStorage::object_store(
            store,
            entries
                .iter()
                .map(|entry| entry.data_file.clone())
                .collect::<Vec<_>>(),
        )
        .with_sidecars(
            entries
                .iter()
                .filter_map(IcebergPartitionEntry::deletes_object)
                .collect(),
        )
        .map_err(vortex_to_df_err)?;

        let dtype = match &config.arrow_schema {
            Some(schema) => session
                .arrow()
                .from_arrow_schema(schema)
                .map_err(vortex_to_df_err)?,
            // The first data file says what the table holds.
            None => match entries.first() {
                Some(entry) => {
                    storage
                        .infer_dtype(entry.data_format.format.as_ref(), &config)
                        .await?
                }
                None => {
                    return Err(DataFusionError::Plan(
                        "an Iceberg table with no data files needs its schema".to_string(),
                    ));
                }
            },
        };
        let schema = exposed_schema(&config, &dtype)?;
        let has_deletion_vectors = entries.iter().any(|entry| entry.puffin_dv.is_some());
        let format_names =
            join_format_names(entries.iter().map(|entry| entry.data_format.format.name()));
        let files = {
            let mut sidecars = storage.sidecar_specs();
            entries
                .into_iter()
                .zip(storage.object_specs())
                .map(|(entry, object)| {
                    entry
                        .into_data_file(object, &mut sidecars, &dtype)
                        .map(Arc::new)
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
                // Absent from the store. This file must never enter the resolution queue.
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
