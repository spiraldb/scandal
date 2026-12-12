//! Registering an Apache Iceberg table: its manifest entries become one [`IcebergTable`] node,
//! described by the manifests alone.

use std::sync::Arc;

use datafusion::common::{DataFusionError, Result as DFResult};
use futures::future::try_join_all;
use object_store::ObjectStore;
use rustc_hash::FxHashMap;
use scandal::format::FileFormat;
use scandal::plan::LazyNode;
use scandal_iceberg::IcebergTable;
use vortex_arrow::ArrowSessionExt;

use super::register::exposed_schema;
use super::table::{LiveRows, join_format_names};
use super::{
    ScandalStorage, ScandalTable, ScandalTableConfig, ScandalTableProvider,
    extract_file_int_bounds, registered_spec, resolve_entry_size, vortex_to_df_err,
};
use crate::IcebergPartitionEntry;

impl ScandalTableProvider {
    /// Opens an Apache Iceberg v3 table from its manifest entries as one [`IcebergTable`] node:
    /// files the manifest prunes are never read, and deletion vectors are read only by scans
    /// that keep their file. With the table's schema in `config`, registration reads no file
    /// (and the table may have none); without it, it reads the first data file's footer for the
    /// schema.
    pub async fn try_from_iceberg_partitions(
        store: Arc<dyn ObjectStore>,
        entries: impl IntoIterator<Item = IcebergPartitionEntry>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let entries = try_join_all(entries.into_iter().map(|mut entry| {
            let store = Arc::clone(&store);
            async move {
                entry.data_file = resolve_entry_size(&store, entry.data_file).await?;
                Ok::<_, DataFusionError>(entry)
            }
        }))
        .await?;
        let session = config.session();
        let formats = entries
            .iter()
            .map(|entry| entry.format(&session, &config))
            .collect::<DFResult<Vec<Arc<dyn FileFormat>>>>()?;
        let (storage, namespace) = ScandalStorage::object_store(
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
        );
        let storage = storage.bind(config.runtime.as_ref());

        let _rt_guard = config.runtime.as_ref().map(|rt| rt.acquire_io_guard());
        let io = storage.io(&config, config.effective_coalesce(&storage));
        let dtype = match &config.arrow_schema {
            Some(schema) => session
                .arrow()
                .from_arrow_schema(schema)
                .map_err(vortex_to_df_err)?,
            // The first data file says what the table holds.
            None => match formats.first().zip(io.objects.first()) {
                Some((format, &object)) => io.open(format.as_ref(), object).await?.dtype().clone(),
                None => {
                    return Err(DataFusionError::Plan(
                        "an Iceberg table with no data files needs its schema".to_string(),
                    ));
                }
            },
        };
        let schema = exposed_schema(&config, &dtype)?;
        let has_deletion_vectors = entries.iter().any(|entry| entry.puffin_dv.is_some());
        let format_names = join_format_names(formats.iter().map(|format| format.name()));
        let files = entries
            .into_iter()
            .zip(formats)
            .zip(io.objects.iter())
            .map(|((entry, format), &object)| {
                Ok(Arc::new(entry.into_data_file(
                    registered_spec(io.scheduler(), object)?,
                    &namespace,
                    format,
                    &dtype,
                )))
            })
            .collect::<DFResult<Vec<_>>>()?;
        let node: Arc<dyn LazyNode> = Arc::new(IcebergTable::new(dtype, files));

        let live = node.live_row_count();
        let file_int_bounds = if config.cache_metadata {
            extract_file_int_bounds(schema.as_ref(), std::slice::from_ref(&node))
        } else {
            Arc::new(FxHashMap::default())
        };
        let table = ScandalTable::from_node(Arc::clone(&node))
            .with_formats(format_names)
            .with_deletes(
                config.has_deletes || has_deletion_vectors || live != Some(node.row_count()),
            );
        Ok(Self {
            table,
            total_bytes: storage.total_bytes(),
            storage,
            schema,
            total_rows: live.unwrap_or_else(|| node.row_count()),
            rows_exact: live.is_some(),
            lazy_files: false,
            file_int_bounds,
            vortex_session: session,
            config,
        })
    }
}
