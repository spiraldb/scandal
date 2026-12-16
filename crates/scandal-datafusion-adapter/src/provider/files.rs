//! Build one cooperative scan from host-supplied objects or paths.
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::common::{DataFusionError, Result as DFResult};
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use rustc_hash::FxHashMap;
use scandal::format::{DirectorySnapshot, FileFormat, FileSchemaPolicy};
use scandal::operator::scan::Cardinality;
use scandal_tokio::runtime::LocalFileSnapshot;
use vortex_arrow::ArrowSessionExt;

use super::builder::normalize_exposed_schema;
use super::register::PendingFile;
use super::{
    PartitionFile, ScandalObjectEntry, ScandalStorage, ScandalTable, ScandalTableConfig,
    ScandalTableProvider, vortex_to_df_err,
};

impl ScandalTableProvider {
    /// Registers 1,000+ small files on `store` with **zero eager footer GETs** (and zero `HEAD`
    /// calls), deferring every file's open to [`Plan::Lazy`](scandal::plan::Plan::Lazy) with
    /// bounded concurrency inside [`crate::ScandalExec`].
    pub fn try_from_lazy_files(
        format: Arc<dyn FileFormat>,
        schema: SchemaRef,
        store: Arc<dyn ObjectStore>,
        objects: impl IntoIterator<Item = impl Into<ScandalObjectEntry>>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let entries: Vec<ScandalObjectEntry> = objects.into_iter().map(Into::into).collect();
        if entries.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider::try_from_lazy_files requires at least one entry".to_string(),
            ));
        }
        let total_bytes: u64 = entries.iter().filter_map(ScandalObjectEntry::size).sum();
        let storage = ScandalStorage::object_store(store, entries);
        Self::lazy(format, schema, storage, total_bytes, config)
    }

    /// Registers local files with **zero footer reads** at registration time, deferring every
    /// file's open to [`Plan::Lazy`](scandal::plan::Plan::Lazy) inside [`crate::ScandalExec`].
    pub fn try_from_lazy_local_paths(
        format: Arc<dyn FileFormat>,
        schema: SchemaRef,
        paths: impl IntoIterator<Item = (PathBuf, u64)>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let mut files = Vec::new();
        let mut total_bytes = 0_u64;
        for (path, len) in paths {
            let file = LocalFileSnapshot::open(&path).map_err(DataFusionError::IoError)?;
            if file.byte_len() != len {
                return Err(DataFusionError::Plan(format!(
                    "file size changed for {} (expected {len}, opened {})",
                    path.display(),
                    file.byte_len()
                )));
            }
            total_bytes = total_bytes.saturating_add(len);
            files.push(file);
        }
        if files.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider::try_from_lazy_local_paths requires at least one file"
                    .to_string(),
            ));
        }
        let storage = ScandalStorage::local_files(files);
        Self::lazy(format, schema, storage, total_bytes, config)
    }

    fn lazy(
        format: Arc<dyn FileFormat>,
        schema: SchemaRef,
        storage: ScandalStorage,
        total_bytes: u64,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let session = config.session();

        let dtype = session
            .arrow()
            .from_arrow_schema(config.arrow_schema.as_ref().unwrap_or(&schema))
            .map_err(vortex_to_df_err)?;
        let policy = if config.exact_lazy_schema {
            FileSchemaPolicy::Exact
        } else {
            FileSchemaPolicy::Resolve
        };
        let snapshot =
            DirectorySnapshot::from_catalog(dtype, storage.catalog(Arc::clone(&format)), policy);
        let table = ScandalTable::from_snapshot(snapshot)
            .with_formats(format.name())
            .with_deletes(config.has_deletes);
        let table = if config.partition_cols.is_empty() {
            table
        } else if let scandal::plan::Plan::Lazy(node) = table.plan().as_ref() {
            let part_vals =
                super::hive::parse_hive_partition_values("", &config.partition_cols)?;
            let wrapped = Arc::new(super::hive::HivePartitionedNode::new(
                Arc::clone(node),
                part_vals,
            ));
            ScandalTable::from_node(wrapped)
                .with_formats(format.name())
                .with_deletes(config.has_deletes)
        } else {
            table
        };
        let base_schema = config
            .arrow_schema
            .as_ref()
            .map_or_else(|| normalize_exposed_schema(&schema), Arc::clone);
        let final_schema =
            super::hive::extend_schema_with_partitions(&base_schema, &config.partition_cols);
        Ok(Self {
            table,
            storage: storage.bind(config.runtime.as_ref()),
            schema: final_schema,
            cardinality: Cardinality::Estimate(0),
            total_bytes,
            lazy_files: true,
            column_facts: Arc::new(FxHashMap::default()),
            config,
            vortex_session: session,
        })
    }

    /// Opens a single local file via `LocalFileDriver` (`pread` fast path), reading its metadata
    /// to resolve exact `SchemaRef`, `total_rows`, and `total_bytes`.
    pub async fn try_from_local_path(
        format: Arc<dyn FileFormat>,
        path: impl AsRef<Path>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        Self::try_from_local_paths(format, [path.as_ref().to_path_buf()], config).await
    }

    /// Opens one or more local files via `LocalFileDriver` (`pread` fast path).
    pub async fn try_from_local_paths(
        format: Arc<dyn FileFormat>,
        paths: impl IntoIterator<Item = PathBuf>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let mut files = Vec::new();
        for p in paths {
            files.push(LocalFileSnapshot::open(&p).map_err(DataFusionError::IoError)?);
        }
        if files.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider requires at least one file".to_string(),
            ));
        }
        let pending = vec![PendingFile::new(format); files.len()];
        let storage = ScandalStorage::local_files(files);
        Self::register(storage, pending, config).await
    }

    /// Opens every file in `dir` with the format's extension (sorted lexicographically) via
    /// `LocalFileDriver`.
    pub async fn try_from_local_dir(
        format: Arc<dyn FileFormat>,
        dir: impl AsRef<Path>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let ext = format.extension();
        let mut paths = Vec::new();
        for entry in std::fs::read_dir(dir.as_ref()).map_err(DataFusionError::IoError)? {
            let entry = entry.map_err(DataFusionError::IoError)?;
            let path = entry.path();
            if path.is_file()
                && (ext.is_empty()
                    || path
                        .extension()
                        .and_then(|s| s.to_str())
                        .is_some_and(|e| e.eq_ignore_ascii_case(ext)))
            {
                paths.push(path);
            }
        }
        paths.sort();
        Self::try_from_local_paths(format, paths, config).await
    }

    /// Open each object through the shared pump. Readers that opt into
    /// [`FileFormat::footer_layout`] can discover a missing size or revision
    /// from the footer GET. Other readers resolve missing metadata with HEAD.
    pub async fn try_from_object_store(
        format: Arc<dyn FileFormat>,
        store: Arc<dyn ObjectStore>,
        objects: impl IntoIterator<Item = impl Into<ScandalObjectEntry>>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let files = objects
            .into_iter()
            .map(|object| PartitionFile::new(object.into(), Arc::clone(&format)))
            .collect();
        Self::try_from_partition_files(store, files, config).await
    }

    /// Lists the objects under `prefix` on `store` with the format's extension and opens them.
    pub async fn try_from_object_store_prefix(
        format: Arc<dyn FileFormat>,
        store: Arc<dyn ObjectStore>,
        prefix: Option<&ObjectPath>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let ext = format!(".{}", format.extension());
        let mut list_stream = store.list(prefix);
        let mut entries = Vec::new();
        while let Some(item) = list_stream.next().await {
            let meta = item.map_err(|e| DataFusionError::External(Box::new(e)))?;
            if ext == "." || meta.location.as_ref().ends_with(&ext) {
                entries.push(ScandalObjectEntry::from_object_meta(&meta));
            }
        }
        entries.sort_by(|a, b| a.path().cmp(b.path()));
        Self::try_from_object_store(format, store, entries, config).await
    }

    /// Resolve each data object under its own configured reader. Metadata is
    /// retained on the resulting snapshot, never indexed by a format name.
    pub async fn try_from_partition_files(
        store: Arc<dyn ObjectStore>,
        files: Vec<PartitionFile>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        if files.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider requires at least one ObjectStore entry".to_string(),
            ));
        }
        let mut objects = Vec::with_capacity(files.len());
        let mut pending = Vec::with_capacity(files.len());
        for file in files {
            objects.push(file.object);
            pending.push(PendingFile {
                format: file.format,
                has_deletes: file.has_deletes,
            });
        }
        let storage = ScandalStorage::object_store(store, objects);
        Self::register(storage, pending, config).await
    }
}
