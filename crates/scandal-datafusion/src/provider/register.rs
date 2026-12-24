//! Registering a table: opening each file through its own format, once, to learn the table's
//! schema, rows and deletes.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::common::{DFSchema, DataFusionError, Result as DFResult};
use futures::{StreamExt, TryStreamExt, stream};
use rustc_hash::FxHashMap;
use scandal::format::{Directory, FileFormat};
use scandal::io::ObjectSpec;
use scandal::operator::scan::Cardinality;
use scandal::plan::{IoContext, LazyNode};

use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBuffer;

use super::table::join_format_names;
use super::{
    ScandalObjectEntry, ScandalStorage, ScandalTable, ScandalTableConfig, ScandalTableProvider,
    TableIo, extract_column_facts, normalize_exposed_schema, vortex_to_df_err,
};

/// A file as the provider registers it: an object, its format, and what it needs besides.
pub struct PartitionFile {
    /// The file's object.
    pub object: ScandalObjectEntry,
    /// Opens and plans the file.
    pub format: Arc<dyn FileFormat>,
    /// The caller says the file deletes rows.
    pub has_deletes: bool,
}

impl PartitionFile {
    /// `object`, read through `format` alone.
    pub fn new(object: ScandalObjectEntry, format: Arc<dyn FileFormat>) -> Self {
        Self {
            object,
            format,
            has_deletes: false,
        }
    }
}

/// A file about to be registered: its format, and what else the table knows of it.
#[derive(Clone)]
pub(crate) struct PendingFile {
    /// Opens and plans the file.
    pub(crate) format: Arc<dyn FileFormat>,
    /// The caller says the file deletes rows.
    pub(crate) has_deletes: bool,
}

impl PendingFile {
    pub(crate) fn new(format: Arc<dyn FileFormat>) -> Self {
        Self {
            format,
            has_deletes: false,
        }
    }
}

impl TableIo {
    /// Opens `object` through `format`.
    pub(super) async fn open(
        &self,
        format: &dyn FileFormat,
        spec: ObjectSpec,
    ) -> DFResult<Arc<dyn LazyNode>> {
        self.open_with_tail(format, spec, None).await
    }

    pub(super) async fn open_with_tail(
        &self,
        format: &dyn FileFormat,
        spec: ObjectSpec,
        tail: Option<ByteBuffer>,
    ) -> DFResult<Arc<dyn LazyNode>> {
        let scope = self.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let id = io.bind_object(&spec).map_err(vortex_to_df_err)?;
        if let Some(bytes) = tail {
            io.set_opening_tail(id, bytes).map_err(vortex_to_df_err)?;
        }
        self.pump
            .drive_open(format.open(&spec, &mut io))
            .await
            .map(|opened| opened.into_node())
            .map_err(vortex_to_df_err)
    }
}

impl ScandalTableProvider {
    /// Registers `files`, one per object of `storage`: opens each file, and keeps what it opened
    /// when the config caches metadata.
    pub(super) async fn register(
        storage: ScandalStorage,
        files: Vec<PendingFile>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let session = config.resolve_session();
        let config = config.with_vortex_session(session.clone());
        let _rt_guard = config.runtime.as_ref().map(|rt| rt.acquire_io_guard());
        let storage = storage.bind(config.runtime.as_ref());
        let io = storage.io(&config, config.effective_coalesce(&storage));
        if storage.num_files() != files.len() {
            return Err(DataFusionError::Internal(format!(
                "{} files registered over {} objects",
                files.len(),
                storage.num_files()
            )));
        }
        // Resolve and immediately consume each tail in the same bounded
        // future. Waiting for every suffix before any open can exhaust credit.
        let results = stream::iter(files.iter().enumerate())
            .map(|(ordinal, file)| io.open_entry(ordinal, file.format.as_ref()))
            .buffered(config.lazy_footer_concurrency.max(1))
            .try_collect::<Vec<_>>()
            .await?;
        let (entries, opened): (Vec<_>, Vec<_>) = results.into_iter().unzip();
        let storage = storage.finish_registration(io, entries);

        let dtype = match &config.arrow_schema {
            Some(schema) => session
                .arrow()
                .from_arrow_schema(schema)
                .map_err(vortex_to_df_err)?,
            None => opened.first().map_or_else(
                || DType::Struct(StructFields::empty(), Nullability::NonNullable),
                |file| file.dtype().clone(),
            ),
        };
        let schema = exposed_schema(&config, &dtype)?;

        let mut cardinality = Cardinality::Exact(0);
        let mut may_have_deletes = config.has_deletes;
        let mut kept = Vec::with_capacity(files.len());
        let formats = join_format_names(files.iter().map(|file| file.format.name()));
        let mut directory = Directory::resolving(dtype);
        for ((file, metadata), object) in files.into_iter().zip(opened).zip(storage.object_specs())
        {
            // Validate even when the next scan will reopen this file. A host may
            // answer COUNT from registration statistics without starting a scan.
            let metadata = directory.resolve_file(metadata).map_err(vortex_to_df_err)?;
            let live = Cardinality::of_node(metadata.as_ref());
            cardinality = cardinality.concat(live);
            may_have_deletes |= file.has_deletes || live.may_have_deletes(metadata.row_domain());
            // Metadata with scheduler-local IDs cannot survive registration.
            // Reopen just that descriptor in the consuming execution.
            if config.cache_metadata {
                kept.push(Arc::clone(&metadata));
            }
            directory = if config.cache_metadata && metadata.is_reusable_metadata() {
                directory.opened(metadata)
            } else {
                directory.unopened(object, file.format)
            };
        }
        let column_facts = if config.cache_metadata {
            extract_column_facts(schema.as_ref(), &kept)
        } else {
            Arc::new(FxHashMap::default())
        };
        let table =
            ScandalTable::from_snapshot(directory.into_snapshot().map_err(vortex_to_df_err)?)
                .with_formats(formats)
                .with_deletes(may_have_deletes);
        let total_bytes = storage.total_bytes();

        let df_schema = DFSchema::try_from(Arc::clone(&schema)).ok().map(Arc::new);
        Ok(Self {
            table,
            storage,
            schema,
            df_schema,
            cardinality,
            total_bytes,
            lazy_files: false,
            column_facts,
            config,
            vortex_session: session,
        })
    }
}

/// The schema a table of type `dtype` exposes: the config's, or `dtype`'s normalized.
pub fn exposed_schema(config: &ScandalTableConfig, dtype: &DType) -> DFResult<SchemaRef> {
    Ok(match &config.arrow_schema {
        Some(schema) => Arc::clone(schema),
        None => normalize_exposed_schema(&Arc::new(
            config
                .resolve_session()
                .arrow()
                .to_arrow_schema(dtype)
                .map_err(vortex_to_df_err)?,
        )),
    })
}
