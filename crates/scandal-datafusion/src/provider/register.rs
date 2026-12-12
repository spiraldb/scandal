//! Registering a table: opening each file through its own format, once, to learn the table's
//! schema, rows and deletes.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::common::{DataFusionError, Result as DFResult};
use futures::future::try_join_all;
use rustc_hash::FxHashMap;
use scandal::format::{Directory, FileFormat, FileOpenOptions};
use scandal::io::{IoScheduler, ObjectId};
use scandal::plan::IoCx;
use scandal::plan::LazyNode;
use scandal_tokio::SharedIoPump;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_arrow::ArrowSessionExt;

use super::table::{LiveRows, join_format_names};
use super::{
    ScandalStorage, ScandalTable, ScandalTableConfig, ScandalTableProvider, drive_with_pump,
    extract_file_int_bounds, normalize_exposed_schema, register_storage_objects,
    register_storage_objects_with_runtime, registered_spec, vortex_to_df_err,
};
use crate::formats::DescribeFile;

/// A file about to be registered: its format, and what else the table knows of it.
#[derive(Clone)]
pub(crate) struct PendingFile {
    /// Opens and plans the file.
    pub(crate) format: Arc<dyn FileFormat>,
    /// Describes the file from table metadata, so registration never opens it.
    pub(crate) describe: Option<DescribeFile>,
    /// The caller says the file deletes rows.
    pub(crate) has_deletes: bool,
}

impl PendingFile {
    pub(crate) fn new(format: Arc<dyn FileFormat>) -> Self {
        Self {
            format,
            describe: None,
            has_deletes: false,
        }
    }
}

/// One query's worth of I/O over a table's objects.
struct RegistrationIo {
    scheduler: Arc<IoScheduler>,
    pump: Arc<SharedIoPump>,
    objects: Vec<ObjectId>,
}

impl RegistrationIo {
    fn new(storage: &ScandalStorage, config: &ScandalTableConfig) -> DFResult<Self> {
        let coalesce = config.effective_coalesce(storage);
        if let Some(rt) = &config.runtime {
            let specs = register_storage_objects_with_runtime(storage, rt, coalesce)
                .map_err(vortex_to_df_err)?;
            return Ok(Self {
                scheduler: Arc::clone(rt.scheduler()),
                pump: Arc::clone(rt.pump()),
                objects: specs.into_iter().map(|(id, ..)| id).collect(),
            });
        }
        let scheduler = Arc::new(IoScheduler::new(
            config.io_limits.unwrap_or_default(),
            config.build_budget(),
        ));
        let (driver, specs) =
            register_storage_objects(storage, &scheduler, coalesce).map_err(vortex_to_df_err)?;
        Ok(Self {
            pump: SharedIoPump::new(Arc::clone(&scheduler), driver),
            scheduler,
            objects: specs.into_iter().map(|(id, ..)| id).collect(),
        })
    }

    /// Opens `object` through `format`.
    async fn open(
        &self,
        format: &dyn FileFormat,
        object: ObjectId,
        options: FileOpenOptions,
    ) -> DFResult<Arc<dyn LazyNode>> {
        let scope = self.scheduler.scope();
        let mut session = self.scheduler.session(&scope);
        let mut io = IoCx::new(&self.scheduler, &mut session, Some(&scope));
        let spec = registered_spec(&self.scheduler, object)?;
        drive_with_pump(format.open_with(&spec, options, &mut io), &self.pump)
            .await
            .map_err(vortex_to_df_err)
    }
}

impl ScandalTableProvider {
    /// Registers `files`, one per object of `storage`: opens each file that table metadata does
    /// not describe, and keeps what it opened when the config caches metadata.
    pub(super) async fn register(
        storage: ScandalStorage,
        files: Vec<PendingFile>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let session = config.session();
        let _rt_guard = config.runtime.as_ref().map(|rt| rt.acquire_io_guard());
        let io = RegistrationIo::new(&storage, &config)?;
        if io.objects.len() != files.len() {
            return Err(DataFusionError::Internal(format!(
                "{} files registered over {} objects",
                files.len(),
                io.objects.len()
            )));
        }
        let options = if config.cache_metadata {
            FileOpenOptions::all_finest_zones()
        } else {
            FileOpenOptions::default()
        };
        let opened = try_join_all(files.iter().zip(&io.objects).map(|(file, &object)| {
            let io = &io;
            let options = options.clone();
            async move {
                match file.describe {
                    Some(_) => Ok(None),
                    None => io
                        .open(file.format.as_ref(), object, options)
                        .await
                        .map(Some),
                }
            }
        }))
        .await?;

        let dtype = match &config.arrow_schema {
            Some(schema) => session
                .arrow()
                .from_arrow_schema(schema)
                .map_err(vortex_to_df_err)?,
            None => match opened.iter().flatten().next() {
                Some(file) => file.dtype().clone(),
                // Only described files: the first one's data file says what the table holds.
                None => match files.first().zip(io.objects.first()) {
                    Some((file, &object)) => io
                        .open(file.format.as_ref(), object, FileOpenOptions::default())
                        .await?
                        .dtype()
                        .clone(),
                    None => DType::Struct(StructFields::empty(), Nullability::NonNullable),
                },
            },
        };
        let schema: SchemaRef = match &config.arrow_schema {
            Some(schema) => Arc::clone(schema),
            None => normalize_exposed_schema(&Arc::new(
                session
                    .arrow()
                    .to_arrow_schema(&dtype)
                    .map_err(vortex_to_df_err)?,
            )),
        };

        let mut total_rows = 0_u64;
        let mut rows_exact = true;
        let mut may_have_deletes = config.has_deletes;
        let mut kept = Vec::with_capacity(files.len());
        let formats = join_format_names(files.iter().map(|file| file.format.name()));
        let count = files.len();
        // The exec rebinds each file's plan to the file's own type.
        let mut directory = Directory::new(dtype.clone()).accepting_other_types();
        for ((file, opened), &object) in files.into_iter().zip(opened).zip(&io.objects) {
            let described = file.describe.as_ref().map(|describe| describe(&dtype));
            let Some(metadata) = opened.or(described.clone()) else {
                return Err(DataFusionError::Internal(
                    "a registered file was neither opened nor described".to_string(),
                ));
            };
            let live = metadata.live_row_count();
            rows_exact &= live.is_some();
            total_rows = total_rows.saturating_add(live.unwrap_or_else(|| metadata.row_count()));
            may_have_deletes |= file.has_deletes || live != Some(metadata.row_count());
            // Described files are only ever planned from their description; the others are
            // kept open only when the config caches metadata, and otherwise open per scan.
            directory = if config.cache_metadata || described.is_some() {
                kept.push(Arc::clone(&metadata));
                directory.opened(metadata)
            } else {
                directory.unopened(registered_spec(&io.scheduler, object)?, file.format)
            };
        }
        let file_int_bounds = if config.cache_metadata && kept.len() == count {
            extract_file_int_bounds(schema.as_ref(), &kept)
        } else {
            Arc::new(FxHashMap::default())
        };
        let table = ScandalTable::new(directory.into_plan())
            .with_formats(formats)
            .with_deletes(may_have_deletes);
        let total_bytes = match &storage {
            ScandalStorage::LocalFiles { files } => files.iter().map(|f| f.len).sum(),
            ScandalStorage::ObjectStore { objects, .. } => {
                objects.iter().filter_map(|o| o.size).sum()
            }
        };

        Ok(Self {
            table,
            storage,
            schema,
            total_rows,
            rows_exact,
            total_bytes,
            lazy_files: false,
            file_int_bounds,
            config,
            vortex_session: session,
        })
    }
}
