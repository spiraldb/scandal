//! Registering a table: opening each file through its own format, once, to learn the table's
//! schema, rows and deletes.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::common::{DataFusionError, Result as DFResult};
use futures::future::try_join_all;
use rustc_hash::FxHashMap;
use scandal::format::{Directory, FileFormat};
use scandal::io::ObjectSpec;
use scandal::plan::LazyNode;
use scandal::plan::{FieldId, IoCx};

use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_arrow::ArrowSessionExt;

use super::table::{LiveRows, join_format_names};
use super::{
    ScandalStorage, ScandalTable, ScandalTableConfig, ScandalTableProvider, TableIo,
    drive_with_pump, extract_file_int_bounds, normalize_exposed_schema, vortex_to_df_err,
};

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
        let scope = self.scope();
        let mut session = scope.session();
        let mut io = IoCx::new(&scope, &mut session);
        io.bind_object(&spec).map_err(vortex_to_df_err)?;
        drive_with_pump(format.open(&spec, &mut io), &self.pump)
            .await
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
        let session = config.session();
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
        let opened = try_join_all(
            files
                .iter()
                .zip(storage.object_specs())
                .map(|(file, object)| io.open(file.format.as_ref(), object)),
        )
        .await?;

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

        // The directory can advertise the table type even when its files
        // disagree. Remember unsafe ordinals before releasing their metadata.
        let mut rebound = Vec::new();
        if let Some(table) = dtype.as_struct_fields_opt() {
            let mut changed = vec![false; table.nfields()];
            for file in opened.iter().filter(|file| file.dtype() != &dtype) {
                let Some(fields) = file.dtype().as_struct_fields_opt() else {
                    changed.fill(true);
                    break;
                };
                for (i, (name, ty)) in table.names().iter().zip(table.fields()).enumerate() {
                    changed[i] |= fields.field_name(i) != Some(name)
                        || fields.field_by_index(i).is_none_or(|actual| actual != ty);
                }
            }
            rebound.extend(
                changed
                    .into_iter()
                    .enumerate()
                    .filter_map(|(i, diff)| diff.then_some(FieldId(i))),
            );
        }
        let mut total_rows = 0_u64;
        let mut rows_exact = true;
        let mut may_have_deletes = config.has_deletes;
        let mut kept = Vec::with_capacity(files.len());
        let formats = join_format_names(files.iter().map(|file| file.format.name()));
        let count = files.len();
        // The exec rebinds each file's plan to the file's own type.
        let mut directory = Directory::new(dtype).accepting_other_types();
        for ((file, metadata), object) in files.into_iter().zip(opened).zip(storage.object_specs())
        {
            let live = metadata.live_row_count();
            rows_exact &= live.is_some();
            total_rows = total_rows.saturating_add(live.unwrap_or_else(|| metadata.row_count()));
            may_have_deletes |= file.has_deletes || live != Some(metadata.row_count());
            // Files are kept open only when the config caches metadata, and otherwise open per
            // scan.
            directory = if config.cache_metadata {
                kept.push(Arc::clone(&metadata));
                directory.opened(metadata)
            } else {
                directory.unopened(object, file.format)
            };
        }
        let file_int_bounds = if config.cache_metadata && kept.len() == count {
            let mut bounds = extract_file_int_bounds(schema.as_ref(), &kept);
            if !rebound.is_empty() {
                Arc::make_mut(&mut bounds)
                    .retain(|column, _| rebound.binary_search(column).is_err());
            }
            bounds
        } else {
            Arc::new(FxHashMap::default())
        };
        let table = ScandalTable::new(directory.into_plan().map_err(vortex_to_df_err)?)
            .with_rebound_columns(rebound)
            .with_formats(formats)
            .with_deletes(may_have_deletes);
        let total_bytes = storage.total_bytes();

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

/// The schema a table of type `dtype` exposes: the config's, or `dtype`'s normalized.
pub(super) fn exposed_schema(config: &ScandalTableConfig, dtype: &DType) -> DFResult<SchemaRef> {
    Ok(match &config.arrow_schema {
        Some(schema) => Arc::clone(schema),
        None => normalize_exposed_schema(&Arc::new(
            config
                .session()
                .arrow()
                .to_arrow_schema(dtype)
                .map_err(vortex_to_df_err)?,
        )),
    })
}
