//! [`ParquetFormat`]: Parquet files for `scandal_parquet`.

use std::sync::Arc;

use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use scandal::io::ObjectId;
use scandal::plan::IoCx;
use scandal::plan::Plan;
use scandal_parquet::ParquetLazyFileNode;
use scandal_parquet::ParquetMetadataLoader;
use scandal_parquet::ParquetPlanBuilder;
use scandal_parquet::ParquetSchemaMap;
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::utils::dashmap::DashMap;

use super::format::BoundTable;
use super::format::TableFormat;
use super::format::TableQuery;
use super::format::file_spec;
use crate::SESSION;
use crate::native_io::DuckDbIo;

/// Parquet files. Each file's footer is read when the scan reaches it; files must share the
/// first file's schema.
pub(crate) struct ParquetFormat;

impl TableFormat for ParquetFormat {
    fn extension(&self) -> &'static str {
        "parquet"
    }

    fn bind(
        &self,
        first_path: &str,
        _args: Vec<String>,
        io: &DuckDbIo,
    ) -> VortexResult<Arc<dyn BoundTable>> {
        let object = io.register_object(file_spec(first_path));
        let scheduler = Arc::clone(io.scheduler());
        let scope = scheduler.scope();
        let mut session = scheduler.session(&scope);
        let mut cx = IoCx::new(&scheduler, &mut session, Some(&scope));
        let (loader, metadata) = io.block_on(async {
            let loader = ParquetMetadataLoader::resolve(object.id(), &mut cx).await?;
            let metadata = loader.load_footer(&mut cx).await?;
            Ok((loader, metadata))
        })?;
        let file_len = loader.file_len();
        let schema_map = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &SESSION)?;
        let dtype = schema_map.vortex_dtype().clone();
        let row_count = u64::try_from(metadata.file_metadata().num_rows()).unwrap_or(0);
        let footers = DashMap::default();
        footers.insert(
            Arc::from(first_path),
            CachedParquetFooter {
                file_len,
                row_count,
                metadata,
                schema_map,
            },
        );
        Ok(Arc::new(ParquetTable {
            dtype,
            first_file_row_count: row_count,
            footers: Arc::new(footers),
        }))
    }
}

struct CachedParquetFooter {
    file_len: u64,
    row_count: u64,
    metadata: Arc<ParquetMetaData>,
    schema_map: ParquetSchemaMap,
}

struct ParquetTable {
    dtype: DType,
    first_file_row_count: u64,
    /// Footers read by this table's binds, by path.
    footers: Arc<DashMap<Arc<str>, CachedParquetFooter>>,
}

impl BoundTable for ParquetTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn first_file_row_count(&self) -> u64 {
        self.first_file_row_count
    }

    fn lazy_file(
        &self,
        path: &Arc<str>,
        object_id: ObjectId,
        query: &TableQuery<'_>,
    ) -> VortexResult<Arc<Plan>> {
        query.ensure_whole_files("Parquet")?;
        let conjuncts = query.plan.blueprint().conjuncts.clone();
        if let Some(cached) = self.footers.get(path.as_ref()) {
            if conjuncts.is_empty() {
                let dynamic_zone_cols = query.plan.blueprint().referenced_field_ids(&self.dtype);
                return ParquetPlanBuilder::new(SESSION.clone(), object_id)
                    .with_file_len(cached.file_len)
                    .with_expected_workers(query.expected_workers)
                    .with_dynamic_zone_cols(dynamic_zone_cols)
                    .build_with_schema_map(
                        Arc::clone(&cached.metadata),
                        cached.schema_map.clone(),
                    );
            }
            let file = ParquetLazyFileNode::with_preloaded_footer(
                object_id,
                cached.file_len,
                Arc::clone(&cached.metadata),
                cached.row_count,
                self.dtype.clone(),
                conjuncts.into(),
                SESSION.clone(),
            )
            .with_expected_workers(query.expected_workers);
            return Ok(Arc::new(Plan::Lazy(Arc::new(file))));
        }

        let file = ParquetLazyFileNode::with_unknown_len(
            object_id,
            self.dtype.clone(),
            conjuncts.into(),
            SESSION.clone(),
        )
        .with_expected_workers(query.expected_workers);
        Ok(Arc::new(Plan::Lazy(Arc::new(file))))
    }
}
