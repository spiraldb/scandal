//! [`ParquetFormat`]: Parquet files for `scandal_parquet`.

use std::sync::Arc;

use parquet::file::metadata::ParquetMetaData;
use scandal::io::ObjectId;
use scandal::plan::IoCx;
use scandal::plan::Plan;
use scandal_parquet::ParquetLazyFileNode;
use scandal_parquet::ParquetMetadataLoader;
use scandal_parquet::ParquetPlanBuilder;
use vortex::dtype::DType;
use vortex::error::VortexResult;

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
        let plan = ParquetPlanBuilder::new(SESSION.clone(), object.id())
            .with_file_len(file_len)
            .build(Arc::clone(&metadata))?;
        Ok(Arc::new(ParquetTable {
            first_path: Arc::from(first_path),
            first_file_len: file_len,
            first_metadata: metadata,
            dtype: plan.dtype().clone(),
            first_file_row_count: plan.row_count(),
        }))
    }
}

struct ParquetTable {
    first_path: Arc<str>,
    first_file_len: u64,
    first_metadata: Arc<ParquetMetaData>,
    dtype: DType,
    first_file_row_count: u64,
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
        let file = if path.as_ref() == self.first_path.as_ref() {
            ParquetLazyFileNode::with_preloaded_footer(
                object_id,
                self.first_file_len,
                Arc::clone(&self.first_metadata),
                self.first_file_row_count,
                self.dtype.clone(),
                conjuncts.into(),
                SESSION.clone(),
            )
            .with_expected_workers(query.expected_workers)
        } else {
            ParquetLazyFileNode::with_unknown_len(
                object_id,
                self.dtype.clone(),
                conjuncts.into(),
                SESSION.clone(),
            )
            .with_expected_workers(query.expected_workers)
        };
        Ok(Arc::new(Plan::Lazy(Arc::new(file))))
    }
}
