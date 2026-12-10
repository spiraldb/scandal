//! [`ParquetFormat`]: Parquet files for `scandal_parquet`.

use std::sync::Arc;
use std::sync::LazyLock;
use std::time::SystemTime;

use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use scandal::io::ObjectId;
use scandal::plan::ColMask;
use scandal::plan::IoCx;
use scandal::plan::Plan;
use scandal_parquet::ParquetLazyFileNode;
use scandal_parquet::ParquetMetadataLoader;
use scandal_parquet::ParquetPlanBuilder;
use scandal_parquet::ParquetSchemaMap;
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex_utils::aliases::dash_map::DashMap;

use super::format::BoundTable;
use super::format::TableFormat;
use super::format::TableQuery;
use super::format::file_spec;
use crate::SESSION;
use crate::native_io::DuckDbIo;

/// Maximum number of Parquet footers cached across repeated binds of the same file.
const MAX_CACHED_PARQUET_FOOTERS: usize = 256;

/// Target uncompressed morsel byte ceiling matching `scandal-parquet`'s RG windowing threshold.
const TARGET_MORSEL_UNCOMPRESSED_BYTES: i64 = 8 * 1024 * 1024;

/// Cross-bind cache of parsed Parquet footers and [`ParquetSchemaMap`]s keyed by path and
/// validated against the file's byte length on every bind.
static PARQUET_FOOTER_CACHE: LazyLock<DashMap<Arc<str>, CachedParquetFooter>> =
    LazyLock::new(DashMap::default);

fn file_mtime(path: &str) -> Option<SystemTime> {
    std::fs::metadata(path).ok().and_then(|m| m.modified().ok())
}

fn insert_parquet_footer_cache(path: Arc<str>, entry: CachedParquetFooter) {
    if PARQUET_FOOTER_CACHE.len() >= MAX_CACHED_PARQUET_FOOTERS
        && let Some(evict_key) = PARQUET_FOOTER_CACHE
            .iter()
            .next()
            .map(|e| Arc::clone(e.key()))
    {
        PARQUET_FOOTER_CACHE.remove(&evict_key);
    }
    PARQUET_FOOTER_CACHE.insert(path, entry);
}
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
        let loader = io.block_on(ParquetMetadataLoader::resolve(object.id(), &mut cx))?;
        let file_len = loader.file_len();
        let mtime = file_mtime(first_path);

        let cached = if let Some(entry) = PARQUET_FOOTER_CACHE.get(first_path)
            && entry.file_len == file_len
            && entry.mtime == mtime
        {
            entry.value().clone()
        } else {
            let metadata = io.block_on(loader.load_footer(&mut cx))?;
            let schema_map =
                ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &SESSION)?;
            let row_count = u64::try_from(metadata.file_metadata().num_rows()).unwrap_or(0);
            let entry = CachedParquetFooter {
                file_len,
                mtime,
                row_count,
                metadata,
                schema_map,
            };
            insert_parquet_footer_cache(Arc::from(first_path), entry.clone());
            entry
        };

        let dtype = cached.schema_map.vortex_dtype().clone();
        let row_count = cached.row_count;
        Ok(Arc::new(ParquetTable {
            dtype,
            first_file_row_count: row_count,
        }))
    }
}

#[derive(Clone)]
struct CachedParquetFooter {
    file_len: u64,
    mtime: Option<SystemTime>,
    row_count: u64,
    metadata: Arc<ParquetMetaData>,
    schema_map: ParquetSchemaMap,
}

struct ParquetTable {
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
        if let Some(entry) = PARQUET_FOOTER_CACHE.get(path.as_ref()) {
            let cached = entry.value();
            let valid = match std::fs::metadata(path.as_ref()) {
                Ok(meta) => cached.file_len == meta.len() && cached.mtime == meta.modified().ok(),
                Err(_) => true,
            };
            if valid {
            if conjuncts.is_empty() {
                let referenced_cols = query.plan.blueprint().referenced_field_ids(&self.dtype);
                let is_aggregate = query.plan.blueprint().is_aggregate();
                let target_rgs = query.expected_workers.saturating_mul(2).clamp(16, 64);
                let can_skip_offset_index = is_aggregate
                    || (cached.metadata.num_row_groups() >= target_rgs && {
                        let col_mask = ColMask::from_indices(referenced_cols.clone());
                        let parquet_schema = cached.metadata.file_metadata().schema_descr();
                        let leaves = cached
                            .schema_map
                            .expand_leaf_columns(&col_mask, parquet_schema);
                        !(0..cached.metadata.num_row_groups()).any(|rg_idx| {
                            let rg = cached.metadata.row_group(rg_idx);
                            let proj_bytes: i64 = leaves
                                .iter()
                                .filter(|&&c| c < rg.num_columns())
                                .map(|&c| rg.column(c).uncompressed_size())
                                .sum();
                            proj_bytes > TARGET_MORSEL_UNCOMPRESSED_BYTES
                        })
                    });
                if can_skip_offset_index {
                    return ParquetPlanBuilder::new(SESSION.clone(), object_id)
                        .with_file_len(cached.file_len)
                        .with_expected_workers(query.expected_workers)
                        .with_projected_cols(ColMask::from_indices(referenced_cols.clone()))
                        .with_dynamic_zone_cols(referenced_cols)
                        .build_with_schema_map(
                            Arc::clone(&cached.metadata),
                            cached.schema_map.clone(),
                        );
                }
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
