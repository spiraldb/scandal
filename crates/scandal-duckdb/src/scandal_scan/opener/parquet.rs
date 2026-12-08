//! [`ParquetOpener`]: `.parquet` files for `scandal_parquet`.

use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use parking_lot::RwLock;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use rustc_hash::FxHashMap;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::plan::Plan;
use scandal_parquet::ParquetPlanBuilder;
use vortex_error::{VortexResult, vortex_err};

use super::{FileStatKey, OpenedTable, TableBacking, TableOpener};
use crate::scandal_scan::http_driver::http_get_range_sync;
use crate::scandal_scan::runtime::{shared_runtime, shared_session};

/// Bytes fetched from the end of a remote file in the first footer request.
const REMOTE_TAIL_BYTES: u64 = 512 * 1024;

/// Plans of opened Parquet files, reused while a file's length and modification time hold.
static PLANS: LazyLock<RwLock<FxHashMap<FileStatKey, Arc<CachedParquetFile>>>> =
    LazyLock::new(|| RwLock::new(FxHashMap::default()));

struct CachedParquetFile {
    backing: TableBacking,
    table: Arc<Plan>,
    identity: ObjectIdentity,
    object_id: ObjectId,
}

/// Opens a local or `http://` Parquet file from its footer (and page index, when present).
pub struct ParquetOpener;

impl TableOpener for ParquetOpener {
    fn open(path: &str, _args: &[String]) -> VortexResult<OpenedTable> {
        let (backing, file_len, modified) = TableBacking::open(path)?;
        let key = FileStatKey {
            path: path.to_owned(),
            file_len,
            modified,
        };
        if let Some(cached) = PLANS.read().get(&key) {
            return Ok(OpenedTable {
                plan: Arc::clone(&cached.table),
                backing: cached.backing.clone(),
                file_len,
                identity: cached.identity.clone(),
                object_id: cached.object_id,
            });
        }

        let identity = key.object_identity();
        // The footer is read directly below; the scan registers a driver for the object at init.
        let object_id = shared_runtime()
            .scheduler()
            .register(backing.open_spec(identity.clone(), file_len));
        let metadata = read_metadata(&backing, path, file_len)?;
        let plan = ParquetPlanBuilder::new(shared_session().clone(), object_id)
            .build(Arc::new(metadata))?;
        PLANS.write().insert(
            key,
            Arc::new(CachedParquetFile {
                backing: backing.clone(),
                table: Arc::clone(&plan),
                identity: identity.clone(),
                object_id,
            }),
        );
        Ok(OpenedTable {
            plan,
            backing,
            file_len,
            identity,
            object_id,
        })
    }
}

/// Reads and parses the file's footer metadata.
fn read_metadata(
    backing: &TableBacking,
    path: &str,
    file_len: u64,
) -> VortexResult<ParquetMetaData> {
    match backing {
        TableBacking::Local(file) => ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .parse_and_finish(file.as_ref())
            .map_err(|e| vortex_err!("failed to parse Parquet metadata for '{path}': {e}")),
        TableBacking::Http(url) => {
            let tail_start = file_len - file_len.min(REMOTE_TAIL_BYTES);
            let tail =
                Bytes::copy_from_slice(http_get_range_sync(url, tail_start, file_len)?.as_ref());
            let mut reader =
                ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional);
            if reader.try_parse_sized(&tail, file_len).is_ok() {
                return reader
                    .finish()
                    .map_err(|e| vortex_err!("parse parquet footer: {e}"));
            }
            // The footer is larger than the first request: fetch exactly its length, which the
            // file's last 8 bytes give.
            let len_bytes = tail
                .len()
                .checked_sub(8)
                .and_then(|start| tail.get(start..start + 4))
                .ok_or_else(|| vortex_err!("short parquet tail"))?;
            let footer_len = u64::from(u32::from_le_bytes(
                len_bytes
                    .try_into()
                    .map_err(|_| vortex_err!("short parquet tail"))?,
            ));
            let full = Bytes::copy_from_slice(
                http_get_range_sync(url, file_len - footer_len - 8, file_len)?.as_ref(),
            );
            let mut reader =
                ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional);
            reader
                .try_parse_sized(&full, file_len)
                .map_err(|e| vortex_err!("parse parquet footer fallback: {e}"))?;
            reader
                .finish()
                .map_err(|e| vortex_err!("finish parquet footer: {e}"))
        }
    }
}
