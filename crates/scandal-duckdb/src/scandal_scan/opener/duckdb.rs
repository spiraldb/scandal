//! [`DuckDbTableOpener`]: tables inside `.duckdb` database files for `scandal_duckdb`.

use std::fs::File;
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::sync::{Arc, LazyLock};

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::plan::{IoCx, Plan};
use scandal_duckdb_format::{DuckDbDatabase, DuckDbFileHeader};
use vortex_error::{VortexResult, vortex_err};

use super::{OpenedTable, TableBacking, TableOpener, drive_sans_io_sync};
use crate::scandal_scan::http_driver::http_get_range_sync;
use crate::scandal_scan::runtime::shared_runtime;

/// Bytes of the database header read to identify the active checkpoint.
const HEADER_PREFIX_LEN: u64 = 12_288;

/// Opened databases, reused while the file's active checkpoint is unchanged.
static DATABASES: LazyLock<RwLock<FxHashMap<CheckpointKey, Arc<CachedDatabase>>>> =
    LazyLock::new(|| RwLock::new(FxHashMap::default()));

/// A database file at one checkpoint: the header's active-database fields change on every write.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CheckpointKey {
    path: String,
    file_len: u64,
    iteration: u64,
    meta_block: u64,
    free_list: u64,
}

impl CheckpointKey {
    fn object_identity(&self) -> ObjectIdentity {
        ObjectIdentity::named(format!(
            "{}@len={}:iter={}:meta={}:free={}",
            self.path, self.file_len, self.iteration, self.meta_block, self.free_list
        ))
    }
}

struct CachedDatabase {
    backing: TableBacking,
    identity: ObjectIdentity,
    object_id: ObjectId,
    database: Arc<DuckDbDatabase>,
    tables: RwLock<FxHashMap<String, Arc<Plan>>>,
}

/// Opens one table of a local or `http://` `.duckdb` file, validated against its checkpoint.
pub struct DuckDbTableOpener;

impl TableOpener for DuckDbTableOpener {
    const ARGUMENTS: &'static [&'static str] = &["table"];

    fn open(path: &str, args: &[String]) -> VortexResult<OpenedTable> {
        let table_name = args
            .first()
            .ok_or_else(|| vortex_err!("scandal_duckdb needs a table name"))?;
        let (backing, file_len, _modified) = TableBacking::open(path)?;
        let header = DuckDbFileHeader::parse_prefix(&read_header_prefix(&backing, file_len)?)?;
        let key = CheckpointKey {
            path: path.to_owned(),
            file_len,
            iteration: header.active_db.iteration,
            meta_block: header.active_db.meta_block,
            free_list: header.active_db.free_list,
        };

        let cached = DATABASES.read().get(&key).cloned();
        let entry = match cached {
            Some(entry) => entry,
            None => {
                let identity = key.object_identity();
                let object_id = backing.register(identity.clone(), file_len);
                let scheduler = Arc::clone(shared_runtime().scheduler());
                let scope = scheduler.scope();
                let mut io_session = scheduler.session(&scope);
                let mut io_cx = IoCx::new(&scheduler, &mut io_session, Some(&scope));
                let database = Arc::new(drive_sans_io_sync(
                    &scheduler,
                    DuckDbDatabase::open(object_id, &mut io_cx),
                )?);
                let entry = Arc::new(CachedDatabase {
                    backing,
                    identity,
                    object_id,
                    database,
                    tables: RwLock::new(FxHashMap::default()),
                });
                DATABASES.write().insert(key, Arc::clone(&entry));
                entry
            }
        };

        let cached_plan = entry.tables.read().get(table_name).cloned();
        let plan = match cached_plan {
            Some(plan) => plan,
            None => {
                let plan = entry.database.table_plan(table_name)?;
                entry
                    .tables
                    .write()
                    .insert(table_name.clone(), Arc::clone(&plan));
                plan
            }
        };
        Ok(OpenedTable {
            plan,
            backing: entry.backing.clone(),
            file_len,
            identity: entry.identity.clone(),
            object_id: entry.object_id,
        })
    }
}

/// Reads the first [`HEADER_PREFIX_LEN`] bytes (or the whole file, if shorter).
fn read_header_prefix(backing: &TableBacking, file_len: u64) -> VortexResult<Vec<u8>> {
    let len = file_len.min(HEADER_PREFIX_LEN);
    match backing {
        TableBacking::Http(url) => Ok(http_get_range_sync(url, 0, len)?.as_ref().to_vec()),
        TableBacking::Local(file) => read_local_prefix(file, len),
    }
}

fn read_local_prefix(file: &File, len: u64) -> VortexResult<Vec<u8>> {
    let mut buf = vec![0u8; usize::try_from(len).unwrap_or(0)];
    #[cfg(unix)]
    file.read_exact_at(&mut buf, 0)
        .map_err(|e| vortex_err!("failed to read DuckDB header prefix: {e}"))?;
    #[cfg(not(unix))]
    {
        let mut handle = file
            .try_clone()
            .map_err(|e| vortex_err!("failed to clone file handle: {e}"))?;
        handle
            .seek(SeekFrom::Start(0))
            .map_err(|e| vortex_err!("failed to seek to DuckDB header: {e}"))?;
        handle
            .read_exact(&mut buf)
            .map_err(|e| vortex_err!("failed to read DuckDB header prefix: {e}"))?;
    }
    Ok(buf)
}
