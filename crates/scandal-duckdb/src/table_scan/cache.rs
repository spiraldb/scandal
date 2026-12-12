// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! [`MetadataCache`]: the opened metadata of a table's files, kept across scans.
//!
//! Only reusable metadata can cross queries with independent schedulers. A local file's
//! metadata is kept across queries in a process-wide cache for as long as its length and
//! modification time are unchanged. Remote files cannot be checked without a read, so their
//! metadata lives only as long as the bound table (a prepared statement's executions).

use std::sync::Arc;
use std::sync::LazyLock;
use std::time::SystemTime;

use scandal::plan::LazyNode;
use vortex_utils::aliases::dash_map::DashMap;

use crate::scan_v3::is_remote_path;

/// Most local files whose metadata the process keeps.
const MAX_CACHED_LOCAL_FILES: usize = 256;

/// A local file, by what reads it (a format and its arguments) and its path.
type LocalFileKey = (Arc<str>, Arc<str>);

/// Metadata of local files.
static LOCAL_FILES: LazyLock<DashMap<LocalFileKey, CachedFile>> = LazyLock::new(DashMap::default);

/// A local file's metadata and the state of the file it was read from.
#[derive(Clone)]
struct CachedFile {
    stamp: FileStamp,
    metadata: Arc<dyn LazyNode>,
}

/// What identifies one version of a local file.
#[derive(Copy, Clone, PartialEq, Eq)]
pub(super) struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
}

impl FileStamp {
    /// The current stamp of the local file at `path`, or `None` when it cannot be read.
    fn of(path: &str) -> Option<Self> {
        let metadata = std::fs::metadata(path).ok()?;
        Some(Self {
            len: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }
}

/// The metadata of one table's files, as one format reads them.
pub(super) struct MetadataCache {
    /// What reads the files: the format and its arguments.
    reader: Arc<str>,
    /// Metadata of the table's remote files.
    remote: DashMap<Arc<str>, Arc<dyn LazyNode>>,
}

impl MetadataCache {
    /// A cache of files read by `reader`, which names the format and its arguments.
    pub(super) fn new(reader: Arc<str>) -> Self {
        Self {
            reader,
            remote: DashMap::default(),
        }
    }

    /// The metadata of the file at `path`, if a scan opened it and, for a local file, it has not
    /// changed since.
    pub(super) fn get(&self, path: &Arc<str>) -> Option<Arc<dyn LazyNode>> {
        if is_remote_path(path) {
            return self.remote.get(path).map(|entry| Arc::clone(entry.value()));
        }
        let key = (Arc::clone(&self.reader), Arc::clone(path));
        let cached = LOCAL_FILES.get(&key)?.value().clone();
        if FileStamp::of(path) == Some(cached.stamp) {
            Some(cached.metadata)
        } else {
            LOCAL_FILES.remove(&key);
            None
        }
    }

    /// The version of the file at `path` a scan is about to open, to pass to [`Self::insert`].
    pub(super) fn version(path: &str) -> Option<FileStamp> {
        if is_remote_path(path) {
            None
        } else {
            FileStamp::of(path)
        }
    }

    /// Keeps `metadata`, read from the file at `path` while it was at `version`; a local file
    /// that changed while it was read is not kept.
    pub(super) fn insert(
        &self,
        path: &Arc<str>,
        version: Option<FileStamp>,
        metadata: &Arc<dyn LazyNode>,
    ) {
        if !metadata.is_reusable_metadata() {
            return;
        }
        if is_remote_path(path) {
            self.remote.insert(Arc::clone(path), Arc::clone(metadata));
            return;
        }
        let Some(stamp) = version.filter(|&stamp| FileStamp::of(path) == Some(stamp)) else {
            return;
        };
        if LOCAL_FILES.len() >= MAX_CACHED_LOCAL_FILES {
            // Drop the iterator's shard read lock before removing from the same shard.
            let evict = LOCAL_FILES.iter().next().map(|entry| entry.key().clone());
            if let Some(key) = evict {
                LOCAL_FILES.remove(&key);
            }
        }
        LOCAL_FILES.insert(
            (Arc::clone(&self.reader), Arc::clone(path)),
            CachedFile {
                stamp,
                metadata: Arc::clone(metadata),
            },
        );
    }
}
