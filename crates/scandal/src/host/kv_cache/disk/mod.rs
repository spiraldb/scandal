// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! [`LocalDiskKvCache`]: a [`KvCache`] tier on a local directory, for a dedicated NVMe volume.
//!
//! - One file per entry, written to a temporary name and renamed into place, holding the
//!   self-describing record from [`super::entry`]: key, absolute expiry, checksum, value.
//! - An in-memory index bounds the directory to `capacity_bytes`, evicting the least recently
//!   used entries. Opening a directory rebuilds the index from the files' headers and drops
//!   expired, corrupt and half-written files, so entries survive a process restart.
//! - Expiry and checksums are checked on every read; a failure is a miss and removes the file.
//! - One process owns a directory: [`LocalDiskKvCache::open`] takes an exclusive lock.
//!
//! Reads and writes use blocking file I/O inside the returned futures. Entries are small and
//! the volume is local, so each call blocks for about as long as one NVMe access; keep a
//! tier `max_entry_bytes` (a few MiB) so no call blocks for long.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use futures::future::{BoxFuture, ready};
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::entry::{self, EntryHeader, HEADER_LEN, NowSecs, Rejected};
use crate::cache::{CacheKey, CacheNamespace, KvCache};

/// Subdirectory holding this format's files, so a format change starts a fresh directory.
const LAYOUT_DIR: &str = "scandal-kv-v1";
const LOCK_FILE: &str = "LOCK";
const TMP_SUFFIX: &str = ".tmp";

#[derive(Copy, Clone, Debug)]
struct Slot {
    record_len: u64,
    expires_at: u64,
    last_use: u64,
}

#[derive(Debug, Default)]
struct Index {
    entries: FxHashMap<CacheKey, Slot>,
    by_use: BTreeMap<u64, CacheKey>,
    used_bytes: u64,
    tick: u64,
}

impl Index {
    fn next_tick(&mut self) -> u64 {
        self.tick += 1;
        self.tick
    }

    fn insert(&mut self, key: CacheKey, record_len: u64, expires_at: u64) {
        self.remove(key);
        let last_use = self.next_tick();
        self.entries.insert(
            key,
            Slot {
                record_len,
                expires_at,
                last_use,
            },
        );
        self.by_use.insert(last_use, key);
        self.used_bytes += record_len;
    }

    fn remove(&mut self, key: CacheKey) -> bool {
        let Some(slot) = self.entries.remove(&key) else {
            return false;
        };
        self.by_use.remove(&slot.last_use);
        self.used_bytes -= slot.record_len;
        true
    }

    fn touch(&mut self, key: CacheKey) {
        let tick = self.next_tick();
        if let Some(slot) = self.entries.get_mut(&key) {
            self.by_use.remove(&slot.last_use);
            slot.last_use = tick;
            self.by_use.insert(tick, key);
        }
    }

    /// Removes least recently used entries until `used_bytes <= capacity`, returning them.
    fn evict_to(&mut self, capacity: u64) -> Vec<CacheKey> {
        let mut evicted = Vec::new();
        while self.used_bytes > capacity {
            let Some((_, key)) = self.by_use.pop_first() else {
                break;
            };
            if let Some(slot) = self.entries.remove(&key) {
                self.used_bytes -= slot.record_len;
            }
            evicted.push(key);
        }
        evicted
    }
}

/// Point-in-time counters for a [`LocalDiskKvCache`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct DiskTierStats {
    pub entries: u64,
    pub used_bytes: u64,
    pub evicted: u64,
    pub expired: u64,
    pub corrupt: u64,
}

/// A [`KvCache`] tier on a local directory. See the module docs.
pub struct LocalDiskKvCache {
    root: PathBuf,
    capacity_bytes: u64,
    now_secs: NowSecs,
    index: Mutex<Index>,
    tmp_seq: AtomicU64,
    evicted: AtomicU64,
    expired: AtomicU64,
    corrupt: AtomicU64,
    // Held for the cache's lifetime: the exclusive lock on the directory.
    _lock: File,
}

impl std::fmt::Debug for LocalDiskKvCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalDiskKvCache")
            .field("root", &self.root)
            .field("capacity_bytes", &self.capacity_bytes)
            .field("stats", &self.stats())
            .finish()
    }
}

impl LocalDiskKvCache {
    /// Opens or creates a cache in `dir`, bounded to `capacity_bytes`, using the system clock.
    ///
    /// # Errors
    /// Fails if `capacity_bytes` is zero, the directory cannot be created or scanned, or another
    /// process holds it.
    pub fn open(dir: impl AsRef<Path>, capacity_bytes: u64) -> VortexResult<Self> {
        Self::open_with_clock(dir, capacity_bytes, entry::system_clock())
    }

    /// Like [`Self::open`], reading time from `now_secs`.
    ///
    /// # Errors
    /// As [`Self::open`].
    pub fn open_with_clock(
        dir: impl AsRef<Path>,
        capacity_bytes: u64,
        now_secs: NowSecs,
    ) -> VortexResult<Self> {
        if capacity_bytes == 0 {
            vortex_bail!("a local disk KV cache tier needs a positive capacity");
        }
        let root = dir.as_ref().join(LAYOUT_DIR);
        fs::create_dir_all(&root)
            .map_err(|e| vortex_err!("creating KV cache directory {}: {e}", root.display()))?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join(LOCK_FILE))
            .map_err(|e| vortex_err!("opening KV cache lock in {}: {e}", root.display()))?;
        if lock.try_lock().is_err() {
            vortex_bail!(
                "KV cache directory {} is in use by another process",
                root.display()
            );
        }

        let cache = Self {
            root,
            capacity_bytes,
            now_secs,
            index: Mutex::new(Index::default()),
            tmp_seq: AtomicU64::new(0),
            evicted: AtomicU64::new(0),
            expired: AtomicU64::new(0),
            corrupt: AtomicU64::new(0),
            _lock: lock,
        };
        cache.rebuild_index()?;
        Ok(cache)
    }

    /// Current counters.
    #[must_use]
    pub fn stats(&self) -> DiskTierStats {
        let index = self.index.lock();
        DiskTierStats {
            entries: index.entries.len() as u64,
            used_bytes: index.used_bytes,
            evicted: self.evicted.load(Ordering::Relaxed),
            expired: self.expired.load(Ordering::Relaxed),
            corrupt: self.corrupt.load(Ordering::Relaxed),
        }
    }

    fn path_for(&self, key: CacheKey) -> PathBuf {
        let hex = key.to_hex_string();
        self.root
            .join(key.namespace.as_str())
            .join(&hex[2..4])
            .join(hex)
    }

    /// Scans every entry file's header, dropping expired, corrupt and temporary files.
    fn rebuild_index(&self) -> VortexResult<()> {
        let now = (self.now_secs)();
        let mut index = self.index.lock();
        for ns in (1..=5).filter_map(CacheNamespace::from_u8) {
            let ns_dir = self.root.join(ns.as_str());
            for shard in read_dir_or_empty(&ns_dir)? {
                for file in read_dir_or_empty(&shard)? {
                    match self.inspect_on_open(&file, now) {
                        Some(header) => {
                            index.insert(header.key, header.record_len(), header.expires_at);
                        }
                        None => remove_quietly(&file),
                    }
                }
            }
        }
        let evicted = index.evict_to(self.capacity_bytes);
        drop(index);
        for key in evicted {
            remove_quietly(&self.path_for(key));
        }
        Ok(())
    }

    /// Returns the header of a servable entry file, or `None` if the file should be removed.
    fn inspect_on_open(&self, path: &Path, now: u64) -> Option<EntryHeader> {
        let name = path.file_name()?.to_str()?;
        if name.ends_with(TMP_SUFFIX) {
            return None;
        }
        let mut file = File::open(path).ok()?;
        let len = file.metadata().ok()?.len();
        let mut buf = [0u8; HEADER_LEN];
        file.read_exact(&mut buf).ok()?;
        let header = EntryHeader::parse(&buf)?;
        let is_whole = header.record_len() == len;
        let is_named_for_key = header.key.to_hex_string() == name;
        (is_whole && is_named_for_key && !entry::is_expired(header.expires_at, now))
            .then_some(header)
    }

    fn drop_entry(&self, key: CacheKey) {
        self.index.lock().remove(key);
        remove_quietly(&self.path_for(key));
    }

    fn read(&self, key: CacheKey) -> VortexResult<Option<ByteBuffer>> {
        let now = (self.now_secs)();
        {
            let mut index = self.index.lock();
            let Some(slot) = index.entries.get(&key).copied() else {
                return Ok(None);
            };
            if entry::is_expired(slot.expires_at, now) {
                index.remove(key);
                drop(index);
                self.expired.fetch_add(1, Ordering::Relaxed);
                remove_quietly(&self.path_for(key));
                return Ok(None);
            }
            index.touch(key);
        }
        let record = match fs::read(self.path_for(key)) {
            Ok(record) => record,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.index.lock().remove(key);
                return Ok(None);
            }
            Err(e) => return Err(vortex_err!("reading KV cache entry: {e}")),
        };
        match entry::decode(key, &record, now) {
            Ok(value) => Ok(Some(value)),
            Err(rejected) => {
                let counter = match rejected {
                    Rejected::Expired => &self.expired,
                    Rejected::Corrupt => &self.corrupt,
                };
                counter.fetch_add(1, Ordering::Relaxed);
                self.drop_entry(key);
                Ok(None)
            }
        }
    }

    fn write(&self, key: CacheKey, value: &[u8], ttl_secs: Option<u64>) -> VortexResult<()> {
        let now = (self.now_secs)();
        let expires_at = entry::expiry_for(now, ttl_secs);
        let record = entry::encode(key, value, expires_at);
        let record_len = record.len() as u64;
        if record_len > self.capacity_bytes {
            return Ok(());
        }
        let path = self.path_for(key);
        let dir = path.parent().unwrap_or(&self.root);
        fs::create_dir_all(dir).map_err(|e| vortex_err!("creating KV cache shard: {e}"))?;
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp = dir.join(format!(".{seq}{TMP_SUFFIX}"));
        if let Err(e) = fs::write(&tmp, &record).and_then(|()| fs::rename(&tmp, &path)) {
            remove_quietly(&tmp);
            return Err(vortex_err!("writing KV cache entry: {e}"));
        }

        let evicted = {
            let mut index = self.index.lock();
            index.insert(key, record_len, expires_at);
            index.evict_to(self.capacity_bytes)
        };
        self.evicted
            .fetch_add(evicted.len() as u64, Ordering::Relaxed);
        for victim in evicted {
            remove_quietly(&self.path_for(victim));
        }
        Ok(())
    }
}

impl KvCache for LocalDiskKvCache {
    fn get(&self, key: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>> {
        Box::pin(ready(self.read(key)))
    }

    fn put(
        &self,
        key: CacheKey,
        value: ByteBuffer,
        ttl_secs: Option<u64>,
        _priority: u8,
    ) -> BoxFuture<'_, VortexResult<()>> {
        Box::pin(ready(self.write(key, value.as_slice(), ttl_secs)))
    }

    fn name(&self) -> &'static str {
        "local_disk"
    }
}

fn read_dir_or_empty(dir: &Path) -> VortexResult<Vec<PathBuf>> {
    match fs::read_dir(dir) {
        Ok(entries) => Ok(entries.filter_map(|e| e.ok().map(|e| e.path())).collect()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(vortex_err!(
            "scanning KV cache directory {}: {e}",
            dir.display()
        )),
    }
}

/// Removes a file, ignoring failure: a leftover file is dropped on the next open.
fn remove_quietly(path: &Path) {
    let _ = fs::remove_file(path);
}
