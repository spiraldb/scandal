// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! The first file supplies the table schema. Reuse parsed metadata across
//! binds and multi-file scans on the same connection when the object's
//! validator matches, while never letting PREPARE freeze an unversioned path.

use std::fmt;
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};
use vortex_utils::aliases::hash_map::{Entry, HashMap};

use scandal::ScanSessionExt;
use scandal::budget::{CacheTier, S3FifoCache};
use scandal::format::{Directory, FileFormat, OpenedFile};
use scandal::io::{IoScheduler, ObjectBinding, ObjectId, ObjectRevision, ObjectSpec};
use scandal::plan::{IoContext, LazyNode};
use vortex::dtype::DType;
use vortex::error::{VortexResult, vortex_err};

use crate::ObjectReader;

use crate::cpp;
use crate::native_io::{DuckDbFileSystem, DuckDbIo, LocalFileIdentity, RegisteredObject};
use crate::scan_v3::{default_io_limits, is_remote_path};
use crate::table_function::Cardinality;
use crate::{PlanBinding, TableScan};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Query {
    pub(super) connection: u64,
    active: u64,
}

impl Query {
    pub(super) fn current(context: cpp::duckdb_client_context) -> Option<Self> {
        let mut query = Self {
            connection: 0,
            active: 0,
        };
        // SAFETY: bind and global init receive the current live context.
        unsafe {
            cpp::duckdb_vx_active_query(context, &raw mut query.connection, &raw mut query.active)
        }
        .then_some(query)
    }

    /// What tells this query from every other that runs now.
    pub(super) fn validate(self, context: cpp::duckdb_client_context) -> VortexResult<()> {
        if Some(self) != Self::current(context) {
            return Err(vortex_err!("file statistics require a fresh query binding"));
        }
        Ok(())
    }
}

/// One unit per footer. Core owns admission and eviction.
pub(crate) struct LastFooter(S3FifoCache<FooterLookupKey, Arc<Footer>>);

impl Default for LastFooter {
    fn default() -> Self {
        Self(S3FifoCache::new(1024, 0))
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct FooterLookupKey {
    connection: u64,
    path: String,
    args: Vec<String>,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum FooterVersion {
    Remote(ObjectRevision, u64),
    Local(LocalFileIdentity),
}

/// Minimum age (1 second in microseconds) before a local handle's `(dev, ino, len, mtime)`
/// is trusted as a cache validator, avoiding racy hits against same-size in-place overwrites
/// within a coarse filesystem timestamp tick.
const LOCAL_FOOTER_MIN_AGE_US: i64 = 1_000_000;

pub(crate) fn cacheable_local_version(identity: LocalFileIdentity) -> Option<FooterVersion> {
    let now_us = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()?
            .as_micros(),
    )
    .ok()?;
    (now_us.saturating_sub(identity.mtime_us) >= LOCAL_FOOTER_MIN_AGE_US)
        .then_some(FooterVersion::Local(identity))
}

struct Footer {
    metadata: Arc<dyn LazyNode>,
    version: FooterVersion,
}

impl LastFooter {
    fn insert(&self, key: FooterLookupKey, footer: Arc<Footer>) {
        self.0.replace(key, footer, 1, CacheTier::Data);
    }
}

/// Only the execution binding sees object IDs. The driver records the
/// validator of the handle serving each cold open before delivering bytes.
pub(crate) struct FooterBinding {
    cache: Arc<LastFooter>,
    connection: u64,
    args: Arc<[String]>,
    versions: HashMap<ObjectId, Validation>,
}

impl fmt::Debug for FooterBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FooterBinding").finish_non_exhaustive()
    }
}

impl FooterBinding {
    /// The first handle determines whether this execution can publish.
    /// A later strong validator cannot qualify an earlier weak read.
    pub(crate) fn observe(&self, id: ObjectId, version: Option<FooterVersion>) -> VortexResult<()> {
        let expected = match self.versions.get(&id) {
            Some(Validation::Hit(hit)) => Some(&hit.version),
            Some(Validation::Miss(slot)) => slot.get_or_init(|| version.clone()).as_ref(),
            None => return Ok(()),
        };
        if expected.is_some() && expected != version.as_ref() {
            return Err(vortex_err!("object changed since DuckDB opened its footer"));
        }
        Ok(())
    }
}

impl ObjectBinding for FooterBinding {
    fn opened(&self, id: ObjectId, object: &ObjectSpec, file: &OpenedFile) {
        let Some(Validation::Miss(slot)) = self.versions.get(&id) else {
            return;
        };
        let Some(Some(version)) = slot.get() else {
            return;
        };
        self.cache.insert(
            FooterLookupKey {
                connection: self.connection,
                path: object.identity.location.to_string(),
                args: self.args.to_vec(),
            },
            Arc::new(Footer {
                metadata: Arc::clone(file.node()),
                version: version.clone(),
            }),
        );
    }
}

struct BoundSnapshot {
    query: Query,
    metadata: Arc<dyn LazyNode>,
    reader: crate::native_io::SnapshotReader,
}

pub(super) struct BoundFiles {
    format: Arc<dyn FileFormat>,
    objects: Vec<ObjectSpec>,
    paths: Vec<String>,
    args: Arc<[String]>,
    footer: Option<Arc<LastFooter>>,
    snapshot: Option<BoundSnapshot>,
    /// Single-file metadata parsed during `bind` when no strong validator was
    /// available to pin a cross-call snapshot (e.g. weak or missing HTTP ETag).
    /// Reused only within the same query to avoid re-fetching the same footer.
    unpinned_first: Option<(Query, Arc<dyn LazyNode>)>,
}

#[cfg(unix)]
fn stat_local_footer_identity(path: &str) -> Option<LocalFileIdentity> {
    use std::os::unix::fs::MetadataExt;
    if path.contains("://") {
        return None;
    }
    let meta = std::fs::metadata(path).ok()?;
    let mtime_us = meta.mtime().checked_mul(1_000_000)?;
    Some(LocalFileIdentity {
        len: meta.len(),
        mtime_us,
        dev: meta.dev(),
        ino: meta.ino(),
    })
}

#[cfg(not(unix))]
fn stat_local_footer_identity(_path: &str) -> Option<LocalFileIdentity> {
    None
}

enum Validation {
    Hit(Arc<Footer>),
    Miss(OnceLock<Option<FooterVersion>>),
}

#[allow(clippy::too_many_arguments)]
fn validate_footer(
    cache: &LastFooter,
    filesystem: &DuckDbFileSystem,
    object_id: ObjectId,
    connection: u64,
    path: &str,
    args: &[String],
    is_remote: bool,
    pin_local: bool,
) -> VortexResult<Validation> {
    let Some(footer) = cache.0.get(&FooterLookupKey {
        connection,
        path: path.to_owned(),
        args: args.to_vec(),
    }) else {
        return Ok(Validation::Miss(OnceLock::new()));
    };
    let current = if is_remote {
        filesystem
            .footer_version(object_id, Some(path))?
            .map(|(rev, len)| FooterVersion::Remote(rev, len))
    } else if !pin_local
        && filesystem.can_stat_local(path)
        && let Some(identity) = stat_local_footer_identity(path)
    {
        // Multi-file scans validate cached footers via stat() so metadata-only
        // queries (e.g. COUNT(*), MIN/MAX) avoid opening and closing every file.
        return Ok(
            if cacheable_local_version(identity).as_ref() == Some(&footer.version) {
                Validation::Hit(footer)
            } else {
                Validation::Miss(OnceLock::new())
            },
        );
    } else {
        filesystem
            .local_footer_identity(object_id, Some(path))?
            .and_then(cacheable_local_version)
    };
    Ok(if current.as_ref() == Some(&footer.version) {
        Validation::Hit(footer)
    } else {
        Validation::Miss(OnceLock::from(current))
    })
}

impl DuckDbFileSystem {
    pub(super) fn current_version(
        &self,
        id: ObjectId,
        remote: bool,
    ) -> VortexResult<Option<FooterVersion>> {
        Ok(if remote {
            self.footer_version(id, None)?
                .map(|(rev, len)| FooterVersion::Remote(rev, len))
        } else {
            self.local_footer_identity(id, None)?
                .and_then(cacheable_local_version)
        })
    }
}

impl BoundFiles {
    pub(super) fn bind(
        format: Arc<dyn FileFormat>,
        paths: &[String],
        args: &[String],
        context: cpp::duckdb_client_context,
        registration: &TableScan,
        remote: bool,
        allow_statistics: bool,
    ) -> VortexResult<(Self, DType, Cardinality)> {
        let session = &registration.session;
        // SAFETY: all bind reads complete before DuckDB releases its context.
        let filesystem = Arc::new(unsafe { DuckDbFileSystem::new(context, session.clone()) });
        let io = DuckDbIo::new(
            Arc::new(IoScheduler::new(
                session
                    .scan_io_limits()
                    .unwrap_or_else(|| default_io_limits(remote)),
                session.scan_budget(),
            )),
            Arc::<DuckDbFileSystem>::clone(&filesystem),
        );
        let objects: Vec<_> = paths.iter().map(|path| file_spec(path)).collect();
        let first = objects
            .first()
            .ok_or_else(|| vortex_err!("a file scan needs at least one file"))?;
        let first_path = &paths[0];
        let lease = io.register_object(first.clone());
        let query = Query::current(context);
        let first_is_remote = is_remote_path(&first.identity.location);
        let footer_cache = (registration.remote_footer_reuse
            || format.supports_primary_object_footer_reuse())
        .then_some(registration.footer.as_ref())
        .flatten();
        let reuse = footer_cache.zip(query);
        let pin_local = allow_statistics && paths.len() == 1;
        let hit = if let Some((cache, query)) = reuse {
            validate_footer(
                cache,
                &filesystem,
                lease.id(),
                query.connection,
                first_path,
                args,
                first_is_remote,
                pin_local,
            )?
        } else {
            Validation::Miss(OnceLock::new())
        };
        let metadata = match hit {
            Validation::Hit(hit) => Arc::clone(&hit.metadata),
            Validation::Miss(slot) => {
                let scope = io.scheduler().scope();
                let mut session = scope.session();
                let mut cx = IoContext::new(&scope, &mut session);
                let metadata = io.block_on(format.open(first, &mut cx))?.into_node();
                if let Some((cache, query)) = reuse
                    && metadata.is_reusable_metadata()
                {
                    let version = match slot.into_inner() {
                        Some(observed) => observed,
                        None => filesystem.current_version(lease.id(), first_is_remote)?,
                    };
                    if let Some(version) = version {
                        cache.insert(
                            FooterLookupKey {
                                connection: query.connection,
                                path: first_path.clone(),
                                args: args.to_vec(),
                            },
                            Arc::new(Footer {
                                metadata: Arc::clone(&metadata),
                                version,
                            }),
                        );
                    }
                }
                metadata
            }
        };
        let dtype = metadata.dtype().clone();
        let estimate = metadata.row_domain().estimated_rows().max(1);
        // Only single-file optimizer proofs force a fresh binding on EXECUTE.
        // A directory bind opens a separate reader from execution, with no
        // revision precondition or retained handle. Rediscover its first file
        // lazily so a replacement cannot mix old metadata with new payload.
        let snapshot = if let Some(query) = query
            && allow_statistics
            && paths.len() == 1
            && metadata.is_reusable_metadata()
            && let Some(reader) = filesystem.snapshot(lease.id(), &first.identity)?
        {
            Some(BoundSnapshot {
                query,
                metadata: Arc::clone(&metadata),
                reader,
            })
        } else {
            None
        };
        let unpinned_first = if snapshot.is_none()
            && allow_statistics
            && paths.len() == 1
            && metadata.is_reusable_metadata()
            && let Some(query) = query
        {
            Some((query, Arc::clone(&metadata)))
        } else {
            None
        };
        let rows = match &snapshot {
            Some(file) => Cardinality::of_node(file.metadata.as_ref()),
            None => Cardinality::Estimate(estimate),
        };
        Ok((
            Self {
                format,
                objects,
                paths: paths.to_vec(),
                args: Arc::from(args),
                footer: footer_cache.map(Arc::clone),
                snapshot,
                unpinned_first,
            },
            dtype,
            rows,
        ))
    }

    pub(super) fn revision(&self) -> Option<Vec<u8>> {
        let snapshot = self.snapshot.as_ref()?;
        snapshot.reader.revision(snapshot.query.connection)
    }

    pub(super) fn snapshot(&self) -> Option<&dyn LazyNode> {
        self.snapshot.as_ref().map(|file| file.metadata.as_ref())
    }

    /// Returns the pinned execution reader for single-file snapshots, validating
    /// that the binding belongs to the currently executing query.
    pub(super) fn snapshot_reader(
        &self,
        context: cpp::duckdb_client_context,
    ) -> VortexResult<Option<Arc<dyn ObjectReader>>> {
        let Some(file) = &self.snapshot else {
            return Ok(None);
        };
        // Reopening could invalidate decisions already made by DuckDB.
        file.query.validate(context)?;
        // SAFETY: the table execution owns the reader and completes all
        // requests before the query's client context can be released.
        Ok(Some(unsafe { file.reader.for_execution(context) }))
    }

    pub(super) fn plan(
        &self,
        context: cpp::duckdb_client_context,
        dtype: DType,
        estimate: u64,
        io: &DuckDbIo,
        filesystem: Option<&Arc<DuckDbFileSystem>>,
    ) -> VortexResult<(PlanBinding, Vec<RegisteredObject>)> {
        let mut directory = Directory::new(dtype).with_unopened_rows(estimate);
        let query = Query::current(context);
        let mut registered = Vec::with_capacity(self.objects.len());
        let mut start = 0usize;
        if let Some(file) = &self.snapshot {
            // Reopening could invalidate decisions already made by DuckDB.
            if query != Some(file.query) {
                return Err(vortex_err!("file statistics require a fresh query binding"));
            }
            registered.push(io.register_object(self.objects[0].clone()));
            directory = directory.opened(Arc::clone(&file.metadata));
            start = 1;
        } else if let Some((bind_query, metadata)) = &self.unpinned_first
            && query == Some(*bind_query)
            && !self.objects.is_empty()
        {
            registered.push(io.register_object(self.objects[0].clone()));
            directory = directory.opened(Arc::clone(metadata));
            start = 1;
        }
        let mut versions = HashMap::default();
        for i in start..self.objects.len() {
            let spec = &self.objects[i];
            let path = &self.paths[i];
            let lease = io.register_object(spec.clone());
            let object_id = lease.id();
            registered.push(lease);

            if let (Some(cache), Some(query), Some(fs)) = (&self.footer, query, filesystem) {
                // Repeated paths share a handle pool. Validate once so two
                // occurrences cannot seed that pool with different revisions.
                let validation = match versions.entry(object_id) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry.insert(validate_footer(
                        cache,
                        fs,
                        object_id,
                        query.connection,
                        path,
                        &self.args,
                        is_remote_path(&spec.identity.location),
                        false,
                    )?),
                };
                if let Validation::Hit(hit) = validation {
                    directory = directory.opened(Arc::clone(&hit.metadata));
                    continue;
                }
            }
            directory = directory.unopened(spec.clone(), Arc::clone(&self.format));
        }
        let mut plan = PlanBinding::from(directory.into_plan()?);
        if !versions.is_empty()
            && let (Some(cache), Some(query), Some(fs)) = (&self.footer, query, filesystem)
        {
            let binding = Arc::new(FooterBinding {
                cache: Arc::clone(cache),
                connection: query.connection,
                args: Arc::clone(&self.args),
                versions,
            });
            fs.footers
                .set(Arc::clone(&binding))
                .map_err(|_| vortex_err!("duplicate footer binding"))?;
            plan = plan.with_object_binding(binding);
        }
        Ok((plan, registered))
    }
}

/// The scheduler spec for a table file: object-store or local-disk read sizing.
pub fn file_spec(path: &str) -> ObjectSpec {
    if is_remote_path(path) {
        ObjectSpec::object_storage(path, None)
    } else {
        ObjectSpec::nvme(path, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reopening_cannot_promote_weak_reads_or_mix_versions() -> VortexResult<()> {
        let weak = ObjectId(1);
        let strong = ObjectId(2);
        let binding = FooterBinding {
            cache: Arc::default(),
            connection: 1,
            args: Arc::default(),
            versions: [weak, strong]
                .map(|id| (id, Validation::Miss(OnceLock::new())))
                .into_iter()
                .collect(),
        };
        let version = |ino| {
            Some(FooterVersion::Local(LocalFileIdentity {
                len: 32,
                mtime_us: 0,
                dev: 1,
                ino,
            }))
        };
        binding.observe(weak, None)?;
        binding.observe(weak, version(1))?;
        assert!(
            matches!(&binding.versions[&weak], Validation::Miss(slot) if matches!(slot.get(), Some(None)))
        );
        binding.observe(strong, version(1))?;
        binding.observe(strong, version(1))?;
        assert!(binding.observe(strong, version(2)).is_err());
        assert!(binding.observe(strong, None).is_err());
        Ok(())
    }
}
