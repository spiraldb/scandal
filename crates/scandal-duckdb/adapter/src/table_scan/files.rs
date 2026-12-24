// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! The first file supplies the table schema. Reuse parsed metadata across
//! binds and multi-file scans on the same connection when the object's
//! validator matches, while never letting PREPARE freeze an unversioned path.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::time::{SystemTime, UNIX_EPOCH};
use vortex_utils::aliases::hash_map::HashMap;

use parking_lot::Mutex;
use scandal::ScanSessionExt;
use scandal::format::{Directory, FileFormat, FooterLayout, OpenedFile};
use scandal::io::{IoScheduler, ObjectId, ObjectRevision, ObjectSpec};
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
struct Query {
    connection: u64,
    active: u64,
}

impl Query {
    fn current(context: cpp::duckdb_client_context) -> Option<Self> {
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
}

/// Bounded LRU of versioned footers per registration (covers multi-file datasets
/// like ClickBench's 100 partitions plus multiple tables without unbounded growth).
const MAX_CACHED_FOOTERS: usize = 1024;

#[derive(Default)]
pub(crate) struct LastFooter(Mutex<FooterCacheState>);

#[derive(Default)]
struct FooterCacheState {
    entries: HashMap<FooterLookupKey, CachedFooter>,
    clock: u64,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct FooterLookupKey {
    connection: u64,
    path: String,
    args: Vec<String>,
}

struct CachedFooter {
    footer: Arc<Footer>,
    last_used: u64,
}

#[derive(Clone, PartialEq, Eq)]
enum FooterVersion {
    Remote(ObjectRevision, u64),
    Local(LocalFileIdentity),
}

/// Minimum age (1 second in microseconds) before a local handle's `(dev, ino, len, mtime)`
/// is trusted as a cache validator, avoiding racy hits against same-size in-place overwrites
/// within a coarse filesystem timestamp tick.
const LOCAL_FOOTER_MIN_AGE_US: i64 = 1_000_000;

fn cacheable_local_version(identity: LocalFileIdentity) -> Option<FooterVersion> {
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
    fn candidate(&self, connection: u64, path: &str, args: &[String]) -> Option<Arc<Footer>> {
        let mut state = self.0.lock();
        state.clock = state.clock.wrapping_add(1);
        let tick = state.clock;
        let entry = state.entries.get_mut(&FooterLookupKey {
            connection,
            path: path.to_owned(),
            args: args.to_vec(),
        })?;
        entry.last_used = tick;
        Some(Arc::clone(&entry.footer))
    }

    fn insert(&self, key: FooterLookupKey, footer: Arc<Footer>) {
        let evicted = {
            let mut state = self.0.lock();
            state.clock = state.clock.wrapping_add(1);
            let tick = state.clock;
            state.entries.insert(
                key,
                CachedFooter {
                    footer,
                    last_used: tick,
                },
            );
            if state.entries.len() > MAX_CACHED_FOOTERS {
                state
                    .entries
                    .iter()
                    .min_by_key(|(_, v)| v.last_used)
                    .map(|(k, _)| k.clone())
                    .and_then(|oldest| state.entries.remove(&oldest))
            } else {
                None
            }
        };
        drop(evicted);
    }
}

struct CachingFileFormat {
    inner: Arc<dyn FileFormat>,
    cache: Arc<LastFooter>,
    filesystem: Weak<DuckDbFileSystem>,
    connection: u64,
    path: String,
    args: Arc<[String]>,
    is_remote: bool,
}

impl fmt::Debug for CachingFileFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachingFileFormat")
            .field("inner", &self.inner)
            .field("path", &self.path)
            .finish()
    }
}

impl FileFormat for CachingFileFormat {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn extension(&self) -> &'static str {
        self.inner.extension()
    }

    fn footer_layout(&self) -> Option<FooterLayout> {
        self.inner.footer_layout()
    }

    fn is_reusable(&self) -> bool {
        false
    }

    fn supports_primary_object_footer_reuse(&self) -> bool {
        self.inner.supports_primary_object_footer_reuse()
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> Pin<Box<dyn Future<Output = VortexResult<OpenedFile>> + Send + 'a>> {
        Box::pin(async move {
            let object_id = io.bind_object(object)?;
            let opened = self.inner.open(object, io).await?;
            if opened.is_reusable()
                && let Some(filesystem) = self.filesystem.upgrade()
            {
                let version = if self.is_remote {
                    filesystem
                        .footer_version(object_id, None)?
                        .map(|(rev, len)| FooterVersion::Remote(rev, len))
                } else {
                    filesystem
                        .local_footer_identity(object_id, None)?
                        .and_then(cacheable_local_version)
                };
                if let Some(version) = version {
                    self.cache.insert(
                        FooterLookupKey {
                            connection: self.connection,
                            path: self.path.clone(),
                            args: self.args.to_vec(),
                        },
                        Arc::new(Footer {
                            metadata: Arc::clone(opened.node()),
                            version,
                        }),
                    );
                }
            }
            Ok(opened)
        })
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
) -> VortexResult<Option<Arc<dyn LazyNode>>> {
    let Some(footer) = cache.candidate(connection, path, args) else {
        return Ok(None);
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
        cacheable_local_version(identity)
    } else {
        filesystem
            .local_footer_identity(object_id, Some(path))?
            .and_then(cacheable_local_version)
    };
    Ok((current.as_ref() == Some(&footer.version)).then(|| Arc::clone(&footer.metadata)))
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
            None
        };
        let metadata = if let Some(hit) = hit {
            hit
        } else {
            let scope = io.scheduler().scope();
            let mut session = scope.session();
            let mut cx = IoContext::new(&scope, &mut session);
            let metadata = io.block_on(format.open(first, &mut cx))?.into_node();
            if let Some((cache, query)) = reuse
                && metadata.is_reusable_metadata()
            {
                let version = if first_is_remote {
                    filesystem
                        .footer_version(lease.id(), None)?
                        .map(|(rev, len)| FooterVersion::Remote(rev, len))
                } else {
                    filesystem
                        .local_footer_identity(lease.id(), None)?
                        .and_then(cacheable_local_version)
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
        if Some(file.query) != Query::current(context) {
            return Err(vortex_err!("file statistics require a fresh query binding"));
        }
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
        let mut uses_caching_hook = false;
        for i in start..self.objects.len() {
            let spec = &self.objects[i];
            let path = &self.paths[i];
            let lease = io.register_object(spec.clone());
            let object_id = lease.id();
            registered.push(lease);

            if let (Some(cache), Some(query), Some(fs)) = (&self.footer, query, filesystem) {
                let is_remote = is_remote_path(&spec.identity.location);
                if let Some(hit) = validate_footer(
                    cache,
                    fs,
                    object_id,
                    query.connection,
                    path,
                    &self.args,
                    is_remote,
                    false,
                )? {
                    directory = directory.opened(hit);
                    continue;
                }
                uses_caching_hook = true;
                let format: Arc<dyn FileFormat> = Arc::new(CachingFileFormat {
                    inner: Arc::clone(&self.format),
                    cache: Arc::clone(cache),
                    filesystem: Arc::downgrade(fs),
                    connection: query.connection,
                    path: path.clone(),
                    args: Arc::clone(&self.args),
                    is_remote,
                });
                directory = directory.unopened(spec.clone(), format);
            } else {
                directory = directory.unopened(spec.clone(), Arc::clone(&self.format));
            }
        }
        let root = if uses_caching_hook {
            directory.into_plan()?
        } else {
            Arc::clone(directory.into_snapshot()?.root())
        };
        let plan = PlanBinding::from(root).with_objects(self.objects.clone());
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
    use scandal::io::{IoLimits, IoScheduler};
    use scandal::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress};
    use scandal::plan::{Emit, Plan};
    use vortex::dtype::{Nullability, PType};

    #[derive(Debug)]
    struct BindingCheckFormat {
        dtype: DType,
    }

    #[derive(Debug)]
    struct EmptyNode {
        dtype: DType,
    }

    impl LazyNode for EmptyNode {
        fn is_reusable_metadata(&self) -> bool {
            true
        }

        fn row_domain(&self) -> scandal::RowDomain {
            scandal::RowDomain::Exact(0)
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn expand<'a>(
            &'a self,
            _request: &'a scandal::format::ExpansionRequest,
            _io: &'a mut IoContext<'_>,
        ) -> Pin<Box<dyn Future<Output = VortexResult<Arc<Plan>>> + Send + 'a>> {
            let plan = Arc::new(Plan::Empty {
                dtype: self.dtype.clone(),
            });
            Box::pin(async move { Ok(plan) })
        }
    }

    impl FileFormat for BindingCheckFormat {
        fn open<'a>(
            &'a self,
            object: &'a ObjectSpec,
            io: &'a mut IoContext<'_>,
        ) -> Pin<Box<dyn Future<Output = VortexResult<OpenedFile>> + Send + 'a>> {
            let dtype = self.dtype.clone();
            Box::pin(async move {
                let _ = io.bind_object(object)?;
                OpenedFile::reusable(Arc::new(EmptyNode { dtype }))
            })
        }
    }

    #[test]
    fn caching_file_format_is_rejected_from_directory_snapshot_and_binds_dynamically()
    -> VortexResult<()> {
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let format: Arc<dyn FileFormat> = Arc::new(CachingFileFormat {
            inner: Arc::new(BindingCheckFormat {
                dtype: dtype.clone(),
            }),
            cache: Arc::new(LastFooter::default()),
            filesystem: Weak::new(),
            connection: 1,
            path: "test.parquet".to_owned(),
            args: Arc::from([]),
            is_remote: false,
        });
        assert!(!format.is_reusable());

        let spec = ObjectSpec::nvme("test.parquet", None);
        assert!(
            Directory::new(dtype.clone())
                .unopened(spec.clone(), Arc::clone(&format))
                .into_snapshot()
                .is_err(),
            "execution-bound CachingFileFormat must never enter a restartable DirectorySnapshot"
        );

        let plan = Directory::new(dtype.clone())
            .unopened(spec.clone(), format)
            .into_plan()?;
        // Running on a fresh scheduler without pre-registering an ObjectId proves
        // CachingFileFormat resolves the object dynamically via io.bind_object(object).
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let _ = scheduler.register(spec);
        let request = ScanRequest::new(None, Emit::project_all(&dtype));
        let scan =
            Scan::builder_with_scheduler(plan, request, scheduler, ScanOrder::Unordered)?.start();
        let mut worker = scan.worker();
        assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
        Ok(())
    }
}
