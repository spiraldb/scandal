// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! The first file supplies the table schema. Reuse its parsed metadata in
//! the binding query, but never let PREPARE freeze an unversioned path.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use scandal::ScanSessionExt;
use scandal::format::{Directory, FileFormat};
use scandal::io::{IoScheduler, ObjectRevision, ObjectSpec};
use scandal::plan::{IoContext, LazyNode};
use vortex::dtype::DType;
use vortex::error::{VortexResult, vortex_err};

use crate::cpp;
use crate::native_io::{DuckDbFileSystem, DuckDbIo, LocalFileIdentity};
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

/// Bounded LRU of versioned single-file footers per registration (covers multi-table
/// workloads such as TPC-H without unbounded growth).
const MAX_CACHED_FOOTERS: usize = 16;

#[derive(Default)]
pub(crate) struct LastFooter(Mutex<VecDeque<Arc<Footer>>>);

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
    key: FooterKey,
}

struct FooterKey {
    connection: u64,
    path: String,
    args: Vec<String>,
    version: FooterVersion,
}

impl LastFooter {
    fn candidate(&self, connection: u64, path: &str, args: &[String]) -> Option<Arc<Footer>> {
        let mut entries = self.0.lock();
        let pos = entries.iter().position(|f| {
            f.key.connection == connection && f.key.path == path && f.key.args == args
        })?;
        let footer = entries.remove(pos)?;
        entries.push_front(Arc::clone(&footer));
        Some(footer)
    }

    fn insert(&self, opened: Arc<Footer>) {
        let evicted = {
            let mut entries = self.0.lock();
            entries.retain(|f| {
                !(f.key.connection == opened.key.connection
                    && f.key.path == opened.key.path
                    && f.key.args == opened.key.args)
            });
            entries.push_front(opened);
            (entries.len() > MAX_CACHED_FOOTERS).then(|| entries.pop_back())
        };
        drop(evicted);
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
    snapshot: Option<BoundSnapshot>,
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
        let lease = io.register_object(first.clone());
        let query = Query::current(context);
        let first_is_remote = is_remote_path(&first.identity.location);
        let reuse = registration.footer.as_ref().zip(query);
        // A format factory can depend on the entire path list. Revalidate
        // only single-file hits and keep subsequent directory members lazy.
        let hit = if let Some((cache, query)) = reuse
            && let [path] = paths
            && let Some(footer) = cache.candidate(query.connection, path, args)
        {
            let current = if first_is_remote {
                filesystem
                    .footer_version(lease.id(), Some(path))?
                    .map(|(rev, len)| FooterVersion::Remote(rev, len))
            } else {
                filesystem
                    .local_footer_identity(lease.id(), Some(path))?
                    .and_then(cacheable_local_version)
            };
            (current.as_ref() == Some(&footer.key.version)).then(|| Arc::clone(&footer.metadata))
        } else {
            None
        };
        let metadata = if let Some(hit) = hit {
            hit
        } else {
            let scope = io.scheduler().scope();
            let mut session = scope.session();
            let mut cx = IoContext::new(&scope, &mut session);
            let metadata = io.block_on(format.open(first, &mut cx))?;
            if let Some((cache, query)) = reuse
                && let [path] = paths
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
                    cache.insert(Arc::new(Footer {
                        metadata: Arc::clone(&metadata),
                        key: FooterKey {
                            connection: query.connection,
                            path: path.clone(),
                            args: args.to_vec(),
                            version,
                        },
                    }));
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
                metadata,
                reader,
            })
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
                snapshot,
            },
            dtype,
            rows,
        ))
    }

    pub(super) fn snapshot(&self) -> Option<&dyn LazyNode> {
        self.snapshot.as_ref().map(|file| file.metadata.as_ref())
    }

    pub(super) fn plan(
        &self,
        context: cpp::duckdb_client_context,
        dtype: DType,
        estimate: u64,
    ) -> VortexResult<PlanBinding> {
        let mut directory = Directory::new(dtype).with_unopened_rows(estimate);
        let mut remaining = self.objects.as_slice();
        if let Some(file) = &self.snapshot {
            // Reopening could invalidate decisions already made by DuckDB.
            if Some(file.query) != Query::current(context) {
                return Err(vortex_err!("file statistics require a fresh query binding"));
            }
            directory = directory.opened(Arc::clone(&file.metadata));
            remaining = &remaining[1..];
        }
        for spec in remaining {
            directory = directory.unopened(spec.clone(), Arc::clone(&self.format));
        }
        let snapshot = directory.into_snapshot()?;
        let plan =
            PlanBinding::from(Arc::clone(snapshot.root())).with_objects(self.objects.clone());
        Ok(match &self.snapshot {
            // SAFETY: the table execution owns the reader and completes all
            // requests before the query's client context can be released.
            Some(snapshot) => plan.with_reader(unsafe { snapshot.reader.for_execution(context) }),
            None => plan,
        })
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
