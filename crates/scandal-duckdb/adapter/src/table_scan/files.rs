// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! The first file supplies the table schema. Reuse its parsed metadata in
//! the binding query, but never let PREPARE freeze an unversioned path.

use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use scandal::format::{Directory, FileFormat};
use scandal::io::{ObjectRevision, ObjectSpec};
use scandal::plan::{IoCx, LazyNode};
use vortex::dtype::DType;
use vortex::error::{VortexResult, vortex_err};

use crate::PlanBinding;
use crate::cpp;
use crate::native_io::{DuckDbFileSystem, DuckDbIo};
use crate::scan_v3::is_remote_path;
use crate::table_function::Cardinality;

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

/// One reusable first file per registration. Prepared statements retain only
/// a weak reference. Eviction always falls back to normal lazy discovery.
#[derive(Default)]
pub(crate) struct LastFooter(Mutex<Option<Arc<Footer>>>);

struct Footer {
    metadata: Arc<dyn LazyNode>,
    // Without a key, only the originating query may use this entry.
    key: Option<FooterKey>,
}

struct FooterKey {
    connection: u64,
    path: String,
    args: Vec<String>,
    version: (ObjectRevision, u64),
}

impl LastFooter {
    fn candidate(&self, connection: u64, path: &str, args: &[String]) -> Option<Arc<Footer>> {
        let footer = self.0.lock().clone()?;
        let key = footer.key.as_ref()?;
        (key.connection == connection && key.path == path && key.args == args).then_some(footer)
    }
}

pub(super) struct BoundFiles {
    format: Arc<dyn FileFormat>,
    objects: Vec<ObjectSpec>,
    first: Option<(Query, Weak<Footer>)>,
}

impl BoundFiles {
    pub(super) fn bind(
        format: Arc<dyn FileFormat>,
        paths: &[String],
        args: &[String],
        context: cpp::duckdb_client_context,
        io: &DuckDbIo,
        fs: &DuckDbFileSystem,
        cache: Option<&LastFooter>,
    ) -> VortexResult<(Self, DType, Cardinality)> {
        let objects: Vec<_> = paths.iter().map(|path| file_spec(path)).collect();
        let first = objects
            .first()
            .ok_or_else(|| vortex_err!("a file scan needs at least one file"))?;
        let lease = io.register_object(first.clone());
        let reuse = cache
            .filter(|_| is_remote_path(&first.identity.location))
            .and_then(|cache| Query::current(context).map(|query| (cache, query)));
        // A format factory can depend on the entire path list. Revalidate
        // only single-file hits and keep subsequent directory members lazy.
        let hit = if let Some((cache, query)) = reuse
            && let [path] = paths
            && let Some(footer) = cache.candidate(query.connection, path, args)
            && let Some(version) = fs.footer_version(lease.id(), Some(path))?
            && footer
                .key
                .as_ref()
                .is_some_and(|key| key.version == version)
        {
            Some(footer)
        } else {
            None
        };
        let footer = if let Some(hit) = hit {
            hit
        } else {
            let scope = io.scheduler().scope();
            let mut session = scope.session();
            let mut cx = IoCx::new(&scope, &mut session);
            let metadata = io.block_on(format.open(first, &mut cx))?;
            let key = if let Some((_, query)) = reuse
                && let [path] = paths
                && metadata.is_reusable_metadata()
                && let Some(version) = fs.footer_version(lease.id(), None)?
            {
                Some(FooterKey {
                    connection: query.connection,
                    path: path.clone(),
                    args: args.to_vec(),
                    version,
                })
            } else {
                None
            };
            let opened = Arc::new(Footer { metadata, key });
            if let Some((cache, _)) = reuse
                && opened.metadata.is_reusable_metadata()
            {
                let old = cache.0.lock().replace(Arc::clone(&opened));
                drop(old);
            }
            opened
        };
        let dtype = footer.metadata.dtype().clone();
        let estimate = footer.metadata.row_domain().estimated_rows().max(1);
        let first = reuse
            .filter(|_| footer.metadata.is_reusable_metadata())
            .map(|(_, query)| (query, Arc::downgrade(&footer)));
        Ok((
            Self {
                format,
                objects,
                first,
            },
            dtype,
            Cardinality::Estimate(estimate),
        ))
    }

    pub(super) fn plan(
        &self,
        context: cpp::duckdb_client_context,
        dtype: DType,
        estimate: u64,
    ) -> VortexResult<PlanBinding> {
        let mut directory = Directory::new(dtype).with_unopened_rows(estimate);
        let mut remaining = self.objects.as_slice();
        if let Some((bound, first)) = &self.first
            && Some(*bound) == Query::current(context)
            && let Some(footer) = first.upgrade()
        {
            directory = directory.opened(Arc::clone(&footer.metadata));
            remaining = &remaining[1..];
        }
        for spec in remaining {
            directory = directory.unopened(spec.clone(), Arc::clone(&self.format));
        }
        let snapshot = directory.into_snapshot()?;
        Ok(PlanBinding::from(Arc::clone(snapshot.root())).with_objects(self.objects.clone()))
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
