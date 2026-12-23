//! Table snapshot descriptors and their host binding. Physical identities are
//! fixed before the first open, including when a runtime is attached later.

mod routes;

use std::sync::{Arc, OnceLock};

use datafusion::execution::TaskContext;
use object_store::ObjectStore;
use scandal::format::{FileCatalog, FileFormat};
use scandal::io::{CoalesceConfig, IoLimits, IoScheduler, MetadataCache, ObjectSpec};
use scandal_tokio::runtime::{LocalFileSnapshot, StoreNamespace};
use scandal_tokio::{IoPumpMetrics, ScanRuntime, SharedIoPump};
use vortex_error::{VortexResult, vortex_err};

use super::{ScandalObjectEntry, ScandalTableConfig};
use routes::Routes;

#[derive(Clone, Debug)]
enum Source {
    Local(Arc<[LocalFileSnapshot]>),
    Store {
        store: Arc<dyn ObjectStore>,
        namespace: SnapshotNamespace,
        objects: Arc<[ScandalObjectEntry]>,
        sidecars: Arc<[ScandalObjectEntry]>,
    },
}

/// Keep unversioned data and sidecars local to one table snapshot. A new
/// provider may see a different size or bytes at exactly the same path.
#[derive(Clone, Debug)]
pub(crate) struct SnapshotNamespace {
    store: StoreNamespace,
    unversioned: StoreNamespace,
}

/// Physical files of a table, in the order used by its layout. Use
/// [`Self::object_specs`] to build a custom layout over these exact objects.
#[derive(Clone, Debug)]
pub struct ScandalStorage {
    source: Source,
    binding: Option<Arc<Binding>>,
    standalone_metadata_cache: Arc<MetadataCache>,
}

#[derive(Debug)]
struct Binding {
    runtime: Arc<ScanRuntime>,
    routes: OnceLock<TableIo>,
}

/// Shared with streams so dropping a provider does not detach active reads.
#[derive(Clone, Debug)]
pub(crate) struct TableIo {
    pub(crate) pump: Arc<SharedIoPump>,
    baseline: IoPumpMetrics,
    routes: Arc<Routes>,
}

impl TableIo {
    /// Traffic during this binding, including concurrent users of the same
    /// runtime. Peak lag and concurrency are lifetime gauges of the pump.
    pub(crate) fn metrics(&self) -> IoPumpMetrics {
        let mut metrics = self.pump.metrics();
        metrics.pump_wakes = metrics.pump_wakes.saturating_sub(self.baseline.pump_wakes);
        metrics.physical_gets = metrics
            .physical_gets
            .saturating_sub(self.baseline.physical_gets);
        metrics.bytes_read = metrics.bytes_read.saturating_sub(self.baseline.bytes_read);
        metrics.wake_to_dispatch_ns_sum = metrics
            .wake_to_dispatch_ns_sum
            .saturating_sub(self.baseline.wake_to_dispatch_ns_sum);
        metrics
    }

    pub(crate) fn scheduler(&self) -> &Arc<IoScheduler> {
        self.pump.scheduler()
    }
}

impl ScandalStorage {
    /// No data files or auxiliary objects, for a directly supplied plan.
    #[must_use]
    pub fn empty() -> Self {
        Self::local_files([])
    }

    /// Read the declared type from the first data object through this snapshot.
    pub async fn infer_dtype(
        &self,
        reader: &dyn FileFormat,
        config: &ScandalTableConfig,
    ) -> datafusion::common::Result<vortex_array::dtype::DType> {
        let object = self.object_specs().next().ok_or_else(|| {
            datafusion::common::DataFusionError::Plan(
                "cannot infer schema without data files".into(),
            )
        })?;
        let _guard = config
            .runtime
            .as_ref()
            .map(|runtime| runtime.acquire_io_guard());
        let storage = self.clone().bind(config.runtime.as_ref());
        let io = storage.io(config, config.effective_coalesce(self));
        Ok(io.open(reader, object).await?.dtype().clone())
    }

    /// Already opened files. Reads keep referring to these handles after a rename.
    #[must_use]
    pub fn local_files(files: impl Into<Arc<[LocalFileSnapshot]>>) -> Self {
        Self {
            source: Source::Local(files.into()),
            binding: None,
            standalone_metadata_cache: Arc::new(MetadataCache::new()),
        }
    }

    /// Scope paths and revisions to the backing store instance.
    #[must_use]
    pub fn object_store(
        store: Arc<dyn ObjectStore>,
        objects: impl Into<Arc<[ScandalObjectEntry]>>,
    ) -> Self {
        let namespace = StoreNamespace::for_store(&store);
        Self::in_namespace(store, objects, namespace)
    }

    /// Share pinned data across store instances or process restarts only
    /// when the caller can name a common, immutable object namespace.
    /// Unversioned objects must stay immutable during use and are never
    /// deduplicated across independently constructed tables.
    #[must_use]
    pub fn in_namespace(
        store: Arc<dyn ObjectStore>,
        objects: impl Into<Arc<[ScandalObjectEntry]>>,
        namespace: StoreNamespace,
    ) -> Self {
        Self {
            source: Source::Store {
                store,
                namespace: SnapshotNamespace {
                    store: namespace,
                    unversioned: StoreNamespace::isolated(),
                },
                objects: objects.into(),
                sidecars: Arc::from([]),
            },
            binding: None,
            standalone_metadata_cache: Arc::new(MetadataCache::new()),
        }
    }

    /// Attach auxiliary objects to this snapshot without adding data partitions.
    pub fn with_sidecars(mut self, entries: Arc<[ScandalObjectEntry]>) -> VortexResult<Self> {
        let Source::Store { sidecars, .. } = &mut self.source else {
            return Err(vortex_err!("sidecar objects require object storage"));
        };
        *sidecars = entries;
        self.binding = None;
        Ok(self)
    }

    /// Descriptors for the auxiliary objects in registration order.
    pub fn sidecar_specs(&self) -> impl Iterator<Item = ObjectSpec> + '_ {
        (self.num_files()..self.source.object_count()).map(|i| self.source.spec(i))
    }

    pub(crate) fn bind(mut self, runtime: Option<&Arc<ScanRuntime>>) -> Self {
        if let (Some(bound), Some(runtime)) = (&self.binding, runtime)
            && Arc::ptr_eq(&bound.runtime, runtime)
        {
            return self;
        }
        self.binding = runtime.map(|runtime| {
            Arc::new(Binding {
                runtime: Arc::clone(runtime),
                routes: OnceLock::new(),
            })
        });
        self
    }

    /// Total known size of the data files.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        match &self.source {
            Source::Local(files) => files.iter().map(LocalFileSnapshot::byte_len).sum(),
            Source::Store { objects, .. } => {
                objects.iter().filter_map(ScandalObjectEntry::size).sum()
            }
        }
    }

    /// Number of data files, excluding sidecars.
    #[must_use]
    pub fn num_files(&self) -> usize {
        match &self.source {
            Source::Local(files) => files.len(),
            Source::Store { objects, .. } => objects.len(),
        }
    }

    /// Whether reads use local file handles.
    #[must_use]
    pub const fn is_local(&self) -> bool {
        matches!(self.source, Source::Local(_))
    }

    /// Iterate over the same descriptors used for registration without opening files.
    pub fn object_specs(&self) -> impl ExactSizeIterator<Item = ObjectSpec> + '_ {
        (0..self.num_files()).map(|i| self.source.spec(i))
    }

    /// The snapshot can outlive this provider and rebind to another runtime.
    /// Keep only metadata here. Local handles stay in the host.
    pub(super) fn catalog(&self, format: Arc<dyn FileFormat>) -> Arc<dyn FileCatalog> {
        let files = match &self.source {
            Source::Local(_) => Descriptors::Local(self.object_specs().collect()),
            Source::Store {
                objects, namespace, ..
            } => Descriptors::Store {
                objects: Arc::clone(objects),
                namespace: namespace.clone(),
            },
        };
        Arc::new(Catalog { files, format })
    }

    pub(crate) fn io(
        &self,
        config: &ScandalTableConfig,
        coalesce: Option<CoalesceConfig>,
    ) -> TableIo {
        self.io_for_task(config, coalesce, None)
    }

    pub(crate) fn io_for_task(
        &self,
        config: &ScandalTableConfig,
        coalesce: Option<CoalesceConfig>,
        task: Option<&TaskContext>,
    ) -> TableIo {
        if let Some(binding) = &self.binding {
            // A runtime shares one coalescer per object. A point probe that
            // happens to start first must not set the policy for later scans.
            let mut io = binding
                .routes
                .get_or_init(|| {
                    TableIo::shared(
                        self.source.clone(),
                        &binding.runtime,
                        config.effective_coalesce(self),
                    )
                })
                .clone();
            io.baseline = io.pump.metrics();
            return io;
        }
        let limits = config.io_limits.unwrap_or_else(|| {
            if self.is_local() {
                IoLimits::unlimited()
            } else if self.num_files() > 1 {
                IoLimits::new(self.num_files().clamp(4, 32) * 32 * 1024 * 1024, 192)
            } else {
                IoLimits::default()
            }
        });
        let scheduler = Arc::new(
            IoScheduler::new(limits, config.budget_for_task(task))
                .with_metadata_cache(Arc::clone(&self.standalone_metadata_cache)),
        );
        TableIo::standalone(self.source.clone(), scheduler, coalesce)
    }
}

impl Source {
    fn object_count(&self) -> usize {
        match self {
            Self::Local(files) => files.len(),
            Self::Store {
                objects, sidecars, ..
            } => objects.len() + sidecars.len(),
        }
    }

    fn spec(&self, index: usize) -> ObjectSpec {
        match self {
            Self::Local(files) => ObjectSpec::new(
                files[index].identity().clone(),
                128,
                None,
                Some(files[index].byte_len()),
            ),
            Self::Store {
                objects,
                namespace,
                sidecars,
                ..
            } => objects
                .get(index)
                .unwrap_or_else(|| &sidecars[index - objects.len()])
                .spec(namespace, None),
        }
        .with_binding_ordinal(index)
    }
}

#[derive(Debug)]
enum Descriptors {
    Local(Arc<[ObjectSpec]>),
    Store {
        objects: Arc<[ScandalObjectEntry]>,
        namespace: SnapshotNamespace,
    },
}

#[derive(Debug)]
struct Catalog {
    files: Descriptors,
    format: Arc<dyn FileFormat>,
}

impl FileCatalog for Catalog {
    fn file_count(&self) -> usize {
        match &self.files {
            Descriptors::Local(files) => files.len(),
            Descriptors::Store { objects, .. } => objects.len(),
        }
    }

    fn file(&self, ordinal: usize) -> VortexResult<(ObjectSpec, Arc<dyn FileFormat>)> {
        let spec = match &self.files {
            Descriptors::Local(files) => files.get(ordinal).cloned(),
            Descriptors::Store { objects, namespace } => objects
                .get(ordinal)
                .map(|file| file.spec(namespace, None).with_binding_ordinal(ordinal)),
        }
        .ok_or_else(|| vortex_err!("catalog file {ordinal} is out of range"))?;
        Ok((spec, Arc::clone(&self.format)))
    }
}

impl ScandalObjectEntry {
    pub(crate) fn spec(
        &self,
        namespace: &SnapshotNamespace,
        coalesce: Option<CoalesceConfig>,
    ) -> ObjectSpec {
        let scope = if self.revision().is_pinned() {
            &namespace.store
        } else {
            &namespace.unversioned
        };
        ObjectSpec::new(
            scope.scope(self.object_identity()),
            128,
            coalesce,
            self.size(),
        )
    }
}
