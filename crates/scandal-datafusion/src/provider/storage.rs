//! Table snapshot descriptors and their host binding. Physical identities are
//! fixed before the first open, including when a runtime is attached later.

use std::sync::{Arc, OnceLock};

use object_store::ObjectStore;
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::io::{CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectSpec};
use scandal::kernel::ObjectLatencyProfile;
use scandal_tokio::runtime::{LocalFileSnapshot, ObjectLease, StoreNamespace};
use scandal_tokio::{IoPumpMetrics, ObjectStoreDriver, ScanRuntime, SharedIoPump};

use super::{ScandalObjectEntry, ScandalTableConfig};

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
    pub(crate) objects: Arc<[ObjectId]>,
    baseline: IoPumpMetrics,
    _routes: Arc<[ObjectLease]>,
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
    /// Already opened files. Reads keep referring to these handles after a rename.
    #[must_use]
    pub fn local_files(files: impl Into<Arc<[LocalFileSnapshot]>>) -> Self {
        Self {
            source: Source::Local(files.into()),
            binding: None,
        }
    }

    /// Scope path and version tokens to the backing store instance.
    #[must_use]
    pub fn object_store(
        store: Arc<dyn ObjectStore>,
        objects: impl Into<Arc<[ScandalObjectEntry]>>,
    ) -> Self {
        let namespace = StoreNamespace::for_store(&store);
        Self::in_namespace(store, objects, namespace)
    }

    /// Share versioned data across store instances or process restarts only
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
        }
    }

    #[cfg(feature = "iceberg")]
    pub(super) fn with_sidecars(
        mut self,
        entries: Arc<[ScandalObjectEntry]>,
    ) -> (Self, SnapshotNamespace) {
        let Source::Store {
            sidecars,
            namespace,
            ..
        } = &mut self.source
        else {
            unreachable!("Iceberg object storage")
        };
        *sidecars = entries;
        self.binding = None;
        let namespace = namespace.clone();
        (self, namespace)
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
        (0..self.num_files()).map(|i| match &self.source {
            Source::Local(files) => ObjectSpec::new(
                files[i].identity().clone(),
                128,
                None,
                Some(files[i].byte_len()),
            ),
            Source::Store {
                objects, namespace, ..
            } => objects[i].spec(namespace, None),
        })
    }

    pub(crate) fn io(
        &self,
        config: &ScandalTableConfig,
        coalesce: Option<CoalesceConfig>,
    ) -> TableIo {
        if let Some(binding) = &self.binding {
            // A runtime shares one coalescer per object. A point probe that
            // happens to start first must not set the policy for later scans.
            let mut io = binding
                .routes
                .get_or_init(|| {
                    self.register_runtime(&binding.runtime, config.effective_coalesce(self))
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
        let scheduler = Arc::new(IoScheduler::new(limits, config.build_budget()));
        let mut ids = Vec::with_capacity(self.num_files());
        let driver: Arc<dyn HostIoDriver> = match &self.source {
            Source::Local(files) => {
                let driver = LocalFileDriver::new();
                for file in files.iter() {
                    let len = file.byte_len();
                    let spec = ObjectSpec::new(file.identity().clone(), 128, coalesce, Some(len));
                    let id =
                        scheduler.register_with_default_latency(spec, ObjectLatencyProfile::nvme());
                    driver.insert(id, Arc::clone(file.file()), len);
                    ids.push(id);
                }
                Arc::new(driver)
            }
            Source::Store {
                store,
                namespace,
                objects,
                sidecars,
            } => {
                let driver = ObjectStoreDriver::new(
                    Arc::clone(store),
                    tokio::runtime::Handle::try_current().ok(),
                );
                for entry in objects.iter().chain(sidecars.iter()) {
                    let id = scheduler.register_with_default_latency(
                        entry.spec(namespace, coalesce),
                        ObjectLatencyProfile::object_store(),
                    );
                    driver.register_path_with_revision(id, entry.path().clone(), entry.revision());
                    if ids.len() < objects.len() {
                        ids.push(id);
                    }
                }
                Arc::new(driver)
            }
        };
        TableIo {
            pump: SharedIoPump::new(scheduler, driver),
            objects: ids.into(),
            baseline: IoPumpMetrics::default(),
            _routes: Arc::from([]),
        }
    }

    fn register_runtime(&self, runtime: &ScanRuntime, coalesce: Option<CoalesceConfig>) -> TableIo {
        let routes: Arc<[ObjectLease]> = match &self.source {
            Source::Local(files) => files
                .iter()
                .map(|file| runtime.register_open_file_leased(file, 128, coalesce))
                .collect(),
            Source::Store {
                store,
                namespace,
                objects,
                sidecars,
            } => objects
                .iter()
                .chain(sidecars.iter())
                .map(|entry| {
                    runtime.register_object_store_revision_leased(
                        entry.spec(namespace, coalesce),
                        Arc::clone(store),
                        entry.path().clone(),
                        entry.revision(),
                    )
                })
                .collect(),
        };
        TableIo {
            pump: Arc::clone(runtime.pump()),
            objects: routes
                .iter()
                .take(self.num_files())
                .map(ObjectLease::id)
                .collect(),
            baseline: IoPumpMetrics::default(),
            _routes: routes,
        }
    }
}

impl ScandalObjectEntry {
    pub(crate) fn spec(
        &self,
        namespace: &SnapshotNamespace,
        coalesce: Option<CoalesceConfig>,
    ) -> ObjectSpec {
        let scope = if self.is_versioned() {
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
