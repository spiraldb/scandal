//! Host routes are installed only for objects touched by an execution.
//! Leases are shared by scans of the same runtime-bound snapshot. A private
//! driver instead owns its routes until the last stream releases the pump.

mod discovery;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::common::Result as DFResult;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::io::{
    CoalesceConfig, IoScheduler, IoScope, ObjectBinding, ObjectId, ObjectIdentity, ObjectSpec,
};
use scandal::kernel::ObjectLatencyProfile;
use scandal_tokio::runtime::ObjectLease;
use scandal_tokio::{IoPumpMetrics, ObjectStoreDriver, ScanRuntime, SharedIoPump};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{Source, TableIo};
use crate::provider::vortex_to_df_err;

#[derive(Debug)]
enum Destination {
    Runtime(Arc<ScanRuntime>),
    Local(Arc<LocalFileDriver>),
    Store(Arc<ObjectStoreDriver>),
}

#[derive(Debug)]
struct Route {
    id: ObjectId,
    _lease: Option<ObjectLease>,
}

#[derive(Debug)]
pub(super) struct Routes {
    source: Source,
    scheduler: Arc<IoScheduler>,
    destination: Destination,
    coalesce: Option<CoalesceConfig>,
    prebound: AtomicBool,
    active: Mutex<FxHashMap<ObjectIdentity, Route>>,
}

impl TableIo {
    pub(super) fn shared(
        source: Source,
        runtime: &Arc<ScanRuntime>,
        coalesce: Option<CoalesceConfig>,
    ) -> Self {
        Self::new(
            source,
            Arc::clone(runtime.pump()),
            Destination::Runtime(Arc::clone(runtime)),
            coalesce,
        )
    }

    pub(super) fn standalone(
        source: Source,
        scheduler: Arc<IoScheduler>,
        coalesce: Option<CoalesceConfig>,
    ) -> Self {
        let (driver, destination): (Arc<dyn HostIoDriver>, _) = match &source {
            Source::Local(_) => {
                let driver = Arc::new(LocalFileDriver::new());
                (
                    Arc::<LocalFileDriver>::clone(&driver),
                    Destination::Local(driver),
                )
            }
            Source::Store { store, .. } => {
                // The pump owns execution, including across caller runtimes.
                let driver = Arc::new(ObjectStoreDriver::new(Arc::clone(store), None));
                (
                    Arc::<ObjectStoreDriver>::clone(&driver),
                    Destination::Store(driver),
                )
            }
        };
        let executor = tokio::runtime::Handle::try_current()
            .ok()
            .filter(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
        Self::new(
            source,
            SharedIoPump::with_executor(scheduler, driver, executor)
                .unwrap_or_else(|_| unreachable!("standalone driver")),
            destination,
            coalesce,
        )
    }

    fn new(
        source: Source,
        pump: Arc<SharedIoPump>,
        destination: Destination,
        coalesce: Option<CoalesceConfig>,
    ) -> Self {
        let routes = Arc::new(Routes {
            source,
            scheduler: Arc::clone(pump.scheduler()),
            destination,
            coalesce,
            prebound: AtomicBool::new(false),
            active: Mutex::default(),
        });
        Self {
            routes,
            pump,
            baseline: IoPumpMetrics::default(),
        }
    }

    pub(crate) fn binding(&self) -> Arc<dyn ObjectBinding> {
        Arc::clone(&self.routes) as Arc<dyn ObjectBinding>
    }

    pub(crate) fn scope(&self) -> IoScope {
        self.scheduler().scope().with_object_binding(self.binding())
    }

    /// An opaque prebuilt plan can use scheduler IDs directly, without
    /// asking a format to bind the file first.
    pub(crate) fn bind_all(&self) -> DFResult<()> {
        if self.routes.prebound.load(Ordering::Acquire) {
            return Ok(());
        }
        for ordinal in 0..self.routes.source.object_count() {
            let spec = self.routes.source.spec(ordinal);
            self.routes
                .bind(self.scheduler(), &spec)
                .map_err(vortex_to_df_err)?;
        }
        self.routes.prebound.store(true, Ordering::Release);
        Ok(())
    }
}

/// Metadata may learn a length after the first route is installed.
fn reconcile_size(first: Option<u64>, second: Option<u64>) -> VortexResult<Option<u64>> {
    if let (Some(a), Some(b)) = (first, second)
        && a != b
    {
        vortex_bail!("inconsistent byte lengths for the same snapshot object: {a} and {b}");
    }
    Ok(first.or(second))
}

impl ObjectBinding for Routes {
    fn bind(&self, scheduler: &Arc<IoScheduler>, object: &ObjectSpec) -> VortexResult<ObjectId> {
        if !Arc::ptr_eq(scheduler, &self.scheduler) {
            vortex_bail!("object binding belongs to a different scheduler");
        }
        self.bind_or_install(object, |ordinal| self.source.spec(ordinal))
    }
}

impl Routes {
    /// A descriptor can come from the immutable table or a freshly checked
    /// discovery response. Both follow the same alias and lease rules.
    fn bind_or_install(
        &self,
        object: &ObjectSpec,
        resolve: impl FnOnce(usize) -> ObjectSpec,
    ) -> VortexResult<ObjectId> {
        let scheduler = &self.scheduler;
        // Publish the ID only once the driver can service it. Registration is
        // synchronous, including the runtime's ownership claim.
        let mut active = self.active.lock();
        if let Some(route) = active.get(&object.identity) {
            if let Some(size) = object.object_len_bytes {
                scheduler.check_object_len(route.id, size)?;
            }
            return Ok(route.id);
        }
        let ordinal = object
            .binding_ordinal
            .filter(|&i| i < self.source.object_count())
            .ok_or_else(|| {
                vortex_err!("missing snapshot location for {}", object.identity.location)
            })?;
        let mut spec = resolve(ordinal);
        if spec.identity != object.identity {
            vortex_bail!("object does not match snapshot entry {ordinal}");
        }
        let size = reconcile_size(spec.object_len_bytes, object.object_len_bytes)?;
        spec.object_len_bytes = size;
        spec.coalesce = self.coalesce;
        let (id, lease) = match (&self.source, &self.destination) {
            (Source::Local(files), Destination::Local(driver)) => {
                let file = &files[ordinal];
                let id =
                    scheduler.register_with_default_latency(spec, ObjectLatencyProfile::nvme());
                driver.insert(id, Arc::clone(file.file()), file.byte_len());
                (id, None)
            }
            (Source::Local(files), Destination::Runtime(runtime)) => {
                let lease = runtime.register_open_file_leased(
                    &files[ordinal],
                    spec.concurrency,
                    self.coalesce,
                );
                (lease.id(), Some(lease))
            }
            (
                Source::Store {
                    store,
                    objects,
                    sidecars,
                    ..
                },
                destination,
            ) => {
                let entry = objects
                    .get(ordinal)
                    .unwrap_or_else(|| &sidecars[ordinal - objects.len()]);
                let path = entry.path().clone();
                match destination {
                    Destination::Store(driver) => {
                        let id = scheduler.register_with_default_latency(
                            spec,
                            ObjectLatencyProfile::object_store(),
                        );
                        if let Some(size) = size {
                            scheduler.check_object_len(id, size)?;
                        }
                        driver.register_path_with_size(id, path, size);
                        (id, None)
                    }
                    Destination::Runtime(runtime) => {
                        let lease = runtime.register_object_store_with_spec_leased(
                            spec,
                            Arc::clone(store),
                            path,
                        )?;
                        (lease.id(), Some(lease))
                    }
                    Destination::Local(_) => vortex_bail!("store object on a local driver"),
                }
            }
            (Source::Local(_), Destination::Store(_)) => {
                vortex_bail!("local file on a store driver")
            }
        };
        active.insert(object.identity.clone(), Route { id, _lease: lease });
        Ok(id)
    }
}

#[cfg(test)]
mod tests {
    use crate::provider::{ScandalObjectEntry, ScandalStorage, ScandalTableConfig};
    use object_store::memory::InMemory;
    use scandal::io::{IoLimits, IoScheduler};
    use scandal_tokio::ScanRuntimeBuilder;
    use std::sync::Arc;

    #[test]
    fn aliases_reconcile_sizes_but_reject_conflicts_and_other_hosts()
    -> Result<(), Box<dyn std::error::Error>> {
        for reverse in [false, true] {
            let runtime = ScanRuntimeBuilder::new().build();
            let mut entries = vec![
                ScandalObjectEntry::new("shared"),
                ScandalObjectEntry::with_size("shared", 1024),
            ];
            if reverse {
                entries.reverse();
            }
            entries.push(ScandalObjectEntry::with_size("shared", 2048));
            entries.push(ScandalObjectEntry::new("other"));
            let storage = ScandalStorage::object_store(Arc::new(InMemory::new()), entries)
                .bind(Some(&runtime));
            let config = ScandalTableConfig::new().with_runtime(Arc::clone(&runtime));
            let specs = storage.object_specs().collect::<Vec<_>>();
            let io = storage.io(&config, None);
            let binding = io.binding();
            let wrong_host = Arc::new(IoScheduler::new(IoLimits::default(), None));
            assert!(binding.bind(&wrong_host, &specs[0]).is_err());
            assert!(
                binding
                    .bind(io.scheduler(), &specs[0].clone().with_binding_ordinal(3))
                    .is_err()
            );
            assert_eq!(runtime.io_router().registered_count(), 0);
            let first = binding.bind(io.scheduler(), &specs[0])?;
            assert_eq!(binding.bind(io.scheduler(), &specs[1])?, first);
            assert_eq!(io.scheduler().object_len(first), Some(1024));
            assert!(binding.bind(io.scheduler(), &specs[2]).is_err());
            assert_eq!(io.scheduler().object_len(first), Some(1024));
            assert_eq!(runtime.io_router().registered_count(), 1);
        }
        Ok(())
    }
}
