//! Eager registration can learn a file's identity in the first footer read.
//! Keep the provisional registration isolated even when a sibling opens the same path.

use parking_lot::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};

use datafusion::common::{DataFusionError, Result as DFResult};
use scandal::format::FileFormat;
use scandal::io::{IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::kernel::ObjectLatencyProfile;
use scandal::plan::{IoContext, LazyNode};
use scandal_tokio::ObjectStoreDriver;
use vortex_buffer::ByteBuffer;

use super::super::Binding;
use super::{Destination, Routes, Source, TableIo};
use crate::provider::{ScandalObjectEntry, ScandalStorage, resolve_entry_size, vortex_to_df_err};

/// Unregister private probes even on cancellation. Shared runtimes already
/// do this through their ordinary object lease.
struct PrivateProbe<'a> {
    id: ObjectId,
    driver: &'a ObjectStoreDriver,
    scheduler: &'a IoScheduler,
}

impl Drop for PrivateProbe<'_> {
    fn drop(&mut self) {
        self.driver.unregister(self.id);
        self.scheduler.unregister(self.id);
    }
}

impl TableIo {
    pub(in crate::provider) async fn open_entry(
        &self,
        ordinal: usize,
        format: &dyn FileFormat,
    ) -> DFResult<(Option<ScandalObjectEntry>, Arc<dyn LazyNode>)> {
        let source = &self.routes.source;
        let Source::Store {
            store,
            objects,
            namespace,
            ..
        } = source
        else {
            return Ok((None, self.open(format, source.spec(ordinal)).await?));
        };
        let entry = &objects[ordinal];
        if entry.size().is_some() && entry.revision().is_pinned() {
            return Ok((None, self.open(format, source.spec(ordinal)).await?));
        }

        let (entry, tail) = match self.discover(store, entry, format).await? {
            Some((entry, tail)) => (entry, Some(tail)),
            None => (resolve_entry_size(store, entry.clone()).await?, None),
        };

        // The final registration must exist before format code can issue
        // follow-up reads. Only a checked response can supply this identity.
        let spec = entry.spec(namespace, None).with_binding_ordinal(ordinal);
        self.routes
            .bind_or_install(&spec, |_| spec.clone())
            .map_err(vortex_to_df_err)?;
        let opened = self.open_with_tail(format, spec, tail).await?;
        Ok((Some(entry), opened))
    }

    async fn discover(
        &self,
        store: &Arc<dyn object_store::ObjectStore>,
        entry: &ScandalObjectEntry,
        format: &dyn FileFormat,
    ) -> DFResult<Option<(ScandalObjectEntry, ByteBuffer)>> {
        let scheduler = self.scheduler();
        // Leave size unknown on this route so storage sees a suffix even
        // when the supplied size is stale. Check that size after delivery.
        let private;
        let shared;
        let (id, meta) = match &self.routes.destination {
            Destination::Runtime(runtime) => {
                let (lease, meta) = runtime.register_object_store_discovery(
                    Arc::clone(store),
                    entry.path().clone(),
                    entry.revision().clone(),
                    self.routes.coalesce,
                );
                shared = lease;
                (shared.id(), meta)
            }
            Destination::Store(driver) => {
                let probe = ObjectSpec::new(
                    ObjectIdentity::unique(entry.path().as_ref())
                        .with_revision(entry.revision().clone()),
                    1,
                    self.routes.coalesce,
                    None,
                );
                let id = scheduler
                    .register_with_default_latency(probe, ObjectLatencyProfile::object_store());
                private = PrivateProbe {
                    id,
                    driver,
                    scheduler,
                };
                (
                    private.id,
                    driver.register_discovery_path(id, entry.path().clone()),
                )
            }
            Destination::Local(_) => {
                return Err(DataFusionError::Internal(
                    "local discovery on an object store".into(),
                ));
            }
        };
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let Some(bytes) = self
            .pump
            .drive_open(io.read_opening_tail(id, format, entry.size()))
            .await
            .map_err(vortex_to_df_err)?
        else {
            return Ok(None);
        };
        let meta = meta
            .get()
            .ok_or_else(|| DataFusionError::Internal("missing suffix metadata".into()))?;
        Ok(Some((entry.clone().checked_metadata(meta)?, bytes)))
    }
}

impl ScandalStorage {
    /// Publish immutable descriptors only after every open has succeeded.
    /// Transfer their existing runtime leases without re-registering any route.
    pub(in crate::provider) fn finish_registration(
        mut self,
        mut opened: TableIo,
        entries: Vec<Option<ScandalObjectEntry>>,
    ) -> Self {
        if !entries.iter().any(Option::is_some) {
            return self;
        }
        if let Source::Store { objects, .. } = &mut self.source {
            *objects = entries
                .into_iter()
                .zip(objects.iter())
                .map(|(resolved, original)| resolved.unwrap_or_else(|| original.clone()))
                .collect();
        }
        if let Some(binding) = &self.binding {
            let runtime = Arc::clone(&binding.runtime);
            let active = std::mem::take(&mut *opened.routes.active.lock());
            opened.routes = Arc::new(Routes {
                source: self.source.clone(),
                scheduler: Arc::clone(opened.scheduler()),
                destination: Destination::Runtime(Arc::clone(&runtime)),
                coalesce: opened.routes.coalesce,
                prebound: AtomicBool::new(true),
                active: Mutex::new(active),
            });
            self.binding = Some(Arc::new(Binding {
                runtime,
                routes: OnceLock::from(opened),
            }));
        }
        self
    }
}
