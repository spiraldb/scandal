//! DataFusion [`MemoryPool`] integration for process-wide [`ScanRuntime`] memory accounting.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use parking_lot::Mutex;
use scandal::host::IoPumpMode;
use scandal::{HostMemoryAccountant, IoLimits, ScanRuntime, ScanRuntimeBuilder};
use vortex_error::{VortexResult, vortex_err};

/// Bridges a DataFusion [`MemoryPool`] (`FairSpillPool` / `GreedyMemoryPool`) into `scandal`'s
/// [`HostMemoryAccountant`] so every live in-flight and cached raw segment byte is tracked inside
/// DataFusion's unified memory reservation system with zero lock held across async waits.
pub struct DataFusionMemoryAccountant {
    reservation: Mutex<MemoryReservation>,
    tracked_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
}

impl fmt::Debug for DataFusionMemoryAccountant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataFusionMemoryAccountant")
            .field("reserved_bytes", &self.reserved_bytes())
            .field("peak_bytes", &self.peak_bytes())
            .finish()
    }
}

impl DataFusionMemoryAccountant {
    /// Registers a named [`MemoryConsumer`] on `pool` and returns an `Arc<Self>` ready for
    /// [`scandal::SegmentBudget::with_accountant`] or [`ScanRuntimeBuilder::with_accountant`].
    #[must_use]
    pub fn new(pool: &Arc<dyn MemoryPool>, consumer_name: impl Into<String>) -> Arc<Self> {
        let reservation = MemoryConsumer::new(consumer_name).register(pool);
        Self::from_reservation(reservation)
    }

    /// Wraps an existing DataFusion [`MemoryReservation`].
    #[must_use]
    pub fn from_reservation(reservation: MemoryReservation) -> Arc<Self> {
        let initial = reservation.size();
        Arc::new(Self {
            reservation: Mutex::new(reservation),
            tracked_bytes: AtomicUsize::new(initial),
            peak_bytes: AtomicUsize::new(initial),
        })
    }

    /// Builds a shareable [`ScanRuntime`] backed by `pool` (`budget_bytes` ceiling, `io_limits`,
    /// and `pump_mode`).
    #[must_use]
    pub fn build_runtime(
        pool: &Arc<dyn MemoryPool>,
        budget_bytes: usize,
        io_limits: IoLimits,
        pump_mode: IoPumpMode,
    ) -> Arc<ScanRuntime> {
        let accountant = Self::new(pool, "ScanRuntime");
        ScanRuntimeBuilder::new()
            .with_memory_budget_bytes(budget_bytes)
            .with_accountant(accountant)
            .with_io_limits(io_limits)
            .with_pump_mode(pump_mode)
            .build()
    }

    /// Current Host segment bytes reserved against the underlying DataFusion [`MemoryPool`].
    #[inline]
    #[must_use]
    pub fn reserved_bytes(&self) -> usize {
        self.tracked_bytes.load(Ordering::Acquire)
    }

    /// Peak concurrent Host segment bytes observed by this accountant.
    #[inline]
    #[must_use]
    pub fn peak_bytes(&self) -> usize {
        self.peak_bytes.load(Ordering::Acquire)
    }
}

impl HostMemoryAccountant for DataFusionMemoryAccountant {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        if bytes == 0 {
            return Ok(());
        }
        let res = self.reservation.lock();
        res.try_grow(bytes).map_err(|err| {
            vortex_err!("DataFusion MemoryPool rejected {bytes} B segment reservation: {err}")
        })?;
        let current = res.size();
        self.tracked_bytes.store(current, Ordering::Release);
        let _ = self.peak_bytes.fetch_max(current, Ordering::Relaxed);
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let res = self.reservation.lock();
        let to_shrink = bytes.min(res.size());
        if to_shrink > 0 {
            res.shrink(to_shrink);
        }
        self.tracked_bytes.store(res.size(), Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::prelude::SessionContext;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
    use parquet::arrow::ArrowWriter;
    use scandal::host::IoPumpMode;
    use scandal::io::{CoalesceConfig, IoLimits};

    use super::DataFusionMemoryAccountant;
    use crate::{ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn runtime_backed_cloud_table_registers_256k_64k_coalesce_config()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![10_i64, 20, 30, 40]))],
        )?;
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, Arc::clone(&schema), None)?;
        writer.write(&batch)?;
        writer.close()?;
        let file_len = u64::try_from(buf.len())?;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let obj_path = ObjectPath::from("rt_cloud_coalesce.parquet");
        store
            .put(&obj_path, PutPayload::from_bytes(Bytes::from(buf)))
            .await?;

        let pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool> =
            Arc::new(FairSpillPool::new(16 * 1024 * 1024));
        let rt = DataFusionMemoryAccountant::build_runtime(
            &pool,
            8 * 1024 * 1024,
            IoLimits::object_storage(),
            IoPumpMode::SharedRuntime,
        );

        let cfg = ScandalTableConfig::new().with_runtime(Arc::clone(&rt));
        let provider = ScandalTableProvider::try_from_object_store(
            ScandalFormat::Parquet,
            Arc::clone(&store),
            vec![ScandalObjectEntry::with_size(obj_path.clone(), file_len)],
            cfg,
        )
        .await?;

        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(provider))?;
        let out = ctx.sql("SELECT SUM(id) FROM t").await?.collect().await?;
        assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);

        let meta = store.head(&obj_path).await?;
        let ident = crate::provider::object_identity_from_meta(&meta);
        let oid = rt.register_object_store_with_spec(
            scandal::ObjectSpec::new(ident, 64, None, Some(file_len)),
            Arc::clone(&store),
            obj_path,
        );
        let spec = rt
            .scheduler()
            .registration(oid)
            .ok_or("missing registered ObjectSpec on ScanRuntime")?;
        assert!(
            spec.identity.version.is_some(),
            "ScanRuntime-backed cloud tables must register a versioned ObjectIdentity!"
        );
        assert_eq!(
            spec.coalesce,
            Some(
                CoalesceConfig::new(256 * 1024, 16 * 1024 * 1024).with_unconditional_gap(64 * 1024),
            ),
            "ScanRuntime-backed cloud tables must register 256 KiB / 64 KiB CoalesceConfig!"
        );
        Ok(())
    }
}
