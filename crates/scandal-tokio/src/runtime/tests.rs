//! Unit tests for [`ScanRuntime`], [`RuntimeIoRouter`], and [`ObjectLease`](super::ObjectLease).

#![allow(clippy::expect_used)]
use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::process;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use object_store::chunked::ChunkedStore;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use object_store::{ObjectStore, ObjectStoreExt};
use parking_lot::Mutex;
use vortex_buffer::Alignment;
use vortex_error::SharedVortexResult;

use scandal::host::{HostIoDriver, IoDriverMode, MemoryObjectDriver};
use scandal::io::{
    ByteRead, CoalesceConfig, DispatchPriority, FetchPriority, IoIntent, IoScheduler,
    MemoryPlacement, ObjectId, ObjectIdentity, ObjectRevision, ObjectSpec, PhysicalRead,
    PhysicalReadId, PhysicalReadResult, ReadTarget,
};
use scandal::kernel::ObjectLatencyProfile;

use super::{ObjectLease, RuntimeBlockCache, RuntimeIoRouter, ScanRuntime};
use crate::object_store_driver::object_revision;

// Force the last old lease to drop exactly when the new route is being installed.
#[derive(Debug)]
struct ReplacingDriver {
    previous: Mutex<Option<ObjectLease>>,
    memory: MemoryObjectDriver,
}

impl HostIoDriver for ReplacingDriver {
    fn mode(&self) -> IoDriverMode {
        drop(self.previous.lock().take());
        IoDriverMode::Sync
    }

    fn execute_read_sync(
        &self,
        pr: &PhysicalRead,
    ) -> Option<SharedVortexResult<PhysicalReadResult>> {
        self.memory.execute_read_sync(pr)
    }

    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        self.memory.execute_read(pr)
    }

    fn drive_sync(
        &self,
        scheduler: &IoScheduler,
        max_batch: usize,
    ) -> vortex_error::VortexResult<usize> {
        self.memory.drive_sync(scheduler, max_batch)
    }
}

#[test]
fn dropping_old_lease_during_route_install_preserves_new_reads() {
    let runtime = ScanRuntime::new(1024 * 1024);
    let spec = ObjectSpec::nvme("replacement", Some(4));
    let first = runtime.register_memory_object_leased(spec.clone(), vec![42; 4].into());
    let id = first.id();
    let memory = MemoryObjectDriver::new();
    memory.insert(id, vec![42; 4].into());
    let driver = Arc::new(ReplacingDriver {
        previous: Mutex::new(Some(first)),
        memory,
    });
    let next = runtime
        .register_custom_object_leased(spec.clone(), driver)
        .expect("compatible scheduler");
    assert_eq!(id, next.id());

    assert_live_read(&runtime, id);
    drop(next);
    assert_eq!(runtime.io_router().memory_driver().registered_count(), 0);
    assert!(runtime.scheduler().registration(id).is_none());
    let replacement = runtime.register_memory_object_leased(spec, vec![42; 4].into());
    assert_ne!(id, replacement.id());
}

#[test]
fn persistent_registration_survives_last_lease_in_either_order() {
    for raw_first in [false, true] {
        let runtime = ScanRuntime::new(1024 * 1024);
        let spec = ObjectSpec::nvme("shared", Some(4));
        let raw = || runtime.register_memory_object(spec.clone(), vec![42; 4].into());
        let scoped = || runtime.register_memory_object_leased(spec.clone(), vec![42; 4].into());
        let (id, lease) = if raw_first {
            (raw(), scoped())
        } else {
            let lease = scoped();
            (raw(), lease)
        };
        assert_eq!(lease.id(), id);
        drop(lease);
        assert_live_read(&runtime, id);
        assert!(runtime.unregister_object(id));
        assert!(runtime.lease_object(id, Some(4)).is_none());
        assert!(runtime.scheduler().registration(id).is_none());
        assert_eq!(runtime.io_router().registered_count(), 0);
    }
}

#[test]
fn unregister_releases_shared_pin_without_revoking_live_lease() {
    let runtime = ScanRuntime::new(1024 * 1024);
    let spec = ObjectSpec::nvme("shared", Some(4));
    let lease = runtime.register_memory_object_leased(spec, vec![42; 4].into());
    let id = lease.clone().into_raw();
    assert_eq!(lease.clone().into_raw(), id);
    assert!(runtime.unregister_object(id));
    assert!(!runtime.unregister_object(id));
    assert_live_read(&runtime, id);
    drop(lease);
    assert!(runtime.scheduler().registration(id).is_none());
    assert_eq!(runtime.io_router().registered_count(), 0);
}

fn assert_live_read(runtime: &ScanRuntime, id: ObjectId) {
    let scheduler = runtime.scheduler();
    let scope = scheduler.scope();
    let mut session = scope.session();
    let _ = session.submit(
        ReadTarget::new(id, ByteRead::range(0, 4)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    scope.flush(&mut session);
    assert_eq!(
        runtime
            .io_router()
            .drive_sync(scheduler, 1)
            .expect("compatible scheduler"),
        1
    );
    let mut out = Vec::new();
    assert_eq!(session.poll_completions(&mut out), 1);
    assert_eq!(
        out[0]
            .result
            .as_ref()
            .expect("live read")
            .as_host()
            .as_slice(),
        &[42; 4]
    );
}

#[test]
fn object_lease_unregisters_scheduler_closes_local_driver_and_drops_weak_object_store() {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let suffix = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let tmp_path = env::temp_dir().join(format!(
        "scandal_object_lease_{}_{suffix}.bin",
        process::id()
    ));
    {
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)
            .expect("create temp file");
        f.write_all(&[0x55; 8192]).expect("write temp file");
    }

    let runtime = ScanRuntime::new(16 * 1024 * 1024);

    // 1. Refcounted local file lease: stays registered across clone drop, unregisters on final drop.
    let lease1 = runtime
        .register_local_file_leased(&tmp_path, 8, Some(CoalesceConfig::nvme()))
        .expect("register_local_file_leased");
    let file_id = lease1.id();
    assert_eq!(lease1.byte_len(), Some(8192));
    assert!(runtime.scheduler().registration(file_id).is_some());
    assert_eq!(runtime.io_router().local_driver().registered_count(), 1);

    let lease2 = lease1.clone();
    drop(lease1);
    assert!(runtime.scheduler().registration(file_id).is_some());
    assert_eq!(runtime.io_router().local_driver().registered_count(), 1);

    drop(lease2);
    assert!(runtime.scheduler().registration(file_id).is_none());
    assert_eq!(runtime.io_router().local_driver().registered_count(), 0);
    assert_eq!(runtime.io_router().registered_count(), 0);
    let _ = fs::remove_file(&tmp_path);

    // 2. Weak<ObjectStoreDriver>: dropping ObjectLease releases the ObjectStore immediately!
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let weak_store = Arc::downgrade(&store);
    let store_lease = runtime
        .register_object_store_path_leased(
            store,
            ObjectPath::from("part-0.vortex"),
            Some(4096),
            16,
            Some(CoalesceConfig::object_store()),
        )
        .expect("register");
    let store_obj_id = store_lease.id();
    assert_eq!(runtime.io_router().live_store_driver_count(), 1);
    assert!(!runtime.io_router().mode().is_synchronous());
    assert!(weak_store.upgrade().is_some());

    drop(store_lease);
    assert!(runtime.scheduler().registration(store_obj_id).is_none());
    assert_eq!(runtime.io_router().live_store_driver_count(), 0);
    assert!(runtime.io_router().mode().is_synchronous());
    assert!(
        weak_store.upgrade().is_none(),
        "RuntimeIoRouter::store_drivers leaked strong Arc<ObjectStoreDriver> / ObjectStore!"
    );
}

#[test]
fn store_registration_seeds_from_backend_and_keeps_transfer_samples() {
    let runtime = ScanRuntime::new(1024 * 1024);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let register = |coalesce| {
        runtime
            .register_object_store_path_leased(
                Arc::clone(&store),
                ObjectPath::from("sample.bin"),
                Some(4096),
                16,
                Some(coalesce),
            )
            .expect("register")
    };
    let initial = register(CoalesceConfig::nvme());
    let scheduler = runtime.scheduler();
    let seed = ObjectLatencyProfile::object_store();
    assert_eq!(scheduler.latency_profile(initial.id()), Some(seed));
    scheduler.observe_transfer_sample_ns(initial.id(), 0, 1_000_000, 2_000_000, 4096);
    let learned = scheduler.latency_profile(initial.id()).expect("registered");
    assert_ne!(learned.rtt_ns, seed.rtt_ns);
    assert_ne!(
        learned.bandwidth_bytes_per_sec,
        seed.bandwidth_bytes_per_sec
    );
    let reopened = register(CoalesceConfig::object_store());
    assert_eq!(reopened.id(), initial.id());
    assert_eq!(scheduler.latency_profile(reopened.id()), Some(learned));
}

#[tokio::test(start_paused = true)]
async fn only_successful_storage_misses_train_the_transfer_profile() {
    let runtime = ScanRuntime::builder()
        .with_block_cache(1024 * 1024, 2048)
        .build();
    let path = ObjectPath::from("sample.bin");
    let store = Arc::new(InMemory::new());
    store
        .put(&path, vec![42; 2048].into())
        .await
        .expect("seed store");
    let throttled = Arc::new(ThrottledStore::new(
        ChunkedStore::new(Arc::<InMemory>::clone(&store), 1024),
        ThrottleConfig {
            wait_get_per_call: Duration::from_millis(100),
            wait_get_per_byte: Duration::from_millis(1),
            ..ThrottleConfig::default()
        },
    ));
    let spec = ObjectSpec::object_storage("sample.bin", Some(2048))
        .with_latency_profile(ObjectLatencyProfile::in_memory());
    let identity = spec.identity.clone();
    let object = runtime
        .register_object_store_with_spec(spec, throttled, path.clone())
        .expect("register");
    let scheduler = runtime.scheduler();
    let read = |seq| {
        runtime.io_router().execute_read_with_scheduler(
            PhysicalRead {
                id: PhysicalReadId::pack(object, seq),
                object,
                identity: identity.clone(),
                read: ByteRead::range(128, 64),
                priority: DispatchPriority::Demand,
                placement: MemoryPlacement::Host,
            },
            Some(scheduler),
        )
    };

    // A 64-byte request fetches one whole block. The first chunk arrives after the
    // 100 ms call delay plus 1024 ms. Only the second chunk contributes to throughput.
    let cold = read(1).await.expect("cold read");
    assert_eq!(cold.bytes.as_host().as_slice(), &[42; 64]);
    let profile = scheduler.latency_profile(object).expect("registered");
    assert!((1_124_000_000..=1_130_000_000).contains(&profile.rtt_ns));
    assert!((990..=1000).contains(&profile.bandwidth_bytes_per_sec));

    store.delete(&path).await.expect("remove backing object");
    let warm = read(2).await.expect("cached read");
    assert_eq!(warm.bytes.as_host().as_slice(), &[42; 64]);
    assert_eq!(scheduler.latency_profile(object), Some(profile));

    runtime.clear_caches();
    assert!(read(3).await.is_err());
    assert_eq!(scheduler.latency_profile(object), Some(profile));
}

fn block_read(object: ObjectId, identity: ObjectIdentity, read: ByteRead) -> PhysicalRead {
    PhysicalRead {
        id: PhysicalReadId::pack(object, 1),
        object,
        identity,
        read,
        priority: DispatchPriority::Demand,
        placement: MemoryPlacement::Host,
    }
}

#[test]
fn shared_cache_isolates_reused_object_ids_scopes_and_block_sizes() {
    let cache = Arc::new(RuntimeBlockCache::new(1024, 1024));
    let id = ObjectId(1);
    let read = |identity, block_size, byte| {
        let router = RuntimeIoRouter::with_block_cache(Some((Arc::clone(&cache), block_size)));
        let driver = Arc::new(MemoryObjectDriver::new());
        driver.insert(id, vec![byte; 8].into());
        router
            .register_driver_with_size(id, driver, Some(8))
            .expect("compatible scheduler");
        let request = block_read(id, identity, ByteRead::range(0, 8));
        let result = router
            .execute_read_sync(&request)
            .expect("sync")
            .expect("read");
        assert_eq!(result.bytes.as_host().as_slice(), &[byte; 8]);
    };
    let unversioned = ObjectIdentity::named("file");
    read(unversioned.clone(), 4, 1);
    read(unversioned, 4, 2);
    let mut scoped = ObjectIdentity::immutable("file", "v1");
    read(scoped.clone(), 4, 3);
    scoped.scope = Arc::from([1]);
    read(scoped.clone(), 4, 4);
    // A 4-byte hit for the first 8-byte block would truncate this read.
    read(scoped.clone(), 8, 4);
    scoped.revision = ObjectRevision::immutable("v2");
    read(scoped, 8, 5);
}

#[tokio::test]
async fn versioned_suffix_stays_warm_across_route_retirement() {
    let runtime = ScanRuntime::builder()
        .with_block_cache_tiered(1024, 1024, 4)
        .build();
    let path = ObjectPath::from("file");
    let store = Arc::new(InMemory::new());
    store.put(&path, vec![42; 8].into()).await.expect("seed");
    let identity = ObjectIdentity::immutable("file", "v1");
    let register = |size| {
        runtime
            .register_object_store_with_spec_leased(
                ObjectSpec::new(identity.clone(), 1, None, size),
                Arc::<InMemory>::clone(&store),
                path.clone(),
            )
            .expect("register")
    };
    let first = register(None);
    let old_id = first.id();
    let suffix = block_read(old_id, identity.clone(), ByteRead::suffix(4));
    let result = runtime
        .io_router()
        .execute_read(suffix)
        .await
        .expect("seed tail block");
    assert_eq!(result.bytes.as_host().as_slice(), &[42; 4]);
    drop(result);
    drop(first);
    store.delete(&path).await.expect("remove backing object");

    let second = register(Some(8));
    assert_ne!(old_id, second.id());
    let range = block_read(second.id(), identity, ByteRead::range(4, 4));
    let hit = runtime
        .io_router()
        .execute_read_sync(&range)
        .expect("warm")
        .expect("read");
    assert_eq!(hit.bytes.as_host().as_slice(), &[42; 4]);
    let read = |alignment| {
        runtime
            .io_router()
            .execute_read_sync(&block_read(
                second.id(),
                ObjectIdentity::immutable("file", "v1"),
                ByteRead::range_aligned(5, 2, alignment),
            ))
            .expect("warm subrange")
            .expect("read")
    };
    let slice = read(Alignment::new(1));
    assert_eq!(
        slice.bytes.as_host().as_ptr(),
        hit.bytes.as_host().as_ptr().wrapping_add(1)
    );
    let aligned = read(Alignment::new(64));
    assert!(aligned.bytes.is_aligned_to(Alignment::new(64)));
    assert_eq!(aligned.bytes.as_host().as_slice(), &[42; 2]);
    drop(aligned);
    drop(hit);
    runtime.clear_caches();
    assert_eq!(runtime.budget().resident_bytes(), 4);
    assert_eq!(slice.bytes.as_host().as_slice(), &[42; 2]);
    drop(slice);
    assert_eq!(runtime.budget().resident_bytes(), 0);
}

#[tokio::test]
async fn retired_route_cannot_fill_a_versioned_block_from_an_unconditional_read() {
    let runtime = ScanRuntime::builder()
        .with_block_cache_tiered(1024, 1024, 4)
        .build();
    let path = ObjectPath::from("file");
    let store = Arc::new(InMemory::new());
    store.put(&path, vec![42; 8].into()).await.expect("seed");
    let meta = store.head(&path).await.expect("head");
    let identity = ObjectIdentity::named("file").with_revision(object_revision(&meta));
    let lease = runtime
        .register_object_store_with_spec_leased(
            ObjectSpec::new(identity.clone(), 1, None, Some(8)),
            Arc::<InMemory>::clone(&store),
            path.clone(),
        )
        .expect("register");
    let pending =
        runtime
            .io_router()
            .execute_read(block_read(lease.id(), identity, ByteRead::range(0, 4)));
    drop(lease);
    store.put(&path, vec![99; 8].into()).await.expect("replace");
    assert!(pending.await.is_err());
    assert_eq!(runtime.block_cache_resident_bytes(), 0);
}

#[tokio::test]
async fn retired_route_cannot_reinterpret_an_interior_block_as_a_suffix() {
    let runtime = ScanRuntime::builder()
        .with_block_cache_tiered(1024, 1024, 4)
        .build();
    let path = ObjectPath::from("file");
    let store = Arc::new(InMemory::new());
    store.put(&path, "abcdefgh".into()).await.expect("seed");
    let meta = store.head(&path).await.expect("head");
    let identity = ObjectIdentity::named("file").with_revision(object_revision(&meta));
    let register = |size| {
        runtime
            .register_object_store_with_spec_leased(
                ObjectSpec::new(identity.clone(), 1, None, size),
                Arc::<InMemory>::clone(&store),
                path.clone(),
            )
            .expect("register")
    };
    let read = |id, len| {
        runtime
            .io_router()
            .execute_read(block_read(id, identity.clone(), ByteRead::suffix(len)))
    };
    let first = register(None);
    let bytes = read(first.id(), 8).await.expect("read");
    assert_eq!(bytes.bytes.as_host().as_slice(), b"abcdefgh");
    assert_eq!(runtime.block_cache_resident_bytes(), 8);
    drop(first);

    for len in [4, 7] {
        let conflicting = register(Some(len));
        let err = read(conflicting.id(), 4).await.expect_err("wrong tail");
        assert!(PhysicalReadResult::conflicts(&err), "{err}");
    }
    store.delete(&path).await.expect("remove backing object");
    let correct = register(Some(8));
    let bytes = read(correct.id(), 4).await.expect("cached tail");
    assert_eq!(bytes.bytes.as_host().as_slice(), b"efgh");
}

#[tokio::test]
async fn exact_multiblock_read_caches_only_the_covered_edge_bytes() {
    let runtime = ScanRuntime::builder()
        .with_block_cache_tiered(1024, 1024, 8)
        .build();
    let router = runtime.io_router();
    let store = Arc::new(InMemory::new());
    let path = ObjectPath::from("edges");
    let data: Vec<u8> = (0..32).collect();
    store.put(&path, data.clone().into()).await.expect("seed");
    let register = |identity| {
        runtime
            .register_object_store_with_spec_leased(
                ObjectSpec::new(identity, 1, None, Some(32)),
                Arc::<InMemory>::clone(&store),
                path.clone(),
            )
            .expect("register")
    };
    let identity = ObjectIdentity::immutable("edges", "v1");
    let lease = register(identity.clone());
    let request = |read| block_read(lease.id(), identity.clone(), read);
    let span = ByteRead::range(3, 20);
    let cold = router.execute_read(request(span)).await.expect("cold");
    assert_eq!(cold.bytes.as_host().as_slice(), &data[3..23]);
    assert_eq!(runtime.block_cache_resident_bytes(), 20);
    store.delete(&path).await.expect("remove backing object");

    let expected = |start: u64, len: u32| {
        let offset = usize::try_from(start).expect("small offset");
        &data[offset..offset + len as usize]
    };
    for (start, len) in [(3, 20), (5, 14), (7, 2), (15, 2)] {
        let read = request(ByteRead::range(start, len));
        let hit = router.execute_read(read).await.expect("warm span");
        assert_eq!(hit.bytes.as_host().as_slice(), expected(start, len));
    }

    // Single-block hits also resolve inline on an asynchronous route.
    let alignment = Alignment::new(64);
    for (start, len) in [(3, 1), (4, 3), (17, 5), (22, 1)] {
        let read = request(ByteRead::range_aligned(start, len, alignment));
        let hit = router
            .execute_read_sync(&read)
            .expect("inline hit")
            .expect("read");
        assert!(hit.bytes.is_aligned_to(alignment));
        assert_eq!(hit.bytes.as_host().as_slice(), expected(start, len));
    }

    // A short edge neither earns a hit nor charges twice for async preflight.
    let hits = runtime.block_cache_hits();
    let misses = runtime.block_cache_misses();
    let short = request(ByteRead::range(2, 5));
    assert!(router.execute_read_sync(&short).is_none());
    assert_eq!(runtime.block_cache_misses(), misses);
    assert!(router.execute_read(short).await.is_err());
    assert_eq!(runtime.block_cache_hits(), hits);
    assert_eq!(runtime.block_cache_misses(), misses + 1);

    for (start, len) in [(2, 21), (3, 21), (0, 8), (16, 8)] {
        let read = request(ByteRead::range(start, len));
        assert!(router.execute_read(read).await.is_err(), "{start}+{len}");
    }
    let newer = ObjectIdentity::immutable("edges", "v2");
    let other = register(newer.clone());
    let edge = ByteRead::range(3, 1);
    let mismatched = block_read(other.id(), newer, edge);
    assert!(router.execute_read(mismatched).await.is_err());
    assert!(router.execute_read(request(edge)).await.is_ok());
    runtime.clear_caches();
    assert!(router.execute_read(request(edge)).await.is_err());
    assert!(router.execute_read(request(span)).await.is_err());
}

#[test]
fn adjacent_transfers_keep_both_edges_without_filling_the_gap() {
    let cache = Arc::new(RuntimeBlockCache::new(1024, 1024));
    let router = RuntimeIoRouter::with_block_cache(Some((Arc::clone(&cache), 8)));
    let id = ObjectId(1);
    let driver = Arc::new(MemoryObjectDriver::new());
    let data: Vec<u8> = (0..21).collect();
    driver.insert(id, data.clone().into());
    router
        .register_driver_with_size(id, driver, Some(21))
        .expect("compatible scheduler");
    let read = |start: usize, end: usize| {
        let request = block_read(
            id,
            ObjectIdentity::named("file"),
            ByteRead::range(
                start as u64,
                u32::try_from(end - start).expect("small range"),
            ),
        );
        let result = router
            .execute_read_sync(&request)
            .expect("sync")
            .expect("read");
        assert_eq!(result.bytes.as_host().as_slice(), &data[start..end]);
    };
    read(1, 11);
    read(13, 21);
    // A longer prefix replaces its shorter predecessor. Neither is
    // allowed to evict the suffix of this block under the same key.
    read(1, 12);
    assert_eq!(cache.resident_bytes(), 19);
    let before = cache.stats();
    read(8, 12);
    read(13, 16);
    read(17, 21);
    assert_eq!(cache.stats().hits, before.hits + 3);
    read(11, 14);
    assert_eq!(cache.stats().misses, before.misses + 1);
}

#[tokio::test]
async fn zero_copy_expanded_subrange_and_detach_bounded_publish() {
    let runtime = ScanRuntime::builder()
        .with_block_cache_tiered(1024 * 1024, 1024 * 1024, 64)
        .build();
    let store = Arc::new(InMemory::new());
    let path = ObjectPath::from("zero_copy.bin");
    let data: Vec<u8> = (0_u8..=255).cycle().take(512).collect();
    store.put(&path, data.clone().into()).await.expect("seed");

    let identity = ObjectIdentity::immutable("zero_copy.bin", "v1");
    let lease = runtime
        .register_object_store_with_spec_leased(
            ObjectSpec::new(identity.clone(), 4, None, Some(512)),
            Arc::<InMemory>::clone(&store),
            path,
        )
        .expect("register");
    let router = runtime.io_router();
    let req =
        |off: u64, len: u32| block_read(lease.id(), identity.clone(), ByteRead::range(off, len));

    // 1. Expanded single-block subrange (16 bytes inside block 0 = 0..64):
    //    returned slice must alias the cached block zero-copy.
    let expanded = router.execute_read(req(8, 16)).await.expect("expanded");
    let hit = router
        .execute_read_sync(&req(0, 64))
        .expect("cached block 0")
        .expect("read");
    assert_eq!(expanded.bytes.as_host().as_slice(), &data[8..24]);
    assert_eq!(
        expanded.bytes.as_host().as_ptr(),
        hit.bytes.as_host().as_ptr().wrapping_add(8),
        "expanded subrange must alias the funded cache block zero-copy"
    );
    drop((expanded, hit));

    // 2. Non-detached multi-block publish (2 blocks = 128 bytes, each 50% >= 25%):
    //    cached blocks must alias the published response zero-copy.
    let two_blocks = router.execute_read(req(64, 128)).await.expect("two blocks");
    let b1 = router
        .execute_read_sync(&req(64, 64))
        .expect("cached block 1")
        .expect("read");
    let b2 = router
        .execute_read_sync(&req(128, 64))
        .expect("cached block 2")
        .expect("read");
    assert_eq!(
        b1.bytes.as_host().as_ptr(),
        two_blocks.bytes.as_host().as_ptr(),
        "non-detached multi-block fill must share backing zero-copy"
    );
    assert_eq!(
        b2.bytes.as_host().as_ptr(),
        two_blocks.bytes.as_host().as_ptr().wrapping_add(64)
    );
    drop((two_blocks, b1, b2));

    // 3. Detached large publish (5 blocks = 320 bytes, each 64 * 4 = 256 < 320):
    //    cached blocks must be detached from the 320-byte response allocation.
    let five_blocks = router
        .execute_read(req(192, 320))
        .await
        .expect("five blocks");
    let base = five_blocks.bytes.as_host().as_ptr().addr();
    let span = base..(base + five_blocks.bytes.as_host().len());
    let b3 = router
        .execute_read_sync(&req(192, 64))
        .expect("cached block 3")
        .expect("read");
    assert_eq!(b3.bytes.as_host().as_slice(), &data[192..256]);
    assert!(
        !span.contains(&b3.bytes.as_host().as_ptr().addr()),
        "blocks < 25% of response must detach so retaining one block never pins the large response"
    );
    drop((five_blocks, b3));
    runtime.clear_caches();
    assert_eq!(runtime.budget().resident_bytes(), 0);
}
