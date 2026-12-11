//! Unit tests for [`ScanRuntime`], [`RuntimeIoRouter`], and [`ObjectLease`](super::ObjectLease).

#![allow(clippy::expect_used)]
use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::process;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;

use scandal::host::HostIoDriver;
use scandal::io::CoalesceConfig;

use super::ScanRuntime;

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
    let store_lease = runtime.register_object_store_path_leased(
        store,
        ObjectPath::from("part-0.vortex"),
        Some(4096),
        16,
        Some(CoalesceConfig::object_store()),
    );
    let store_obj_id = store_lease.id();
    assert_eq!(runtime.io_router().live_store_driver_count(), 1);
    assert!(!runtime.io_router().is_synchronous());
    assert!(weak_store.upgrade().is_some());

    drop(store_lease);
    assert!(runtime.scheduler().registration(store_obj_id).is_none());
    assert_eq!(runtime.io_router().live_store_driver_count(), 0);
    assert!(runtime.io_router().is_synchronous());
    assert!(
        weak_store.upgrade().is_none(),
        "RuntimeIoRouter::store_drivers leaked strong Arc<ObjectStoreDriver> / ObjectStore!"
    );
}
