use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use allocator_api2::alloc::{AllocError, Allocator, Global, Layout};
use scandal::scan::{Memory, MemoryAccount, Scan, Sources};
use scandal::seam::Object;
use scandal::session::new_scan_session;
use scandal::values::Store;
use tutorial_engine::{count_rows, local_config, open_orders, refunds};
use vortex_array::memory::MemorySessionExt;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::VortexResult;

#[derive(Clone, Debug, Default)]
struct CountingAllocator(Arc<AtomicUsize>);

// SAFETY: delegates to Global with identical layout on allocate and deallocate.
unsafe impl Allocator for CountingAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = Global.allocate(layout)?;
        self.0.fetch_add(ptr.len(), Relaxed);
        Ok(ptr)
    }
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.0.fetch_sub(layout.size(), Relaxed);
        unsafe { Global.deallocate(ptr, layout) }
    }
}

struct PoolAccount(Arc<AtomicUsize>);
impl MemoryAccount for PoolAccount {
    fn grow(&self, bytes: usize) {
        self.0.fetch_add(bytes, Relaxed);
    }
    fn shrink(&self, bytes: usize) {
        self.0.fetch_sub(bytes, Relaxed);
    }
}

fn main() -> VortexResult<()> {
    let alloc = CountingAllocator::default();
    let session = new_scan_session().with_allocator(BufferAllocatorRef::new(alloc.clone()));
    let (file, plan) = open_orders(&session)?;

    let pool_reserved = Arc::new(AtomicUsize::new(0));
    let pool_id = Arc::as_ptr(&pool_reserved) as usize;
    let bank = Memory::shared_accounted(pool_id, 64 << 20, PoolAccount(Arc::clone(&pool_reserved)));
    let store = Store::with_workers(32 << 20, 4);
    let objects = Sources::from(vec![Object {
        name: b"orders.parquet".to_vec(),
        revision: b"v1".to_vec(),
    }]);

    for run in 1..=2 {
        let mut config = local_config(session.clone());
        config.bank = Some(Arc::clone(&bank));
        config.store = Some(Arc::clone(&store));
        config.objects = objects.clone();
        let scan = Scan::open(Arc::clone(&plan), refunds(&plan)?, config)?;
        assert_eq!(count_rows(&scan, &file)?, 2_000);
        let st = scan.stats();
        if run == 2 {
            assert!(st.store_hits > 0);
        }
        println!(
            "run {run}: peak_bytes={}, store_hits={}, alloc_live={}",
            st.peak_bytes,
            st.store_hits,
            alloc.0.load(Relaxed)
        );
    }
    Ok(())
}
