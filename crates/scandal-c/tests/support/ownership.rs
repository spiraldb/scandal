//! The final read may outlive all other handles.
use super::{input, open_with, plan_reads};
use scandal_c::*;
use std::alloc::{Layout, alloc, dealloc};
use std::ffi::c_void;
use std::ptr::{from_ref, null, null_mut};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use vortex_error::VortexResult;

#[derive(Default)]
struct Counts {
    releases: AtomicUsize,
    bytes: AtomicUsize,
    peak: AtomicUsize,
}
impl Counts {
    fn ptr(&self) -> *mut c_void {
        from_ref(self).cast_mut().cast()
    }
    fn releases(&self) -> usize {
        self.releases.load(Relaxed)
    }
}
extern "C" fn release(context: *mut c_void) {
    // SAFETY: the test retains every Counts through its final callback.
    unsafe { get(context.cast::<Counts>()) }
        .releases
        .fetch_add(1, Relaxed);
}
extern "C" fn grow(context: *mut c_void, size: usize) {
    // SAFETY: the account points to live atomic counters.
    let c = unsafe { get(context.cast::<Counts>()) };
    let n = c.bytes.fetch_add(size, Relaxed) + size;
    c.peak.fetch_max(n, Relaxed);
}
extern "C" fn shrink(context: *mut c_void, size: usize) {
    // SAFETY: the account points to live atomic counters.
    unsafe { get(context.cast::<Counts>()) }
        .bytes
        .fetch_sub(size, Relaxed);
}
extern "C" fn allocate(context: *mut c_void, size: usize, alignment: usize) -> *mut c_void {
    grow(context, size);
    // SAFETY: the allocator requests a valid nonempty layout.
    unsafe { alloc(Layout::from_size_align_unchecked(size, alignment)).cast() }
}
extern "C" fn deallocate(context: *mut c_void, p: *mut c_void, size: usize, alignment: usize) {
    // SAFETY: the allocation and its original layout are returned exactly once.
    unsafe { dealloc(p.cast(), Layout::from_size_align_unchecked(size, alignment)) }
    shrink(context, size);
}
extern "C" fn clock(_: *mut c_void) -> u64 {
    1
}

#[test]
fn cancelled_read_and_failed_transfers_release_exactly_once() -> VortexResult<()> {
    let [allocations, charges, wakes, buffer] = std::array::from_fn(|_| Counts::default());
    let mut allocator = scandal_allocator {
        context: allocations.ptr(),
        allocate: Some(allocate),
        release: Some(release),
        ..Default::default()
    };
    let mut account = scandal_memory_account {
        context: charges.ptr(),
        grow: Some(grow),
        release: Some(release),
        ..Default::default()
    };
    let mut callbacks = scandal_callbacks {
        context: wakes.ptr(),
        release: Some(release),
        ..Default::default()
    };
    let mut plan = input(1)?;
    // SAFETY: callback contexts and input descriptors live through every release.
    // Each call gets exclusive output slots and each owned handle is returned once.
    unsafe {
        assert!(scandal_session_new(&allocator, null_mut()).is_null());
        assert!(scandal_memory_new(1, &account, null_mut()).is_null());
        assert!(scandal_host_new(&callbacks, null_mut()).is_null());
        assert_eq!(
            (allocations.releases(), charges.releases(), wakes.releases()),
            (0, 0, 0)
        );
        allocator.deallocate = Some(deallocate);
        account.shrink = Some(shrink);
        callbacks.clock = Some(clock);
        let session = scandal_session_new(&allocator, null_mut());
        let memory = scandal_memory_new(1, &account, null_mut());
        assert!(!session.is_null() && !memory.is_null());
        plan.session = get(session).clone();
        scandal_session_free(session);
        let file = scandal_file_ready(&plan);
        let span = scandal_span {
            len: 1,
            ..Default::default()
        };
        let transfer = scandal_buffer {
            release: Some(release),
            owner: buffer.ptr(),
            ..Default::default()
        };
        for len in [0, 1] {
            let load = scandal_load_new(file, null(), null_mut());
            assert!(!load.is_null());
            let mut err = null_mut();
            let ok = scandal_load_supply(load, scandal_span { len, ..span }, &transfer, &mut err);
            assert_eq!(ok, len == 0);
            assert_eq!(err.is_null(), ok);
            scandal_error_free(err);
            scandal_load_free(load);
        }
        assert_eq!(buffer.releases(), 2);
        let load = scandal_load_new(file, null(), null_mut());
        let copied = scandal_buffer {
            len: 1,
            data: &42,
            ..Default::default()
        };
        assert!(scandal_load_supply(load, span, &copied, null_mut()));
        assert!(allocations.peak.load(Relaxed) > 0);
        scandal_load_free(load);
        scandal_file_free(file);
        let scan = open_with(&plan, memory, &callbacks);
        drop(plan);
        scandal_memory_free(memory);
        let worker = plan_reads(scan);
        let read = scandal_scan_next_read(scan);
        assert!(!read.is_null());
        assert!(charges.bytes.load(Relaxed) > 0);
        scandal_scan_cancel(scan, "stop".into());
        scandal_worker_free(worker);
        scandal_scan_free(scan);
        assert_eq!(
            (allocations.releases(), charges.releases(), wakes.releases()),
            (0, 0, 0)
        );
        scandal_read_complete(
            read,
            null(),
            &scandal_buffer {
                data: &42,
                len: 1,
                ..transfer
            },
        );
    }
    assert_eq!(buffer.releases(), 3);
    for c in [&allocations, &charges, &wakes] {
        assert_eq!(c.releases(), 1);
        assert_eq!(c.bytes.load(Relaxed), 0);
    }
    Ok(())
}
