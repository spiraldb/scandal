//! Retained callback contexts and host allocation.
use std::alloc::Layout;
use std::ffi::c_void;
use std::ptr::{NonNull, null_mut};
use std::sync::{Arc, OnceLock};

use allocator_api2::alloc::{AllocError, Allocator};
use prost::Message;
use scandal::condition::MayContain;
use scandal::session::BufferPool;
use vortex_array::expr::BoundExpression;
use vortex_array::memory::MemorySessionExt;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{vortex_ensure, vortex_err};
use vortex_expr::proto::ExprSerializeProtoExt;
use vortex_session::{SessionExt, VortexSession};

use crate::ffi::*;
use crate::resources::{Account, scandal_memory_account};

pub type Callback = extern "C" fn(*mut c_void);

#[derive(Debug)]
pub(crate) struct Context {
    pub ptr: *mut c_void,
    release: OnceLock<Callback>,
}

// SAFETY: the host permits callbacks on any thread until release.
unsafe impl Send for Context {}
// SAFETY: the host synchronizes concurrent access to its context.
unsafe impl Sync for Context {}

impl Context {
    /// Transfer ownership only after all initialization succeeds.
    pub fn install<T>(
        ptr: *mut c_void,
        release: Option<Callback>,
        build: impl FnOnce(Arc<Self>) -> T,
    ) -> T {
        let context = Arc::new(Self {
            ptr,
            release: OnceLock::new(),
        });
        let result = build(Arc::clone(&context));
        if let Some(release) = release {
            let _ = context.release.set(release);
        }
        result
    }
}
impl Drop for Context {
    fn drop(&mut self) {
        if let Some(release) = self.release.get() {
            release(self.ptr)
        }
    }
}

type Allocate = extern "C" fn(*mut c_void, usize, usize) -> *mut c_void;
type Deallocate = extern "C" fn(*mut c_void, *mut c_void, usize, usize);

#[repr(C)]
#[derive(Default)]
pub struct scandal_allocator {
    pub context: *mut c_void,
    pub allocate: Option<Allocate>,
    pub deallocate: Option<Deallocate>,
    pub release: Option<Callback>,
}

#[derive(Debug)]
struct HostAllocator {
    context: Arc<Context>,
    allocate: Allocate,
    deallocate: Deallocate,
}

// SAFETY: scandal.h requires correctly aligned, live storage for each allocation.
unsafe impl Allocator for HostAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = if layout.size() == 0 {
            layout.dangling_ptr()
        } else {
            NonNull::new((self.allocate)(self.context.ptr, layout.size(), layout.align()).cast())
                .unwrap_or_else(|| std::process::abort())
        };
        Ok(NonNull::slice_from_raw_parts(ptr, layout.size()))
    }
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        if layout.size() != 0 {
            (self.deallocate)(
                self.context.ptr,
                ptr.as_ptr().cast(),
                layout.size(),
                layout.align(),
            )
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_session_new(
    allocator: *const scandal_allocator,
    err: *mut *mut scandal_error,
) -> *mut scandal_session {
    // SAFETY: the optional descriptor and error slot are live for this call.
    unsafe {
        call(err, null_mut(), || {
            let session = scandal::session::new_scan_session();
            let Some(a) = allocator.as_ref() else {
                return Ok(owned(session));
            };
            let allocate = a.allocate.ok_or_else(|| vortex_err!("missing allocate"))?;
            let deallocate = a
                .deallocate
                .ok_or_else(|| vortex_err!("missing deallocate"))?;
            Ok(Context::install(a.context, a.release, |context| {
                owned(
                    session.with_allocator(BufferAllocatorRef::new(HostAllocator {
                        context,
                        allocate,
                        deallocate,
                    })),
                )
            }))
        })
    }
}

#[derive(Debug)]
struct SharedPool(Arc<BufferPool<BufferAllocatorRef>>);

// SAFETY: delegates directly to BufferPool's Allocator implementation.
unsafe impl Allocator for SharedPool {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        self.0.allocate(layout)
    }
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: forwarded to BufferPool::deallocate.
        unsafe { self.0.deallocate(ptr, layout) }
    }
}

pub type scandal_buffer_pool = Arc<BufferPool<BufferAllocatorRef>>;

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_buffer_pool_new(
    allocator: *const scandal_allocator,
    capacity: usize,
    account: *const scandal_memory_account,
    err: *mut *mut scandal_error,
) -> *mut scandal_buffer_pool {
    // SAFETY: optional descriptors and error slot are live for this call.
    unsafe {
        call(err, null_mut(), || {
            // Validate all required function pointers before installing any Context
            // so a failure never invokes release on an already-installed context.
            let alloc_fns = match allocator.as_ref() {
                None => None,
                Some(a) => {
                    let allocate = a.allocate.ok_or_else(|| vortex_err!("missing allocate"))?;
                    let deallocate = a
                        .deallocate
                        .ok_or_else(|| vortex_err!("missing deallocate"))?;
                    Some((a.context, a.release, allocate, deallocate))
                }
            };
            let account_fns = match account.as_ref() {
                None => None,
                Some(a) => {
                    let grow = a.grow.ok_or_else(|| vortex_err!("missing grow"))?;
                    let shrink = a.shrink.ok_or_else(|| vortex_err!("missing shrink"))?;
                    Some((a.context, a.release, grow, shrink))
                }
            };
            let host = match alloc_fns {
                None => BufferAllocatorRef::statically_allocated(),
                Some((ctx, release, allocate, deallocate)) => {
                    Context::install(ctx, release, |context| {
                        BufferAllocatorRef::new(HostAllocator {
                            context,
                            allocate,
                            deallocate,
                        })
                    })
                }
            };
            let pool = BufferPool::new(host, capacity);
            let pool = match account_fns {
                None => pool,
                Some((ctx, release, grow, shrink)) => Context::install(ctx, release, |context| {
                    pool.accounted(Account {
                        context,
                        grow,
                        shrink,
                    })
                }),
            };
            Ok(owned(Arc::new(pool)))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_buffer_pool_trim(pool: *const scandal_buffer_pool) {
    // SAFETY: caller lends a live buffer pool.
    guard(|| unsafe { get(pool) }.trim())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_session_new_with_pool(
    pool: *const scandal_buffer_pool,
    err: *mut *mut scandal_error,
) -> *mut scandal_session {
    // SAFETY: caller lends a live buffer pool and optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let pool = Arc::clone(get(pool));
            let session = scandal::session::new_scan_session()
                .with_allocator(BufferAllocatorRef::new(SharedPool(pool)));
            Ok(owned(session))
        })
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_i128 {
    pub lo: u64,
    pub hi: i64,
}

impl From<i128> for scandal_i128 {
    fn from(v: i128) -> Self {
        #[expect(clippy::cast_possible_truncation)]
        Self {
            lo: v as u64,
            hi: (v >> 64) as i64,
        }
    }
}

type MayContainFn = extern "C" fn(*mut c_void, scandal_i128, scandal_i128) -> bool;
type IntegerLookupFn =
    extern "C" fn(*mut c_void, scandal_bytes, *mut scandal_interval_matcher) -> bool;

#[repr(C)]
#[derive(Default)]
pub struct scandal_interval_matcher {
    pub context: *mut c_void,
    pub may_contain: Option<MayContainFn>,
    pub release: Option<Callback>,
}

#[repr(C)]
#[derive(Default)]
pub struct scandal_integer_lookup {
    pub context: *mut c_void,
    pub bind: Option<IntegerLookupFn>,
    pub release: Option<Callback>,
}

#[derive(Debug)]
struct CIntegerLookup {
    context: Arc<Context>,
    bind: IntegerLookupFn,
}

impl vortex_session::SessionVar for CIntegerLookup {
    fn as_any(&self) -> &(dyn std::any::Any + 'static) {
        self
    }
    fn as_any_mut(&mut self) -> &mut (dyn std::any::Any + 'static) {
        self
    }
}

pub(crate) fn has_integer_lookup(session: &VortexSession) -> bool {
    session.get_opt::<CIntegerLookup>().is_some()
}

fn unbind_expr(expr: &BoundExpression) -> Option<vortex_expr::Expression> {
    if expr.is_root() {
        return Some(vortex_expr::root());
    }
    let scalar_fn = expr.as_scalar()?.clone();
    let children = expr
        .children()
        .iter()
        .map(unbind_expr)
        .collect::<Option<Vec<_>>>()?;
    vortex_expr::Expression::try_new(scalar_fn, children).ok()
}

pub(crate) fn c_integer_lookup(
    expr: &BoundExpression,
    session: &VortexSession,
) -> Option<MayContain> {
    let lookup = session.get_opt::<CIntegerLookup>()?;
    let bytes = unbind_expr(expr)?.serialize_proto().ok()?.encode_to_vec();
    let mut out = scandal_interval_matcher::default();
    if !(lookup.bind)(lookup.context.ptr, bytes.as_slice().into(), &mut out) {
        return None;
    }
    let Some(may_contain) = out.may_contain else {
        if let Some(release) = out.release {
            release(out.context);
        }
        return None;
    };
    Some(Context::install(out.context, out.release, |context| {
        Box::new(move |lo: i128, hi: i128| may_contain(context.ptr, lo.into(), hi.into()))
            as MayContain
    }))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_session_set_integer_lookup(
    session: *mut scandal_session,
    lookup: *const scandal_integer_lookup,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: exclusive session handle and live lookup descriptor.
    unsafe {
        call(err, false, || {
            let l = get(lookup);
            let bind = l.bind.ok_or_else(|| vortex_err!("missing bind"))?;
            let s = get_mut(session);
            vortex_ensure!(
                s.get_opt::<CIntegerLookup>().is_none(),
                "integer lookup already set"
            );
            let registered = Context::install(l.context, l.release, |context| CIntegerLookup {
                context,
                bind,
            });
            *s = s.clone().with_some(registered);
            Ok(true)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::ptr::{null, null_mut};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::{
        scandal_buffer_pool_free, scandal_error_free, scandal_session_free, scandal_session_new,
    };

    extern "C" fn dummy_alloc(_: *mut c_void, size: usize, align: usize) -> *mut c_void {
        // SAFETY: test allocator for non-zero size and power-of-two align.
        unsafe { std::alloc::alloc(Layout::from_size_align_unchecked(size, align)).cast() }
    }

    extern "C" fn dummy_dealloc(_: *mut c_void, ptr: *mut c_void, size: usize, align: usize) {
        // SAFETY: matches dummy_alloc.
        unsafe { std::alloc::dealloc(ptr.cast(), Layout::from_size_align_unchecked(size, align)) }
    }

    extern "C" fn bump_release(ctx: *mut c_void) {
        // SAFETY: ctx points to an AtomicUsize owned by the test.
        unsafe { &*ctx.cast::<AtomicUsize>() }.fetch_add(1, Ordering::SeqCst);
    }

    #[test]
    fn buffer_pool_failure_does_not_release_allocator_context() {
        let releases = AtomicUsize::new(0);
        let alloc = scandal_allocator {
            context: std::ptr::from_ref(&releases).cast_mut().cast(),
            allocate: Some(dummy_alloc),
            deallocate: Some(dummy_dealloc),
            release: Some(bump_release),
        };
        // Invalid account (missing grow & shrink).
        let bad_account = scandal_memory_account::default();
        let mut err: *mut scandal_error = null_mut();
        // SAFETY: descriptors live through the call.
        unsafe {
            let pool = scandal_buffer_pool_new(&alloc, 64 << 10, &bad_account, &mut err);
            assert!(pool.is_null());
            assert!(!err.is_null());
            scandal_error_free(err);
        }
        assert_eq!(releases.load(Ordering::SeqCst), 0);

        // Valid pool + trim + session_new_with_pool.
        let mut err: *mut scandal_error = null_mut();
        // SAFETY: valid descriptors and error slot.
        unsafe {
            let pool = scandal_buffer_pool_new(&alloc, 64 << 10, null(), &mut err);
            assert!(!pool.is_null() && err.is_null());
            scandal_buffer_pool_trim(pool);
            let session = scandal_session_new_with_pool(pool, &mut err);
            assert!(!session.is_null() && err.is_null());
            scandal_session_free(session);
            scandal_buffer_pool_free(pool);
        }
        assert_eq!(releases.load(Ordering::SeqCst), 1);
    }

    extern "C" fn interval_may_contain(
        ctx: *mut c_void,
        lo: scandal_i128,
        hi: scandal_i128,
    ) -> bool {
        // SAFETY: ctx points to an AtomicUsize owned by the test.
        unsafe { &*ctx.cast::<AtomicUsize>() }.fetch_add(1, Ordering::SeqCst);
        let lo_val = (i128::from(lo.hi) << 64) | i128::from(lo.lo);
        let hi_val = (i128::from(hi.hi) << 64) | i128::from(hi.lo);
        // Only allow intervals overlapping [100, 200].
        lo_val <= 200 && hi_val >= 100
    }

    extern "C" fn bind_lookup(
        ctx: *mut c_void,
        expr: scandal_bytes,
        out: *mut scandal_interval_matcher,
    ) -> bool {
        assert!(expr.len > 0);
        // SAFETY: out is writable.
        unsafe {
            out.write(scandal_interval_matcher {
                context: ctx,
                may_contain: Some(interval_may_contain),
                release: None,
            });
        }
        true
    }

    #[test]
    fn integer_lookup_unbinds_column_expr_and_invokes_callbacks() {
        let calls = AtomicUsize::new(0);
        let mut err: *mut scandal_error = null_mut();
        // SAFETY: valid descriptors and error slot.
        unsafe {
            let session = scandal_session_new(null(), &mut err);
            assert!(!session.is_null() && err.is_null());
            let lookup = scandal_integer_lookup {
                context: std::ptr::from_ref(&calls).cast_mut().cast(),
                bind: Some(bind_lookup),
                release: None,
            };
            assert!(scandal_session_set_integer_lookup(
                session, &lookup, &mut err
            ));
            // Setting a second time must fail.
            assert!(!scandal_session_set_integer_lookup(
                session, &lookup, &mut err
            ));
            assert!(!err.is_null());
            scandal_error_free(err);

            // Verify c_integer_lookup unbinds a column expression (`get_item("k", root())`)
            // and invokes both bind and may_contain.
            let dtype = vortex_array::dtype::DType::Struct(
                vortex_array::dtype::StructFields::new(
                    vortex_array::dtype::FieldNames::from(["k"]),
                    vec![vortex_array::dtype::DType::Primitive(
                        vortex_array::dtype::PType::I64,
                        vortex_array::dtype::Nullability::NonNullable,
                    )],
                ),
                vortex_array::dtype::Nullability::NonNullable,
            );
            let expr = vortex_expr::get_item("k", vortex_expr::root())
                .bind(&dtype)
                .ok();
            let Some(bound) = expr else {
                scandal_session_free(session);
                return;
            };
            let matcher = c_integer_lookup(&bound, get(session));
            assert!(matcher.is_some());
            if let Some(m) = matcher {
                assert!(!m(0, 50));
                assert!(m(50, 150));
            }
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            scandal_session_free(session);
        }
    }
}
