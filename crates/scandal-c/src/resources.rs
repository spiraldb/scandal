//! Shared host services. A config owns its callbacks independently of the C handles.
use crate::ffi::*;
use crate::session::{Callback, Context};
use scandal::scan::{Config, LinkEstimate, Memory, MemoryAccount};
use scandal::seam::Object;
use scandal::values::Store;
use std::ffi::c_void;
use std::ptr::null_mut;
use std::sync::Arc;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

type ClockFn = extern "C" fn(*mut c_void) -> u64;
type CountFn = extern "C" fn(*mut c_void, usize);

#[repr(C)]
#[derive(Default)]
pub struct scandal_callbacks {
    pub context: *mut c_void,
    pub clock: Option<ClockFn>,
    pub notify: Option<Callback>,
    pub ring: Option<CountFn>,
    pub reader: Option<Callback>,
    pub release: Option<Callback>,
}

pub struct scandal_host {
    context: Arc<Context>,
    clock: ClockFn,
    notify: Option<Callback>,
    ring: Option<CountFn>,
    reader: Option<Callback>,
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_host_new(
    callbacks: *const scandal_callbacks,
    err: *mut *mut scandal_error,
) -> *mut scandal_host {
    // SAFETY: callbacks are copied while the input descriptor is live.
    unsafe {
        call(err, null_mut(), || {
            let h = get(callbacks);
            let clock = h.clock.ok_or_else(|| vortex_err!("missing clock"))?;
            Ok(Context::install(h.context, h.release, |context| {
                owned(scandal_host {
                    context,
                    clock,
                    notify: h.notify,
                    ring: h.ring,
                    reader: h.reader,
                })
            }))
        })
    }
}

#[repr(C)]
#[derive(Default)]
pub struct scandal_memory_account {
    pub context: *mut c_void,
    pub grow: Option<CountFn>,
    pub shrink: Option<CountFn>,
    pub release: Option<Callback>,
}
pub(crate) struct Account {
    pub(crate) context: Arc<Context>,
    pub(crate) grow: CountFn,
    pub(crate) shrink: CountFn,
}
impl MemoryAccount for Account {
    fn grow(&self, bytes: usize) {
        (self.grow)(self.context.ptr, bytes)
    }
    fn shrink(&self, bytes: usize) {
        (self.shrink)(self.context.ptr, bytes)
    }
}
pub type scandal_memory = Arc<Memory>;
pub type scandal_store = Arc<Store>;

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_memory_new(
    bytes: usize,
    account: *const scandal_memory_account,
    err: *mut *mut scandal_error,
) -> *mut scandal_memory {
    // SAFETY: optional descriptor and error slot are live until return.
    unsafe {
        call(err, null_mut(), || {
            let Some(a) = account.as_ref() else {
                return Ok(owned(Memory::new(bytes)));
            };
            let grow = a.grow.ok_or_else(|| vortex_err!("missing grow"))?;
            let shrink = a.shrink.ok_or_else(|| vortex_err!("missing shrink"))?;
            Ok(Context::install(a.context, a.release, |context| {
                owned(Memory::accounted(
                    bytes,
                    Account {
                        context,
                        grow,
                        shrink,
                    },
                ))
            }))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_memory_resize(bank: *const scandal_memory, bytes: usize) {
    // SAFETY: the caller lends a live bank.
    guard(|| unsafe { get(bank) }.resize(bytes))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_memory_get_usage(
    bank: *const scandal_memory,
) -> scandal_memory_usage {
    guard(|| {
        // SAFETY: the caller lends a live bank.
        let bank = unsafe { get(bank) };
        scandal_memory_usage {
            capacity: bank.capacity(),
            drawn: bank.drawn(),
            peak: bank.peak(),
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_memory_debt(bank: *const scandal_memory) -> usize {
    // SAFETY: the caller lends a live bank.
    guard(|| unsafe { get(bank) }.debt())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_memory_available(bank: *const scandal_memory) -> usize {
    // SAFETY: the caller lends a live bank.
    guard(|| unsafe { get(bank) }.available())
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_store_new(bytes: usize, workers: usize) -> *mut scandal_store {
    guard(|| owned(Store::with_workers(bytes, workers)))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_store_is_empty(store: *const scandal_store) -> bool {
    // SAFETY: the caller lends a live store.
    guard(|| unsafe { get(store) }.is_empty())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_store_hits(store: *const scandal_store) -> u64 {
    // SAFETY: the caller lends a live store.
    guard(|| unsafe { get(store) }.hits())
}
#[unsafe(no_mangle)]
pub extern "C" fn scandal_object_store() -> scandal_link {
    LinkEstimate::OBJECT_STORE.into()
}

impl From<scandal_link> for LinkEstimate {
    fn from(link: scandal_link) -> Self {
        if link.latency_ns == 0 && link.bytes_per_s == 0 {
            Self::LOCAL_DISK
        } else {
            Self {
                latency_ns: link.latency_ns,
                bytes_per_s: link.bytes_per_s,
            }
        }
    }
}
impl From<LinkEstimate> for scandal_link {
    fn from(link: LinkEstimate) -> Self {
        Self {
            latency_ns: link.latency_ns,
            bytes_per_s: link.bytes_per_s,
        }
    }
}
impl From<&Object> for scandal_object {
    fn from(o: &Object) -> Self {
        Self {
            name: o.name.as_slice().into(),
            revision: o.revision.as_slice().into(),
        }
    }
}
impl scandal_object {
    pub(crate) unsafe fn to_object(self) -> Object {
        // SAFETY: host lends both byte strings for the copy.
        unsafe {
            Object {
                name: self.name.as_slice().to_vec(),
                revision: self.revision.as_slice().to_vec(),
            }
        }
    }
}
impl scandal_resources {
    pub(crate) unsafe fn objects(&self) -> Vec<Object> {
        // SAFETY: all nested descriptors are readable for this call.
        unsafe {
            slice(self.objects, self.objects_len)
                .iter()
                .map(|o| o.to_object())
                .collect()
        }
    }
    pub(crate) unsafe fn config(&self, session: &VortexSession) -> VortexResult<Config> {
        vortex_ensure!(!self.host.is_null(), "missing host");
        let mut config = Config::new(session.clone());
        // SAFETY: live host, optional memory and store are borrowed until cloned.
        let (host, bank, store) =
            unsafe { (get(self.host), self.memory.as_ref(), self.store.as_ref()) };
        config.bank = bank.cloned();
        config.store = store.cloned();
        config.link = self.link.into();
        let clock = host.clock;
        let context = Arc::clone(&host.context);
        config.clock = Arc::new(move || clock(context.ptr));
        if let Some(notify) = host.notify {
            let context = Arc::clone(&host.context);
            config.notify = Arc::new(move || notify(context.ptr));
        }
        if let Some(ring) = host.ring {
            let context = Arc::clone(&host.context);
            config.ring = Some(Arc::new(move |seat| ring(context.ptr, seat)));
        }
        if let Some(reader) = host.reader {
            let context = Arc::clone(&host.context);
            config.reader = Arc::new(move || reader(context.ptr));
        }
        Ok(config)
    }
}
