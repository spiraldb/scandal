//! What the host holds of a scan. [`Handle::enter`] is the only way from there to the scan, so that no
//! call and no drop can forget what has to follow it.

use std::sync::{Arc, Weak};

use vortex_error::VortexError;

use crate::scan::Shared;

#[derive(Clone)]
pub(crate) struct Handle(Arc<Shared>);

/// Does not keep the scan alive.
pub(crate) struct WeakHandle(Weak<Shared>);

/// Dropped only if a parser, codec, bound or callback panics. The task and whatever it had begun to
/// open are lost, so others could wait for them for ever.
struct Unwinding<'a>(&'a Shared);

impl Handle {
    pub fn new(shared: Shared) -> Self {
        Self(Arc::new(shared))
    }

    /// If this panics the scan ends. What it dropped may have been the last that a task waited for, so
    /// whoever has been woken is readied.
    pub fn enter<T>(&self, run: impl FnOnce(&Arc<Shared>) -> T) -> T {
        let unwinding = Unwinding(&self.0);
        let result = run(&self.0);
        self.0.ready_woken();
        self.0.changed();
        std::mem::forget(unwinding);
        result
    }
}

impl WeakHandle {
    pub fn new(shared: &Arc<Shared>) -> Self {
        Self(Arc::downgrade(shared))
    }
    pub fn enter<T>(&self, run: impl FnOnce(&Arc<Shared>) -> T) -> Option<T> {
        Some(Handle(self.0.upgrade()?).enter(run))
    }
}

impl Drop for Unwinding<'_> {
    fn drop(&mut self) {
        self.0
            .end(Err(VortexError::external("a call into the scan panicked")))
    }
}
