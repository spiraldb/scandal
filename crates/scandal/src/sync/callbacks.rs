//! Wakers may re-enter synchronously. A panic must reach the caller, but
//! cannot interrupt a balance transfer, lose other wakes or strand a seed.
//! Defer just the panic to the outside of the synchronous transaction.

use std::any::Any;
use std::cell::Cell;
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::rc::Rc;
use std::thread;

type Panic = Box<dyn Any + Send>;
thread_local! {
    static ACTIVE: Cell<bool> = const {Cell::new(false)};
    static FIRST: Cell<Option<Panic>> = const {Cell::new(None)};
}

/// A synchronous, thread-bound operation. Neither this guard nor a borrow
/// of its state crosses an await. No lock is held over a client callback.
#[must_use]
pub(crate) struct CallbackPanicGuard {
    outer: bool,
    _local: PhantomData<Rc<()>>,
}

impl CallbackPanicGuard {
    pub(crate) fn enter() -> Self {
        Self {
            outer: !ACTIVE.replace(true),
            _local: PhantomData,
        }
    }

    /// The caller must supply a failure path which finishes the transaction.
    pub(crate) fn invoke<T>(callback: impl FnOnce() -> T) -> Option<T> {
        match catch_unwind(AssertUnwindSafe(callback)) {
            Ok(value) => Some(value),
            Err(error) => {
                if !ACTIVE.get() && !thread::panicking() {
                    resume_unwind(error)
                }
                FIRST.set(Some(FIRST.take().unwrap_or(error)));
                None
            }
        }
    }
}

impl Drop for CallbackPanicGuard {
    fn drop(&mut self) {
        if self.outer {
            ACTIVE.set(false);
            if let Some(error) = FIRST.take()
                && !thread::panicking()
            {
                resume_unwind(error);
            }
        }
    }
}
