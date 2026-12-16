//! A dependent probe or merge continuation. Only the owning operator
//! knows its concrete result type, including a possibly generic key type.

use std::any::Any;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use super::{ComputeResult, ComputeWork, Output, Work};
use crate::sync::{CallbackPanicGuard, WaitQueue, Waiter};

type Value = Box<dyn Any + Send>;
type Run = Box<dyn FnOnce(&mut ExecutionCtx) -> VortexResult<Value> + Send>;

#[derive(Default)]
struct Origin {
    waiters: WaitQueue,
    abandoned: AtomicBool,
}

/// The sole strong reference apart from the outstanding job or its result.
/// Physical I/O remains owned by the operator throughout.
pub(crate) struct SerialCompute<R> {
    origin: Arc<Origin>,
    // Only this issuer can settle an issued task. The remote end may
    // abandon it, but dropping its Arc must never reopen this slot.
    pending: bool,
    result: PhantomData<fn() -> R>,
    session: Option<VortexSession>,
}

impl<R> Default for SerialCompute<R> {
    fn default() -> Self {
        Self {
            origin: Arc::default(),
            pending: false,
            result: PhantomData,
            session: None,
        }
    }
}

impl<R> fmt::Debug for SerialCompute<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SerialCompute").finish_non_exhaustive()
    }
}

impl<R: Send + 'static> SerialCompute<R> {
    #[cfg(feature = "probe")]
    pub(crate) fn set_session(&mut self, session: VortexSession) {
        self.session = Some(session);
    }

    #[cfg(feature = "probe")]
    pub(crate) fn wake_on_abort(&self) {
        if self.pending {
            self.origin.waiters.notify_all();
        }
    }

    pub(crate) fn check_live(&self) -> VortexResult<()> {
        if self.origin.abandoned.load(Ordering::Acquire) {
            vortex_bail!("operator lost an outstanding computation");
        }
        Ok(())
    }

    pub(crate) fn blocked(&self) -> VortexResult<Option<Waiter>> {
        // Sample first. The CPU task can disappear while we inspect it.
        let epoch = self.origin.waiters.epoch();
        self.check_live()?;
        Ok(self.pending.then(|| self.origin.waiters.waiter_at(epoch)))
    }

    pub(crate) fn issue(
        &mut self,
        run: impl FnOnce(&mut ExecutionCtx) -> VortexResult<R> + Send + 'static,
    ) -> ComputeWork {
        debug_assert!(!self.pending);
        self.pending = true;
        debug_assert!(!self.origin.abandoned.load(Ordering::Acquire));
        ComputeWork(Work::Serial(Job {
            session: self.session.clone(),
            run: Box::new(move |ctx| Ok(Box::new(run(ctx)?) as Value)),
            completion: SerialCompletion(Some(Arc::clone(&self.origin))),
        }))
    }

    /// Reject foreign completions without disturbing our slot. Only the
    /// inner result belongs to this operator and can terminate it.
    pub(crate) fn accept(&mut self, result: ComputeResult) -> VortexResult<VortexResult<R>> {
        let Output::Serial(Completed {
            value,
            mut completion,
        }) = result.0
        else {
            vortex_bail!("compute result belongs to a different operator");
        };
        if !completion
            .0
            .as_ref()
            .is_some_and(|origin| Arc::ptr_eq(origin, &self.origin))
        {
            drop(value);
            vortex_bail!("compute result belongs to a different operator");
        }
        // The issuer is permanently parameterized by R, so only its own
        // job can supply this value. Reject a foreign result before downcast.
        let value = value.and_then(|value| {
            value
                .downcast::<R>()
                .map(|v| *v)
                .map_err(|_| vortex_err!("invalid compute output"))
        });
        debug_assert!(self.pending);
        completion.0.take();
        self.pending = false;
        self.origin.waiters.notify_all();
        Ok(value)
    }
}

// Inputs and outputs are released before abandonment can wake a waiter.
pub(super) struct Job {
    run: Run,
    pub(super) session: Option<VortexSession>,
    completion: SerialCompletion,
}

impl Job {
    pub(super) fn execute_with(self, ctx: &mut ExecutionCtx) -> ComputeResult {
        let value = (self.run)(ctx);
        ComputeResult(Output::Serial(Completed {
            value,
            completion: self.completion,
        }))
    }
}

pub(super) struct Completed {
    value: VortexResult<Value>,
    completion: SerialCompletion,
}

struct SerialCompletion(Option<Arc<Origin>>);

impl Drop for SerialCompletion {
    fn drop(&mut self) {
        if let Some(origin) = self.0.take() {
            let _callbacks = CallbackPanicGuard::enter();
            origin.abandoned.store(true, Ordering::Release);
            origin.waiters.notify_all();
        }
    }
}
