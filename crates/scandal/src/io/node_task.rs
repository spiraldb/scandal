//! Owned futures for format operations that borrow a node, arguments and an I/O context.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use futures::future::BoxFuture;

use super::{IoScheduler, IoScope};
use crate::plan::IoCx;

/// A node operation with a dedicated session, driven by the caller's waker.
///
/// Construct the borrowing future on first poll, inside the owning async block. Rust
/// then drops the operation before what it borrows on completion, cancellation or unwind.
pub(crate) struct NodeTask<Out> {
    future: Option<BoxFuture<'static, Out>>,
    flushed_fetches: Arc<AtomicUsize>,
}

impl<Out> fmt::Debug for NodeTask<Out> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeTask")
            .field("active", &self.future.is_some())
            .finish_non_exhaustive()
    }
}

impl<Out: Send + 'static> NodeTask<Out> {
    pub(crate) fn new<T, Arg, F>(
        owner: Arc<T>,
        arg: Arg,
        scheduler: &Arc<IoScheduler>,
        start: F,
    ) -> Self
    where
        T: ?Sized + Send + Sync + 'static,
        Arg: Send + Sync + 'static,
        F: for<'a, 's> FnOnce(&'a T, &'a Arg, &'a mut IoCx<'s>) -> BoxFuture<'a, Out>
            + Send
            + 'static,
    {
        Self::new_in_scope(owner, arg, Arc::new(scheduler.scope()), start)
    }

    pub(crate) fn new_in_scope<T, Arg, F>(
        owner: Arc<T>,
        arg: Arg,
        scope: Arc<IoScope>,
        start: F,
    ) -> Self
    where
        T: ?Sized + Send + Sync + 'static,
        Arg: Send + Sync + 'static,
        F: for<'a, 's> FnOnce(&'a T, &'a Arg, &'a mut IoCx<'s>) -> BoxFuture<'a, Out>
            + Send
            + 'static,
    {
        let mut session = scope.scheduler().session(&scope);
        let flushed_fetches = session.flushed_fetches_counter();
        let future = Box::pin(async move {
            let mut io = IoCx::new(scope.scheduler(), &mut session, Some(&scope));
            start(&owner, &arg, &mut io).await
        });
        Self {
            future: Some(future),
            flushed_fetches,
        }
    }

    pub(crate) fn flushed_fetches(&self) -> usize {
        self.flushed_fetches.load(Ordering::Acquire)
    }

    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Out> {
        let Some(future) = self.future.as_mut() else {
            return Poll::Pending;
        };
        let result = future.as_mut().poll(cx);
        if result.is_ready() {
            self.future = None;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use vortex_array::buffer::BufferHandle;
    use vortex_buffer::ByteBuffer;
    use vortex_error::VortexResult;

    use super::NodeTask;
    use crate::io::{
        ByteRead, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, ReadResult,
        ReadTarget,
    };

    #[derive(Default)]
    struct WakeFlag(AtomicBool);

    impl Wake for WakeFlag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[test]
    fn cancelling_one_consumer_preserves_the_other_waiter_on_a_shared_read() {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let object = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("shared"),
            1,
            None,
            Some(8),
        ));
        let scope = Arc::new(scheduler.scope());
        let start = |owner: Arc<ObjectId>| {
            NodeTask::new_in_scope(
                owner,
                ByteRead::range(0, 8),
                Arc::clone(&scope),
                |object, read, io| {
                    Box::pin(async move {
                        let target = ReadTarget::new(*object, *read);
                        let buffers = io.fetch([target]).await?;
                        VortexResult::Ok(buffers.total_bytes())
                    })
                },
            )
        };
        let owner = Arc::new(object);
        let cancelled_owner = Arc::downgrade(&owner);
        let mut cancelled = start(owner);
        let mut survivor = start(Arc::new(object));
        let flag = Arc::new(WakeFlag::default());
        let waker = Waker::from(Arc::clone(&flag));
        let mut cx = Context::from_waker(&waker);

        assert!(
            cancelled
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(survivor.poll(&mut cx).is_pending());
        assert_eq!(survivor.flushed_fetches(), 1);
        assert_eq!(scheduler.active_sessions(), 2);
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(2, &mut reads), 1);
        drop(cancelled);
        assert!(cancelled_owner.upgrade().is_none());
        assert_eq!(scheduler.active_sessions(), 1);

        let buffer = BufferHandle::new_host(ByteBuffer::full(42, 8));
        scheduler.complete(reads[0].id, Ok(ReadResult::new(buffer, None)));
        assert!(flag.0.load(Ordering::Acquire));
        assert!(matches!(survivor.poll(&mut cx), Poll::Ready(Ok(8))));
        assert_eq!(scheduler.active_sessions(), 0);
        assert!(!scheduler.has_pending_io());
    }
}
