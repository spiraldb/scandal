//! Owned futures for format operations that borrow a node, arguments and an I/O context.

use std::fmt;
#[cfg(any(feature = "probe", test))]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker};

use futures::future::BoxFuture;
use futures::task::{ArcWake, waker_ref};
use vortex_error::{VortexResult, vortex_err};

#[cfg(feature = "probe")]
use super::FormatJob;
use super::{FormatQueue, IoContext};
use crate::budget::segment_budget::InputWait;
use crate::io::read_batch::TaskInputs;
use crate::io::{IoScheduler, IoScope};

/// A Pending operation must retain a wake path or already have woken.
/// This includes child sessions and shared-flight followers with no local
/// submissions. Only the poller owns the original strong reference.
/// This catches an unregistered Pending. A future that stores a waker must
/// still arrange to call it when its dependency changes.
struct TaskWake {
    parent: Weak<Waker>,
    signalled: AtomicBool,
}

impl ArcWake for TaskWake {
    fn wake_by_ref(this: &Arc<Self>) {
        this.signalled.store(true, Ordering::Release);
        if let Some(parent) = this.parent.upgrade() {
            parent.wake_by_ref();
        }
    }
}

/// A node operation with a dedicated session, driven by the caller's waker.
///
/// Construct the borrowing future on first poll, inside the owning async block. Rust
/// then drops the operation before what it borrows on completion, cancellation or unwind.
pub(crate) struct NodeTask<Out> {
    // A stale format waker cannot retain a retired worker.
    parent: Option<Arc<Waker>>,
    pub(crate) resources: NodeResources,
    future: Option<BoxFuture<'static, VortexResult<Out>>>,

    // Probe reports this count as a metric. Only the current poll can authorize a wait.
    #[cfg(any(feature = "probe", test))]
    flushed_fetches: Arc<AtomicUsize>,
}

pub(crate) struct NodeResources {
    pub(crate) compute: Option<Arc<FormatQueue>>,
    inputs: Option<Arc<TaskInputs>>,
}

impl NodeResources {
    pub(crate) fn sponsor(&self, wait: &Arc<InputWait>) -> bool {
        self.inputs
            .as_ref()
            .is_some_and(|inputs| inputs.sponsor(wait))
    }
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
        F: for<'a, 's> FnOnce(
                &'a T,
                &'a Arg,
                &'a mut IoContext<'s>,
            ) -> BoxFuture<'a, VortexResult<Out>>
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
        F: for<'a, 's> FnOnce(
                &'a T,
                &'a Arg,
                &'a mut IoContext<'s>,
            ) -> BoxFuture<'a, VortexResult<Out>>
            + Send
            + 'static,
    {
        Self::build(owner, arg, scope, None, None, start)
    }

    // Probes issue compute, but have no scan registration to sponsor
    // memory waits. Their format reads retain standalone sponsorship.
    #[cfg(feature = "probe")]
    pub(crate) fn for_probe<T, Arg, F>(
        owner: Arc<T>,
        arg: Arg,
        scope: Arc<IoScope>,
        start: F,
    ) -> Self
    where
        T: ?Sized + Send + Sync + 'static,
        Arg: Send + Sync + 'static,
        F: for<'a, 's> FnOnce(
                &'a T,
                &'a Arg,
                &'a mut IoContext<'s>,
            ) -> BoxFuture<'a, VortexResult<Out>>
            + Send
            + 'static,
    {
        Self::build(owner, arg, scope, None, Some(Arc::default()), start)
    }

    pub(crate) fn for_worker<T, Arg, F>(
        owner: Arc<T>,
        arg: Arg,
        scope: Arc<IoScope>,
        start: F,
    ) -> Self
    where
        T: ?Sized + Send + Sync + 'static,
        Arg: Send + Sync + 'static,
        F: for<'a, 's> FnOnce(
                &'a T,
                &'a Arg,
                &'a mut IoContext<'s>,
            ) -> BoxFuture<'a, VortexResult<Out>>
            + Send
            + 'static,
    {
        let inputs = scope
            .scheduler()
            .budget()
            .filter(|b| b.accountant().is_some())
            .map(|_| Arc::new(TaskInputs::default()));
        Self::build(owner, arg, scope, inputs, Some(Arc::default()), start)
    }

    #[cfg(feature = "probe")]
    pub(crate) fn take_compute(&self) -> Option<FormatJob> {
        self.resources.compute.as_ref()?.take()
    }

    fn build<T, Arg, F>(
        owner: Arc<T>,
        arg: Arg,
        scope: Arc<IoScope>,
        inputs: Option<Arc<TaskInputs>>,
        compute: Option<Arc<FormatQueue>>,
        start: F,
    ) -> Self
    where
        T: ?Sized + Send + Sync + 'static,
        Arg: Send + Sync + 'static,
        F: for<'a, 's> FnOnce(
                &'a T,
                &'a Arg,
                &'a mut IoContext<'s>,
            ) -> BoxFuture<'a, VortexResult<Out>>
            + Send
            + 'static,
    {
        let mut session = scope.session();
        #[cfg(any(feature = "probe", test))]
        let flushed_fetches = session.flushed_fetches_counter();
        let task = inputs.clone();
        let port = compute.as_ref().map(Arc::downgrade);
        let future = Box::pin(async move {
            let mut io = IoContext::new(&scope, &mut session);
            if let Some(port) = port {
                io.dispatch = super::FormatDispatch::Operator(port);
            }
            if task.is_some() {
                io.task_inputs = task.as_ref();
            }
            start(&owner, &arg, &mut io).await
        });
        Self {
            parent: None,
            resources: NodeResources { compute, inputs },
            future: Some(future),
            #[cfg(any(feature = "probe", test))]
            flushed_fetches,
        }
    }

    #[cfg(any(feature = "probe", test))]
    pub(crate) fn flushed_fetches(&self) -> usize {
        self.flushed_fetches.load(Ordering::Acquire)
    }

    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<VortexResult<Out>> {
        let Some(future) = self.future.as_mut() else {
            return Poll::Ready(Err(vortex_err!("completed node task polled again")));
        };
        // A previous wake can still be returning while this poll runs.
        // Only a registration made for this poll can authorize parking.
        self.parent = None;
        if let Some(queue) = &self.resources.compute {
            queue.before_poll();
        }
        let parent = Arc::new(cx.waker().clone());
        let mut signal = Arc::new(TaskWake {
            parent: Arc::downgrade(&parent),
            signalled: AtomicBool::new(false),
        });
        let wake = &mut signal;
        let result = {
            let waker = waker_ref(wake);
            future.as_mut().poll(&mut Context::from_waker(&waker))
        };
        if result.is_pending() {
            // Acquire uniqueness before checking the flag. A racing wake
            // either keeps its reference or publishes the flag before drop.
            if Arc::get_mut(wake).is_none_or(|w| w.signalled.load(Ordering::Acquire)) {
                self.parent = Some(parent);
                return Poll::Pending;
            }
            self.future = None;
            return Poll::Ready(Err(vortex_err!(
                "format operation returned Pending with zero I/O submitted or other wakeup registered"
            )));
        }
        self.future = None;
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
        ByteRead, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, PhysicalReadResult,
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
        scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(buffer, None)));
        assert!(flag.0.load(Ordering::Acquire));
        assert!(matches!(survivor.poll(&mut cx), Poll::Ready(Ok(8))));
        assert_eq!(scheduler.active_sessions(), 0);
        assert!(!scheduler.has_pending_io());
    }

    #[test]
    fn descendant_subscription_rebinds_and_completed_io_cannot_hide_a_stall() {
        let scheduler = Arc::new(IoScheduler::default());
        let object = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("child"),
            1,
            None,
            Some(16),
        ));
        let scope = Arc::new(scheduler.scope());
        let mut task = NodeTask::new_in_scope(
            Arc::new(object),
            (),
            Arc::clone(&scope),
            |object, (), io| {
                Box::pin(async move {
                    let child = io.child_scope();
                    let mut session = child.session();
                    let mut nested = crate::plan::IoContext::new(&child, &mut session);
                    nested
                        .fetch([ReadTarget::new(*object, ByteRead::range(0, 8))])
                        .await?;
                    futures::future::pending::<VortexResult<()>>().await
                })
            },
        );
        let a = Arc::new(WakeFlag::default());
        let b = Arc::new(WakeFlag::default());
        let old = Waker::from(Arc::clone(&a));
        let new = Waker::from(Arc::clone(&b));
        for _ in 0..32 {
            assert!(task.poll(&mut Context::from_waker(&old)).is_pending());
        }
        assert!(task.poll(&mut Context::from_waker(&new)).is_pending());
        drop(old);
        assert_eq!(Arc::strong_count(&a), 1);
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        let mut peer = scope.session();
        let _ = peer.submit(
            ReadTarget::new(object, ByteRead::range(8, 8)),
            crate::io::IoIntent::Fetch(crate::io::FetchPriority::Normal),
        );
        scope.flush(&mut peer);
        scheduler.complete(
            reads[0].id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(5, 8)),
                None,
            )),
        );
        assert!(scheduler.has_pending_io());
        assert!(b.0.load(Ordering::Acquire));
        assert!(matches!(
            task.poll(&mut Context::from_waker(&new)),
            Poll::Ready(Err(_))
        ));
        drop(peer);
        assert!(!scheduler.has_live_io());
    }

    #[test]
    fn previous_poll_waker_cannot_authorize_a_second_suspension() {
        let scheduler = Arc::new(IoScheduler::default());
        let held = Arc::new(parking_lot::Mutex::new(None::<Waker>));
        let mut task = NodeTask::new(Arc::clone(&held), (), &scheduler, |held, (), _| {
            Box::pin(std::future::poll_fn(move |cx| {
                let mut previous = held.lock();
                if previous.is_none() {
                    *previous = Some(cx.waker().clone());
                }
                Poll::<VortexResult<()>>::Pending
            }))
        });
        let flag = Arc::new(WakeFlag::default());
        let wake = Waker::from(Arc::clone(&flag));
        let mut cx = Context::from_waker(&wake);
        assert!(task.poll(&mut cx).is_pending());
        held.lock().as_ref().expect("registered").wake_by_ref();
        // A completion is still returning from wake_by_ref, holding the old waker.
        // The second poll did not register or issue another wake.
        assert!(matches!(task.poll(&mut cx), Poll::Ready(Err(_))));
        drop(wake);
        assert_eq!(Arc::strong_count(&flag), 1);
        flag.0.store(false, Ordering::Release);
        held.lock().as_ref().expect("stale").wake_by_ref();
        assert!(!flag.0.load(Ordering::Acquire));
    }
}
