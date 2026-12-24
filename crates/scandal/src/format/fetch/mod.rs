//! A decoder declares one batch of independent physical dependencies. The
//! operator owns its execution, including when a dependent batch can start.

mod tail;

use std::ops::ControlFlow::{self, Break, Continue};
use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_array::buffer::BufferHandle;
use vortex_error::VortexResult;

pub use self::tail::RetainedTail;
use crate::io::{FetchPriority, IoScheduler, ObjectId, ReadTarget};
use crate::plan::IoContext;

/// Physical inputs and their synchronous decoder. A batch may have no
/// targets when the opening transfer already supplied all its bytes.
pub trait FetchDecode: Send + Sized + 'static {
    type Output: Send + 'static;

    /// Required reads only, in decoder order. Duplicate targets are legal.
    fn targets(&self) -> &[ReadTarget];

    /// A decoder relying on a particular file extent must bind its offsets
    /// to that revision even when the first transfer establishes the length.
    fn extent(&self) -> Option<(ObjectId, u64)> {
        None
    }

    /// Keep a verified input reachable by other work in this scope.
    fn retain(&self) -> bool {
        false
    }

    /// Priority for the physical fetches of this batch.
    fn priority(&self) -> FetchPriority {
        FetchPriority::Pioneer
    }

    /// Consume all inputs together, after successful delivery. Optional
    /// inputs may use resident bytes but cannot initiate additional reads.
    /// Return verified results to the caller for publication. Cancellation
    /// can discard a completed compute result before its owner accepts it.
    fn decode(
        self,
        buffers: Vec<BufferHandle>,
        resident: &ResidentBytes<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self::Output>;
}

/// Read-only access to bytes carried by an earlier metadata transfer.
pub struct ResidentBytes<'a>(&'a IoScheduler);

impl<'a> ResidentBytes<'a> {
    /// Borrow read-only resident metadata lookups from `scheduler`.
    #[must_use]
    pub fn new(scheduler: &'a IoScheduler) -> Self {
        Self(scheduler)
    }

    /// A miss carries no interest in future reads.
    #[must_use]
    pub fn get(&self, target: ReadTarget) -> Option<BufferHandle> {
        self.0.resident_metadata(target)
    }
}

impl IoContext<'_> {
    /// Submit a prepared batch immediately. The caller may construct
    /// independent futures before polling this one for its decoded result.
    pub fn fetch_decode<R: FetchDecode>(
        &mut self,
        read: R,
    ) -> impl Future<Output = VortexResult<R::Output>> + Send + '_ {
        let extent = read.extent();
        let checked = extent.map_or(Ok(()), |(id, size)| self.check_footer_extent(id, size));
        let batch = (checked.is_ok() && !read.targets().is_empty()).then(|| {
            self.submit_fetches(
                read.targets().iter().copied(),
                read.priority(),
                read.retain(),
            )
        });
        async move {
            checked?;
            let buffers = match batch {
                Some(batch) => batch.wait().await?,
                None => Vec::new(),
            };
            if let Some((id, len)) = extent {
                self.check_footer_extent(id, len)?;
            }
            let scheduler = Arc::clone(self.scheduler());
            self.compute(move |ctx| read.decode(buffers, &ResidentBytes(&scheduler), ctx))
                .await
        }
    }

    /// Start a synchronous parser on compute. Steps whose `targets()` are
    /// empty short-circuit on the same compute turn; each remaining
    /// continuation is driven with [`Self::fetch_decode`] until `Break`.
    pub async fn discover<R, T>(
        &mut self,
        start: impl FnOnce(&mut ExecutionCtx) -> VortexResult<ControlFlow<T, R>> + Send + 'static,
    ) -> VortexResult<T>
    where
        R: FetchDecode<Output = ControlFlow<T, R>>,
        T: Send + 'static,
    {
        let scheduler = Arc::clone(self.scheduler());
        let mut step = self
            .compute(move |ctx| {
                let mut step = start(ctx)?;
                while let Continue(read) = step {
                    if !read.targets().is_empty() {
                        return Ok(Continue(read));
                    }
                    if let Some((object, size)) = read.extent() {
                        scheduler.check_footer_extent(object, size)?;
                    }
                    step = read.decode(Vec::new(), &ResidentBytes(&scheduler), ctx)?;
                }
                Ok(step)
            })
            .await?;
        loop {
            match step {
                Break(output) => return Ok(output),
                Continue(read) => {
                    step = self.fetch_decode(read).await?;
                }
            }
        }
    }

    /// Prepare a one-shot [`FetchDecode`] on compute and resolve it in the
    /// caller's scope, short-circuiting resident batches on the same compute turn.
    pub async fn resolve_decode<R: FetchDecode>(
        &mut self,
        declare: impl FnOnce(&mut ExecutionCtx) -> VortexResult<R> + Send + 'static,
    ) -> VortexResult<R::Output> {
        struct Once<R>(R);

        impl<R: FetchDecode> FetchDecode for Once<R> {
            type Output = ControlFlow<R::Output, Self>;

            fn targets(&self) -> &[ReadTarget] {
                self.0.targets()
            }

            fn extent(&self) -> Option<(ObjectId, u64)> {
                self.0.extent()
            }

            fn retain(&self) -> bool {
                self.0.retain()
            }

            fn priority(&self) -> FetchPriority {
                self.0.priority()
            }

            fn decode(
                self,
                buffers: Vec<BufferHandle>,
                resident: &ResidentBytes<'_>,
                ctx: &mut ExecutionCtx,
            ) -> VortexResult<Self::Output> {
                self.0.decode(buffers, resident, ctx).map(Break)
            }
        }

        self.discover(move |ctx| declare(ctx).map(|read| Continue(Once(read))))
            .await
    }
}
