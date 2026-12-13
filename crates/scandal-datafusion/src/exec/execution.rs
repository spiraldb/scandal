//! One DataFusion leaf can be polled by many tasks. Partitions identify the
//! participants. A TaskContext identifies neither a run nor a partition.
//!
//! Opening belongs to the run. A late partition sees the terminal outcome
//! even after the last worker has returned all its resources.
//!
//! Use DataFusion's reset_plan_states for independent executions. Direct
//! replay after partial consumption is only identifiable when a previously
//! claimed ordinal arrives first and no sibling streams are still live.

use std::sync::{Arc, OnceLock, Weak};

use datafusion::common::{DataFusionError, Result as DFResult};
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::future::Shared;
use parking_lot::Mutex;

pub(crate) trait RunState: Send + Sync + 'static {
    fn scan(&self) -> &scandal::scan::Scan;
    fn finish(&self);
}

type Failure = Arc<DataFusionError>;
type Outcome<T> = Result<Arc<T>, Failure>;

/// Any sibling can advance the open, even if the previous poller is
/// backpressured and retains its stream. No task owns a guard across I/O.
#[derive(Debug)]
pub(crate) struct Opening<T>(Shared<BoxFuture<'static, Outcome<T>>>);

impl<T> Opening<T> {
    pub(crate) fn new(init: impl Future<Output = DFResult<T>> + Send + 'static) -> Self {
        Self(
            async move { init.await.map(Arc::new).map_err(Arc::new) }
                .boxed()
                .shared(),
        )
    }

    pub(crate) async fn start(&self) -> Outcome<T> {
        self.0.clone().await
    }
}

struct Run<T> {
    open: Opening<T>,
    state: OnceLock<Arc<T>>,
    failure: OnceLock<Failure>,
}

impl<T> Run<T> {
    fn state(&self) -> Option<&Arc<T>> {
        self.state.get()
    }
}

enum Phase<T> {
    Unopened,
    // Only live partition tickets keep the initializer alive. In particular
    // the initializer can hold a descriptor of the plan without a cycle.
    Active(Weak<Run<T>>),
    // A local LIMIT can drop its input before another partition is
    // scheduled. Only a fully opened run with undelivered work can pause.
    Paused(Arc<Run<T>>),
    Drained,
    Failed(Failure),
}

struct Claims<T> {
    phase: Phase<T>,
    claimed: Vec<bool>,
    count: usize,
    live: usize,
    completed: bool,
    delivered: bool,
}

impl<T> Default for Claims<T> {
    fn default() -> Self {
        Self {
            phase: Phase::Unopened,
            claimed: Vec::new(),
            count: 0,
            live: 0,
            completed: false,
            delivered: false,
        }
    }
}

/// A fresh physical plan gets a fresh set of claims. Clones used as stream
/// descriptors share the set. No mutex is held while polling, waking or
/// dropping an initializer.
pub(crate) struct Execution<T>(Arc<Mutex<Claims<T>>>);

impl<T> Clone for Execution<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Default for Execution<T> {
    fn default() -> Self {
        Self(Arc::default())
    }
}

impl<T: RunState> Execution<T> {
    pub(super) fn current(&self) -> Option<Arc<T>> {
        let run = match &self.0.lock().phase {
            Phase::Active(run) => run.upgrade()?,
            Phase::Paused(run) => Arc::clone(run),
            _ => return None,
        };
        run.state().map(Arc::clone)
    }

    /// None means a late participant in an already exhausted scan. The
    /// operator supplies its empty output (a neutral partial for reductions).
    pub(crate) fn claim<F: Future<Output = DFResult<T>> + Send + 'static>(
        &self,
        partition: usize,
        partition_count: usize,
        init: impl FnOnce() -> F,
    ) -> DFResult<Option<Partition<T>>> {
        if partition >= partition_count {
            return Err(DataFusionError::Internal(format!(
                "Partition {partition} out of range for {partition_count} scan partitions"
            )));
        }
        let mut retired = None;
        let mut claims = self.0.lock();
        if claims.claimed.is_empty() {
            claims.claimed.resize(partition_count, false);
        } else if claims.claimed.len() != partition_count {
            return Err(DataFusionError::Internal(
                "scan partition count changed during execution".into(),
            ));
        }
        if claims.claimed[partition] {
            // Preserve direct replay after early LIMIT cancellation or complete
            // consumption. Never split an active query or silently replace a
            // drained run before its other partitions have arrived.
            if claims.live != 0
                || (claims.completed
                    && claims.count != partition_count
                    && matches!(claims.phase, Phase::Drained))
            {
                return Err(DataFusionError::Execution(format!(
                    "Scan partition {partition} already claimed. Use reset_plan_states for independent executions"
                )));
            }
            claims.claimed.fill(false);
            claims.count = 0;
            claims.completed = false;
            claims.delivered = false;
            if let Phase::Paused(run) = std::mem::replace(&mut claims.phase, Phase::Unopened) {
                retired = Some(run);
            }
        }
        claims.claimed[partition] = true;
        claims.count += 1;
        let run = match &claims.phase {
            Phase::Unopened => {
                let open = Opening::new(init());
                let run = Arc::new(Run {
                    open,
                    state: OnceLock::new(),
                    failure: OnceLock::new(),
                });
                claims.phase = Phase::Active(Arc::downgrade(&run));
                run
            }
            Phase::Active(run) => run.upgrade().ok_or_else(|| {
                DataFusionError::Internal("active execution lost its participants".into())
            })?,
            Phase::Paused(run) => {
                let run = Arc::clone(run);
                claims.phase = Phase::Active(Arc::downgrade(&run));
                run
            }
            Phase::Drained => return Ok(None),
            Phase::Failed(err) => return Err(DataFusionError::Shared(Arc::clone(err))),
        };
        claims.live += 1;
        drop(claims);
        if let Some(state) = retired.as_ref().and_then(|r| r.state()) {
            state.scan().cancel();
            state.finish();
        }
        Ok(Some(Partition {
            execution: self.clone(),
            run,
            disposition: Disposition::ReturnWork,
            delivered: false,
        }))
    }
}

enum Disposition {
    ReturnWork,
    MustFinish,
    Complete,
}

pub(crate) struct Partition<T: RunState> {
    execution: Execution<T>,
    run: Arc<Run<T>>,
    disposition: Disposition,
    delivered: bool,
}

impl<T: RunState> Partition<T> {
    pub(crate) async fn start(&self) -> DFResult<Arc<T>> {
        self.check()?;
        match self.run.open.start().await {
            Ok(state) => {
                // Never peek into a possibly poisoned future during Drop.
                self.run.state.get_or_init(|| Arc::clone(&state));
                self.check()?;
                Ok(state)
            }
            Err(err) => Err(self.latch(err)),
        }
    }

    pub(crate) fn check(&self) -> DFResult<()> {
        if let Some(err) = self.run.failure.get() {
            return Err(DataFusionError::Shared(Arc::clone(err)));
        }
        Ok(())
    }

    pub(crate) fn fail(&self, error: DataFusionError) -> DataFusionError {
        self.latch(Arc::new(error))
    }

    fn latch(&self, error: Failure) -> DataFusionError {
        if self.run.failure.set(Arc::clone(&error)).is_ok()
            && let Some(state) = self.run.state()
        {
            state.scan().cancel();
        }
        DataFusionError::Shared(self.run.failure.get().cloned().unwrap_or(error))
    }

    /// A partial already collected by the adapter must reach its consumer.
    pub(crate) fn require_completion(&mut self) {
        self.disposition = Disposition::MustFinish;
    }

    pub(super) fn delivered_batch(&mut self) {
        self.delivered = true;
    }

    pub(crate) fn complete(&mut self) {
        self.disposition = Disposition::Complete;
    }
}

impl<T: RunState> Drop for Partition<T> {
    fn drop(&mut self) {
        if matches!(self.disposition, Disposition::MustFinish) {
            let _ = self.fail(DataFusionError::Execution(
                "aggregate partition dropped before it returned its partial state".into(),
            ));
        }
        if self.run.failure.get().is_none()
            && self
                .run
                .state()
                .is_some_and(|state| state.scan().is_cancelled())
        {
            let _ = self.fail(DataFusionError::Execution(
                "scan stopped before delivery".into(),
            ));
        }
        let mut claims = self.execution.0.lock();
        claims.delivered |= self.delivered;
        claims.completed |= matches!(self.disposition, Disposition::Complete);
        claims.live -= 1;
        if claims.live != 0 {
            return;
        }
        let state = self.run.state();
        // EOF is local to one worker. A later drop can still hand private
        // slots back to the frontier. Conversely a consumer may take the
        // last batch and drop its stream without ever polling EOF.
        let abandoned = state.is_some_and(|state| !state.scan().is_drained())
            && self.run.failure.get().is_none();
        if abandoned && claims.delivered && claims.count < claims.claimed.len() {
            // An unseen local LIMIT partition can still resume this work.
            claims.phase = Phase::Paused(Arc::clone(&self.run));
            return;
        }
        claims.phase = if let Some(error) = self.run.failure.get() {
            Phase::Failed(Arc::clone(error))
        } else if abandoned && !claims.delivered {
            // No output escaped. Let a later participant open again without
            // pinning a GET and its routes on a retained inactive plan.
            Phase::Unopened
        } else if abandoned {
            Phase::Failed(Arc::new(DataFusionError::Execution(
                "scan abandoned before exhaustion".into(),
            )))
        } else if state.is_some() {
            Phase::Drained
        } else {
            Phase::Unopened
        };
        drop(claims);
        if let Some(state) = state {
            if abandoned {
                state.scan().cancel();
            }
            state.finish();
        }
    }
}
