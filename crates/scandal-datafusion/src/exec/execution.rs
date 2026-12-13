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

use crate::provider::vortex_to_df_err;
use datafusion::common::{DataFusionError, Result as DFResult};
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::future::Shared;
use parking_lot::Mutex;

pub(crate) trait RunState: Send + Sync + 'static {
    fn scan(&self) -> &scandal::operator::scan::Scan;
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

enum ScanRunPhase<T> {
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

struct ScanPartitionRegistry<T> {
    phase: ScanRunPhase<T>,
    claimed: Vec<bool>,
    count: usize,
    live: usize,
    completed: bool,
    delivered: bool,
}

impl<T> Default for ScanPartitionRegistry<T> {
    fn default() -> Self {
        Self {
            phase: ScanRunPhase::Unopened,
            claimed: Vec::new(),
            count: 0,
            live: 0,
            completed: false,
            delivered: false,
        }
    }
}

/// A fresh physical plan gets a fresh partition registry. Clones used as stream
/// descriptors share the set. No mutex is held while polling, waking or
/// dropping an initializer.
pub(crate) struct Execution<T>(Arc<Mutex<ScanPartitionRegistry<T>>>);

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
            ScanRunPhase::Active(run) => run.upgrade()?,
            ScanRunPhase::Paused(run) => Arc::clone(run),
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
        let mut registry = self.0.lock();
        if registry.claimed.is_empty() {
            registry.claimed.resize(partition_count, false);
        } else if registry.claimed.len() != partition_count {
            return Err(DataFusionError::Internal(
                "scan partition count changed during execution".into(),
            ));
        }
        if registry.claimed[partition] {
            // Preserve direct replay after early LIMIT cancellation or complete
            // consumption. Never split an active query or silently replace a
            // drained run before its other partitions have arrived.
            if registry.live != 0
                || (registry.completed
                    && registry.count != partition_count
                    && matches!(registry.phase, ScanRunPhase::Drained))
            {
                return Err(DataFusionError::Execution(format!(
                    "Scan partition {partition} already claimed. Use reset_plan_states for independent executions"
                )));
            }
            registry.claimed.fill(false);
            registry.count = 0;
            registry.completed = false;
            registry.delivered = false;
            if let ScanRunPhase::Paused(run) =
                std::mem::replace(&mut registry.phase, ScanRunPhase::Unopened)
            {
                retired = Some(run);
            }
        }
        registry.claimed[partition] = true;
        registry.count += 1;
        let run = match &registry.phase {
            ScanRunPhase::Unopened => {
                let open = Opening::new(init());
                let run = Arc::new(Run {
                    open,
                    state: OnceLock::new(),
                    failure: OnceLock::new(),
                });
                registry.phase = ScanRunPhase::Active(Arc::downgrade(&run));
                run
            }
            ScanRunPhase::Active(run) => run.upgrade().ok_or_else(|| {
                DataFusionError::Internal("active execution lost its participants".into())
            })?,
            ScanRunPhase::Paused(run) => {
                let run = Arc::clone(run);
                registry.phase = ScanRunPhase::Active(Arc::downgrade(&run));
                run
            }
            ScanRunPhase::Drained => return Ok(None),
            ScanRunPhase::Failed(err) => return Err(DataFusionError::Shared(Arc::clone(err))),
        };
        registry.live += 1;
        drop(registry);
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
        let mut registry = self.execution.0.lock();
        registry.delivered |= self.delivered;
        registry.completed |= matches!(self.disposition, Disposition::Complete);
        registry.live -= 1;
        if registry.live != 0 {
            return;
        }
        let state = self.run.state();
        // EOF is local to one worker. A later drop can still hand private
        // slots back to the frontier. Conversely a consumer may take the
        // last batch and drop its stream without ever polling EOF.
        let drained = state.map(|state| state.scan().is_drained()).transpose();
        let abandoned = matches!(drained, Ok(Some(false))) && self.run.failure.get().is_none();
        if abandoned && registry.delivered && registry.count < registry.claimed.len() {
            // An unseen local LIMIT partition can still resume this work.
            registry.phase = ScanRunPhase::Paused(Arc::clone(&self.run));
            return;
        }
        registry.phase = if let Some(error) = self.run.failure.get() {
            ScanRunPhase::Failed(Arc::clone(error))
        } else if let Err(err) = drained {
            ScanRunPhase::Failed(Arc::new(vortex_to_df_err(err)))
        } else if abandoned && !registry.delivered {
            // No output escaped. Let a later participant open again without
            // pinning a GET and its routes on a retained inactive plan.
            ScanRunPhase::Unopened
        } else if abandoned {
            ScanRunPhase::Failed(Arc::new(DataFusionError::Execution(
                "scan abandoned before exhaustion".into(),
            )))
        } else if state.is_some() {
            ScanRunPhase::Drained
        } else {
            ScanRunPhase::Unopened
        };
        drop(registry);
        if let Some(state) = state {
            if abandoned {
                state.scan().cancel();
            }
            state.finish();
        }
    }
}
