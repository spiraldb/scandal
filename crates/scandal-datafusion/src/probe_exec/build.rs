//! One build per physical plan, even when sibling partitions use different task contexts.

use std::sync::{Arc, Weak};

use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use parking_lot::Mutex;

use super::{PreparedProbe, ProbeBuild};
use crate::exec::execution::Opening;

type Build = Opening<PreparedProbe>;

#[derive(Debug)]
enum ProbeBuildPhase {
    Unopened,
    Pending(Weak<Build>),
    Ready(Arc<Build>),
    Retired,
}

#[derive(Debug)]
struct ProbePartitionRegistry {
    partitions: Vec<bool>,
    remaining: usize,
    phase: ProbeBuildPhase,
}

#[derive(Debug)]
pub(super) struct ProbeExecution {
    registry: Mutex<ProbePartitionRegistry>,
}

impl ProbeExecution {
    pub(super) fn new(partitions: usize) -> Self {
        Self {
            registry: Mutex::new(ProbePartitionRegistry {
                partitions: vec![false; partitions],
                remaining: partitions,
                phase: ProbeBuildPhase::Unopened,
            }),
        }
    }

    /// Register before the stream is polled. Only streams own a pending build,
    /// so the last cancellation drops the child even if the plan lives on.
    pub(super) fn claim(
        &self,
        partition: usize,
        spec: &Arc<ProbeBuild>,
        context: &Arc<TaskContext>,
    ) -> DFResult<Arc<Build>> {
        let mut registry = self.registry.lock();
        if std::mem::replace(&mut registry.partitions[partition], true) {
            return Err(DataFusionError::Execution(format!(
                "Sorted probe partition {partition} already claimed. Use reset_plan_states to rerun"
            )));
        }
        registry.remaining -= 1;
        let build = match &registry.phase {
            ProbeBuildPhase::Unopened => {
                let spec = Arc::clone(spec);
                let context = Arc::clone(context);
                let build = Arc::new(Opening::new(async move {
                    spec.init_shared_probe(context).await
                }));
                registry.phase = ProbeBuildPhase::Pending(Arc::downgrade(&build));
                build
            }
            ProbeBuildPhase::Pending(weak) => weak.upgrade().ok_or_else(|| {
                DataFusionError::Execution(
                    "Sorted probe build cancelled. Use reset_plan_states to rerun".into(),
                )
            })?,
            ProbeBuildPhase::Ready(build) => Arc::clone(build),
            ProbeBuildPhase::Retired => {
                return Err(DataFusionError::Internal(
                    "Sorted probe already retired".into(),
                ));
            }
        };
        if registry.remaining == 0 {
            // Every stream now owns its claim, even if the build hasn't started.
            registry.phase = ProbeBuildPhase::Retired;
        }
        Ok(build)
    }

    pub(super) async fn start(&self, build: Arc<Build>) -> DFResult<Arc<PreparedProbe>> {
        let result = build.start().await;
        // Publish success or failure for sequential claims before this stream
        // can drop its handle. Never restore a retired build on late completion.
        let mut registry = self.registry.lock();
        if matches!(registry.phase, ProbeBuildPhase::Pending(_)) {
            registry.phase = ProbeBuildPhase::Ready(build);
        }
        result.map_err(DataFusionError::Shared)
    }
}
