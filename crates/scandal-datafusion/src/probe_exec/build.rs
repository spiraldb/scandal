//! One build per physical plan, even when sibling partitions use different task contexts.

use std::sync::{Arc, Weak};

use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use parking_lot::Mutex;

use super::{PreparedProbe, ProbeBuild};
use crate::exec::execution::Opening;

type Build = Opening<PreparedProbe>;

#[derive(Debug)]
enum Phase {
    Unopened,
    Pending(Weak<Build>),
    Ready(Arc<Build>),
    Retired,
}

#[derive(Debug)]
struct Claims {
    partitions: Vec<bool>,
    remaining: usize,
    phase: Phase,
}

#[derive(Debug)]
pub(super) struct ProbeExecution {
    claims: Mutex<Claims>,
}

impl ProbeExecution {
    pub(super) fn new(partitions: usize) -> Self {
        Self {
            claims: Mutex::new(Claims {
                partitions: vec![false; partitions],
                remaining: partitions,
                phase: Phase::Unopened,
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
        let mut claims = self.claims.lock();
        if std::mem::replace(&mut claims.partitions[partition], true) {
            return Err(DataFusionError::Execution(format!(
                "Sorted probe partition {partition} already claimed. Use reset_plan_states to rerun"
            )));
        }
        claims.remaining -= 1;
        let build = match &claims.phase {
            Phase::Unopened => {
                let spec = Arc::clone(spec);
                let context = Arc::clone(context);
                let build = Arc::new(Opening::new(async move {
                    spec.init_shared_probe(context).await
                }));
                claims.phase = Phase::Pending(Arc::downgrade(&build));
                build
            }
            Phase::Pending(weak) => weak.upgrade().ok_or_else(|| {
                DataFusionError::Execution(
                    "Sorted probe build cancelled. Use reset_plan_states to rerun".into(),
                )
            })?,
            Phase::Ready(build) => Arc::clone(build),
            Phase::Retired => {
                return Err(DataFusionError::Internal(
                    "Sorted probe already retired".into(),
                ));
            }
        };
        if claims.remaining == 0 {
            // Every stream now owns its claim, even if the build hasn't started.
            claims.phase = Phase::Retired;
        }
        Ok(build)
    }

    pub(super) async fn start(&self, build: Arc<Build>) -> DFResult<Arc<PreparedProbe>> {
        let result = build.start().await;
        // Publish success or failure for sequential claims before this stream
        // can drop its handle. Never restore a retired build on late completion.
        let mut claims = self.claims.lock();
        if matches!(claims.phase, Phase::Pending(_)) {
            claims.phase = Phase::Ready(build);
        }
        result.map_err(DataFusionError::Shared)
    }
}
