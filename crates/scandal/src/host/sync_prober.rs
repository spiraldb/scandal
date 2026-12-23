//! Synchronous [`SyncRandomProber`] driving [`RandomProbe`] over a blocking [`HostIoDriver`].

use std::fmt;
use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use crate::probe::{RandomProbe, RandomProbeBatch, RandomProbeProgress, RandomProbeWave};

use super::io_driver::HostIoDriver;

/// Synchronous point-lookup driver wrapping [`RandomProbe`] and a blocking [`HostIoDriver`].
/// An error or unwind during a wave drops the underlying probe immediately to release pending I/O.
pub struct SyncRandomProber {
    probe: Option<RandomProbe>,
    io_driver: Arc<dyn HostIoDriver>,
    exec_ctx: ExecutionCtx,
    poll_batch: usize,
}

impl fmt::Debug for SyncRandomProber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncRandomProber")
            .field("active", &self.probe.is_some())
            .finish_non_exhaustive()
    }
}

impl SyncRandomProber {
    pub fn try_new(
        probe: RandomProbe,
        io_driver: Arc<dyn HostIoDriver>,
        session: &VortexSession,
    ) -> VortexResult<Self> {
        io_driver.validate_scheduler(probe.scheduler())?;
        if !io_driver.supports_blocking() {
            vortex_bail!("SyncRandomProber requires a blocking I/O driver");
        }
        Ok(Self {
            probe: Some(probe),
            io_driver,
            exec_ctx: ExecutionCtx::new(session.clone()),
            poll_batch: 64,
        })
    }

    #[must_use]
    pub fn with_poll_batch(mut self, poll_batch: usize) -> Self {
        self.poll_batch = poll_batch.max(1);
        self
    }

    #[must_use]
    pub fn execution_ctx_mut(&mut self) -> &mut ExecutionCtx {
        &mut self.exec_ctx
    }

    pub fn probe_wave(&mut self, wave: RandomProbeWave) -> VortexResult<Vec<RandomProbeBatch>> {
        let mut point = self
            .probe
            .take()
            .ok_or_else(|| vortex_err!("probe failed during a previous request"))?;
        if wave.is_empty() {
            self.probe = Some(point);
            return Ok(Vec::new());
        }
        let mut batches = Vec::new();
        point.push_input(wave)?;
        loop {
            match point.step(&mut self.exec_ctx)? {
                RandomProbeProgress::Batch(pb) => batches.push(pb),
                RandomProbeProgress::Blocked(waiter) => {
                    if !self.io_driver.supports_blocking() {
                        vortex_bail!("I/O driver can no longer make blocking progress");
                    }
                    let completed = self
                        .io_driver
                        .drive_sync(point.scheduler(), self.poll_batch)?;
                    if completed == 0 && !waiter.has_advanced() {
                        vortex_bail!("probe stalled with no pending I/O");
                    }
                }
                RandomProbeProgress::Yield => continue,
                RandomProbeProgress::NeedInput => break,
                RandomProbeProgress::Done => vortex_bail!("reusable probe ended unexpectedly"),
            }
        }
        self.probe = Some(point);
        Ok(batches)
    }

    pub fn probe_global_row_ids(
        &mut self,
        row_ids: impl IntoIterator<Item = u64>,
    ) -> VortexResult<Vec<RandomProbeBatch>> {
        self.probe_wave(RandomProbeWave::from_global_row_ids(row_ids))
    }
}
