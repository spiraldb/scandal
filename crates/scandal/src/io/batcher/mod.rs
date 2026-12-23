//! Batch synchronous requests from producers that hand out independently polled futures.

use std::sync::Arc;

use parking_lot::Mutex;
use vortex_array::buffer::BufferHandle;
use vortex_error::VortexResult;

use super::{FetchPriority, IoScope, IoSession, MemoryPlacement, ReadBatch, ReadTarget};
use crate::sync::WaitQueue;

#[cfg(test)]
mod tests;

/// Collect host reads in submission order until the first request is polled
/// or the producer drops. Outstanding futures keep their scope alive.
#[derive(Debug)]
pub struct ReadBatcher {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    scope: IoScope,
    session: Mutex<Session>,
}

#[derive(Debug)]
struct Session {
    io: Option<IoSession>,
    active: Option<Arc<Wave>>,
}

#[derive(Debug, Default)]
struct Wave {
    state: Mutex<WaveState>,
    queue: WaitQueue,
}

#[derive(Debug, Default)]
struct WaveState {
    // Retain the targets until success so another request can retry.
    targets: Vec<ReadTarget>,
    phase: Phase,
}

#[derive(Debug, Default)]
enum Phase {
    #[default]
    Staged,
    Submitted(ReadBatch),
    Running,
    Ready(Arc<Vec<BufferHandle>>),
}

impl ReadBatcher {
    /// Use one session for successive batches in this scope.
    #[must_use]
    pub fn new(scope: IoScope) -> Self {
        let io = scope.session();
        Self {
            shared: Arc::new(Shared {
                scope,
                session: Mutex::new(Session {
                    io: Some(io),
                    active: None,
                }),
            }),
        }
    }

    /// Stage a request now. The returned future yields only this request's
    /// slots, in input order. Cancellation or failure of the polling leader
    /// lets a sibling resubmit the batch.
    pub fn stage(
        &self,
        targets: Vec<ReadTarget>,
    ) -> impl Future<Output = VortexResult<impl ExactSizeIterator<Item = BufferHandle> + use<>>> + use<>
    {
        let (wave, slots) = {
            let mut session = self.shared.session.lock();
            let wave = session.active.get_or_insert_with(Arc::default);
            let mut state = wave.state.lock();
            let start = state.targets.len();
            state.targets.extend(targets);
            (Arc::clone(wave), start..state.targets.len())
        };
        let shared = Arc::clone(&self.shared);
        async move {
            let buffers = wave.wait(&shared).await?;
            Ok(slots.map(move |slot| buffers[slot].clone()))
        }
    }
}

impl Drop for ReadBatcher {
    fn drop(&mut self) {
        let mut session = self.shared.session.lock();
        let Some(wave) = session.active.take() else {
            return;
        };
        // Only staged futures can still own this detached wave. If all were
        // cancelled before the producer dropped, there is no demand to flush.
        if Arc::strong_count(&wave) == 1 {
            return;
        }
        let mut state = wave.state.lock();
        let (batch, io) = self.shared.prepare(&mut session, &state);
        state.phase = Phase::Submitted(batch);
        drop(state);
        drop(session);
        self.shared.flush(io);
    }
}

impl Shared {
    fn prepare(&self, session: &mut Session, state: &WaveState) -> (ReadBatch, IoSession) {
        let mut io = session.io.take().unwrap_or_else(|| self.scope.session());
        let fetches = state
            .targets
            .iter()
            .map(|&t| (t, MemoryPlacement::Host, false));
        let batch = ReadBatch::stage(&mut io, FetchPriority::Normal, fetches);
        (batch, io)
    }

    // A driver wake can immediately stage and poll the next wave. Lend the
    // session to flush without holding either lock and cache at most one.
    fn flush(&self, mut io: IoSession) {
        self.scope.flush(&mut io);
        let mut session = self.session.lock();
        if session.io.is_none() {
            session.io = Some(io);
        }
    }
}

impl Wave {
    async fn wait(self: &Arc<Self>, shared: &Shared) -> VortexResult<Arc<Vec<BufferHandle>>> {
        let (batch, io) = loop {
            // Always acquire the session before the wave. Register interest
            // before releasing the wave so a racing completion cannot be lost.
            let waiter = {
                let mut session = shared.session.lock();
                let mut state = self.state.lock();
                match &state.phase {
                    Phase::Ready(buffers) => return Ok(Arc::clone(buffers)),
                    Phase::Running => self.queue.waiter(),
                    Phase::Submitted(_) | Phase::Staged => {
                        if let Phase::Submitted(batch) =
                            std::mem::replace(&mut state.phase, Phase::Running)
                        {
                            break (batch, None);
                        }
                        // A retry may overlap a newer wave. Only detach our own.
                        if session
                            .active
                            .as_ref()
                            .is_some_and(|w| Arc::ptr_eq(w, self))
                        {
                            session.active = None;
                        }
                        let (batch, io) = shared.prepare(&mut session, &state);
                        break (batch, Some(io));
                    }
                }
            };
            waiter.wait().await;
        };

        let _leader = Leader(self);
        if let Some(io) = io {
            shared.flush(io);
        }
        let buffers = Arc::new(batch.wait().await?);
        let mut state = self.state.lock();
        state.targets.clear();
        state.phase = Phase::Ready(Arc::clone(&buffers));
        drop(state);
        Ok(buffers)
    }
}

/// Successful leaders publish before waking siblings. Cancellation or error
/// leaves the original targets available to whichever sibling polls next.
struct Leader<'a>(&'a Wave);

impl Drop for Leader<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        if matches!(state.phase, Phase::Running) {
            state.phase = Phase::Staged;
        }
        drop(state);
        self.0.queue.notify_all();
    }
}
