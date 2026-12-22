//! Translate Lance's owned read futures into coalesced Scandal demand batches.

use bytes::Bytes;
use futures::future::BoxFuture;
use lance_encoding::EncodingsIo;
use parking_lot::Mutex;
use scandal::{
    io::{
        ByteRead, FetchPriority, IoScope, IoSession, ObjectId, ReadBatch, ReadBatchBuilder,
        ReadTarget,
    },
    plan::IoContext,
};
use std::{ops::Range, sync::Arc};
use tokio::sync::OnceCell;
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_ensure};

struct WaveState {
    targets: Vec<ReadTarget>,
    sealed: bool,
    submitted: Option<ReadBatch>,
}

struct Wave {
    inner: Mutex<WaveState>,
    results: OnceCell<Arc<[BufferHandle]>>,
}

impl std::fmt::Debug for Wave {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Wave").finish_non_exhaustive()
    }
}

struct SessionState {
    session: IoSession,
    active_wave: Option<Arc<Wave>>,
}

impl std::fmt::Debug for SessionState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionState").finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(crate) struct Reads {
    scope: Arc<IoScope>,
    state: Arc<Mutex<SessionState>>,
    object: ObjectId,
    limit: u64,
}

impl Reads {
    pub(crate) fn new(scope: IoScope, object: ObjectId, limit: u64) -> Self {
        let scope = Arc::new(scope);
        let session = scope.session();
        Self {
            scope,
            state: Arc::new(Mutex::new(SessionState {
                session,
                active_wave: None,
            })),
            object,
            limit,
        }
    }
}

impl Drop for Reads {
    fn drop(&mut self) {
        let wave = self.state.lock().active_wave.clone();
        if let Some(wave) = wave {
            flush_wave(&self.scope, &self.state, &wave, false);
        }
    }
}

/// Seals `wave` (detaching it from `state.active_wave`) and ensures a `ReadBatch` is submitted.
/// When `resubmit_if_missing` is `true` (polling a sibling future after a prior leader was
/// cancelled/dropped before populating `wave.results`), re-submits the retained `targets`.
fn flush_wave(
    scope: &IoScope,
    state: &Mutex<SessionState>,
    wave: &Arc<Wave>,
    resubmit_if_missing: bool,
) {
    let mut guard = state.lock();
    let mut inner = wave.inner.lock();
    if wave.results.initialized() || inner.targets.is_empty() {
        return;
    }
    if inner.sealed && (!resubmit_if_missing || inner.submitted.is_some()) {
        return;
    }
    inner.sealed = true;
    if guard
        .active_wave
        .as_ref()
        .is_some_and(|active| Arc::ptr_eq(active, wave))
    {
        guard.active_wave = None;
    }
    if inner.submitted.is_none() {
        let mut builder = ReadBatchBuilder::with_capacity(inner.targets.len());
        for t in &inner.targets {
            builder.add_fetch(*t);
        }
        let batch = scope.submit_batch(&mut guard.session, builder, FetchPriority::Normal);
        inner.submitted = Some(batch);
    }
}

fn target(object: ObjectId, limit: u64, range: &Range<u64>) -> VortexResult<ReadTarget> {
    vortex_ensure!(
        range.start < range.end && range.end <= limit,
        "Invalid Lance range {range:?} with limit {limit}"
    );
    let len = u32::try_from(range.end - range.start)?;
    Ok(ReadTarget::new(object, ByteRead::range(range.start, len)))
}

impl EncodingsIo for Reads {
    fn submit_request(
        &self,
        ranges: Vec<Range<u64>>,
        _: u64,
    ) -> BoxFuture<'static, lance_core::Result<Vec<Bytes>>> {
        // Stage all synchronous page requests from the same Lance scheduling wave into one
        // shared `Wave` and flush them together in a single `scope.submit_batch` on the first
        // future poll (or when `Reads` drops), reusing one `IoSession` so Scandal coalesces
        // adjacent pages.
        let mut req_targets = Vec::with_capacity(ranges.len());
        for range in &ranges {
            if range.start == range.end {
                continue;
            }
            match target(self.object, self.limit, range) {
                Ok(read) => req_targets.push(read),
                Err(error) => {
                    return Box::pin(async move { Err(lance_core::Error::io(error.to_string())) });
                }
            }
        }
        if req_targets.is_empty() {
            let len = ranges.len();
            return Box::pin(async move { Ok(vec![Bytes::new(); len]) });
        }

        let (wave, slot_range) = {
            let mut guard = self.state.lock();
            let wave = Arc::clone(guard.active_wave.get_or_insert_with(|| {
                Arc::new(Wave {
                    inner: Mutex::new(WaveState {
                        targets: Vec::new(),
                        sealed: false,
                        submitted: None,
                    }),
                    results: OnceCell::new(),
                })
            }));
            let slot_range = {
                let mut inner = wave.inner.lock();
                let start = inner.targets.len();
                inner.targets.extend(req_targets);
                start..inner.targets.len()
            };
            (wave, slot_range)
        };

        let scope = Arc::clone(&self.scope);
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let _scope = &scope;
            let all_buffers =
                wave.results
                    .get_or_try_init(|| async {
                        flush_wave(&scope, &state, &wave, true);
                        let batch = wave.inner.lock().submitted.take().ok_or_else(|| {
                            lance_core::Error::io("Missing staged Lance ReadBatch")
                        })?;
                        let buffers = batch
                            .wait()
                            .await
                            .map_err(|e| lance_core::Error::io(e.to_string()))?;
                        wave.inner.lock().targets.clear();
                        Ok::<Arc<[BufferHandle]>, lance_core::Error>(Arc::from(buffers))
                    })
                    .await?;

            let mut slice = all_buffers[slot_range].iter();
            ranges
                .into_iter()
                .map(|range| {
                    if range.is_empty() {
                        return Ok(Bytes::new());
                    }
                    let buffer = slice
                        .next()
                        .ok_or_else(|| lance_core::Error::io("Missing Lance page"))?;
                    buffer
                        .clone()
                        .try_into_host_sync()
                        .map(|b| b.into_bytes())
                        .map_err(|e| lance_core::Error::io(e.to_string()))
                })
                .collect()
        })
    }
}

pub(crate) async fn fetch(
    io: &mut IoContext<'_>,
    object: ObjectId,
    limit: u64,
    ranges: &[Range<u64>],
) -> VortexResult<Vec<Bytes>> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let targets = ranges
        .iter()
        .map(|r| target(object, limit, r))
        .collect::<VortexResult<Vec<_>>>()?;
    io.submit_fetch(targets, FetchPriority::Normal)
        .wait()
        .await?
        .into_iter()
        .map(|buffer| {
            let bytes = buffer.try_into_host_sync()?.into_bytes();
            vortex_ensure!(!bytes.is_empty(), "Empty Lance metadata response");
            Ok(bytes)
        })
        .collect()
}
