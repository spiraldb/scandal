// SPDX-License-Identifier: Apache-2.0
//! DuckDB workers merge scalar partials and only the last successful caller emits.

use parking_lot::{Condvar, Mutex, MutexGuard};
use scandal::kernel::group_by::PartialMerger;
use vortex::array::ExecutionCtx;
use vortex::error::{VortexError, VortexExpect, VortexResult, vortex_err};
#[cfg(test)]
use vortex::{
    array::{IntoArray, VortexSessionExecute, arrays::PrimitiveArray},
    session::VortexSession,
};

use super::ReaderScan;
use super::next::{Host, Local};
use crate::duckdb::DataChunkRef;
use crate::native_io::{Polled, Waiting};
use crate::table_function::{ColumnAggregate, write_aggregates};

pub(super) struct Reduction {
    state: Mutex<Partials>,
    ready: Condvar,
    columns: Vec<ColumnAggregate>,
}

struct Partials {
    active: usize,
    // An active worker takes the merger out while using it. With no
    // active worker, None means the final row has already been emitted.
    merger: Option<PartialMerger>,
    failure: Option<VortexError>,
}

impl Reduction {
    pub(super) fn new(merger: PartialMerger, columns: Vec<ColumnAggregate>) -> Self {
        Self {
            state: Mutex::new(Partials {
                active: 0,
                merger: Some(merger),
                failure: None,
            }),
            ready: Condvar::new(),
            columns,
        }
    }

    fn available(&self) -> VortexResult<MutexGuard<'_, Partials>> {
        let mut state = self.state.lock();
        loop {
            if let Some(error) = &state.failure {
                return Err(error.clone());
            }
            if state.merger.is_some() || state.active == 0 {
                return Ok(state);
            }
            self.ready.wait(&mut state);
        }
    }

    fn fail(&self, error: VortexError) -> VortexError {
        let error = self.state.lock().failure.get_or_insert(error).clone();
        self.ready.notify_all();
        error
    }
}

/// A call owns a contribution until it has merged it, parked or failed.
struct Active<'a> {
    shared: &'a Reduction,
    counted: bool,
}

impl<'a> Active<'a> {
    fn enter(shared: &'a Reduction) -> VortexResult<Option<Self>> {
        let mut state = shared.available()?;
        if state.merger.is_none() {
            return Ok(None);
        }
        state.active += 1;
        Ok(Some(Self {
            shared,
            counted: true,
        }))
    }

    fn merge(
        &self,
        apply: impl FnOnce(&mut PartialMerger) -> VortexResult<()>,
    ) -> VortexResult<()> {
        let mut merger = self
            .shared
            .available()?
            .merger
            .take()
            .vortex_expect("active reduction");
        apply(&mut merger).map_err(|e| self.shared.fail(e))?;
        let mut state = self.shared.state.lock();
        state.merger = Some(merger);
        let result = state.failure.clone().map_or(Ok(()), Err);
        drop(state);
        self.shared.ready.notify_all();
        result
    }

    fn finish(
        mut self,
        emit: impl FnOnce(PartialMerger, &[ColumnAggregate]) -> VortexResult<()>,
    ) -> VortexResult<bool> {
        let mut state = self.shared.state.lock();
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        if state.active > 1 {
            // Leave atomically with the decision so two peers cannot both defer.
            state.active -= 1;
            self.counted = false;
            return Ok(false);
        }
        let merger = state.merger.take().vortex_expect("last active reduction");
        drop(state);
        emit(merger, &self.shared.columns).map_err(|e| self.shared.fail(e))?;
        Ok(true)
    }
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        if self.counted {
            if std::thread::panicking() {
                self.shared.fail(vortex_err!("a reduction worker panicked"));
            }
            self.shared.state.lock().active -= 1;
            self.shared.ready.notify_all();
        }
    }
}

impl Host {
    pub fn reduce(
        &self,
        shared: &Reduction,
        local: &mut Local,
        waiting: Waiting<'_>,
        chunk: &mut DataChunkRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ReaderScan> {
        let Some(active) = Active::enter(shared)? else {
            return Ok(ReaderScan::Finished);
        };
        loop {
            match self.next(local, waiting, ctx.session()) {
                Polled::Ready(Some(batch)) => {
                    let array = batch.map_err(|e| shared.fail(e))?;
                    active.merge(|merger| merger.merge(&array, ctx))?;
                }
                Polled::Blocked(wait) => return Ok(ReaderScan::Blocked(wait)),
                Polled::Ready(None) => {
                    let emitted = active.finish(|merger, columns| {
                        write_aggregates(columns, merger.finish()?, chunk)?;
                        Ok(())
                    })?;
                    return Ok(if emitted {
                        ReaderScan::HaveMoreOutput
                    } else {
                        ReaderScan::Finished
                    });
                }
            }
        }
    }
}

#[cfg(test)]
#[test]
fn an_abandoned_call_cannot_hold_the_last_partial() -> VortexResult<()> {
    let shared = count_reduction()?;
    let last = Active::enter(&shared)?.unwrap();
    let parked = Active::enter(&shared)?.unwrap();
    drop(parked);
    assert!(last.finish(|merger, _| {
        assert_eq!(merger.finish()?.len(), 1);
        Ok(())
    })?);
    assert!(Active::enter(&shared)?.is_none());
    Ok(())
}

#[cfg(test)]
fn count_reduction() -> VortexResult<Reduction> {
    let merger = PartialMerger::new(&[scandal::plan::AggRequest::row_count()], |_| true)?;
    Ok(Reduction::new(merger, vec![]))
}

#[cfg(test)]
#[test]
fn a_bad_last_partial_is_final_for_every_peer() -> VortexResult<()> {
    let shared = count_reduction()?;
    let worker = Active::enter(&shared)?.unwrap();
    let peer = Active::enter(&shared)?.unwrap();
    // The peer has seen Done. The last partial is still being merged.
    let invalid = PrimitiveArray::from_iter([1i64, 2]).into_array();
    let mut ctx = VortexSession::empty().create_execution_ctx();
    let error = worker.merge(|m| m.merge(&invalid, &mut ctx)).unwrap_err();
    drop(worker);
    let result = peer.finish(|_, _| panic!("emitted incomplete aggregate"));
    assert_eq!(result.unwrap_err().to_string(), error.to_string());
    assert!(Active::enter(&shared).is_err());
    Ok(())
}

#[cfg(test)]
#[test]
fn reduction_releases_the_mutex_for_merge_and_output() -> VortexResult<()> {
    let shared = count_reduction()?;
    let worker = Active::enter(&shared)?.unwrap();
    worker.merge(|_| {
        assert!(shared.state.try_lock().is_some());
        Ok(())
    })?;
    assert!(worker.finish(|_, _| {
        assert!(shared.state.try_lock().is_some());
        Ok(())
    })?);
    Ok(())
}
