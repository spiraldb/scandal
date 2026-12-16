//! Output collection and the checks at the end of each split and run.

use vortex_array::ArrayRef;

use super::super::layout;
use super::super::operation::{self, SplitOutput};
use super::super::oracle::{self, Stop};
use super::super::{Check, Contract, Control, Finding, Kind};
use super::{Host, Observed};

impl Host<'_> {
    pub(super) fn publish(&mut self, batch: ArrayRef) -> Check<Observed> {
        if let Some(a) = &self.case.aggregate {
            if a.partials.is_none() {
                return Err(Finding::new(
                    Kind::Engine,
                    "one-shot aggregate emitted a batch",
                ));
            }
            for row in 0..batch.len() {
                let partials = batch.execute_scalar(row, &mut self.ctx)?;
                for slot in 0..self.engine.aggregates.len() {
                    let partial = partials.as_struct().field_by_idx(slot).ok_or_else(|| {
                        Finding::new(Kind::Engine, format!("partial row lacks slot {slot}"))
                    })?;
                    self.accumulators.merge_partial(slot, &partial)?;
                }
            }
            return Ok(Observed::Batch(batch.len()));
        }
        let rows = layout::decode(batch, self.case, &mut self.ctx)?;
        let len = rows.len();
        if self.output.len() + len > self.case.rows() {
            return Err(Finding::new(
                Kind::Answer,
                "emitted more than the entire table",
            ));
        }
        if let Some(floor) = self.case.schedule.tighten {
            if !self.tightened {
                return Err(Finding::new(Kind::Harness, "output before tightening"));
            }
            if let Some(id) = rows.iter().filter_map(|r| r.ordinal).find(|&id| id < floor) {
                return Err(Finding::new(
                    Kind::StaleGeneration,
                    format!("id {id} below floor {floor}"),
                ));
            }
        }
        self.output.extend(rows);
        if self.case.split.is_none() {
            oracle::check(self.case, &self.output, Stop::Failed)?;
        }
        Ok(Observed::Batch(len))
    }

    pub fn verify(&self) -> Check<()> {
        let gauge = self.engine.io.resource_snapshot();
        let bytes: usize = self.reads.values().map(|r| r.bytes).sum();
        let expected = bytes + usize::from(self.case.control == Control::ExtraByte && bytes > 0);
        if gauge.in_flight_reads != self.reads.len() {
            return Err(Finding::new(
                Kind::Conservation,
                format!(
                    "outstanding reads expected {}, observed {}",
                    self.reads.len(),
                    gauge.in_flight_reads
                ),
            ));
        }
        if gauge.in_flight_bytes != expected {
            let delta = expected as i128 - gauge.in_flight_bytes as i128;
            return Err(Finding::new(
                Kind::Conservation,
                format!(
                    "outstanding bytes off by {delta:+} over {} issued reads",
                    self.reads.len()
                ),
            ));
        }
        Ok(())
    }

    /// The current split has drained: check its contract and keep its rows.
    pub(super) fn end(&mut self) -> Check<()> {
        let Some(current) = self.current.take() else {
            return Ok(());
        };
        // An operator learns of failure only from its own step.
        let drained = match &current.scan {
            Some((scan, _)) => scan.is_drained(),
            None => Ok(true),
        };
        let cancelled = current.scan.as_ref().is_some_and(|(s, _)| s.is_cancelled());
        if self.cancelled {
            if !cancelled || drained.is_ok() {
                return Err(Finding::new(Kind::Engine, "cancellation reported success"));
            }
        } else if self.case.contract == Contract::CancelAfterIssue {
            return Err(Finding::new(
                Kind::Harness,
                "cancellation never reached issue",
            ));
        } else {
            match drained {
                // The host learns of a failure from a worker or the drain.
                Err(error) => {
                    self.failure.reported.get_or_insert(error.to_string());
                }
                Ok(false) if self.failure.reported.is_none() => {
                    return Err(Finding::new(
                        Kind::Stalled,
                        "workers retired before logical drain",
                    ));
                }
                Ok(_) => {}
            }
        }
        // Only an injected read fault or a refused host allocation may fail a scan.
        if let Some(error) = &self.failure.reported
            && !self.failure.faulted
            && self.engine.refusals() == self.failure.refusals
        {
            return Err(Finding::new(Kind::Engine, error.clone()));
        }
        let gauge = self.engine.io.resource_snapshot();
        if gauge.queued_logical_reads != 0
            || gauge.queued_logical_bytes != 0
            || self.engine.io.has_pending_io()
        {
            return Err(Finding::new(
                Kind::Conservation,
                format!("undrained I/O: {gauge:?}"),
            ));
        }
        if let Some((scan, _)) = &current.scan {
            let t = scan.telemetry();
            self.metadata.0 += t.nodes_answered_from_metadata;
            self.metadata.1 += t.zones_answered_from_metadata;
        }
        let stop = match (self.cancelled, &self.failure.reported) {
            (true, _) => Stop::Cancelled,
            (false, Some(_)) => Stop::Failed,
            (false, None) => Stop::Finished,
        };
        self.splits.push(SplitOutput {
            range: current.range.clone(),
            estimate: current.estimate,
            rows: std::mem::take(&mut self.output),
            stop,
        });
        // Every transfer charge returns once the scan and its workers are gone.
        drop(current);
        let active = self.engine.io.budget().map_or(0, |b| b.active_bytes());
        if active != 0 {
            return Err(Finding::new(
                Kind::Conservation,
                format!("{active} active segment bytes outlive the scan"),
            ));
        }
        Ok(())
    }

    pub fn finish(&mut self) -> Check<()> {
        if self.case.schedule.tighten.is_some() && !self.tightened {
            return Err(Finding::new(
                Kind::Harness,
                "tightening never reached issue",
            ));
        }
        self.end()?;
        self.check()
    }

    pub(super) fn check(&mut self) -> Check<()> {
        if self.case.contract == Contract::CancelAfterIssue && !self.cancelled {
            return Err(Finding::new(
                Kind::Harness,
                "cancellation never reached issue",
            ));
        }
        let c = self.case;
        if self.engine.unplanned.is_some() {
            return Ok(());
        }
        let stop = self
            .splits
            .iter()
            .map(|s| s.stop)
            .find(|&s| s != Stop::Finished);
        #[cfg(all(feature = "merge", feature = "probe"))]
        if let Some(op) = &c.operator {
            let rows = self.splits.pop().map(|s| s.rows).unwrap_or_default();
            let stop = stop.unwrap_or(Stop::Finished);
            return operation::check_keyed(c, op, &rows, &self.found, stop);
        }
        if let Some(a) = &c.aggregate {
            // A stopped aggregate produces no total.
            if stop.is_some() {
                return Ok(());
            }
            let answers = self
                .accumulators
                .finish()?
                .iter()
                .map(layout::answer)
                .collect::<Result<Vec<_>, _>>()?;
            return operation::check_aggregate(c, a, &answers);
        }
        if c.split.is_some() {
            return operation::check_splits(c, &self.splits);
        }
        let rows = self.splits.pop().map(|s| s.rows).unwrap_or_default();
        oracle::check(c, &rows, stop.unwrap_or(Stop::Finished))
    }
}
