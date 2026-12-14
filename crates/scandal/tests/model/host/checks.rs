//! Output collection and the checks at the end of each split and run.

use vortex_array::ArrayRef;

use super::super::layout;
use super::super::operation::{self, SplitOutput};
use super::super::{Check, Contract, Control, Finding, Kind, oracle};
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
        self.output.extend(rows);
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
        let scan = &current.scan;
        if self.cancelled {
            if !scan.is_cancelled() || scan.is_drained().is_ok() {
                return Err(Finding::new(Kind::Engine, "cancellation reported success"));
            }
        } else if self.case.contract == Contract::CancelAfterIssue {
            return Err(Finding::new(
                Kind::Harness,
                "cancellation never reached issue",
            ));
        } else if !scan.is_drained()? {
            return Err(Finding::new(
                Kind::Stalled,
                "workers retired before logical drain",
            ));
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
        let t = scan.telemetry();
        self.metadata.0 += t.nodes_answered_from_metadata;
        self.metadata.1 += t.zones_answered_from_metadata;
        self.splits.push(SplitOutput {
            range: current.range,
            estimate: current.estimate,
            rows: std::mem::take(&mut self.output),
        });
        Ok(())
    }

    pub fn finish(&mut self) -> Check<()> {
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
        if let Some(a) = &c.aggregate {
            if self.cancelled {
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
            return operation::check_splits(c, &self.splits, self.cancelled);
        }
        let rows = self.splits.pop().map(|s| s.rows).unwrap_or_default();
        oracle::check(c, &rows, self.cancelled)
    }
}
