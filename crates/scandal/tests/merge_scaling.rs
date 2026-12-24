//! Resident merge timings. Set SCANDAL_MERGE_REPS to change the number
//! of measured rounds after warmup. Run with --ignored --nocapture.

#![cfg(feature = "merge")]
#![allow(clippy::tests_outside_test_module)]

use std::sync::Arc;
use std::time::Instant;

use scandal::io::IoRequest;
use scandal::operator::merge::{DuplicateKeyPolicy, Merge, MergeProgress};
use scandal::plan::{DecodeContext, LeafNode, ReadBuffers, RowSet};
use scandal::{ColumnSelection, FieldOrdinal, IoLimits, IoScheduler, Plan, SortOrder, ZoneKeySpan};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

const ZONES: usize = 1024;
const ROWS: usize = 16;

#[derive(Debug)]
struct Resident(ArrayRef);

impl LeafNode for Resident {
    fn row_count(&self) -> u64 {
        self.0.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn reads(
        &self,
        _: &RowSet,
        _: &scandal::plan::ReadBuffers,
        _: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let mask = rows
            .slice_to_mask(0..self.row_count())
            .ok_or_else(|| vortex_err!("empty decode"))?;
        self.0.filter(mask)
    }
}

fn measure(fan_in: usize, active: usize, indexed: bool, reps: usize) -> VortexResult<()> {
    // Cycle through all runs before revisiting one. Each group interleaves
    // 'active' zones into a contiguous key interval disjoint from its peers.
    let mut sources = Vec::new();
    let mut runs = Vec::new();
    for source in 0..fan_in {
        let mut keys = Vec::new();
        let mut spans = Vec::new();
        for zone in (source..ZONES).step_by(fan_in) {
            let first = zone / active * active * ROWS + zone % active;
            let start = keys.len() as u64;
            keys.extend((0..ROWS).map(|i| (first + i * active) as i64));
            let span = ZoneKeySpan::Bounded {
                min: first as i64,
                max: (first + (ROWS - 1) * active) as i64,
                has_nulls: false,
            };
            spans.push((start..keys.len() as u64, span));
        }
        let array = PrimitiveArray::from_iter(keys.iter().copied()).into_array();
        let plan = Arc::new(Plan::Leaf(Arc::new(Resident(array))));
        runs.push((plan, indexed.then_some(spans)));
        sources.push(keys);
    }

    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    for round in 0..=reps {
        let inputs = runs.clone();
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let mut output = Vec::with_capacity(ZONES);
        let tasks = 0;
        let start = Instant::now();
        let mut merge = Merge::open_runs(
            inputs,
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            DuplicateKeyPolicy::KeepAll,
            scheduler,
        )?;
        loop {
            match merge.step(&mut ctx)? {
                item @ (MergeProgress::Batch(_) | MergeProgress::PassthroughZone { .. }) => {
                    output.push(item);
                }
                MergeProgress::Yield => continue,
                MergeProgress::Blocked(_) => vortex_bail!("resident merge stalled"),
                MergeProgress::Done => break,
            }
        }
        let elapsed = start.elapsed().as_nanos();
        let stats = merge.stats();
        let mut keys = Vec::with_capacity(ZONES * ROWS);
        for item in output {
            match item {
                MergeProgress::Batch(batch) => {
                    let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
                    keys.extend_from_slice(array.as_slice::<i64>());
                }
                MergeProgress::PassthroughZone {
                    source_idx,
                    source_row_range,
                    plan,
                } => {
                    assert!(Arc::ptr_eq(&plan, &runs[source_idx].0));
                    let rows = usize::try_from(source_row_range.start)?
                        ..usize::try_from(source_row_range.end)?;
                    keys.extend_from_slice(&sources[source_idx][rows]);
                }
                _ => vortex_bail!("unexpected merge output"),
            }
        }
        assert!(keys.into_iter().eq(0..(ZONES * ROWS) as i64));
        assert_eq!(
            stats.rows_emitted + stats.passthrough_rows,
            (ZONES * ROWS) as u64
        );
        assert_eq!(stats.passthrough_zones, if active == 1 { ZONES } else { 0 });
        if round > 0 {
            println!(
                "{fan_in},{active},{indexed},{round},{tasks},{},{},{},{},{},{},{elapsed}",
                stats.merged_windows,
                stats.key_pages,
                stats.peak_buffered_rows,
                stats.rows_emitted,
                stats.passthrough_zones,
                stats.passthrough_rows,
            );
        }
    }
    Ok(())
}

#[test]
#[ignore = "paired local CPU timings"]
fn merge_scaling() -> VortexResult<()> {
    let reps = std::env::var("SCANDAL_MERGE_REPS")
        .map_or(Ok(5), |s| s.parse::<usize>())
        .map_err(|_| vortex_err!("invalid SCANDAL_MERGE_REPS"))?;
    assert!(reps > 0);
    println!(
        "fan_in,active,indexed,round,tasks,windows,pages,peak_rows,merged_rows,copied_zones,copied_rows,total_ns"
    );
    for fan_in in [2, 32, 256, 1024] {
        measure(fan_in, 2, true, reps)?;
        if fan_in > 2 {
            measure(fan_in, fan_in, true, reps)?;
        }
        measure(fan_in, fan_in, false, reps)?;
        measure(fan_in, 1, true, reps)?;
    }
    Ok(())
}
