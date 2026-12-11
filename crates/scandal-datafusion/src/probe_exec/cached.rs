//! Sorted probes over files whose metadata is cached, planned through the format API.

use std::sync::Arc;

use datafusion::common::Result as DFResult;
use scandal::compile::Blueprint;
use scandal::format::{FileMetadata, FileScanRequest, OrderedScanHint, ScanHints};
use scandal::io::{IoScheduler, ObjectId};
use scandal::kernel::{ProbeKey, SortDirection, ZoneKeySpan};
use scandal::plan::{ColMask, IoCx, Plan};
use scandal::probe::sorted::{SortedProbe, SortedProbeOrderMode, ZoneKeySpans};
use scandal_tokio::SharedIoPump;
use vortex_error::VortexResult;

use super::{ScandalSortedProbeExec, slice_and_rebase_spans};
use crate::provider::{drive_with_pump, vortex_to_df_err};

/// A run of a sorted file a probe walks, with the key spans of its zones when known.
type ProbeRun<K> = (Arc<Plan>, Option<ZoneKeySpans<K>>);

impl ScandalSortedProbeExec {
    /// Probes over one file, planned by its format as an ordered scan over the key's finest
    /// zones and split into at most `splits` runs at zone boundaries.
    #[expect(clippy::too_many_arguments)]
    pub(super) async fn plan_cached_probes<K: ProbeKey + 'static>(
        &self,
        file: &dyn FileMetadata,
        object: ObjectId,
        proj_cols: &ColMask,
        target_morsel_rows: Option<u64>,
        splits: usize,
        scheduler: &Arc<IoScheduler>,
        pump: &Arc<SharedIoPump>,
    ) -> DFResult<Vec<SortedProbe<K>>> {
        let key = self.probe_key_col;
        // The probe reads the key and projected columns itself, so the plan carries every column
        // and prunes nothing.
        let blueprint =
            Blueprint::compile(file.dtype(), None, ColMask::all()).map_err(vortex_to_df_err)?;
        let request = FileScanRequest::new(Arc::new(blueprint)).with_hints(ScanHints {
            target_morsel_rows,
            ordered: Some(OrderedScanHint {
                column: key,
                descending: self.sort_order.direction == SortDirection::Descending,
                verify_within_zones: false,
                fine_zones: true,
            }),
            ..ScanHints::default()
        });
        let scope = scheduler.scope();
        let mut session = scheduler.session(&scope);
        let mut io = IoCx::new(scheduler, &mut session, Some(&scope));
        let plan = drive_with_pump(file.plan(object, &request, &mut io), pump)
            .await
            .map_err(vortex_to_df_err)?
            .plan;
        let spans = ZoneKeySpan::<K>::for_file(file, key, self.sort_order);
        let runs = split_runs(plan, spans, splits).map_err(vortex_to_df_err)?;
        Ok(runs
            .into_iter()
            .map(|run| {
                SortedProbe::<K>::open_runs(
                    vec![run],
                    key,
                    proj_cols.clone(),
                    self.sort_order,
                    SortedProbeOrderMode::Unordered,
                    Arc::clone(scheduler),
                )
                .with_match_mode(self.match_mode)
            })
            .collect())
    }
}

/// Splits `plan` into at most `splits` runs of consecutive top-level zones, each with the
/// slice of `spans` covering it, rebased to the run's first row.
fn split_runs<K: ProbeKey>(
    plan: Arc<Plan>,
    spans: Option<ZoneKeySpans<K>>,
    splits: usize,
) -> VortexResult<Vec<ProbeRun<K>>> {
    let zones = top_level_zones(&plan)?;
    let parts = splits.min(zones.len());
    if parts <= 1 {
        return Ok(vec![(plan, spans)]);
    }
    let dtype = plan.dtype().clone();
    let mut runs = Vec::with_capacity(parts);
    let mut row = 0_u64;
    for part in 0..parts {
        let group = &zones[part * zones.len() / parts..(part + 1) * zones.len() / parts];
        let rows: u64 = group.iter().map(|z| z.row_count()).sum();
        let window = row..row.saturating_add(rows);
        row = window.end;
        if rows == 0 {
            continue;
        }
        let run = match group {
            [only] => Arc::clone(only),
            _ => Arc::new(Plan::Concat {
                row_count: rows,
                dtype: dtype.clone(),
                children: group.to_vec(),
            }),
        };
        runs.push((
            run,
            spans.as_ref().map(|s| slice_and_rebase_spans(s, window)),
        ));
    }
    Ok(runs)
}

/// `plan`'s top-level zones: the children of a root `Concat` or `Sequence`, else the plan.
fn top_level_zones(plan: &Arc<Plan>) -> VortexResult<Vec<Arc<Plan>>> {
    match plan.as_ref() {
        Plan::Concat { children, .. } => Ok(children.clone()),
        Plan::Sequence(seq) => (0..seq.len()).map(|i| seq.materialize(i, None)).collect(),
        _ => Ok(vec![Arc::clone(plan)]),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use scandal::io::IoRequest;
    use scandal::kernel::ZoneKeySpan;
    use scandal::plan::{EvalCx, LeafNode, Plan, ReadBuffers, RowSet};
    use scandal::probe::sorted::ZoneKeySpans;
    use vortex_array::ArrayRef;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_error::{VortexResult, vortex_bail, vortex_err};

    use super::split_runs;

    /// A leaf that only reports its shape: `split_runs` never reads rows.
    #[derive(Debug)]
    struct ShapeLeaf {
        rows: u64,
        dtype: DType,
    }

    impl LeafNode for ShapeLeaf {
        fn row_count(&self) -> u64 {
            self.rows
        }
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}
        fn decode(
            &self,
            _rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut EvalCx<'_>,
        ) -> VortexResult<ArrayRef> {
            vortex_bail!("ShapeLeaf is never decoded")
        }
    }

    const CHILD_ROWS: [u64; 5] = [100, 50, 200, 30, 120];
    const TOTAL: u64 = 500;

    fn dtype() -> DType {
        DType::Primitive(PType::I64, Nullability::NonNullable)
    }

    fn leaf(rows: u64) -> Arc<Plan> {
        Arc::new(Plan::Leaf(Arc::new(ShapeLeaf {
            rows,
            dtype: dtype(),
        })))
    }

    fn concat(child_rows: &[u64]) -> Arc<Plan> {
        Arc::new(Plan::Concat {
            row_count: child_rows.iter().sum(),
            dtype: dtype(),
            children: child_rows.iter().map(|&r| leaf(r)).collect(),
        })
    }

    /// Spans unaligned with the children: `80..170` straddles the child boundaries at 100 and
    /// 150, and so the run boundary at 150 when split in two; `330..400` straddles 350.
    fn spans() -> ZoneKeySpans<i64> {
        [0..80, 80..170, 170..330, 330..400, 400..TOTAL]
            .into_iter()
            .zip(0_i64..)
            .map(|(r, i)| {
                (
                    r,
                    ZoneKeySpan::Bounded {
                        min: i * 10,
                        max: i * 10 + 9,
                        has_nulls: false,
                    },
                )
            })
            .collect()
    }

    #[test]
    fn splits_at_child_boundaries_and_rebases_spans() -> VortexResult<()> {
        for splits in 2..=7 {
            let runs = split_runs(concat(&CHILD_ROWS), Some(spans()), splits)?;
            assert_eq!(runs.len(), splits.min(CHILD_ROWS.len()), "splits={splits}");
            assert_eq!(
                runs.iter().map(|(p, _)| p.row_count()).sum::<u64>(),
                TOTAL,
                "splits={splits}"
            );
            let mut file_row = 0;
            for (plan, run_spans) in &runs {
                let rows = plan.row_count();
                let run_spans = run_spans
                    .as_ref()
                    .ok_or_else(|| vortex_err!("spans dropped"))?;
                // Rebased to 0 and contiguous over exactly the run's rows.
                let mut next = 0;
                for (range, span) in run_spans {
                    assert_eq!(range.start, next, "splits={splits}: gap or overlap");
                    assert!(range.end > range.start);
                    next = range.end;
                    // The span is the one covering this row of the file.
                    let original = spans()
                        .into_iter()
                        .find(|(r, _)| r.contains(&(file_row + range.start)))
                        .ok_or_else(|| vortex_err!("row not covered"))?;
                    assert_eq!(span, &original.1);
                }
                assert_eq!(next, rows, "splits={splits}: spans must cover the run");
                file_row += rows;
            }
        }
        Ok(())
    }

    #[test]
    fn one_split_or_one_child_returns_the_plan_unchanged() -> VortexResult<()> {
        for splits in [0, 1] {
            let plan = concat(&CHILD_ROWS);
            let runs = split_runs(Arc::clone(&plan), Some(spans()), splits)?;
            assert_eq!(runs.len(), 1);
            assert!(Arc::ptr_eq(&runs[0].0, &plan));
            assert_eq!(runs[0].1, Some(spans()));
        }
        for plan in [leaf(TOTAL), concat(&[TOTAL])] {
            let runs = split_runs(Arc::clone(&plan), Some(spans()), 8)?;
            assert_eq!(runs.len(), 1);
            assert!(Arc::ptr_eq(&runs[0].0, &plan));
            assert_eq!(runs[0].1, Some(spans()));
        }
        Ok(())
    }
}
