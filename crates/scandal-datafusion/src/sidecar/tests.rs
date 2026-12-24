use std::error::Error;
use std::sync::Arc;

#[cfg(target_pointer_width = "64")]
use arrow_array::RecordBatchOptions;
use arrow_array::{Int64Array, RecordBatch};
#[cfg(target_pointer_width = "64")]
use arrow_schema::Schema;
use scandal::format::{IndexProbeCounters, IndexProbeSnapshot};
use scandal::operator::scan::{
    EvidencePolicy, Scan, ScanOptions, ScanOrder, ScanRequest, ScanWorkerProgress,
};
use scandal::plan::{ConstantLeaf, Emit, FieldOrdinal, Plan, RootIndex, eq, get_item, lit, root};
use vortex::VortexSessionDefault;
use vortex_arrow::ArrowSessionExt;
use vortex_session::VortexSession;

use super::{BoundSidecar, VortexZoneBloomIndex};

#[test]
fn probe_keys_follow_names_across_physical_reordering() -> Result<(), Box<dyn Error>> {
    let table = RecordBatch::try_from_iter([
        (
            "a",
            Arc::new(Int64Array::from(vec![7])) as arrow_array::ArrayRef,
        ),
        (
            "b",
            Arc::new(Int64Array::from(vec![9])) as arrow_array::ArrayRef,
        ),
    ])?;
    let file = table.project(&[1, 0])?;
    let session = VortexSession::default();
    let physical = session.arrow().from_arrow_schema(&file.schema())?;
    let dtype = session.arrow().from_arrow_schema(&table.schema())?;
    let snapshot = ConstantLeaf::null(dtype.clone(), 1).into_plan();
    let index = VortexZoneBloomIndex::try_from_file_batches(
        &snapshot,
        &table.schema(),
        &[vec![table]],
        &[1],
        512,
        0.001,
    )?;
    let bound = BoundSidecar::new(Arc::new(index), dtype, Arc::default());
    let zone = bound.index.zones_over(0..1).next().ok_or("missing zone")?;
    for (field, key, rejected) in [("a", 7_i64, false), ("b", 9, false), ("b", 7, true)] {
        let predicate = eq(get_item(field, root()), lit(key)).bind(&physical)?;
        let clauses = bound.clauses(&predicate);
        assert!(clauses.iter().all(|(col, _)| *col == FieldOrdinal(1)));
        assert_eq!(zone.falsified_by(&clauses), rejected);
    }
    Ok(())
}

#[cfg(target_pointer_width = "64")]
#[test]
fn sidecar_rejects_wrapped_row_offsets_within_and_across_files() -> Result<(), Box<dyn Error>> {
    let schema = Arc::new(Schema::empty());
    let batch = |rows| {
        RecordBatch::try_new_with_options(
            Arc::clone(&schema),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
    };
    let dtype = VortexSession::default()
        .arrow()
        .from_arrow_schema(&schema)?;
    let root = ConstantLeaf::null(dtype, u64::MAX).into_plan();
    for input in [
        vec![vec![batch(usize::MAX)?, batch(1)?]],
        vec![vec![batch(usize::MAX)?], vec![batch(1)?]],
    ] {
        let result =
            VortexZoneBloomIndex::try_from_file_batches(&root, &schema, &input, &[], 8192, 0.01);
        assert!(result.is_err_and(|err| err.to_string().contains("row offset overflow")));
    }
    Ok(())
}

#[test]
fn clipped_bloom_probe_is_published_only_on_resume() -> Result<(), Box<dyn Error>> {
    let batch = RecordBatch::try_from_iter([(
        "a",
        Arc::new(Int64Array::from(vec![7; 5])) as arrow_array::ArrayRef,
    )])?;
    let dtype = VortexSession::default()
        .arrow()
        .from_arrow_schema(&batch.schema())?;
    let snapshot = ConstantLeaf::null(dtype.clone(), 10).into_plan();
    let index = Arc::new(VortexZoneBloomIndex::try_from_file_batches(
        &snapshot,
        &batch.schema(),
        &[vec![batch.clone()], vec![batch]],
        &[0],
        2,
        0.001,
    )?);
    let filter = eq(get_item("a", root()), lit(19_i64)).bind(&dtype)?;
    for cancel in [true, false] {
        let counts = Arc::new(IndexProbeCounters::default());
        let bound = Arc::new(BoundSidecar::new(
            Arc::clone(&index),
            dtype.clone(),
            Arc::clone(&counts),
        ));
        let index = bound.bind_physical_rows(3..8).ok_or("missing index")?;
        let plan = Arc::new(Plan::indexed(
            ConstantLeaf::null(dtype.clone(), 5).into_plan(),
            index,
        ));
        let scan = Scan::builder(
            plan,
            ScanRequest::new(Some(filter.clone()), Emit::project_all(&dtype)),
            ScanOrder::RowOrdered,
        )?
        .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::SkipOptionalEvidence))
        .start();
        let mut worker = scan.worker();
        let ScanWorkerProgress::Compute(work) = worker.step()? else {
            return Err("resident Bloom probe must be dispatched".into());
        };
        let result = std::thread::spawn(move || work.execute())
            .join()
            .map_err(|_| "Bloom worker panicked")?;
        assert_eq!(counts.snapshot(), IndexProbeSnapshot::default());
        if cancel {
            drop(worker);
            drop(result);
            assert_eq!(counts.snapshot(), IndexProbeSnapshot::default());
            continue;
        }
        worker.complete(result)?;
        for _ in 0..16 {
            match worker.step()? {
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
                _ => return Err("sidecar should reject all rows before payload".into()),
            }
        }
        assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
        assert_eq!(
            counts.snapshot(),
            IndexProbeSnapshot {
                probes: 4,
                zones_pruned: 4
            }
        );
    }
    Ok(())
}
