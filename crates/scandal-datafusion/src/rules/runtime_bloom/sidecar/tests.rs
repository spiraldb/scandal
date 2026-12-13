use std::error::Error;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use scandal::plan::{ConstantLeaf, FieldId, eq, get_item, lit, root};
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
        assert!(clauses.iter().all(|(col, _)| *col == FieldId(1)));
        assert_eq!(zone.falsified_by(&clauses), rejected);
    }
    Ok(())
}
