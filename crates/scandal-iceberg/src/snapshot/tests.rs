use std::sync::Arc;

use scandal::compile::Blueprint;
use scandal::format::ScanSpec;
use scandal::io::{IoLimits, IoScheduler};
use scandal::plan::{
    ConstantLeaf, IoCx, LazyNode, Plan, PreloadedDeletes, RowSequence, RowSet, bound,
};
use scandal::split::WindowedPlan;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use super::{DataFileEntry, IcebergSnapshotNode, ManifestContent};
use crate::PosDeleteSource;

#[tokio::test]
async fn deferred_window_keeps_snapshot_offsets_across_prunable_files() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let files = [1_i64, 2].map(|key| DataFileEntry {
        row_count: 4,
        min_key: Some(key),
        max_key: Some(key),
        data_plan: ConstantLeaf::new(Scalar::from(key), 4).into_plan(),
        delete_source: None,
    });
    let snapshot = Arc::new(IcebergSnapshotNode::new(
        dtype.clone(),
        vec![ManifestContent::Data],
        files.to_vec(),
    ));
    let plan = Arc::new(Plan::Lazy(Arc::clone(&snapshot) as Arc<dyn LazyNode>));
    let second = WindowedPlan::slice(&plan, 4..8)?;
    let Plan::Lazy(window) = second.as_ref() else {
        vortex_bail!("expected a deferred snapshot window");
    };

    for (expected, key) in files.iter().zip([1_i64, 2]) {
        let filter = bound::eq(bound::root(dtype.clone()), bound::lit(key));
        let spec = ScanSpec::new(Arc::new(Blueprint::project_all(&dtype, Some(filter))));
        let request = spec
            .clone()
            .into_request(scandal::compile::EvidenceEvaluator::default_session());
        let compact = snapshot.expand(&request, &mut io).await?;
        let Plan::RowSequence(RowSequence::Stored(children)) = compact.as_ref() else {
            vortex_bail!("expected a concatenation of surviving files");
        };
        assert_eq!(children.len(), 1);
        assert!(Arc::ptr_eq(&children[0], &expected.data_plan));

        // The second window always addresses the second physical file, even
        // when the predicate would prune one of the two files at open time.
        let expanded = window.expand(&request, &mut io).await?;
        assert!(Arc::ptr_eq(&expanded, &files[1].data_plan));

        // A snapshot-wide deletion in the second file must never be interpreted
        // as a file-local ordinal or shifted onto compacted coordinates.
        let deleted = RowSet::from_indices(vec![5]);
        let request = spec
            .with_deletes(Arc::new(PosDeleteSource::preloaded(deleted.clone())))
            .into_request(scandal::compile::EvidenceEvaluator::default_session());
        let expanded = snapshot.expand(&request, &mut io).await?;
        let Plan::Deleted { data, deletes } = expanded.as_ref() else {
            vortex_bail!("expected a snapshot-wide delete");
        };
        assert_eq!(data.row_count(), 8);
        let PreloadedDeletes::Excluded(rows) = deletes.preloaded() else {
            vortex_bail!("expected preloaded positional deletes");
        };
        assert_eq!(rows, &deleted);
    }
    let all = ScanSpec::new(Arc::new(Blueprint::project_all(&dtype, None)))
        .into_request(scandal::compile::EvidenceEvaluator::default_session());
    assert_eq!(snapshot.expand(&all, &mut io).await?.row_count(), 8);
    Ok(())
}
