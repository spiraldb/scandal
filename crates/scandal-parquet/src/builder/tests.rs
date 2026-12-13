use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::compile::Blueprint;
use scandal::format::{ScanSpec, ScanTuning};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::plan::{
    AggregateFnVTableExt, ColMask, FieldId, IoCx, LazyNode, MetadataRequest,
    NumericalAggregateOpts, Plan, PreloadedDeletes, RowSequence, RowSet, ValueBound, bound,
};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::groups::StaticLiveRowsDeleteSource;
use super::{ParquetPlanBuilder, ParquetSession};
use crate::ParquetFile;
use crate::metadata::pq_err;
use crate::tests::run_sans_io;

#[test]
fn sparse_groups_keep_file_deletes_across_page_windows() -> VortexResult<()> {
    // Only groups 1 and 3 include the probe in their footer range. Their
    // delete positions still count groups 0 and 2.
    let values = Int32Array::from_iter_values((0..2048).map(|i| {
        if (i / 512) % 2 == 0 {
            3
        } else {
            match i % 3 {
                0 => 0,
                1 => 1,
                _ => 2,
            }
        }
    }));
    let batch = RecordBatch::try_from_iter([("k", Arc::new(values) as ArrayRef)])
        .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(512))
        .set_data_page_row_count_limit(256)
        .set_write_batch_size(256)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(out);
    let object = ObjectSpec::new(
        ObjectIdentity::unique("sparse-deletes"),
        16,
        None,
        Some(u64::try_from(bytes.len()).unwrap_or(0)),
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let (file, _, _) = run_sans_io(
        &scheduler,
        &bytes,
        ParquetFile::open_with_page_indexes(&object, ParquetSession::new(), &mut io),
    )?;
    let deletes = Arc::new(StaticLiveRowsDeleteSource {
        live: RowSet::from_ranges([515..516, 775..776, 1547..1548, 1805..1806]),
    });
    let predicate = bound::eq(bound::col("k", file.dtype().clone()), bound::lit(1_i32));
    let blueprint = Blueprint::compile(file.dtype(), Some(predicate), ColMask::all())?;
    let request = ScanSpec::new(Arc::new(blueprint))
        .with_tuning(ScanTuning {
            target_morsel_rows: Some(256),
            ..ScanTuning::default()
        })
        .with_deletes(Arc::<StaticLiveRowsDeleteSource>::clone(&deletes))
        .into_request(scandal::compile::EvidenceEvaluator::default_session());
    let (planned, _, _) = run_sans_io(&scheduler, &bytes, file.plan_file(&request, &mut io))?;
    let Plan::RowSequence(RowSequence::OnDemand(groups)) = planned.plan.as_ref() else {
        vortex_bail!("expected lazy row groups after footer pruning");
    };
    assert_eq!(groups.region_count(), 2);
    assert_eq!(
        groups
            .positions()
            .ok_or_else(|| vortex_err!("expected exact physical positions"))?
            .child_row_range(0),
        0..512
    );
    assert_eq!(
        groups
            .positions()
            .ok_or_else(|| vortex_err!("expected exact physical positions"))?
            .child_row_range(1),
        512..1024
    );
    // Both groups have maximum 2 before deletes. The value still bounds
    // surviving rows, but cannot supply their exact maximum.
    let ask = |func| MetadataRequest::top_field(file.dtype(), FieldId(0), func);
    let exact = ask(Max.bind(NumericalAggregateOpts::default()))?;
    let bound = MetadataRequest::Bound(ValueBound::top_field(file.dtype(), FieldId(0), true)?);
    assert!(groups.partition_ranking_hints(&exact, &[0, 1]).is_none());
    assert_eq!(
        groups.partition_ranking_hints(&bound, &[0, 1]),
        Some(vec![Some(Scalar::from(2_i32).into_nullable()); 2])
    );
    // Workers may claim groups in either order.
    check_windows(groups.materialize(1, None)?.as_ref(), [11, 13])?;
    check_windows(groups.materialize(0, None)?.as_ref(), [3, 7])?;

    let eager = ParquetPlanBuilder::with_default_session(scheduler.register(object))
        .with_surviving_row_groups(vec![3])
        .with_skip_runtime_zone_index(true)
        .with_target_morsel_rows(Some(256))
        .with_file_deletes(Some(deletes))
        .build(Arc::clone(file.metadata()))?;
    check_windows(&eager, [11, 13])
}

fn check_windows(plan: &Plan, expected: [u64; 2]) -> VortexResult<()> {
    let Plan::RowSequence(RowSequence::Stored(children)) = plan else {
        vortex_bail!("expected two page windows");
    };
    assert_eq!(children.len(), 2);
    for (child, row) in children.iter().zip(expected) {
        let Plan::Deleted { deletes, .. } = child.as_ref() else {
            vortex_bail!("expected file deletes on each window");
        };
        let PreloadedDeletes::Included(kept) = deletes.preloaded() else {
            vortex_bail!("expected preloaded live rows");
        };
        assert_eq!(kept, &RowSet::from_range(row..row + 1));
    }
    Ok(())
}
