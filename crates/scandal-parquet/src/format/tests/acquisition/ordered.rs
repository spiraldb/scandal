//! Ordered verification keeps physical positions even when page facts skip reads.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::format::{OrderedScanRequirement, ScanRequirements};
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder};
use scandal::plan::{
    ColumnSelection, FieldMaskOps, FieldOrdinal, IoContext, LazyNode, Plan, bound,
};
use vortex_error::{VortexResult, vortex_err};

use super::{Trace, cold_file};
use crate::ParquetSession;
use crate::format::ParquetFile;
use crate::metadata::pq_err;
use crate::tests::run_sans_io;

#[test]
fn ordered_verification_keeps_filter_page_evidence() -> VortexResult<()> {
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(UInt64Array::from_iter_values(0..48)) as ArrayRef,
        ),
        (
            "f",
            Arc::new(UInt64Array::from_iter_values((0..48).map(|i| i / 16))) as ArrayRef,
        ),
    ])
    .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_column_statistics_enabled(ColumnPath::from("k"), EnabledStatistics::Chunk)
        .set_dictionary_enabled(false)
        .set_data_page_row_count_limit(16)
        .set_write_batch_size(16)
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(out);

    for resident in [false, true] {
        let (scheduler, object, mut file) = cold_file(&bytes, ObjectLatencyProfile::in_memory())?;
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        if resident {
            let spec = scheduler
                .object_spec(object)
                .ok_or_else(|| vortex_err!("missing object"))?;
            let open = ParquetFile::open_with_page_indexes(&spec, ParquetSession::new(), &mut io);
            file = run_sans_io(&scheduler, &bytes, open)?.0;
        }
        let filter = bound::gt_eq(bound::col("f", file.dtype().clone()), bound::lit(2_u64));
        let projection = ColumnSelection::from_indices(vec![FieldOrdinal(0)]);
        let request = ScanRequest::project_columns(file.dtype(), Some(filter), projection)?
            .with_requirements(ScanRequirements {
                ordered: Some(OrderedScanRequirement {
                    column: FieldOrdinal(0),
                    descending: false,
                    verify_within_zones: true,
                    fine_zones: false,
                }),
                ..ScanRequirements::default()
            });
        let (plan, _, _) = run_sans_io(
            &scheduler,
            &bytes,
            file.plan_file(
                &request.for_expansion(scandal::compile::EvidenceEvaluator::default_session()),
                &mut io,
            ),
        )?;
        assert_eq!(plan.plan.row_domain().estimated_rows(), 48);
        let Plan::Zoned {
            data,
            zones: evidence,
        } = plan.plan.without_indexes()
        else {
            return Err(vortex_err!("expected a single zoned row group"));
        };
        assert_eq!(
            evidence
                .partition(data)
                .ok_or_else(|| vortex_err!("detached statistics"))?
                .zone_bounds()
                .len(),
            1
        );
        let Plan::Struct { fields, .. } = data.as_ref() else {
            return Err(vortex_err!("missing group fields"));
        };
        let filter = fields.field_plans(&FieldMaskOps::from_field_indices(fields.dtype(), &[1]))?;
        let Plan::Zoned { data, zones } = filter[0].1.as_ref() else {
            return Err(vortex_err!("missing native filter pages"));
        };
        assert_eq!(
            zones
                .partition(data)
                .ok_or_else(|| vortex_err!("detached statistics"))?
                .zone_bounds()
                .len(),
            3
        );

        let scan = Scan::open_with_scheduler(
            plan.plan,
            request,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?;
        let trace = Trace::drive(&scan, object, bytes.clone(), |_| {})?;
        assert_eq!(trace.payload, (32..48).collect::<Vec<_>>());
        assert_eq!(scan.telemetry().static_zones_pruned, 2);
        let (start, _) = file.metadata().row_group(0).column(0).byte_range();
        assert!(!trace.touches(start..start + 1), "read a rejected key page");
    }
    Ok(())
}
