//! A physical group retains its coordinates while the worker resolves
//! proof inputs and independently eliminable projection offsets.
use std::sync::Arc;

use arrow_array::UInt64Array;
use bytes::Bytes;
use scandal::io::{ObjectIdentity, ObjectSpec};
use scandal::kernel::{CoalesceConfig, ObjectLatencyProfile};
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest};
use scandal::plan::{ColumnSelection, FieldOrdinal, LazyNode, Plan, RowRestriction, RowSet, bound};
use vortex_error::{VortexResult, vortex_err};

use super::{Open, Trace, open_file};

#[test]
fn group_pruning_counts_native_pages_once() -> VortexResult<()> {
    let keys = UInt64Array::from_iter_values((0..128).map(|row| row % 64));
    let bytes = super::write_keys(keys, 64)?;
    for resident in [false, true] {
        for order in [ScanOrder::RowOrdered, ScanOrder::Unordered] {
            let (scheduler, object, file) =
                open_file(&bytes, ObjectLatencyProfile::in_memory(), resident)?;
            let dtype = file.dtype();
            let request = ScanRequest::project_columns(
                dtype,
                Some(bound::gt_eq(
                    bound::col("id", dtype.clone()),
                    bound::lit(32_u64),
                )),
                ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            )?;
            let scan = Scan::open_with_scheduler(
                Arc::new(Plan::Lazy(Arc::new(file))),
                request,
                scheduler,
                order,
            )?;
            let mut trace = Trace::drive(&scan, object, bytes.clone(), |_| {})?;
            trace.payload.sort_unstable();
            assert_eq!(trace.payload, (32..64).chain(96..128).collect::<Vec<_>>());
            assert_eq!(scan.telemetry().static_zones_pruned, 4);
        }
    }
    Ok(())
}
#[test]
fn empty_groups_skip_independent_payload_offsets_and_count_pages_once() -> VortexResult<()> {
    let keys = UInt64Array::from_iter_values((0..128).map(|row| if row % 64 < 32 { 0 } else { 2 }));
    let bytes = super::write_keys(keys, 64)?;
    for resident in [false, true] {
        for order in [ScanOrder::RowOrdered, ScanOrder::Unordered] {
            let (scheduler, object, file) =
                open_file(&bytes, ObjectLatencyProfile::in_memory(), resident)?;
            let dtype = file.dtype();
            let offsets = file
                .metadata()
                .row_groups()
                .iter()
                .filter_map(|group| group.column(1).offset_index_range())
                .collect::<Vec<_>>();
            assert_eq!(offsets.len(), 2);
            let request = ScanRequest::project_columns(
                dtype,
                Some(bound::and(
                    bound::gt(bound::col("id", dtype.clone()), bound::lit(0_u64)),
                    bound::lt(bound::col("id", dtype.clone()), bound::lit(2_u64)),
                )),
                ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            )?;
            let scan = Scan::open_with_scheduler(
                Arc::new(Plan::Lazy(Arc::new(file))),
                request,
                scheduler,
                order,
            )?;
            let trace = Trace::drive(&scan, object, bytes.clone(), |_| {})?;
            assert!(trace.payload.is_empty());
            assert!(
                offsets.into_iter().all(|r| !trace.touches(r)),
                "{:?}",
                trace.reads
            );
            assert_eq!(trace.reads.len(), if resident { 0 } else { 4 });
            assert_eq!(scan.telemetry().static_zones_pruned, 8);
        }
    }
    Ok(())
}

#[test]
fn projection_offsets_wait_only_when_they_cost_a_transfer() -> VortexResult<()> {
    let bytes = super::write_keys(
        UInt64Array::from_iter_values((0..64).map(|i| if i < 32 { 0 } else { 2 })),
        64,
    )?;
    for (cached, coalesce, reads, carried) in [
        (false, None, 2, false),
        (true, None, 0, false),
        (false, Some(CoalesceConfig::new(0, 1)), 2, false),
        (false, Some(CoalesceConfig::in_memory()), 2, true),
    ] {
        let spec = ObjectSpec::new(
            ObjectIdentity::unique("paired.parquet"),
            16,
            coalesce,
            Some(u64::try_from(bytes.len())?),
        );
        let (scheduler, object, file) = super::open_columns(
            &bytes,
            spec,
            if cached { Open::Key } else { Open::FooterOnly },
        )?;
        let dtype = file.dtype();
        let request = ScanRequest::project_columns(
            dtype,
            Some(bound::and(
                bound::gt(bound::col("id", dtype.clone()), bound::lit(0_u64)),
                bound::lt(bound::col("id", dtype.clone()), bound::lit(2_u64)),
            )),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?;
        let offsets = file
            .metadata()
            .row_group(0)
            .column(1)
            .offset_index_range()
            .ok_or_else(|| vortex_err!("missing offsets"))?;
        let root = Arc::new(Plan::Selected {
            data: Arc::new(Plan::Lazy(Arc::new(file))),
            restriction: RowRestriction::Include(RowSet::from_range(32..64)),
        });
        let scan = Scan::open_with_scheduler(root, request, scheduler, ScanOrder::RowOrdered)?;
        let trace = Trace::drive(&scan, object, bytes.clone(), |_| {})?;
        assert!(trace.payload.is_empty());
        assert_eq!(
            trace.reads.len(),
            reads,
            "cached={cached}, reads={:?}",
            trace.reads
        );
        assert_eq!(trace.touches(offsets), carried);
        assert_eq!(scan.telemetry().static_zones_pruned, 2);
    }
    Ok(())
}

#[test]
fn malformed_passive_offset_fails_only_when_required() -> VortexResult<()> {
    let bytes = super::write_keys(
        UInt64Array::from_iter_values((0..64).map(|i| if i < 32 { 0 } else { 2 })),
        64,
    )?;
    for upper in [2_u64, 3] {
        let spec = ObjectSpec::new(
            ObjectIdentity::unique("broken.parquet"),
            16,
            Some(CoalesceConfig::in_memory()),
            Some(u64::try_from(bytes.len())?),
        );
        let (scheduler, object, file) = super::open_spec(&bytes, spec, false)?;
        let range = file
            .metadata()
            .row_group(0)
            .column(1)
            .offset_index_range()
            .ok_or_else(|| vortex_err!("missing offsets"))?;
        let mut corrupted = bytes.to_vec();
        corrupted[usize::try_from(range.start)?..usize::try_from(range.end)?].fill(0xff);
        let dtype = file.dtype();
        let key = || bound::col("id", dtype.clone());
        let request = ScanRequest::project_columns(
            dtype,
            Some(bound::and(
                bound::gt(key(), bound::lit(0_u64)),
                bound::lt(key(), bound::lit(upper)),
            )),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?;
        let scan = Scan::open_with_scheduler(
            Arc::new(Plan::Lazy(Arc::new(file))),
            request,
            scheduler,
            ScanOrder::RowOrdered,
        )?;
        let trace = Trace::drive(&scan, object, Bytes::from(corrupted), |_| {});
        if upper == 2 {
            let trace = trace?;
            assert!(trace.touches(range));
            assert!(trace.payload.is_empty());
        } else {
            assert!(
                trace.is_err(),
                "the surviving rows need the invalid offsets"
            );
        }
    }
    Ok(())
}

#[test]
fn resident_mixed_key_page_advances_to_cold_payload_offsets() -> VortexResult<()> {
    let bytes = super::write_keys(UInt64Array::from_iter_values(0..64), 64)?;
    let spec = ObjectSpec::new(
        ObjectIdentity::unique("mixed-key.parquet"),
        16,
        None,
        Some(u64::try_from(bytes.len())?),
    );
    let (scheduler, object, file) = super::open_columns(&bytes, spec, Open::Key)?;
    let metadata = Arc::clone(file.metadata());
    let dtype = file.dtype();
    // The page spanning 32..48 still needs a residual. Consulting the
    // preloaded key creates no new provider for the next expansion.
    let request = ScanRequest::project_columns(
        dtype,
        Some(bound::gt_eq(
            bound::col("id", dtype.clone()),
            bound::lit(35_u64),
        )),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan = Scan::open_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file))),
        request,
        scheduler,
        ScanOrder::RowOrdered,
    )?;
    let trace = Trace::drive(&scan, object, bytes, |_| {})?;
    assert_eq!(trace.payload, (35..64).collect::<Vec<_>>());
    let key = metadata.row_group(0).column(0);
    for range in [key.column_index_range(), key.offset_index_range()] {
        assert!(!trace.touches(range.ok_or_else(|| vortex_err!("missing key index"))?));
    }
    let payload = metadata.row_group(0).column(1);
    let offsets = payload
        .offset_index_range()
        .ok_or_else(|| vortex_err!("missing payload offsets"))?;
    assert!(trace.touches(offsets));
    let (start, len) = payload.byte_range();
    assert!(trace.touches(start..start + len));
    Ok(())
}
