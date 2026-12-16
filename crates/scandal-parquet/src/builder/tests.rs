use crate::stats::ParquetStatsExtractor;
use parquet::file::page_index::offset_index::{OffsetIndexMetaData, PageLocation};
use std::hint::black_box;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::format::ScanHints;
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::kernel::morsel::PageMorsels;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{
    AggregateFnVTableExt, ColumnSelection, FieldOrdinal, IoContext, LazyNode, MetadataRequest,
    NumericalAggregateOpts, PartitionSequence, Plan, PreloadedDeletes, RowSet, ValueBound, bound,
};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{ParquetPlanBuilder, ParquetSession};
use crate::ParquetFile;
use crate::metadata::pq_err;
use crate::tests::run_sans_io;
use scandal::split::window::ResolvedKeepDeleteSource;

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
    let page = Int32Array::from_iter_values((0..2048).map(|i| i % 512));
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(values) as ArrayRef),
        ("page", Arc::new(page) as ArrayRef),
    ])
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
    let mut io = IoContext::new(&scope, &mut session);
    let (file, _, _) = run_sans_io(
        &scheduler,
        &bytes,
        ParquetFile::open_with_page_indexes(&object, ParquetSession::new(), &mut io),
    )?;
    let deletes = Arc::new(ResolvedKeepDeleteSource::new(RowSet::from_ranges([
        515..516,
        775..776,
        1547..1548,
        1805..1806,
    ])));
    let predicate = bound::eq(bound::col("k", file.dtype().clone()), bound::lit(1_i32));
    let request =
        ScanRequest::project_columns(file.dtype(), Some(predicate), ColumnSelection::all())?
            .with_hints(ScanHints {
                target_morsel_rows: Some(256),
                ..ScanHints::default()
            })
            .with_deletes(Arc::<ResolvedKeepDeleteSource>::clone(&deletes))
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let (planned, _, _) = run_sans_io(&scheduler, &bytes, file.plan_file(&request, &mut io))?;
    let Plan::Concat(PartitionSequence::OnDemand(groups)) = planned.plan.as_ref() else {
        vortex_bail!("expected lazy row groups after footer pruning");
    };
    assert_eq!(groups.partition_count(), 2);
    assert_eq!(
        groups
            .row_index()
            .ok_or_else(|| vortex_err!("expected exact physical positions"))?
            .partition_row_range(0),
        0..512
    );
    assert_eq!(
        groups
            .row_index()
            .ok_or_else(|| vortex_err!("expected exact physical positions"))?
            .partition_row_range(1),
        512..1024
    );
    // Both groups have maximum 2 before deletes. The value still bounds
    // surviving rows, but cannot supply their exact maximum.
    let ask = |func| MetadataRequest::top_field(file.dtype(), FieldOrdinal(0), func);
    let exact = ask(Max.bind(NumericalAggregateOpts::default()))?;
    let bound = MetadataRequest::Bound(ValueBound::top_field(file.dtype(), FieldOrdinal(0), true)?);
    assert!(groups.partition_ranking_hints(&exact, &[0, 1]).is_none());
    assert_eq!(
        groups.partition_ranking_hints(&bound, &[0, 1]),
        Some(vec![Some(Scalar::from(2_i32).into_nullable()); 2])
    );
    // Workers may claim groups in either order.
    check_windows(groups.partition_plan(1, None)?.as_ref(), [11, 13])?;
    check_windows(groups.partition_plan(0, None)?.as_ref(), [3, 7])?;

    // A page miss eliminates the first half of each group. The other
    // half contains many false positives and retains its original offsets.
    let page_filter = bound::eq(
        bound::col("page", file.dtype().clone()),
        bound::lit(269_i32),
    );
    let page_request =
        ScanRequest::project_columns(file.dtype(), Some(page_filter), ColumnSelection::all())?
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let object_id = scheduler.register(object);
    let selected = ParquetPlanBuilder::with_default_session(object_id)
        .with_surviving_row_groups(vec![1, 3])
        .with_skip_runtime_zone_index(true)
        .with_target_morsel_rows(Some(256))
        .with_page_filters(page_request.open_conjuncts(), true)
        .with_file_deletes(Some(
            Arc::clone(&deletes) as Arc<dyn scandal::plan::DeleteSource>
        ))
        .build(Arc::clone(file.metadata()))?;
    let Plan::Concat(sequence) = selected.as_ref() else {
        vortex_bail!("expected groups")
    };
    let group = sequence.partition_plan(1, None)?;
    let Plan::Selected { data, restriction } = group.as_ref() else {
        vortex_bail!("expected page candidates")
    };
    assert_eq!(group.row_domain().estimated_rows(), 512);
    assert_eq!(
        restriction,
        &scandal::RowRestriction::Include(RowSet::from_range(256..512))
    );
    check_windows(data, [11, 13])?;

    let eager = ParquetPlanBuilder::with_default_session(object_id)
        .with_surviving_row_groups(vec![3])
        .with_skip_runtime_zone_index(true)
        .with_target_morsel_rows(Some(256))
        .with_file_deletes(Some(deletes))
        .build(Arc::clone(file.metadata()))?;
    check_windows(&eager, [11, 13])
}

fn check_windows(plan: &Plan, expected: [u64; 2]) -> VortexResult<()> {
    let Plan::Concat(PartitionSequence::Stored(children)) = plan else {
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

fn offsets(starts: impl IntoIterator<Item = i64>) -> OffsetIndexMetaData {
    OffsetIndexMetaData {
        page_locations: starts
            .into_iter()
            .map(|first_row_index| PageLocation {
                first_row_index,
                compressed_page_size: 1,
                offset: 0,
            })
            .collect(),
        unencoded_byte_array_data_bytes: None,
    }
}

// Reference implementation walks all page ends for every surviving run.
fn reference_windows(runs: &[Range<u64>], pages: &[Range<u64>], target: u64) -> Vec<Range<u64>> {
    let mut windows = Vec::new();
    for run in runs {
        let mut start = run.start;
        for page in pages {
            if page.end < run.end && page.end.saturating_sub(start) >= target {
                windows.push(start..page.end);
                start = page.end;
            }
        }
        windows.push(start..run.end);
    }
    windows
}

#[test]
fn window_cuts_match_full_index_walk_on_disjoint_runs() -> VortexResult<()> {
    for bad in [&[][..], &[1], &[0, 0], &[0, 8, 7], &[0, -1], &[0, 32]] {
        assert!(ParquetStatsExtractor::page_starts(&offsets(bad.iter().copied()), 32).is_none());
    }
    let index = offsets([0, 2, 3, 8, 11, 12, 16, 19, 29, 30]);
    let pages = ParquetStatsExtractor::compute_page_row_ranges(&index, 32)
        .ok_or_else(|| vortex_err!("invalid sparse page index"))?;
    for start in 0..12 {
        for end in start + 1..=16 {
            let runs = vec![start..end, 18..29, 30..32];
            for target in [1, 3, 5, 11, 32] {
                assert_eq!(
                    PageMorsels::split_runs(runs.clone(), index.page_locations(), target, |p| p
                        .first_row_index
                        .cast_unsigned()),
                    reference_windows(&runs, &pages, target)
                );
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "paired timing of just scheduling cuts on a fragmented group"]
fn fragmented_window_cost() -> VortexResult<()> {
    for count in [256_u64, 4096, 16384] {
        let rows = count * 128;
        let index = offsets((0..i64::try_from(count)?).map(|page| page * 128));
        let pages = ParquetStatsExtractor::compute_page_row_ranges(&index, rows)
            .ok_or_else(|| vortex_err!("invalid full page index"))?;
        let runs: Vec<_> = (0..rows).step_by(1024).map(|i| i + 1..i + 769).collect();
        let reference = || reference_windows(&black_box(runs.clone()), black_box(&pages), 256);
        let current = || {
            PageMorsels::split_runs(
                black_box(runs.clone()),
                black_box(index.page_locations()),
                256,
                |p| p.first_row_index.cast_unsigned(),
            )
        };
        assert_eq!(reference(), current());
        for trial in 0..7 {
            let time = |operation: &dyn Fn() -> Vec<Range<u64>>| {
                let start = Instant::now();
                black_box(operation());
                start.elapsed().as_nanos()
            };
            let (old, new) = if trial % 2 == 0 {
                (time(&reference), time(&current))
            } else {
                let new = time(&current);
                (time(&reference), new)
            };
            println!("windows,{count},{},{trial},{old},{new}", runs.len());
        }
    }
    Ok(())
}
