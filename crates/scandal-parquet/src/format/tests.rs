//! A file opened footer-only, or with one column's page indexes, plans the rows a file opened
//! with every page index does, reading the page indexes it needs from the footer tail, and its
//! zone answers never depend on what a plan read.

mod acquisition;

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_error::{VortexResult, vortex_err};

use scandal::compile::ScanProgram;
use scandal::format::{ScanHints, ScanRequirements, ZoneGrain};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::operator::scan::ScanRequest;
use scandal::plan::LazyNode;
use scandal::plan::{ColMask, FieldId, IoCx, MetadataRequest, PartitionSequence, Plan, bound};

use super::ParquetFile;
use crate::ParquetSession;
use crate::metadata::pq_err;
use crate::tests::run_sans_io;

const ROW_GROUPS: i64 = 8;
const GROUP_ROWS: i64 = 4_096;
const PAGE_ROWS: usize = 512;

/// `k` ascending over eight row groups of eight pages, beside a payload column `v`.
struct File {
    bytes: Bytes,
    scheduler: Arc<IoScheduler>,
    object: ObjectId,
}

/// A plan's rows, and the reads and bytes it took to open and plan.
type Planned = (u64, usize, u64);

/// Which page indexes a test opens the file with.
#[derive(Clone, Copy, Debug)]
enum Open {
    FooterOnly,
    /// The key `k`'s only.
    Key,
    All,
}

impl File {
    fn write() -> VortexResult<Self> {
        Self::write_with(true)
    }

    /// The file, with page indexes only when `page_indexes`.
    fn write_with(page_indexes: bool) -> VortexResult<Self> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let rows = ROW_GROUPS * GROUP_ROWS;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(usize::try_from(GROUP_ROWS).unwrap_or(1)))
            .set_data_page_row_count_limit(PAGE_ROWS)
            .set_write_batch_size(PAGE_ROWS)
            .set_statistics_enabled(if page_indexes {
                EnabledStatistics::Page
            } else {
                EnabledStatistics::Chunk
            })
            .set_offset_index_disabled(!page_indexes)
            .build();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows)),
                Arc::new(Int64Array::from_iter_values((0..rows).map(|k| k * 7))),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props)).map_err(pq_err)?;
        writer.write(&batch).map_err(pq_err)?;
        writer.close().map_err(pq_err)?;
        let bytes = Bytes::from(out);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let object = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("pq-format-plan"),
            16,
            None,
            Some(u64::try_from(bytes.len()).unwrap_or(0)),
        ));
        Ok(Self {
            bytes,
            scheduler,
            object,
        })
    }

    fn open(&self, how: Open) -> VortexResult<(ParquetFile, usize)> {
        let scope = self.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoCx::new(&scope, &mut session);
        let object = &self
            .scheduler
            .object_spec(self.object)
            .ok_or_else(|| vortex_err!("the object is not registered"))?;
        let session = ParquetSession::new();
        let open = async {
            match how {
                Open::FooterOnly => ParquetFile::open(object, session, &mut io).await,
                Open::Key => {
                    ParquetFile::open_with_column_page_indexes(
                        object,
                        &[FieldId(0)],
                        session,
                        &mut io,
                    )
                    .await
                }
                Open::All => ParquetFile::open_with_page_indexes(object, session, &mut io).await,
            }
        };
        let (file, gets, _) = run_sans_io(&self.scheduler, &self.bytes, open)?;
        Ok((file, gets))
    }

    /// Plans `k BETWEEN lo AND hi`, projecting `v`.
    fn plan(&self, file: &ParquetFile, lo: i64, hi: i64) -> VortexResult<Planned> {
        let dtype = file.dtype().clone();
        let k = || bound::col("k", dtype.clone());
        let filter = bound::and(
            bound::gt_eq(k(), bound::lit(lo)),
            bound::lt_eq(k(), bound::lit(hi)),
        );
        let program = ScanProgram::compile(
            &dtype,
            Some(filter),
            ColMask::from_indices(vec![FieldId(1)]),
        )?;
        let request = ScanRequest::from(Arc::new(program))
            .with_hints(ScanHints {
                expected_workers: 4,
                ..ScanHints::default()
            })
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
        let scope = self.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoCx::new(&scope, &mut session);
        let (file_plan, gets, bytes) = run_sans_io(
            &self.scheduler,
            &self.bytes,
            file.plan_file(&request, &mut io),
        )?;
        Ok((file_plan.plan.row_domain().estimated_rows(), gets, bytes))
    }

    /// Plans every row by row address, as top-k hydration does, returning the plan's morsel
    /// count and the reads planning took.
    fn plan_row_addresses(&self, file: &ParquetFile) -> VortexResult<(usize, usize)> {
        let program = ScanProgram::compile(file.dtype(), None, ColMask::all())?;
        let request = ScanRequest::from(Arc::new(program))
            .with_requirements(ScanRequirements {
                row_address: true,
                ..ScanRequirements::default()
            })
            .with_hints(ScanHints {
                random_access: true,
                ..ScanHints::default()
            })
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
        let scope = self.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoCx::new(&scope, &mut session);
        let (file_plan, gets, _) = run_sans_io(
            &self.scheduler,
            &self.bytes,
            file.plan_file(&request, &mut io),
        )?;
        Ok((morsels(&file_plan.plan)?, gets))
    }
}

/// The units a plan scans: its concatenated or sequenced children, recursively.
fn morsels(plan: &Arc<Plan>) -> VortexResult<usize> {
    match plan.as_ref() {
        Plan::Concat(PartitionSequence::Stored(children)) => children.iter().map(morsels).sum(),
        Plan::Concat(PartitionSequence::OnDemand(seq)) => (0..seq.partition_count())
            .map(|idx| morsels(&seq.partition_plan(idx, None)?))
            .sum(),
        Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::Selected { data, .. }
        | Plan::Deleted { data, .. } => morsels(data),
        _ => Ok(1),
    }
}

fn min_max(file: &ParquetFile, col: FieldId) -> VortexResult<Vec<MetadataRequest>> {
    [
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
    ]
    .into_iter()
    .map(|func| MetadataRequest::top_field(file.dtype(), col, func))
    .collect()
}

#[test]
fn expansion_exposes_page_answers_only_for_their_file_domain() -> VortexResult<()> {
    let fixture = File::write()?;
    for how in [Open::FooterOnly, Open::All] {
        let (file, _) = fixture.open(how)?;
        let questions = min_max(&file, FieldId(0))?;
        let groups = file
            .zone_aggregates(&questions, ZoneGrain::Reorderable)
            .ok_or_else(|| vortex_err!("missing row group answers"))?;
        for lower in [None, Some(GROUP_ROWS)] {
            let dtype = file.dtype();
            let filter = lower.map(|v| bound::gt_eq(bound::col("k", dtype.clone()), bound::lit(v)));
            let query = ScanProgram::compile(dtype, filter, ColMask::all())?;
            let request = ScanRequest::from(Arc::new(query))
                .with_requirements(ScanRequirements {
                    finest_zones: vec![FieldId(0)],
                    ..ScanRequirements::default()
                })
                .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
            let scope = fixture.scheduler.scope();
            let mut session = scope.session();
            let mut io = IoCx::new(&scope, &mut session);
            let (plan, _, _) = run_sans_io(
                &fixture.scheduler,
                &fixture.bytes,
                file.expand(&request, &mut io),
            )?;
            let table = plan.zone_aggregates(&questions, ZoneGrain::Finest);
            if lower.is_some() {
                assert!(plan.row_domain().estimated_rows() < file.row_domain().estimated_rows());
                assert!(table.is_none());
                assert!(
                    plan.zone_aggregates(&questions, ZoneGrain::Reorderable)
                        .is_none()
                );
            } else {
                assert!(matches!(plan.as_ref(), Plan::Zoned { .. }));
                let table = table.ok_or_else(|| vortex_err!("missing full-file page answers"))?;
                assert!(table.fine);
                let reordered = plan
                    .zone_aggregates(&questions, ZoneGrain::Reorderable)
                    .ok_or_else(|| vortex_err!("lost row group answers"))?;
                assert_eq!(reordered.zone_row_counts, groups.zone_row_counts);
                assert_eq!(reordered.fine, groups.fine);
                assert!(table.zone_count() > reordered.zone_count());
                assert_eq!(
                    table.zone_row_counts.iter().sum::<u64>(),
                    file.row_domain().estimated_rows()
                );
            }
        }
    }
    Ok(())
}

#[test]
fn footer_only_plans_resident_rows_from_the_footer_tail() -> VortexResult<()> {
    let file = File::write()?;
    let (resident, _) = file.open(Open::All)?;
    let (footer_only, open_gets) = file.open(Open::FooterOnly)?;
    assert_eq!(open_gets, 1, "the footer must come from one tail read");
    let rows = ROW_GROUPS * GROUP_ROWS;
    let page = i64::try_from(PAGE_ROWS).unwrap_or(1);
    // Nothing, one page, a few pages across a row-group boundary, half the file, all of it.
    for (lo, hi) in [
        (-10, -1),
        (3 * page + 1, 3 * page + 2),
        (GROUP_ROWS - page, GROUP_ROWS + page),
        (0, rows / 2),
        (0, rows),
    ] {
        let (want, _, resident_bytes) = file.plan(&resident, lo, hi)?;
        let (got, gets, _) = file.plan(&footer_only, lo, hi)?;
        assert_eq!(got, want, "k in [{lo}, {hi}] must plan the same rows");
        assert_eq!(
            resident_bytes, 0,
            "resident page indexes must plan without reads"
        );
        assert_eq!(
            gets, 0,
            "page indexes must come from the footer tail for [{lo}, {hi}]"
        );
    }
    Ok(())
}

#[test]
fn footer_only_zone_answers_are_row_groups_before_and_after_plans() -> VortexResult<()> {
    let file = File::write()?;
    let (footer_only, _) = file.open(Open::FooterOnly)?;
    let ask = |grain| {
        footer_only
            .zone_aggregates(&min_max(&footer_only, FieldId(0))?, grain)
            .ok_or_else(|| vortex_err!("no zone answers at {grain:?}"))
    };
    let before = ask(ZoneGrain::Finest)?;
    assert!(!before.fine, "without page indexes, zones are row groups");
    assert_eq!(
        before.zone_count(),
        usize::try_from(ROW_GROUPS).unwrap_or(0)
    );

    file.plan(&footer_only, 0, GROUP_ROWS * 3)?;
    // A question not asked before (so not memoized) must still see only the footer.
    let max_only = &min_max(&footer_only, FieldId(0))?[1..];
    let after = footer_only
        .zone_aggregates(max_only, ZoneGrain::Finest)
        .ok_or_else(|| vortex_err!("no zone answers after planning"))?;
    assert_eq!(after.fine, before.fine);
    assert_eq!(
        after.zone_row_counts.as_slice(),
        before.zone_row_counts.as_slice()
    );

    let (resident, _) = file.open(Open::All)?;
    let pages = resident
        .zone_aggregates(&min_max(&resident, FieldId(0))?, ZoneGrain::Finest)
        .ok_or_else(|| vortex_err!("no resident zone answers"))?;
    assert!(pages.fine, "resident page indexes answer per page");
    Ok(())
}

#[test]
fn footer_only_row_address_plans_split_at_pages_like_resident() -> VortexResult<()> {
    let file = File::write()?;
    let (resident, _) = file.open(Open::All)?;
    let (footer_only, _) = file.open(Open::FooterOnly)?;
    let (want, _) = file.plan_row_addresses(&resident)?;
    let (got, gets) = file.plan_row_addresses(&footer_only)?;
    assert!(
        want > usize::try_from(ROW_GROUPS).unwrap_or(0),
        "row lookups must split row groups at pages, got {want} morsels"
    );
    assert_eq!(
        got, want,
        "a footer-only file must read the offset indexes it splits by"
    );
    assert_eq!(gets, 0, "the offset indexes must come from the footer tail");
    Ok(())
}

#[test]
fn key_only_open_answers_the_key_by_page_and_plans_like_resident() -> VortexResult<()> {
    let file = File::write()?;
    let (resident, _) = file.open(Open::All)?;
    let (key_only, open_gets) = file.open(Open::Key)?;
    assert_eq!(
        open_gets, 1,
        "the key's page indexes must come from the footer tail"
    );
    // Asks min and max, or max alone so an answer is not memoized, of column `col`.
    let finest = |file: &ParquetFile, col: FieldId, max_only: bool| {
        let requests = min_max(file, col)?;
        let requests = if max_only {
            &requests[1..]
        } else {
            &requests[..]
        };
        let answers = file
            .zone_aggregates(requests, ZoneGrain::Finest)
            .ok_or_else(|| vortex_err!("no zone answers for {col:?}"))?;
        Ok::<_, vortex_error::VortexError>((
            answers.fine,
            answers.zone_row_counts.as_slice().to_vec(),
        ))
    };
    let key = finest(&key_only, FieldId(0), false)?;
    let payload = finest(&key_only, FieldId(1), false)?;
    assert_eq!(
        key,
        finest(&resident, FieldId(0), false)?,
        "the key's zones must be its pages"
    );
    assert!(key.0);
    assert!(!payload.0, "an unnamed column's zones must be row groups");

    let page = i64::try_from(PAGE_ROWS).unwrap_or(1);
    for (lo, hi) in [
        (3 * page + 1, 3 * page + 2),
        (GROUP_ROWS - page, GROUP_ROWS + page),
    ] {
        let (want, _, _) = file.plan(&resident, lo, hi)?;
        let (got, gets, _) = file.plan(&key_only, lo, hi)?;
        assert_eq!(got, want, "k in [{lo}, {hi}] must plan the same rows");
        assert_eq!(
            gets, 0,
            "the payload's offset indexes must come from the footer tail"
        );
    }
    assert_eq!(
        file.plan_row_addresses(&key_only)?.0,
        file.plan_row_addresses(&resident)?.0,
        "row lookups must split at the same pages"
    );

    assert_eq!(
        finest(&key_only, FieldId(0), true)?,
        key,
        "plans must not change the key's zones"
    );
    assert_eq!(
        finest(&key_only, FieldId(1), true)?,
        payload,
        "plans must not leave the payload's page indexes behind"
    );
    Ok(())
}

#[test]
fn a_file_without_page_indexes_plans_from_its_footer() -> VortexResult<()> {
    let file = File::write_with(false)?;
    let (resident, _) = file.open(Open::All)?;
    let (footer_only, _) = file.open(Open::FooterOnly)?;
    assert!(
        resident.metadata().page_index().is_none(),
        "the file has no page index"
    );
    for (lo, hi) in [
        (GROUP_ROWS + 1, GROUP_ROWS + 2),
        (0, ROW_GROUPS * GROUP_ROWS),
    ] {
        let (want, _, _) = file.plan(&resident, lo, hi)?;
        let (got, gets, _) = file.plan(&footer_only, lo, hi)?;
        assert_eq!(got, want, "k in [{lo}, {hi}] must plan the same rows");
        assert_eq!(gets, 0, "nothing to read beyond the footer");
    }
    Ok(())
}
