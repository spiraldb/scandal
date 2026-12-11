//! A file opened footer-only plans the rows a file opened with resident page indexes does,
//! reading the page indexes it needs from the footer tail, and its zone answers never depend
//! on what a plan read.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_error::{VortexResult, vortex_err};

use scandal::compile::Blueprint;
use scandal::format::{FileMetadata, FileScanRequest, ScanHints, ZoneGrain};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::plan::{AggRequest, ColMask, FieldId, IoCx, Plan, bound};

use super::ParquetFileMetadata;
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

impl File {
    fn write() -> VortexResult<Self> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let rows = ROW_GROUPS * GROUP_ROWS;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(usize::try_from(GROUP_ROWS).unwrap_or(1)))
            .set_data_page_row_count_limit(PAGE_ROWS)
            .set_write_batch_size(PAGE_ROWS)
            .set_statistics_enabled(EnabledStatistics::Page)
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

    fn open(&self, page_indexes: bool) -> VortexResult<(ParquetFileMetadata, usize)> {
        let scope = self.scheduler.scope();
        let mut session = self.scheduler.session(&scope);
        let mut io = IoCx::new(&self.scheduler, &mut session, Some(&scope));
        let open = async {
            if page_indexes {
                ParquetFileMetadata::open_with_page_indexes(
                    self.object,
                    ParquetSession::new(),
                    &mut io,
                )
                .await
            } else {
                ParquetFileMetadata::open(self.object, ParquetSession::new(), &mut io).await
            }
        };
        let (file, gets, _) = run_sans_io(&self.scheduler, &self.bytes, open)?;
        Ok((file, gets))
    }

    /// Plans `k BETWEEN lo AND hi`, projecting `v`.
    fn plan(&self, file: &ParquetFileMetadata, lo: i64, hi: i64) -> VortexResult<Planned> {
        let dtype = file.dtype().clone();
        let k = || bound::col("k", dtype.clone());
        let filter = bound::and(
            bound::gt_eq(k(), bound::lit(lo)),
            bound::lt_eq(k(), bound::lit(hi)),
        );
        let blueprint = Blueprint::compile(
            &dtype,
            Some(filter),
            ColMask::from_indices(vec![FieldId(1)]),
        )?;
        let request = FileScanRequest::new(Arc::new(blueprint)).with_hints(ScanHints {
            expected_workers: 4,
            ..ScanHints::default()
        });
        let scope = self.scheduler.scope();
        let mut session = self.scheduler.session(&scope);
        let mut io = IoCx::new(&self.scheduler, &mut session, Some(&scope));
        let (file_plan, gets, bytes) = run_sans_io(
            &self.scheduler,
            &self.bytes,
            file.plan(self.object, &request, &mut io),
        )?;
        Ok((file_plan.plan.row_count(), gets, bytes))
    }

    /// Plans every row by row address, as top-k hydration does, returning the plan's morsel
    /// count and the reads planning took.
    fn plan_row_addresses(&self, file: &ParquetFileMetadata) -> VortexResult<(usize, usize)> {
        let blueprint = Blueprint::compile(file.dtype(), None, ColMask::all())?;
        let request = FileScanRequest::new(Arc::new(blueprint)).with_hints(ScanHints {
            row_address: true,
            random_access: true,
            ..ScanHints::default()
        });
        let scope = self.scheduler.scope();
        let mut session = self.scheduler.session(&scope);
        let mut io = IoCx::new(&self.scheduler, &mut session, Some(&scope));
        let (file_plan, gets, _) = run_sans_io(
            &self.scheduler,
            &self.bytes,
            file.plan(self.object, &request, &mut io),
        )?;
        Ok((morsels(&file_plan.plan)?, gets))
    }
}

/// The units a plan scans: its concatenated or sequenced children, recursively.
fn morsels(plan: &Arc<Plan>) -> VortexResult<usize> {
    match plan.as_ref() {
        Plan::Concat { children, .. } => children.iter().map(morsels).sum(),
        Plan::Sequence(seq) => (0..seq.len())
            .map(|idx| morsels(&seq.materialize(idx, None)?))
            .sum(),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => morsels(data),
        _ => Ok(1),
    }
}

fn min_max(file: &ParquetFileMetadata) -> VortexResult<Vec<AggRequest>> {
    [
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
    ]
    .into_iter()
    .map(|func| AggRequest::top_field(file.dtype(), FieldId(0), func))
    .collect()
}

#[test]
fn footer_only_plans_resident_rows_from_the_footer_tail() -> VortexResult<()> {
    let file = File::write()?;
    let (resident, _) = file.open(true)?;
    let (footer_only, open_gets) = file.open(false)?;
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
    let (footer_only, _) = file.open(false)?;
    let ask = |grain| {
        footer_only
            .zone_aggregates(&min_max(&footer_only)?, grain)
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
    let max_only = &min_max(&footer_only)?[1..];
    let after = footer_only
        .zone_aggregates(max_only, ZoneGrain::Finest)
        .ok_or_else(|| vortex_err!("no zone answers after planning"))?;
    assert_eq!(after.fine, before.fine);
    assert_eq!(after.rows.as_slice(), before.rows.as_slice());

    let (resident, _) = file.open(true)?;
    let pages = resident
        .zone_aggregates(&min_max(&resident)?, ZoneGrain::Finest)
        .ok_or_else(|| vortex_err!("no resident zone answers"))?;
    assert!(pages.fine, "resident page indexes answer per page");
    Ok(())
}

#[test]
fn footer_only_row_address_plans_split_at_pages_like_resident() -> VortexResult<()> {
    let file = File::write()?;
    let (resident, _) = file.open(true)?;
    let (footer_only, _) = file.open(false)?;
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
