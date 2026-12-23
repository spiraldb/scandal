#![allow(dead_code)]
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

use scandal::format::{ScanHints, ScanRequirements};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::operator::scan::ScanRequest;
use scandal::plan::LazyNode;
use scandal::plan::{
    AggRequest, ColumnSelection, Emit, FieldOrdinal, IntegerSum, IoContext, MetadataRequest,
    PartitionSequence, Plan, SumWidth, bound,
};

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
        let mut io = IoContext::new(&scope, &mut session);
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
                        &[FieldOrdinal(0)],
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
        let request = ScanRequest::project_columns(
            &dtype,
            Some(filter),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?
        .with_hints(ScanHints {
            expected_workers: 4,
            ..ScanHints::default()
        })
        .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
        let scope = self.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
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
        let request = ScanRequest::project_columns(file.dtype(), None, ColumnSelection::all())?
            .with_requirements(ScanRequirements {
                row_address: true,
                ..ScanRequirements::default()
            })
            .with_hints(ScanHints {
                random_access: true,
                ..ScanHints::default()
            });
        self.plan_morsels(file, request)
    }

    fn plan_morsels(
        &self,
        file: &ParquetFile,
        request: ScanRequest,
    ) -> VortexResult<(usize, usize)> {
        let request = request.for_expansion(scandal::compile::EvidenceEvaluator::default_session());
        let scope = self.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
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

fn min_max(file: &ParquetFile, col: FieldOrdinal) -> VortexResult<Vec<MetadataRequest>> {
    [
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
    ]
    .into_iter()
    .map(|func| MetadataRequest::top_field(file.dtype(), col, func))
    .collect()
}

#[test]
fn expression_aggregates_keep_page_windows_even_with_a_direct_measure() -> VortexResult<()> {
    let input = File::write()?;
    for open in [Open::FooterOnly, Open::All] {
        let (file, _) = input.open(open)?;
        let max = || Max.bind(NumericalAggregateOpts::default());
        let expr = bound::gt_eq(bound::col("k", file.dtype().clone()), bound::lit(7_i64));
        let windows = |filter, measures| {
            let request =
                ScanRequest::new(filter, Emit::scalar_aggregate(measures)).with_hints(ScanHints {
                    target_morsel_rows: Some(PAGE_ROWS as u64),
                    ..ScanHints::default()
                });
            input.plan_morsels(&file, request).map(|(count, _)| count)
        };
        let computed = AggRequest::expr(expr.clone(), max());
        let groups = file.metadata().num_row_groups();
        let field = AggRequest::top_field(file.dtype(), FieldOrdinal(0), max())?;
        assert!(windows(None, vec![computed.clone()])? > groups);
        assert!(windows(None, vec![computed, field.clone()])? > groups);
        let sum = AggRequest::top_field(
            file.dtype(),
            FieldOrdinal(0),
            IntegerSum.bind(SumWidth::Wrapping),
        )?;
        assert!(windows(None, vec![sum])? > groups);
        assert!(windows(Some(expr), vec![field.clone()])? > groups);
        assert_eq!(windows(None, vec![field])?, groups);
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

#[test]
fn resident_footer_tail_read_pages_shares_metadata_without_cloning() -> VortexResult<()> {
    let file = File::write()?;
    let (footer_only, open_gets) = file.open(Open::FooterOnly)?;
    assert_eq!(open_gets, 1);
    assert!(
        footer_only.metadata().page_index().is_none(),
        "footer-only open must keep page indexes out of the shared ParquetMetaData"
    );
    let before_refs = Arc::strong_count(footer_only.metadata());

    let page = i64::try_from(PAGE_ROWS).unwrap_or(1);
    let session = ParquetSession::new();
    let pred = bound::and(
        bound::gt_eq(
            bound::col("k", footer_only.dtype().clone()),
            bound::lit(3 * page + 1),
        ),
        bound::lt_eq(
            bound::col("k", footer_only.dtype().clone()),
            bound::lit(3 * page + 2),
        ),
    );
    let request = ScanRequest::project_columns(
        footer_only.dtype(),
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]),
    )?
    .for_expansion(&session);

    let scope = file.scheduler.scope();
    let mut io_sess = scope.session();
    let mut io = IoContext::new(&scope, &mut io_sess);
    let (expanded, gets, _) = run_sans_io(
        &file.scheduler,
        &file.bytes,
        footer_only.plan_bound(file.object, &request, &mut io, None),
    )?;
    assert_eq!(
        gets, 0,
        "resident footer-tail ReadPages must parse page indexes with zero extra I/O"
    );
    assert!(
        expanded.static_zones_pruned > 0,
        "resident footer-tail ReadPages must prune unmatched pages via out-of-band PageIndexProvider"
    );
    assert_eq!(
        expanded.plan.row_domain().estimated_rows(),
        PAGE_ROWS as u64,
        "page pruning must narrow surviving rows to the single matching page"
    );
    assert!(
        Arc::strong_count(footer_only.metadata()) > before_refs,
        "lowered plan must share the original Arc<ParquetMetaData> instead of deep-cloning it"
    );
    assert!(
        footer_only.metadata().page_index().is_none(),
        "shared ParquetMetaData remains untouched without embedded page indexes"
    );
    Ok(())
}
