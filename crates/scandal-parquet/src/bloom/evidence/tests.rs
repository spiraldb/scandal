//! Run-time bloom probes through a planned file's zone evidence.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use scandal::compile::Blueprint;
use scandal::format::{IndexProbeCounters, IndexProbeCounts, ScanRequest, ZoneGrain};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::plan::LazyNode;
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnVTableExt, ColMask, EvidenceCost, EvidenceSource,
    FieldId, IndexEvidence, IoCx, NumericalAggregateOpts, Plan, bound,
};

use crate::ParquetSession;
use crate::format::ParquetFile;
use crate::metadata::pq_err;
use crate::tests::run_sans_io;

const ROWS_PER_GROUP: usize = 4;
const GROUPS: usize = 3;

/// A file of `GROUPS` row groups: `k` (bloom filtered) holds `100 * rg + i`, `v` (no bloom)
/// holds 42 throughout.
struct BloomFile {
    bytes: Bytes,
    scheduler: Arc<IoScheduler>,
    object: ObjectId,
    file: ParquetFile,
}

impl BloomFile {
    fn write() -> VortexResult<Self> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROWS_PER_GROUP))
            .set_column_bloom_filter_enabled(ColumnPath::from("k"), true)
            .build();
        let mut out = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
        let keys: Vec<i64> = (0..GROUPS)
            .flat_map(|rg| {
                (0..ROWS_PER_GROUP).map(move |i| i64::try_from(100 * rg + i).unwrap_or(0))
            })
            .collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(keys)),
                Arc::new(Int64Array::from(vec![42; GROUPS * ROWS_PER_GROUP])),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(pq_err)?;
        writer.close().map_err(pq_err)?;
        let bytes = Bytes::from(out);

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let spec = ObjectSpec::new(
            ObjectIdentity::unique("pq-bloom-evidence"),
            16,
            None,
            Some(u64::try_from(bytes.len()).unwrap_or(0)),
        );
        let object = scheduler.register(spec.clone());
        let scope = scheduler.scope();
        let mut session = scheduler.session(&scope);
        let mut io = IoCx::new(&scheduler, &mut session, Some(&scope));
        let (file, _, _) = run_sans_io(
            &scheduler,
            &bytes,
            ParquetFile::open(&spec, ParquetSession::new(), &mut io),
        )?;
        assert_eq!(file.metadata().num_row_groups(), GROUPS);
        Ok(Self {
            bytes,
            scheduler,
            object,
            file,
        })
    }

    fn dtype(&self) -> DType {
        self.file.dtype().clone()
    }

    /// `k = key`.
    fn k_eq(&self, key: i64) -> BoundExpression {
        bound::eq(bound::col("k", self.dtype()), bound::lit(key))
    }

    /// The whole file planned with index probes counted in `counters`.
    fn plan(&self, counters: &Arc<IndexProbeCounters>) -> VortexResult<Arc<Plan>> {
        let blueprint = Blueprint::compile(&self.dtype(), None, ColMask::all())?;
        let request = ScanRequest::new(Arc::new(blueprint)).with_index_probes(Arc::clone(counters));
        let scope = self.scheduler.scope();
        let mut session = self.scheduler.session(&scope);
        let mut io = IoCx::new(&self.scheduler, &mut session, Some(&scope));
        let (file_plan, _, _) = run_sans_io(
            &self.scheduler,
            &self.bytes,
            self.file.plan_file(&request, &mut io),
        )?;
        Ok(file_plan.plan)
    }

    /// Probes `evidence` with `predicate` over its zone, pumping reads from the file.
    fn probe(
        &self,
        evidence: &Arc<dyn EvidenceSource>,
        predicate: &BoundExpression,
        rows: std::ops::Range<u64>,
    ) -> VortexResult<IndexEvidence> {
        let scope = self.scheduler.scope();
        let mut session = self.scheduler.session(&scope);
        let mut io = IoCx::new(&self.scheduler, &mut session, Some(&scope));
        let (evidence, _, _) = run_sans_io(
            &self.scheduler,
            &self.bytes,
            evidence.eval_index(predicate, rows, &mut io),
        )?;
        Ok(evidence)
    }
}

/// A zone's file row range and evidence.
type Zone = (std::ops::Range<u64>, Arc<dyn EvidenceSource>);

/// Every `Plan::Indexed` zone in file order, with its row range.
fn indexed_zones(plan: &Arc<Plan>) -> VortexResult<Vec<Zone>> {
    fn walk(plan: &Arc<Plan>, next_row: &mut u64, out: &mut Vec<Zone>) -> VortexResult<()> {
        match plan.as_ref() {
            Plan::Concat(children) => {
                for child in children {
                    walk(child, next_row, out)?;
                }
            }
            Plan::Sequence(seq) => {
                for idx in 0..seq.region_count() {
                    walk(&seq.materialize(idx, None)?, next_row, out)?;
                }
            }
            Plan::Deleted { data, .. } => walk(data, next_row, out)?,
            Plan::Indexed { data, evidence } => {
                let start = *next_row;
                *next_row += data.row_count();
                out.push((start..*next_row, Arc::clone(evidence)));
            }
            _ => *next_row += plan.row_count(),
        }
        Ok(())
    }
    let mut out = Vec::new();
    walk(plan, &mut 0, &mut out)?;
    Ok(out)
}

fn is_refuted(evidence: &IndexEvidence) -> bool {
    matches!(evidence, IndexEvidence::Candidates(rows) if rows.is_empty())
}

#[test]
fn planned_zones_probe_their_own_row_group_bloom_filter() -> VortexResult<()> {
    let file = BloomFile::write()?;
    let counters = Arc::new(IndexProbeCounters::default());
    let plan = file.plan(&counters)?;
    let zones = indexed_zones(&plan)?;
    assert_eq!(
        zones.len(),
        GROUPS,
        "each row group must stay its own indexed zone"
    );

    // 101 lives only in row group 1; it sits inside no other group's min/max either way, but
    // only the bloom filters can say so at run time through `eval_index`.
    let in_rg1 = file.k_eq(101);
    for (rg, (rows, evidence)) in zones.iter().enumerate() {
        assert!(
            matches!(
                evidence.index_cost(&in_rg1),
                Some(EvidenceCost::IoIndex { estimated_bytes }) if estimated_bytes > 0
            ),
            "row group {rg} must price its bloom probe as index I/O"
        );
        let answer = file.probe(evidence, &in_rg1, rows.clone())?;
        if rg == 1 {
            assert!(
                matches!(answer, IndexEvidence::Unknown),
                "row group 1 holds 101: {answer:?}"
            );
        } else {
            assert!(is_refuted(&answer), "row group {rg} lacks 101: {answer:?}");
        }
    }
    assert_eq!(
        counters.snapshot(),
        IndexProbeCounts {
            probes: u64::try_from(GROUPS).unwrap_or(0),
            zones_pruned: u64::try_from(GROUPS - 1).unwrap_or(0),
        }
    );

    // A predicate with no membership clause is neither priced nor probed.
    let range = bound::gt(bound::col("k", file.dtype()), bound::lit(5_i64));
    let (rows, evidence) = &zones[0];
    assert!(evidence.index_cost(&range).is_none());
    assert!(matches!(
        file.probe(evidence, &range, rows.clone())?,
        IndexEvidence::Unknown
    ));
    assert_eq!(
        counters.snapshot().probes,
        u64::try_from(GROUPS).unwrap_or(0)
    );
    Ok(())
}

#[test]
fn reordered_aggregates_use_file_names_for_footer_and_zones() -> VortexResult<()> {
    let file = BloomFile::write()?.file;
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    let table = DType::Struct(
        StructFields::new(FieldNames::from(["v", "k"]), vec![int.clone(), int]),
        Nullability::NonNullable,
    );
    let max = Max.bind(NumericalAggregateOpts::default());
    let k = AggRequest::top_field(&table, FieldId(1), max.clone())?;
    let v = AggRequest::top_field(file.dtype(), FieldId(1), max)?;
    let expected = [3_i64, 103, 203];
    assert_eq!(
        file.summarize(&k),
        Some(Scalar::from(203_i64).into_nullable())
    );
    let grain = ZoneGrain::Reorderable;
    let zones = file
        .zone_aggregates(std::slice::from_ref(&k), grain)
        .ok_or_else(|| vortex_err!("missing row group maxima"))?;
    assert_eq!(zones.zone_count(), expected.len());
    let mut ctx = ExecutionCtx::new(ParquetSession::new());
    for (i, value) in expected.into_iter().enumerate() {
        assert_eq!(
            zones.column(0)?.execute_scalar(i, &mut ctx)?,
            Scalar::from(value).into_nullable()
        );
    }
    // Both inputs have ordinal one, but they describe different physical columns.
    assert!(file.zone_aggregates(&[k, v], grain).is_none());
    let root = AggRequest::root(table, NullCount.bind(AggregateEmptyOptions));
    assert!(file.summarize(&root).is_none());
    assert!(file.zone_aggregates(&[root], grain).is_none());
    Ok(())
}

#[test]
fn reordered_table_probes_only_the_matching_file_field() -> VortexResult<()> {
    let file = BloomFile::write()?;
    let plan = file.plan(&Arc::new(IndexProbeCounters::default()))?;
    let zones = indexed_zones(&plan)?;
    let (rows, evidence) = &zones[0];
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    let table = DType::Struct(
        StructFields::new(FieldNames::from(["v", "k"]), vec![int.clone(), int]),
        Nullability::NonNullable,
    );

    // Every row matches v = 42. Using its table ordinal would probe k and drop them all.
    let present = bound::eq(bound::col("v", table.clone()), bound::lit(42_i64));
    assert!(evidence.index_cost(&present).is_none());
    assert!(matches!(
        file.probe(evidence, &present, rows.clone())?,
        IndexEvidence::Unknown
    ));
    let absent = bound::eq(bound::col("k", table), bound::lit(42_i64));
    assert!(evidence.index_cost(&absent).is_some());
    assert!(is_refuted(&file.probe(evidence, &absent, rows.clone())?));
    Ok(())
}

#[test]
fn membership_index_only_on_bloom_filtered_columns() -> VortexResult<()> {
    let file = BloomFile::write()?;
    assert!(
        file.file.has_membership_index(FieldId(0)),
        "k has bloom filters"
    );
    assert!(
        !file.file.has_membership_index(FieldId(1)),
        "v was written without them"
    );
    assert!(
        !file.file.has_membership_index(FieldId(7)),
        "no such column"
    );
    Ok(())
}

#[test]
fn attach_leaves_a_plan_that_no_longer_covers_the_file_untouched() -> VortexResult<()> {
    let file = BloomFile::write()?;
    // A static `k >= 100` prunes row group 0 at open time.
    let dtype = file.dtype();
    let filter = bound::gt_eq(bound::col("k", dtype.clone()), bound::lit(100_i64));
    let blueprint = Blueprint::compile(&dtype, Some(filter), ColMask::all())?;
    let request = ScanRequest::new(Arc::new(blueprint))
        .with_index_probes(Arc::new(IndexProbeCounters::default()));
    let scope = file.scheduler.scope();
    let mut session = file.scheduler.session(&scope);
    let mut io = IoCx::new(&file.scheduler, &mut session, Some(&scope));
    let pruned = run_sans_io(
        &file.scheduler,
        &file.bytes,
        file.file.plan_file(&request, &mut io),
    )?
    .0
    .plan;
    assert!(pruned.row_count() < file.file.row_count());

    let attached = Arc::new(file.file.bloom_index(file.object))
        .attach(Arc::clone(&pruned), Arc::new(IndexProbeCounters::default()));
    assert!(
        Arc::ptr_eq(&attached, &pruned),
        "a pruned plan must not be wrapped"
    );
    Ok(())
}

#[test]
fn an_outer_index_cannot_use_the_first_groups_bloom_for_the_entire_file() -> VortexResult<()> {
    let file = BloomFile::write()?;
    let counters = Arc::new(IndexProbeCounters::default());
    let data = file.plan(&counters)?;
    let rows = data.row_count();
    let outer = Arc::new(Plan::Indexed {
        evidence: Arc::new(scandal::plan::ConstantEvidenceSource::new(&data, [])),
        data,
    });
    let attached =
        Arc::new(file.file.bloom_index(file.object)).attach(Arc::clone(&outer), counters);
    assert!(rows > ROWS_PER_GROUP as u64);
    assert!(Arc::ptr_eq(&outer, &attached));
    Ok(())
}
