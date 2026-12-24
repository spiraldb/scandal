//! Run-time bloom probes through a planned file's zone evidence.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use scandal::format::{IndexProbeCounters, IndexProbeSnapshot, ScanRequirements};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::operator::scan::ScanRequest;
use scandal::plan::LazyNode;
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, ColumnSelection, EvidenceCost, FieldOrdinal, IndexEvidence,
    IoContext, NumericalAggregateOpts, PartitionSequence, Plan, SecondaryIndex, bound,
};

use crate::format::ParquetFile;
use crate::metadata::pq_err;
use crate::tests::run_sans_io;
use crate::{ParquetBloomStore, ParquetFormat, ParquetSession, ParquetZoneSource};

const ROWS_PER_GROUP: usize = 4;
const GROUPS: usize = 3;

/// A file of `GROUPS` row groups: `k` (bloom filtered) holds `100 * rg + i`, `v` (no bloom)
/// holds 42 throughout.
struct BloomFile {
    bytes: Bytes,
    scheduler: Arc<IoScheduler>,
    file: ParquetFile,
    spec: ObjectSpec,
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
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let (file, _, _) = run_sans_io(
            &scheduler,
            &bytes,
            ParquetFile::open(&spec, ParquetSession::new(), &mut io),
        )?;
        assert_eq!(file.metadata().num_row_groups(), GROUPS);
        Ok(Self {
            bytes,
            scheduler,
            file,
            spec,
        })
    }

    fn dtype(&self) -> DType {
        self.file.dtype().clone()
    }

    /// `k = key`.
    fn k_eq(&self, key: i64) -> BoundExpression {
        bound::eq(bound::col("k", self.dtype()), bound::lit(key))
    }

    fn plan(
        &self,
        filter: Option<BoundExpression>,
        counters: &Arc<IndexProbeCounters>,
    ) -> VortexResult<Arc<Plan>> {
        // The probe arrives after planning. Name the physical column whose
        // evidence must remain available, independently of instrumentation.
        let request = ScanRequest::project_columns(&self.dtype(), filter, ColumnSelection::all())?
            .with_requirements(ScanRequirements {
                dynamic_zone_cols: vec![FieldOrdinal(0)],
                ..Default::default()
            })
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
            .with_index_probes(Arc::clone(counters));
        let scope = self.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let (file_plan, _, _) = run_sans_io(
            &self.scheduler,
            &self.bytes,
            self.file.plan_file(&request, &mut io),
        )?;
        Ok(file_plan.plan)
    }

    fn projected_plan(
        &self,
        table: &DType,
        counters: &Arc<IndexProbeCounters>,
    ) -> VortexResult<Arc<Plan>> {
        let request = ScanRequest::new(None, scandal::plan::Emit::project_all(table))
            .with_table_dtype(table.clone())
            .with_requirements(ScanRequirements {
                dynamic_zone_cols: vec![FieldOrdinal(1)],
                ..Default::default()
            })
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
            .with_index_probes(Arc::clone(counters));
        let file: Arc<dyn LazyNode> = Arc::new(self.file.clone());
        let scope = self.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let (plan, _, _) = run_sans_io(
            &self.scheduler,
            &self.bytes,
            request.expand_table_file(table, &file, &mut io),
        )?;
        Ok(plan)
    }

    /// Probes `evidence` with `predicate` over its zone, pumping reads from the file.
    fn probe(
        &self,
        evidence: &Arc<dyn SecondaryIndex>,
        predicate: &BoundExpression,
        rows: std::ops::Range<u64>,
    ) -> VortexResult<IndexEvidence> {
        let Some(bound) = evidence.bind_index(predicate) else {
            return Ok(IndexEvidence::Unknown);
        };
        let scope = self.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let (evidence, _, _) =
            run_sans_io(&self.scheduler, &self.bytes, bound.eval(rows, &mut io))?;
        Ok(evidence)
    }
}

/// A zone's file row range and evidence.
type Zone = (std::ops::Range<u64>, Arc<dyn SecondaryIndex>);

/// Every `Plan::Indexed` zone in file order, with its row range.
fn indexed_zones(plan: &Arc<Plan>) -> VortexResult<Vec<Zone>> {
    fn walk(plan: &Arc<Plan>, next_row: &mut u64, out: &mut Vec<Zone>) -> VortexResult<()> {
        match plan.as_ref() {
            Plan::Concat(PartitionSequence::Stored(children)) => {
                for child in children {
                    walk(child, next_row, out)?;
                }
            }
            Plan::Concat(PartitionSequence::OnDemand(seq)) => {
                for idx in 0..seq.partition_count() {
                    walk(&seq.partition_plan(idx, None)?, next_row, out)?;
                }
            }
            Plan::Visibility { data, .. } | Plan::Zoned { data, .. } => walk(data, next_row, out)?,
            Plan::Indexed {
                data,
                index: evidence,
            } => {
                let start = *next_row;
                *next_row += data.row_domain().estimated_rows();
                out.push((
                    start..*next_row,
                    Arc::clone(
                        evidence
                            .source(data)
                            .ok_or_else(|| vortex_err!("stale Bloom index"))?,
                    ),
                ));
            }
            _ => *next_row += plan.row_domain().estimated_rows(),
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
    let plan = file.plan(None, &counters)?;
    let zones = indexed_zones(&plan)?;
    let in_rg1 = file.k_eq(101);
    let mut covered = 0;
    let mut pruned = 0;
    for (rows, evidence) in &zones {
        let n = rows.end - rows.start;
        assert!(
            evidence
                .bind_index(&in_rg1)
                .and_then(|b| b.cost())
                .is_some()
        );
        let answer = file.probe(evidence, &in_rg1, 0..n)?;
        if (4..8).contains(&rows.start) {
            assert_eq!(answer, IndexEvidence::Unknown);
        } else {
            assert!(is_refuted(&answer), "rows {rows:?} lack 101: {answer:?}");
            pruned += 1;
        }
        covered += n;
    }
    assert_eq!(covered, file.file.row_domain().estimated_rows());
    let probes = u64::try_from(zones.len()).unwrap_or(0);
    assert_eq!(
        counters.snapshot(),
        IndexProbeSnapshot {
            probes,
            zones_pruned: pruned
        }
    );

    // A predicate with no membership clause is neither priced nor probed.
    let range = bound::gt(bound::col("k", file.dtype()), bound::lit(5_i64));
    let (rows, evidence) = &zones[0];
    assert!(evidence.bind_index(&range).is_none());
    assert!(matches!(
        file.probe(evidence, &range, rows.clone())?,
        IndexEvidence::Unknown
    ));
    assert_eq!(counters.snapshot().probes, probes);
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
    let k = AggRequest::top_field(&table, FieldOrdinal(1), max.clone())?;
    let _v = AggRequest::top_field(file.dtype(), FieldOrdinal(1), max)?;
    let _expected = [3_i64, 103, 203];
    assert_eq!(
        (&file as &dyn LazyNode).exact_summary(&k),
        Some(Scalar::from(203_i64).into_nullable())
    );
    Ok(())
}

#[test]
fn reordered_table_probes_only_the_matching_file_field() -> VortexResult<()> {
    let file = BloomFile::write()?;
    let counters = Arc::new(IndexProbeCounters::default());
    let plan = file.plan(None, &counters)?;
    let zones = indexed_zones(&plan)?;
    let (rows, evidence) = &zones[0];
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    let table = DType::Struct(
        StructFields::new(FieldNames::from(["v", "k"]), vec![int.clone(), int]),
        Nullability::NonNullable,
    );

    // Every row matches v = 42. Using its table ordinal would probe k and drop them all.
    let present = bound::eq(bound::col("v", table.clone()), bound::lit(42_i64));
    assert!(evidence.bind_index(&present).is_none());
    assert!(matches!(
        file.probe(evidence, &present, rows.clone())?,
        IndexEvidence::Unknown
    ));
    // The same name with a different representation cannot use this physical index.
    let other = DType::Struct(
        StructFields::new(
            FieldNames::from(["k"]),
            vec![DType::Primitive(PType::F64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let incompatible = bound::eq(bound::col("k", other), bound::lit(42_f64));
    assert!(evidence.bind_index(&incompatible).is_none());
    assert_eq!(
        file.probe(evidence, &incompatible, rows.clone())?,
        IndexEvidence::Unknown
    );
    assert_eq!(counters.snapshot().probes, 0);

    let absent = bound::eq(bound::col("k", table), bound::lit(42_i64));
    assert!(
        evidence
            .bind_index(&absent)
            .and_then(|b| b.cost())
            .is_some()
    );
    assert!(is_refuted(&file.probe(evidence, &absent, rows.clone())?));
    Ok(())
}

#[test]
fn selective_lazy_open_preserves_reordered_physical_schema() -> VortexResult<()> {
    let file = BloomFile::write()?;
    let table = DType::Struct(
        StructFields::new(
            FieldNames::from(["v", "k"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable); 2],
        ),
        Nullability::NonNullable,
    );
    let plan = scandal::format::Directory::new(file.dtype())
        .unopened(
            file.spec.clone(),
            Arc::new(ParquetFormat::new(ParquetSession::new())),
        )
        .into_plan()?;
    let Plan::Lazy(node) = plan.as_ref() else {
        vortex_error::vortex_bail!("expected Plan::Lazy");
    };
    let request = ScanRequest::project_columns(
        &table,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?
    .with_table_dtype(table.clone())
    .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let scope = file.scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let (plan, _, _) = run_sans_io(
        &file.scheduler,
        &file.bytes,
        request.expand_table_file(&table, node, &mut io),
    )?;
    assert_eq!(plan.dtype(), &table);
    assert_eq!(plan.row_domain().estimated_rows(), 12);
    Ok(())
}

#[test]
fn file_projection_retains_only_unchanged_named_indexes() -> VortexResult<()> {
    let file = BloomFile::write()?;
    let counters = Arc::new(IndexProbeCounters::default());
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    for key in [int.clone(), int.as_nullable()] {
        let table = DType::Struct(
            StructFields::new(
                FieldNames::from(["v", "k", "missing"]),
                vec![int.clone(), key.clone(), int.as_nullable()],
            ),
            Nullability::NonNullable,
        );
        let plan = file.projected_plan(&table, &counters)?;
        assert_eq!(plan.dtype(), &table);
        let zones = indexed_zones(&plan)?;
        if key != int {
            // Widened columns cannot use physical zone stats or membership indexes,
            // so `physical_request` drops them from `dynamic_zone_cols` upfront.
            assert!(zones.is_empty());
            continue;
        }
        assert_eq!(zones.len(), GROUPS);
        let (rows, evidence) = &zones[0];
        let k = bound::col("k", table.clone());
        for name in ["v", "missing"] {
            let predicate = bound::eq(bound::col(name, table.clone()), bound::lit(42_i64));
            assert!(evidence.bind_index(&predicate).is_none());
            assert_eq!(
                file.probe(evidence, &predicate, rows.clone())?,
                IndexEvidence::Unknown
            );
        }
        let absent = bound::eq(k, bound::lit(42_i64));
        let bound = evidence
            .bind_index(&absent)
            .ok_or_else(|| vortex_err!("ProjectedIndex must retain BoundParquetBloom"))?;
        assert!(bound.cost().is_some());
        let result = file.probe(evidence, &absent, rows.clone())?;
        assert!(is_refuted(&result));

        // Live cost transitions to InMemory after the first probe populates the cache!
        assert_eq!(bound.cost(), Some(EvidenceCost::InMemory));
        let scope = file.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let (prep_result, _, _) = run_sans_io(
            &file.scheduler,
            &file.bytes,
            bound.eval(rows.clone(), &mut io),
        )?;
        assert!(is_refuted(&prep_result));
    }
    assert_eq!(counters.snapshot().probes, 2);
    Ok(())
}

#[test]
fn membership_index_only_on_bloom_filtered_columns() -> VortexResult<()> {
    let file = BloomFile::write()?;
    assert!(
        file.file.has_membership_index(FieldOrdinal(0)),
        "k has bloom filters"
    );
    assert!(
        !file.file.has_membership_index(FieldOrdinal(1)),
        "v was written without them"
    );
    assert!(
        !file.file.has_membership_index(FieldOrdinal(7)),
        "no such column"
    );
    Ok(())
}

#[test]
fn pruned_file_still_probes_the_original_row_groups() -> VortexResult<()> {
    let file = BloomFile::write()?;
    let filter = bound::gt_eq(bound::col("k", file.dtype()), bound::lit(100_i64));
    let counters = Arc::new(IndexProbeCounters::default());
    let plan = file.plan(Some(filter), &counters)?;
    let zones = indexed_zones(&plan)?;
    assert_eq!(plan.row_domain().estimated_rows(), 8);
    assert_eq!(counters.snapshot().probes, 0);

    // Physical groups 1 and 2 now start at compacted rows 0 and 4.
    let mut covered = 0;
    for (rows, evidence) in zones {
        let count = rows.end - rows.start;
        let contains = if rows.start < 4 { 101 } else { 201 };
        assert_eq!(
            file.probe(&evidence, &file.k_eq(contains), 0..count)?,
            IndexEvidence::Unknown
        );
        assert!(is_refuted(&file.probe(
            &evidence,
            &file.k_eq(1),
            0..count
        )?));
        covered += count;
    }
    assert_eq!(covered, plan.row_domain().estimated_rows());
    Ok(())
}

#[test]
fn sibling_windows_share_a_filter_but_do_not_hide_read_errors() -> VortexResult<()> {
    let file = BloomFile::write()?;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let object = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-window-probes"),
        16,
        None,
        Some(u64::try_from(file.bytes.len()).unwrap_or(0)),
    ));
    let metadata = file.file.metadata();
    let store = Arc::new(ParquetBloomStore::new(object, Arc::clone(metadata)));
    let group = ParquetZoneSource::new(
        1,
        Arc::clone(metadata),
        file.file.schema_map().clone(),
        ParquetSession::new(),
        store,
    );
    let zone = group.window(0..3);
    let probe = |bytes: &Bytes, key| {
        let bound = zone
            .bind_index(&file.k_eq(key))
            .ok_or_else(|| vortex_err!("expected bound bloom"))?;
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        run_sans_io(&scheduler, bytes, bound.eval(0..3, &mut io))
    };

    let bound_k1 = zone
        .bind_index(&file.k_eq(1))
        .ok_or_else(|| vortex_err!("bound k=1"))?;
    assert!(matches!(
        bound_k1.cost(),
        Some(EvidenceCost::RequiresIo { estimated_bytes }) if estimated_bytes > 0
    ));
    // A failed backend read must be retryable. The advertised object length is unchanged.
    assert!(probe(&Bytes::new(), 1).is_err());
    let (answer, reads, _) = probe(&file.bytes, 102)?;
    assert_eq!(answer, IndexEvidence::Unknown);
    assert_eq!(reads, 1);
    // Live cost on the ALREADY-BOUND handle immediately sees InMemory!
    assert_eq!(bound_k1.cost(), Some(EvidenceCost::InMemory));
    let (answer, reads, _) = probe(&file.bytes, 1)?;
    assert!(is_refuted(&answer));
    assert_eq!(reads, 0);

    // After group-level admission the page view cannot offer or replay the same proof.
    let predicate = file.k_eq(1);
    let sibling = group.window(1..4);
    assert_eq!(
        sibling.bind_index(&predicate).and_then(|b| b.cost()),
        Some(EvidenceCost::InMemory)
    );
    let pages = sibling.after_group(Arc::from([predicate.clone()]));
    assert!(
        pages
            .bind_index(&file.k_eq(2))
            .and_then(|b| b.cost())
            .is_some()
    );
    assert!(pages.bind_index(&predicate).is_none());
    Ok(())
}

#[test]
fn malformed_filter_is_unknown_and_not_fetched_again() -> VortexResult<()> {
    let file = BloomFile::write()?;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let object = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-invalid-filter"),
        16,
        None,
        Some(u64::try_from(file.bytes.len()).unwrap_or(0)),
    ));
    let metadata = file.file.metadata();
    let zone = ParquetZoneSource::new(
        0,
        Arc::clone(metadata),
        file.file.schema_map().clone(),
        ParquetSession::new(),
        Arc::new(ParquetBloomStore::new(object, Arc::clone(metadata))),
    );
    let corrupted = Bytes::from(vec![0; file.bytes.len()]);
    let predicate = file.k_eq(1);
    let bound = zone
        .bind_index(&predicate)
        .ok_or_else(|| vortex_err!("bound bloom"))?;
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    for expected_reads in [1, 0] {
        let (answer, reads, _) = run_sans_io(&scheduler, &corrupted, bound.eval(0..4, &mut io))?;
        assert_eq!(answer, IndexEvidence::Unknown);
        assert_eq!(reads, expected_reads);
        assert!(bound.cost().is_none());
        assert!(zone.bind_index(&predicate).is_none());
    }
    Ok(())
}
