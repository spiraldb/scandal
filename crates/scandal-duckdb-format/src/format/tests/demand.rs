//! Compare the scan entry point to synchronous discovery on one multi-block checkpoint.
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use scandal::compile::EvidenceEvaluator;
use scandal::format::ScanHints;
use scandal::operator::scan::{ColumnFacts, EvidencePolicy, ScanOptions};
use scandal::plan::{FieldOrdinal, IoContext, LazyNode, Plan, bound};
use vortex_error::{VortexResult, vortex_err};

use super::discovery::source;
use super::fixture::{build_request, col, run_duckdb};
use crate::deser::MetaReadError;
use crate::{
    DuckDbDatabase, DuckDbFile, DuckDbRowGroupEvidence, MetaBlockPointer, MetadataBlockStore,
};

#[test]
fn rejected_groups_leave_projected_columns_unresolved() -> VortexResult<()> {
    compare(1)
}

#[test]
#[ignore = "paired wide-file measurement with fresh schedulers"]
fn paired_wide_scan() -> VortexResult<()> {
    compare(41)
}

pub(super) fn wide_image(extra_sql: &str) -> VortexResult<Bytes> {
    let dir = tempfile::tempdir().map_err(|e| vortex_err!("{e}"))?;
    let file = dir.path().join("wide.duckdb");
    let extras = (0..96)
        .map(|idx| format!(", i + {idx} AS c{idx}"))
        .collect::<String>();
    run_duckdb(
        &dir.path().join("writer.duckdb"),
        &format!(
            "SET threads=1; ATTACH '{}' AS wide (BLOCK_SIZE 16384);
         CREATE TABLE wide.t AS SELECT i AS id, i*3 AS v, i*7 AS tail {extras}
         FROM range(260000) t(i); {extra_sql} CHECKPOINT wide; DETACH wide;",
            file.display()
        ),
    )?;
    std::fs::read(file)
        .map(Bytes::from)
        .map_err(|e| vortex_err!("{e}"))
}

fn compare(samples: usize) -> VortexResult<()> {
    let bytes = wide_image("")?;
    for known in [false, true] {
        let mut eager = Vec::new();
        let mut demand = Vec::new();
        for sample in 0..samples {
            let baseline = source(bytes.clone(), known, None);
            let scope = baseline.scheduler.scope();
            let mut session = scope.session();
            let mut io = IoContext::new(&scope, &mut session);
            let start = Instant::now();
            let db = baseline.block_on(DuckDbDatabase::open(baseline.object, &mut io))?;
            let eager_open = baseline.driver.object_bytes(baseline.object);
            let plan = db.table_plan("t")?;
            let request = build_request(
                plan.dtype(),
                Some(bound::lt(col(plan.dtype(), "id"), bound::lit(5_i64))),
            )?;
            let expected = baseline.scan(plan, request)?;
            eager.push(start.elapsed());
            assert_eq!(expected.len(), 5);

            let f = source(bytes.clone(), known, None);
            let spec = f
                .scheduler
                .object_spec(f.object)
                .ok_or_else(|| vortex_err!("missing object"))?;
            let scope = f.scheduler.scope();
            let mut session = scope.session();
            let mut io = IoContext::new(&scope, &mut session);
            let start = Instant::now();
            let file = f.block_on(DuckDbFile::open(&spec, "t", &mut io))?;
            let catalog = f.driver.object_bytes(f.object);
            let table = Arc::clone(file.table());
            let root: Arc<dyn LazyNode> = Arc::new(file);
            let request = build_request(
                root.dtype(),
                Some(bound::lt(col(root.dtype(), "id"), bound::lit(5_i64))),
            )?;
            let plan = Arc::new(Plan::Lazy(root));
            let rows = f.scan(Arc::clone(&plan), request.clone())?;
            demand.push(start.elapsed());
            assert_eq!(rows, expected);
            let eager_bytes = baseline.driver.object_bytes(baseline.object);
            let scan_bytes = f.driver.object_bytes(f.object);
            if sample == 0 {
                println!(
                    "known={known}, eager={eager_open}/{eager_bytes}/{} GETs, demand={catalog}/{scan_bytes}/{} GETs",
                    baseline.driver.object_gets(baseline.object),
                    f.driver.object_gets(f.object)
                );
            }
            assert!(scan_bytes < eager_bytes);
            assert!(catalog < eager_open);
            assert_eq!(table.row_groups.len(), 3);
            assert!(table.has_cached_column_segments(0, 1));
            assert!(!table.has_cached_column_segments(0, 98));
            for rg in 1..table.row_groups.len() {
                assert!(table.has_cached_column_segments(rg, 0));
                assert!(!table.has_cached_column_segments(rg, 1));
                assert!(!table.has_cached_column_segments(rg, 2));
            }
            if sample == 0 {
                let access = request.with_hints(ScanHints {
                    random_access: true,
                    ..ScanHints::default()
                });
                let expansion = access.for_expansion(EvidenceEvaluator::default_session());
                let bound = f.block_on(plan.expand_files(&expansion, &mut io, 1))?;
                assert!(!bound.has_lazy_nodes());
                for rg in 0..table.row_groups.len() {
                    assert!(table.has_cached_column_segments(rg, 2));
                    assert!(!table.has_cached_column_segments(rg, 98));
                }
                assert_eq!(f.scan(bound, access)?, expected);
            }
        }
        eager.sort_unstable();
        demand.sort_unstable();
        println!(
            "known={known}, samples={samples}, eager median={:?}, demand median={:?}",
            eager[samples / 2],
            demand[samples / 2]
        );
    }
    Ok(())
}

#[test]
fn registration_uses_catalog_facts_without_parsing_resident_descriptors() -> VortexResult<()> {
    let dir = tempfile::tempdir().map_err(|e| vortex_err!("{e}"))?;
    let path = dir.path().join("updated.duckdb");
    run_duckdb(
        &path,
        "SET threads=1;
        CREATE TABLE t AS SELECT i AS id, i AS v, NULL::BIGINT AS n FROM range(300000) t(i);
        CHECKPOINT;
        UPDATE t SET v = NULL WHERE id = 101;
        UPDATE t SET v = 500000 WHERE id = 102;
        DELETE FROM t WHERE id < 100;
        CHECKPOINT;",
    )?;
    let bytes = std::fs::read(path).map_err(|e| vortex_err!("{e}"))?;
    let f = source(bytes.into(), true, None);
    let spec = f
        .scheduler
        .object_spec(f.object)
        .ok_or_else(|| vortex_err!("missing object"))?;
    let scope = f.scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let file = f.block_on(DuckDbFile::open(&spec, "t", &mut io))?;
    let table = file.table();
    let mut resident = false;
    for index in 0..3 {
        let field = FieldOrdinal(index);
        let facts = ColumnFacts::of_node(&file, field);
        assert_eq!(facts.non_null_extrema(), None);
        let bounded = ColumnFacts::with_budget(&file, field, 1);
        match index {
            0 => {
                assert_eq!(bounded.null_count(), Some(0));
                assert!(
                    bounded
                        .integer_bounds()
                        .is_some_and(|(lo, hi)| lo <= 100 && hi >= 299999)
                );
            }
            1 => {
                assert_eq!(bounded.null_count(), None);
                assert!(
                    bounded
                        .integer_bounds()
                        .is_some_and(|(lo, hi)| lo <= 100 && hi >= 500000)
                );
            }
            _ => assert_eq!(bounded.null_count(), Some(299900)),
        }
        for (rg, group) in table.row_groups.iter().enumerate() {
            resident |= file
                .metadata_store()
                .contains(group.column_pointers[index].block_id());
            assert!(!table.has_cached_column_segments(rg, index));
        }
    }
    assert!(resident);
    Ok(())
}

#[test]
fn skipped_split_evidence_issues_no_optional_reads() -> VortexResult<()> {
    let dir = tempfile::tempdir().map_err(|e| vortex_err!("{e}"))?;
    let file = dir.path().join("constants.duckdb");
    run_duckdb(
        &file,
        "CREATE TABLE t AS SELECT 1::BIGINT id, 2::BIGINT v, 3::BIGINT tail FROM range(50); CHECKPOINT;",
    )?;
    let bytes = Bytes::from(std::fs::read(file).map_err(|e| vortex_err!("{e}"))?);
    let f = source(bytes.clone(), true, None);
    // Constant payload needs no reads. Give its proof a separate, cold cache.
    let plan = DuckDbDatabase::from_bytes(f.object, &bytes)?.table_plan("t")?;
    let Plan::Zoned { data, .. } = plan.as_ref() else {
        return Err(vortex_err!("expected one zoned group"));
    };
    let db = DuckDbDatabase::from_bytes(f.object, &bytes)?;
    let mut table = db
        .catalog()
        .table("t")
        .ok_or_else(|| vortex_err!("missing t"))?
        .clone();
    let header = db.catalog().header.clone();
    let size = header.active_db.metadata_sub_block_size();
    let store = Arc::new(MetadataBlockStore::with_header(header));
    let mut block = vec![0; size];
    block[..8].copy_from_slice(&1u64.to_le_bytes());
    store.insert(0, Bytes::from(block));
    table.row_groups[0].column_pointers[0] =
        MetaBlockPointer::new(0, u32::try_from(size - 1).map_err(|e| vortex_err!("{e}"))?);
    assert!(matches!(
        table.load_column_segments(&store, 0, 0),
        Err(MetaReadError::NeedBlock(1))
    ));
    let evidence = DuckDbRowGroupEvidence::new(Arc::new(table), store, 0).with_object_id(f.object);
    let root = Arc::new(Plan::zoned(Arc::clone(data), Arc::new(evidence)));
    let request = build_request(
        root.dtype(),
        Some(bound::lt(col(root.dtype(), "id"), bound::lit(5_i64))),
    )?;
    let rows = f.scan_with_options(
        root,
        request,
        ScanOptions::new().with_evidence_policy(EvidencePolicy::SkipOptionalEvidence),
    )?;
    assert_eq!(rows, vec![[Some(1), Some(2), Some(3)]; 50]);
    assert_eq!(f.driver.object_bytes(f.object), 0);
    Ok(())
}
