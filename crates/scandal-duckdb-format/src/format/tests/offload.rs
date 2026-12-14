//! Exercise the real format future with a CPU executor separate from the issuer.
use std::sync::Arc;
use std::thread;

use scandal::host::HostIoDriver;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::operator::{ComputeResult, ComputeWork};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, FieldPath, IoCx, NumericalAggregateOpts, Plan, ZoneSelection,
    ZoneSource,
};
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::discovery::{image, source};
use super::fixture::{Fixture, build_request};
use crate::header::{BLOCK_START, DEFAULT_BLOCK_ALLOC_SIZE};
use crate::{
    DuckDbDatabase, DuckDbFileHeader, DuckDbLazyRowGroup, DuckDbLazyTable, DuckDbOpenOptions,
    DuckDbRowGroupEvidence, DuckDbSession, MetaBlockPointer, MetadataBlockStore,
};

fn dispatch(work: ComputeWork) -> VortexResult<ComputeResult> {
    thread::spawn(move || work.execute())
        .join()
        .map_err(|_| vortex_err!("DuckDB computation panicked"))?
}

#[test]
fn a_missing_metadata_block_leaves_resident_aggregate_siblings_intact() -> VortexResult<()> {
    let f = Fixture::new()?;
    let scope = f.scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let db = f.block_on(DuckDbDatabase::open(f.object, &mut io))?;
    let table = Arc::new(
        db.catalog()
            .table("plain")
            .ok_or_else(|| vortex_err!("missing plain"))?
            .clone(),
    );
    let minimum = |name: &str| {
        AggRequest::column(
            &table.struct_dtype,
            &FieldPath::from_name(name),
            Min.bind(NumericalAggregateOpts::default()),
        )
    };
    let id = minimum("id")?;
    let live = ZoneSelection::all(1);
    let mut ctx = DuckDbSession::new().create_execution_ctx();
    let loaded = Arc::new(DuckDbRowGroupEvidence::new(
        Arc::clone(&table),
        Arc::clone(db.metadata_store()),
        0,
    ));
    let job = loaded
        .resident_aggregates(std::slice::from_ref(&id), &live)
        .ok_or_else(|| vortex_err!("missing resident aggregate"))?;
    assert!(!table.has_cached_column_segments(0, 0));
    let expected = job(&mut ctx)?;
    assert!(expected[0][0].is_some());
    assert!(table.has_cached_column_segments(0, 0));

    // Only id's parsed descriptors survive into the next operation.
    // Its statistics cache is cold, and v's backing metadata is absent.
    let empty = Arc::new(MetadataBlockStore::with_header(db.catalog().header.clone()));
    let source = Arc::new(
        DuckDbRowGroupEvidence::new(Arc::clone(&table), empty, 0).with_object_id(f.object),
    );
    let requests = [minimum("v")?, AggRequest::row_count(), id];
    let job = source
        .resident_aggregates(&requests, &live)
        .ok_or_else(|| vortex_err!("missing mixed aggregate"))?;
    let result = job(&mut ctx)?;
    assert_eq!(result[0], [None]);
    assert_eq!(
        result[1],
        [Some(Scalar::from(table.row_groups[0].tuple_count))]
    );
    assert_eq!(result[2], expected[0]);
    assert!(!table.has_cached_column_segments(0, 1));
    assert!(f.scheduler.issue_reads(None, 1).next().is_none());
    Ok(())
}

#[test]
fn corrupt_catalog_waits_for_the_checksum_result() -> VortexResult<()> {
    let mut bytes = image()?.to_vec();
    let header = DuckDbFileHeader::parse_prefix(&bytes)?;
    let root = MetaBlockPointer::new(header.active_db.meta_block, 0);
    let offset = header.active_db.block_file_offset(root.block_id())?;
    let f = source(bytes.clone().into(), true, None);
    let dtype = f.open("t")?.dtype().clone();
    bytes[usize::try_from(offset).map_err(|e| vortex_err!("{e}"))? + 11] ^= 1;
    let f = source(bytes.into(), false, None);
    let request = build_request(&dtype, None)?;
    let plan = DuckDbLazyTable::new(
        f.object,
        "t",
        dtype,
        300_000,
        DuckDbOpenOptions::lazy_row_groups(),
    )
    .into_plan();
    let scan = Scan::builder_with_scheduler(
        plan,
        request,
        Arc::clone(&f.scheduler),
        ScanOrder::RowOrdered,
    )?
    .with_session(DuckDbSession::new())
    .start();
    let mut worker = scan.worker();
    let mut checked = false;
    for _ in 0..64 {
        match worker.step() {
            Ok(ScanWorkerProgress::Compute(work)) => {
                let result = dispatch(work)?;
                if f.driver.object_bytes(f.object) > BLOCK_START {
                    assert!(matches!(
                        worker.step()?,
                        ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
                    ));
                    checked = true;
                }
                worker.complete(result)?;
            }
            Ok(ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_)) => {
                let _ = f.driver.drive_sync(&f.scheduler, 1);
            }
            Err(error) => {
                assert!(checked, "corruption discovered on the driver: {error}");
                assert!(error.to_string().contains("checksum"), "{error}");
                assert_eq!(
                    f.driver.object_bytes(f.object),
                    BLOCK_START + DEFAULT_BLOCK_ALLOC_SIZE
                );
                return Ok(());
            }
            Ok(other) => vortex_bail!("corrupt catalog produced {other:?}"),
        }
    }
    vortex_bail!("catalog verification did not complete")
}

#[test]
fn resident_column_segments_are_parsed_only_by_dispatched_work() -> VortexResult<()> {
    let bytes = image()?;
    let f = source(bytes.clone(), true, None);
    let db = DuckDbDatabase::from_bytes(f.object, &bytes)?;
    let table = Arc::new(
        db.catalog()
            .table("t")
            .ok_or_else(|| vortex_err!("missing t"))?
            .clone(),
    );
    let group = DuckDbLazyRowGroup::new(
        f.object,
        Arc::clone(&table),
        Arc::clone(db.metadata_store()),
        0,
    );
    let plan = Arc::new(Plan::Lazy(Arc::new(group)));
    let request = build_request(plan.dtype(), None)?;
    let scan = Scan::builder_with_scheduler(
        plan,
        request,
        Arc::clone(&f.scheduler),
        ScanOrder::RowOrdered,
    )?
    .with_session(DuckDbSession::new())
    .start();
    let mut worker = scan.worker();
    let mut parsed = false;
    let mut rows = 0;
    for _ in 0..256 {
        let step = worker.step()?;
        assert_eq!(table.has_cached_column_segments(0, 0), parsed);
        match step {
            ScanWorkerProgress::Compute(work) => {
                let result = dispatch(work)?;
                if !parsed && table.has_cached_column_segments(0, 0) {
                    parsed = true;
                    assert!(matches!(
                        worker.step()?,
                        ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
                    ));
                    assert_eq!(f.driver.object_gets(f.object), 0);
                    assert!(f.scheduler.issue_reads(None, 1).next().is_none());
                }
                worker.complete(result)?;
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                let _ = f.driver.drive_sync(&f.scheduler, 32);
            }
            ScanWorkerProgress::Batch(batch) => rows += batch.len() as u64,
            ScanWorkerProgress::Done => {
                assert!(parsed);
                let first = &table.row_groups[0];
                assert_eq!(
                    rows,
                    first.tuple_count - first.deleted_rows.as_ref().map_or(0, |r| r.len())
                );
                return Ok(());
            }
        }
    }
    vortex_bail!("lazy row group did not complete")
}
