//! Compare catalog discovery with the same DuckDB-written image and host.
use crate::MetadataBlockStore;
use crate::{DuckDbFileHeader, MetaBlockPointer};
use bytes::Bytes;
use scandal::HostMemoryAccountant;
use scandal::SegmentBudget;
use scandal::budget::PinnedKind;
use scandal::host::HostIoDriver;
use scandal::host::MemoryObjectDriver;
use scandal::io::{ByteRead, ReadTarget};
use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
use scandal::operator::probe::ProbeCache;
use scandal::plan::ColumnSelection;
use scandal::plan::IoContext;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Waker};
use std::time::Instant;
use vortex_error::{VortexResult, vortex_err};

use super::fixture::{Fixture, build_request, run_duckdb};
use crate::deser::MetaReader;
use crate::{DuckDbDatabase, DuckDbOpenOptions};

pub(super) fn image() -> VortexResult<Bytes> {
    let dir = tempfile::tempdir().map_err(|e| vortex_err!("{e}"))?;
    let file = dir.path().join("discovery.duckdb");
    run_duckdb(
        &file,
        "SET threads=1; CREATE TABLE t AS SELECT i, i % 7 AS k, i * 3 AS v FROM range(300000) t(i); CHECKPOINT; DELETE FROM t WHERE i%7=0; CHECKPOINT;",
    )?;
    std::fs::read(file)
        .map(Bytes::from)
        .map_err(|e| vortex_err!("{e}"))
}

pub(super) fn source(bytes: Bytes, known: bool, pool: Option<SegmentBudget>) -> Fixture {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), pool));
    let object = scheduler.register(ObjectSpec::nvme(
        "duckdb",
        known.then_some(bytes.len() as u64),
    ));
    let driver = MemoryObjectDriver::new();
    driver.insert(object, bytes);
    Fixture {
        scheduler,
        driver,
        object,
        delay: Default::default(),
        waves: Default::default(),
    }
}

fn open(f: &Fixture, options: DuckDbOpenOptions) -> VortexResult<DuckDbDatabase> {
    let scope = f.scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    f.block_on(DuckDbDatabase::open_with_options(
        f.object, options, &mut io,
    ))
}

#[test]
fn lazy_open_follows_the_catalog_across_physical_blocks() -> VortexResult<()> {
    let dir = tempfile::tempdir().map_err(|e| vortex_err!("{e}"))?;
    let file = dir.path().join("catalog.duckdb");
    // Names alone exceed a block, independently of row group and column metadata.
    let names: Vec<_> = (0..20)
        .map(|i| format!("t{i:02}_{}", "x".repeat(900)))
        .collect();
    let mut sql = format!("ATTACH '{}' AS db16 (BLOCK_SIZE 16384);", file.display());
    for (i, name) in names.iter().enumerate() {
        sql.push_str(&format!(
            "CREATE TABLE db16.{name} AS SELECT {i}::BIGINT AS id, \
             {i}::BIGINT * 3 AS v, NULL::BIGINT AS tail;"
        ));
    }
    sql.push_str("CHECKPOINT db16; DETACH db16;");
    run_duckdb(std::path::Path::new(":memory:"), &sql)?;
    let bytes = std::fs::read(file).map_err(|e| vortex_err!("{e}"))?;
    let bytes = Bytes::from(bytes);
    let f = source(bytes.clone(), true, None);
    let db = open(&f, DuckDbOpenOptions::lazy_row_groups())?;
    // A named scan follows the same catalog stream but none of the
    // unrelated tables' statistics, row group or deletion chains.
    let named = source(bytes, true, None);
    let root = named.open(&format!("main.{}", names[12]))?;
    assert!(named.driver.object_bytes(named.object) < f.driver.object_bytes(f.object));
    let request = build_request(root.dtype(), None)?;
    assert_eq!(
        named.scan(Arc::new(scandal::plan::Plan::Lazy(root)), request)?,
        [[Some(12), Some(36), None]]
    );

    // Prove the catalog stream itself continued, before any table scan can add blocks.
    let root = MetaBlockPointer::new(db.catalog().header.active_db.meta_block, 0);
    let mut reader = MetaReader::new(db.metadata_store(), root);
    let next = reader
        .skip_bytes(16_384)
        .and_then(|()| reader.current_pointer())
        .map_err(|e| vortex_err!("catalog continuation: {e:?}"))?;
    assert_ne!(root.block_id(), next.block_id());
    assert!(db.metadata_store().len() >= 2);
    assert_eq!(db.catalog().tables.len(), names.len());
    for (i, name) in (0_i64..).zip(&names) {
        let plan = db.table_plan(name)?;
        let host_request = build_request(plan.dtype(), None)?;
        assert_eq!(
            f.scan(plan, host_request)?,
            [[Some(i), Some(i * 3), None]],
            "{name}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "paired discovery measurement on an independently written image"]
fn paired_discovery() -> VortexResult<()> {
    let bytes = image()?;
    for metered in [false, true] {
        for known in [false, true] {
            for (name, options) in [
                ("eager", DuckDbOpenOptions::new()),
                ("lazy", DuckDbOpenOptions::s3_lazy_row_groups()),
            ] {
                let mut samples = Vec::new();
                let mut physical = None;
                for _ in 0..41 {
                    let pool = metered.then(|| SegmentBudget::new(16 << 20));
                    let f = source(bytes.clone(), known, pool.clone());
                    let start = Instant::now();
                    let db = open(&f, options)?;
                    let plan = db.table_plan("t")?;
                    samples.push(start.elapsed().as_nanos());
                    let work = (
                        f.driver.object_gets(f.object),
                        f.driver.object_bytes(f.object),
                        pool.as_ref().map_or(0, SegmentBudget::total_bytes),
                        plan.row_domain().estimated_rows(),
                    );
                    if let Some(prior) = physical.replace(work) {
                        assert_eq!(prior, work);
                    }
                    drop((db, plan, f));
                    assert_eq!(pool.as_ref().map_or(0, SegmentBudget::total_bytes), 0);
                }
                samples.sort_unstable();
                let (reads, size, retained, rows) =
                    physical.ok_or_else(|| vortex_err!("no samples"))?;
                println!(
                    "discovery,{metered},{known},{name},{reads},{size},{retained},{rows},{}",
                    samples[20]
                );
            }
        }
    }
    Ok(())
}

const BLOCK: usize = 1 << 18;
const HEADER: usize = 12_288;

#[derive(Debug)]
struct Ledger {
    limit: usize,
    live: AtomicUsize,
    peak: AtomicUsize,
}

impl HostMemoryAccountant for Ledger {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        let previous = self
            .live
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                n.checked_add(bytes).filter(|&sum| sum <= self.limit)
            })
            .map_err(|_| vortex_err!("hard discovery ceiling"))?;
        self.peak.fetch_max(previous + bytes, Ordering::SeqCst);
        Ok(())
    }
    fn shrink(&self, bytes: usize) {
        assert!(self.live.fetch_sub(bytes, Ordering::SeqCst) >= bytes);
    }
}

fn funding(limit: usize) -> (Arc<Ledger>, SegmentBudget) {
    let ledger = Arc::new(Ledger {
        limit,
        live: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
    });
    let pool = SegmentBudget::new(limit)
        .with_accountant(Arc::clone(&ledger) as Arc<dyn HostMemoryAccountant>);
    (ledger, pool)
}

fn balance(pool: &SegmentBudget, ledger: &Ledger, expected: usize) {
    assert_eq!(ledger.live.load(Ordering::SeqCst), expected);
    assert_eq!(pool.total_bytes(), expected);
}

fn cached(f: &Fixture, cache: &ProbeCache) -> VortexResult<DuckDbDatabase> {
    let scope = f.scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    f.block_on(DuckDbDatabase::open_cached(
        f.object,
        cache,
        DuckDbOpenOptions::new(),
        &mut io,
    ))
}

#[test]
fn a_single_block_ceiling_covers_known_and_unknown_lengths_until_the_last_alias() -> VortexResult<()>
{
    let bytes = image()?;
    for known in [false, true] {
        let (ledger, pool) = funding(BLOCK);
        let f = source(bytes.clone(), known, Some(pool.clone()));
        let options = DuckDbOpenOptions::s3().with_small_file_single_get_limit(u64::MAX);
        let db = open(&f, options)?;
        let ptr = MetaBlockPointer::new(db.catalog().header.active_db.meta_block, 0);
        let alias = db
            .metadata_store()
            .sub_block(ptr)
            .map_err(|e| vortex_err!("{e:?}"))?;
        let plan = db.table_plan("t")?;
        assert_eq!(f.driver.object_bytes(f.object), (BLOCK + HEADER) as u64);
        assert_eq!(ledger.peak.load(Ordering::SeqCst), BLOCK);
        balance(&pool, &ledger, BLOCK);
        drop((db, plan, f));
        balance(&pool, &ledger, BLOCK);
        drop(alias);
        balance(&pool, &ledger, 0);
    }
    Ok(())
}

#[test]
fn warm_reopen_keeps_one_grant_and_rejects_a_colliding_scheduler() -> VortexResult<()> {
    let bytes = image()?;
    let (ledger, pool) = funding(BLOCK + HEADER);
    let f = source(bytes.clone(), true, Some(pool.clone()));
    let other = source(bytes, true, Some(pool.clone()));
    assert_eq!(f.object, other.object);
    let cache = ProbeCache::for_block_size(&f.scheduler, 0, 2 * BLOCK, BLOCK);
    let db = cached(&f, &cache)?;
    balance(&pool, &ledger, BLOCK + HEADER);
    let reads = f.driver.object_gets(f.object);
    let warm = cached(&f, &cache)?;
    assert_eq!(f.driver.object_gets(f.object), reads);
    assert!(cached(&other, &cache).is_err());
    assert!(
        db.open_random_probe("t", ColumnSelection::all(), Arc::clone(&other.scheduler))
            .is_err()
    );
    assert_eq!(other.driver.object_gets(other.object), 0);
    cache.clear();
    drop((db, f));
    balance(&pool, &ledger, BLOCK);
    drop(warm);
    balance(&pool, &ledger, 0);
    Ok(())
}

#[test]
fn a_failed_catalog_or_partial_open_releases_every_reservation() -> VortexResult<()> {
    let bytes = image()?;
    let header = DuckDbFileHeader::parse_prefix(&bytes)?;
    let root = MetaBlockPointer::new(header.active_db.meta_block, 0);
    let offset = usize::try_from(header.active_db.block_file_offset(root.block_id())?)
        .map_err(|e| vortex_err!("{e}"))?;
    for corrupt in [false, true] {
        let mut damaged = bytes.to_vec();
        if corrupt {
            damaged[offset + 11] ^= 1;
        }
        let (ledger, pool) = funding(if corrupt { BLOCK + HEADER } else { BLOCK - 1 });
        let f = source(damaged.into(), true, Some(pool.clone()));
        let cache = ProbeCache::for_block_size(&f.scheduler, 0, 2 * BLOCK, BLOCK);
        let error = cached(&f, &cache)
            .err()
            .ok_or_else(|| vortex_err!("damaged catalog succeeded"))?
            .to_string();
        assert!(!error.contains("I/O did not complete"), "{error}");
        assert!(cache.stats().pinned_bytes <= HEADER);
        cache.clear();
        balance(&pool, &ledger, 0);
    }
    Ok(())
}

#[test]
fn cancellation_withdraws_the_block_but_only_acknowledgement_can_refund_it() -> VortexResult<()> {
    let bytes = image()?;
    for issued in [false, true] {
        let (ledger, pool) = funding(BLOCK);
        let f = source(bytes.clone(), true, Some(pool.clone()));
        let scope = f.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let mut open = Box::pin(DuckDbDatabase::open(f.object, &mut io));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(open.as_mut().poll(&mut cx).is_pending());
        let _ = f.driver.drive_sync(&f.scheduler, 1)?;
        assert_eq!(f.driver.object_bytes(f.object), HEADER as u64);
        assert!(open.as_mut().poll(&mut cx).is_pending());
        let transfer = f.scheduler.issue_reads(None, usize::from(issued)).next();
        assert_eq!(transfer.is_some(), issued);
        drop(open);
        assert!(f.scheduler.issue_reads(None, 1).next().is_none());
        balance(&pool, &ledger, if issued { BLOCK } else { 0 });
        drop(transfer);
        assert_eq!(f.scheduler.in_flight_reads(), 0);
        balance(&pool, &ledger, 0);
    }
    Ok(())
}

#[test]
fn concurrent_expansions_share_descriptors_without_funding_a_reusable_root() -> VortexResult<()> {
    let bytes = image()?;
    let (ledger, pool) = funding(BLOCK);
    let f = source(bytes.clone(), true, Some(pool.clone()));
    let db = DuckDbDatabase::from_bytes(f.object, &bytes)?;
    let table = Arc::new(
        db.catalog()
            .table("t")
            .ok_or_else(|| vortex_err!("missing t"))?
            .clone(),
    );
    let base = Arc::new(MetadataBlockStore::with_header(db.catalog().header.clone()));
    let a = f.scheduler.scope();
    let b = f.scheduler.scope();
    let mut sa = a.session();
    let mut sb = b.session();
    let mut io_a = IoContext::new(&a, &mut sa);
    let mut io_b = IoContext::new(&b, &mut sb);
    let one = table.resolve_columns(&base, f.object, 0, Arc::from([0, 1]), &mut io_a);
    let two = table.resolve_columns(&base, f.object, 0, Arc::from([1, 2]), &mut io_b);
    f.block_on(futures::future::try_join(one, two))?;
    assert_eq!(f.driver.object_gets(f.object), 1);
    assert!(base.is_empty());
    assert!(base.reusable());
    for col in 0..3 {
        assert!(table.has_cached_column_segments(0, col));
    }
    balance(&pool, &ledger, 0);
    let root = f.open("t")?;
    assert!(!root.is_reusable_metadata());
    balance(&pool, &ledger, BLOCK);
    drop(root);
    balance(&pool, &ledger, 0);
    Ok(())
}

#[test]
fn optional_structural_entries_yield_to_an_unrelated_required_read() -> VortexResult<()> {
    let bytes = image()?;
    let (ledger, pool) = funding(BLOCK + HEADER);
    let f = source(bytes.clone(), true, Some(pool.clone()));
    let other = source(bytes, true, Some(pool.clone()));
    let cache = ProbeCache::for_block_size(&f.scheduler, 0, 2 * BLOCK, BLOCK);
    drop(cached(&f, &cache)?);
    balance(&pool, &ledger, BLOCK + HEADER);
    let db = open(&other, DuckDbOpenOptions::new())?;
    assert_eq!(db.table_plan("t")?.row_domain().estimated_rows(), 300_000);
    assert!(cache.stats().pinned_bytes <= HEADER);
    drop(db);
    cache.clear();
    balance(&pool, &ledger, 0);
    Ok(())
}

#[test]
fn cached_data_cannot_bypass_the_catalog_checksum() -> VortexResult<()> {
    let mut bytes = image()?.to_vec();
    let header = DuckDbFileHeader::parse_prefix(&bytes)?;
    let root = MetaBlockPointer::new(header.active_db.meta_block, 0);
    let offset = header.active_db.block_file_offset(root.block_id())?;
    bytes[usize::try_from(offset).map_err(|e| vortex_err!("{e}"))? + 11] ^= 1;
    let (ledger, pool) = funding(BLOCK + HEADER);
    let f = source(bytes.into(), true, Some(pool.clone()));
    let cache = ProbeCache::for_block_size(&f.scheduler, 0, 2 * BLOCK, BLOCK);
    let scope = f.scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let target = ReadTarget::new(f.object, ByteRead::range(offset, 262_144));
    // A dictionary consumer checked only the physical extent.
    f.block_on(
        cache.read_pinned(&mut io, &[target], PinnedKind::DictValues, |_, b| {
            assert_eq!(b.len(), BLOCK);
            Ok(())
        }),
    )?;
    assert!(cached(&f, &cache).is_err());
    assert_eq!(cache.stats().hits, 1);
    assert_eq!(f.driver.object_gets(f.object), 2);
    // The corrupt cached block must be evicted on decode failure.
    assert!(cache.stats().pinned_bytes <= HEADER);
    cache.clear();
    balance(&pool, &ledger, 0);
    Ok(())
}

#[test]
fn host_budget_without_accountant_keeps_duckdb_file_reusable_and_detaches_bytes() -> VortexResult<()>
{
    let bytes = image()?;
    let pool = SegmentBudget::new(16 << 20);
    assert!(pool.allows_file_retention());
    assert!(pool.reserves_host_io());
    let f = source(bytes, true, Some(pool.clone()));
    let root = f.open("t")?;
    // Without a host accountant, `allows_file_retention()` is true: the opened
    // file stays reusable and detaches retained bytes so the budget grant drops.
    assert!(root.is_reusable_metadata());
    assert_eq!(pool.total_bytes(), 0);
    drop((root, f));
    assert_eq!(pool.total_bytes(), 0);
    Ok(())
}

#[test]
fn resolve_columns_verifies_and_advances_in_one_compute_turn_without_leaking_on_cancel()
-> VortexResult<()> {
    let bytes = image()?;
    let f = source(bytes.clone(), true, None);
    let db = DuckDbDatabase::from_bytes(f.object, &bytes)?;
    let table = Arc::new(
        db.catalog()
            .table("t")
            .ok_or_else(|| vortex_err!("missing t"))?
            .clone(),
    );
    let base = Arc::new(MetadataBlockStore::with_header(db.catalog().header.clone()));

    // Verify cancellation before acceptance never mutates `segment_cache` or `base`.
    let scope = f.scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let mut cx = Context::from_waker(Waker::noop());
    let mut fut = Box::pin(table.resolve_columns(&base, f.object, 0, Arc::from([0]), &mut io));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    // Complete I/O, then drop future before polling it to completion.
    assert!(f.driver.drive_sync(&f.scheduler, 1)? >= 1);
    drop(fut);
    assert!(base.is_empty());
    assert!(!table.has_cached_column_segments(0, 0));

    // A normal completion resolves and publishes both blocks and column segments.
    let scope2 = f.scheduler.scope();
    let mut session2 = scope2.session();
    let mut io2 = IoContext::new(&scope2, &mut session2);
    f.block_on(table.resolve_columns(&base, f.object, 0, Arc::from([0]), &mut io2))?;
    assert!(table.has_cached_column_segments(0, 0));
    assert!(!base.is_empty());
    Ok(())
}
