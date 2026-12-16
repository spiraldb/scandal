//! Compare pointer traversal and registered blocks on the same object-store profile.
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use scandal::SegmentBudget;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{
    ByteRead, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalReadResult,
};
use scandal::plan::{IoContext, LazyNode, Plan, bound};
use vortex_error::{VortexResult, vortex_err};

use super::demand::wide_image;
use super::fixture::{Fixture, build_request, col};
use crate::header::{DuckDbChecksum, FILE_HEADER_SIZE};
use crate::{DuckDbDatabase, DuckDbFile, DuckDbFileHeader, DuckDbOpenOptions, MetaBlockPointer};

fn remote(bytes: Bytes, high_latency: bool, paid: bool, delay: Duration) -> Fixture {
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits::object_storage(),
        paid.then(|| SegmentBudget::new(16 << 20)),
    ));
    let spec = ObjectSpec::object_storage("remote", Some(bytes.len() as u64))
        .with_rtt_ns(if high_latency { 30_000_000 } else { 100_000 });
    let object = scheduler.register(spec);
    let driver = MemoryObjectDriver::new();
    driver.insert(object, bytes);
    Fixture {
        scheduler,
        object,
        driver,
        delay,
        waves: Default::default(),
    }
}

#[test]
fn directory_batches_do_not_force_column_parsing() -> VortexResult<()> {
    compare(Duration::ZERO)
}

#[test]
#[ignore = "30 ms per nonempty dispatch wave"]
fn paired_wide_scan_delayed() -> VortexResult<()> {
    compare(Duration::from_millis(30))
}

fn compare(delay: Duration) -> VortexResult<()> {
    let bytes = wide_image("")?;
    let mut baseline = None;
    let mut unused = None;
    for (serial, paid) in [(true, false), (false, false), (false, true)] {
        let f = remote(bytes.clone(), true, paid, delay);
        let spec = f
            .scheduler
            .object_spec(f.object)
            .ok_or_else(|| vortex_err!("missing object"))?;
        let scope = f.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let start = Instant::now();
        let file = if serial {
            // A single-table database makes directory scope identical.
            let db = f.block_on(DuckDbDatabase::open_with_options(
                f.object,
                DuckDbOpenOptions::lazy_row_groups(),
                &mut io,
            ))?;
            let (table, store) = db.into_table()?;
            unused = table
                .row_groups
                .iter()
                .flat_map(|rg| &rg.column_pointers)
                .map(MetaBlockPointer::block_id)
                .find(|&id| !store.contains(id));
            DuckDbFile::new(spec, table, store)
        } else {
            f.block_on(DuckDbFile::open(&spec, "t", &mut io))?
        };
        let open = f.driver.object_bytes(f.object);
        assert!(open < bytes.len() as u64);
        let table = Arc::clone(file.table());
        let request = build_request(
            file.dtype(),
            Some(bound::lt(col(file.dtype(), "id"), bound::lit(5_i64))),
        )?;
        let rows = f.scan(Arc::new(Plan::Lazy(Arc::new(file))), request)?;
        let elapsed = start.elapsed();
        let waves = f.waves.get();
        let gets = f.driver.object_gets(f.object);
        println!(
            "serial={serial}, metered={paid}, delay={delay:?}, open={open}, total={}, GETs={gets}, waves={waves}, elapsed={elapsed:?}",
            f.driver.object_bytes(f.object)
        );
        assert_eq!(rows.len(), 5);
        for rg in 0..table.row_groups.len() {
            assert!(!table.has_cached_column_segments(rg, 98));
            assert_eq!(table.has_cached_column_segments(rg, 1), rg == 0);
        }
        if let Some((expected, serial, serial_open)) = &baseline {
            assert_eq!(&rows, expected);
            if paid {
                assert_eq!(open, *serial_open);
            } else {
                assert!(waves < *serial);
                assert!(open > *serial_open);
            }
        } else {
            baseline = Some((rows, waves, open));
        }
    }
    if delay.is_zero() {
        // Damage a block listed only by the registry. The named table can still
        // open by following verified pointers. A damaged catalog must fail.
        let header = DuckDbFileHeader::parse_prefix(&bytes)?;
        let db = &header.active_db;
        let optional = unused.ok_or_else(|| vortex_err!("no optional metadata block"))?;
        let root = MetaBlockPointer::new(db.meta_block, 0).block_id();
        assert_ne!(optional, root);
        let local = remote(bytes.clone(), false, false, delay);
        let _ = local.open("t")?;
        assert_eq!(
            local.driver.object_bytes(local.object),
            baseline
                .as_ref()
                .ok_or_else(|| vortex_err!("no baseline"))?
                .2
        );
        // Separate the optional free list from the required catalog. The
        // catalog must complete even if the free list never does.
        // DuckDB can pack the catalog and free list together. Move the
        // free-list pointer to an unused block and withhold its response.
        let mut separate = bytes.to_vec();
        let start = (usize::from(header.active_slot) + 1) * FILE_HEADER_SIZE;
        let page = &mut separate[start..start + FILE_HEADER_SIZE];
        page[24..32].copy_from_slice(&optional.to_le_bytes());
        let checksum = DuckDbChecksum::compute(&page[8..]);
        page[..8].copy_from_slice(&checksum.to_le_bytes());
        let separate = Bytes::from(separate);
        for failure in ["extent", "revision", "stalled", "one-slot"] {
            let f = remote(bytes.clone(), true, false, delay);
            let spec = ObjectSpec::new(
                ObjectIdentity::named("separate"),
                if failure == "one-slot" { 1 } else { 64 },
                None,
                Some(separate.len() as u64),
            )
            .with_rtt_ns(30_000_000);
            let object = f.scheduler.register(spec.clone());
            f.driver.insert(object, separate.clone());
            let scope = f.scheduler.scope();
            let mut session = scope.session();
            let mut io = IoContext::new(&scope, &mut session);
            let mut pending = std::pin::pin!(DuckDbFile::open(&spec, "t", &mut io));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(pending.as_mut().poll(&mut cx).is_pending());
            assert!(f.driver.drive_sync(&f.scheduler, 64)? > 0);
            assert!(pending.as_mut().poll(&mut cx).is_pending());
            let mut seed = None;
            let mut required = None;
            for (read, ack) in f.scheduler.issue_reads(None, 4) {
                if matches!(read.read, ByteRead::Range{byte_offset,..} if byte_offset == db.block_file_offset(root)?)
                {
                    required = Some((read, ack));
                } else {
                    seed = Some(ack);
                }
            }
            let (read, ack) = required.ok_or_else(|| vortex_err!("missing root"))?;
            if failure == "one-slot" {
                assert!(seed.is_none());
                assert_eq!(f.scheduler.resource_snapshot().queued_logical_reads, 0);
                ack.complete(
                    f.driver
                        .execute_read_sync(&read)
                        .ok_or_else(|| vortex_err!("no root"))?,
                );
                assert_eq!(f.block_on(pending)?.table().row_groups.len(), 3);
                continue;
            }
            let seed = seed.ok_or_else(|| vortex_err!("missing independent seed"))?;
            if failure == "extent" {
                let mut reply = f
                    .driver
                    .execute_read_sync(&read)
                    .ok_or_else(|| vortex_err!("no catalog response"))?
                    .map_err(|e| vortex_err!("{e}"))?;
                reply.object_len_bytes = Some(bytes.len() as u64 + 1);
                ack.complete(Ok(reply));
                let result = f.block_on(pending);
                assert!(result.as_ref().is_err_and(PhysicalReadResult::conflicts));
            } else if failure == "revision" {
                let err = Arc::new(PhysicalReadResult::object_conflict("revision changed"));
                ack.complete(Err(Arc::clone(&err)));
                let result = f.block_on(pending);
                assert!(result.as_ref().is_err_and(PhysicalReadResult::conflicts));
            } else {
                ack.complete(
                    f.driver
                        .execute_read_sync(&read)
                        .ok_or_else(|| vortex_err!("missing root response"))?,
                );
                assert_eq!(f.block_on(pending)?.table().row_groups.len(), 3);
            }
            seed.complete(Err(Arc::new(vortex_err!("late seed"))));
            assert!(!f.scheduler.has_pending_io());
        }
        for block in [optional, root] {
            let mut damaged = bytes.to_vec();
            let offset =
                usize::try_from(db.block_file_offset(block)?).map_err(|e| vortex_err!("{e}"))?;
            damaged[offset] ^= 1;
            let f = remote(damaged.into(), true, false, delay);
            assert_eq!(f.open("t").is_ok(), block == optional);
            let scope = f.scheduler.scope();
            let mut session = scope.session();
            let mut io = IoContext::new(&scope, &mut session);
            let whole =
                DuckDbOpenOptions::lazy_row_groups().with_small_file_single_get_limit(u64::MAX);
            let opened = f.block_on(DuckDbDatabase::open_catalog(
                f.object,
                whole,
                Some("t".into()),
                &mut io,
            ));
            assert_eq!(opened.is_ok(), block == optional);
        }
    }
    Ok(())
}

#[test]
fn large_registry_leaves_unrelated_tables_unread() -> VortexResult<()> {
    let bytes = wide_image(
        "CREATE TABLE wide.other AS SELECT * FROM wide.t;
        CREATE TABLE wide.tiny AS SELECT 7 AS id;",
    )?;
    let f = remote(bytes.clone(), true, false, Duration::ZERO);
    let root = f.open("tiny")?;
    assert_eq!(root.row_domain().estimated_rows(), 1);
    let open = f.driver.object_bytes(f.object);
    let db = DuckDbDatabase::from_bytes(f.object, &bytes)?;
    let block = db.catalog().header.active_db.block_alloc_size;
    let scope = f.scheduler.scope();
    let mut session = scope.session();
    let io = IoContext::new(&scope, &mut session);
    assert!(!io.admit_directory_batch(db.metadata_store().len(), block));
    let serial = remote(bytes, false, false, Duration::ZERO);
    let _ = serial.open("tiny")?;
    // One optional free-list seed can accompany the first required block.
    assert!(open <= serial.driver.object_bytes(serial.object) + block);
    Ok(())
}

#[test]
fn tail_failure_and_late_completion_do_not_own_catalog_progress() -> VortexResult<()> {
    let bytes = super::discovery::image()?;
    let options = DuckDbOpenOptions::s3().with_small_file_single_get_limit(0);
    for cancel in [true, false] {
        let f = super::discovery::source(bytes.clone(), true, None);
        let scope = f.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let opening = DuckDbDatabase::open_with_options(f.object, options, &mut io);
        let mut tail = None;
        for (read, ack) in f.scheduler.issue_reads(None, 4) {
            if matches!(read.read, ByteRead::Range { byte_offset: 0, .. }) {
                ack.complete(
                    f.driver
                        .execute_read_sync(&read)
                        .ok_or_else(|| vortex_err!("missing header response"))?,
                );
            } else {
                assert!(tail.replace(ack).is_none());
            }
        }
        let ack = tail.ok_or_else(|| vortex_err!("missing tail"))?;
        if cancel {
            drop(opening);
            let resources = f.scheduler.resource_snapshot();
            assert_eq!(resources.queued_logical_reads, 0);
            assert_eq!(resources.in_flight_reads, 1);
            assert_eq!(resources.in_flight_bytes, 262144);
            ack.complete(Err(Arc::new(vortex_err!("late completion"))));
        } else {
            ack.complete(Err(Arc::new(vortex_err!("speculative transfer failed"))));
            let database = f.block_on(opening)?;
            assert_eq!(
                database.table_plan("t")?.row_domain().estimated_rows(),
                300000
            );
        }
        assert!(!f.scheduler.has_pending_io());
        assert_eq!(f.scheduler.resource_snapshot().in_flight_bytes, 0);
    }
    Ok(())
}
