//! Compare pointer traversal and registered blocks on the same object-store profile.
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use scandal::SegmentBudget;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
use scandal::plan::{IoCx, LazyNode, Plan, bound};
use vortex_error::{VortexResult, vortex_err};

use super::demand::wide_image;
use super::fixture::{Fixture, build_request, col};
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
        let mut io = IoCx::new(&scope, &mut session);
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
        // Fail one physical submission in the optional directory batch.
        let f = remote(bytes.clone(), true, false, delay);
        let scope = f.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoCx::new(&scope, &mut session);
        let spec = f
            .scheduler
            .object_spec(f.object)
            .ok_or_else(|| vortex_err!("missing object"))?;
        let mut pending = std::pin::pin!(DuckDbFile::open(&spec, "t", &mut io));
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..2 {
            assert!(pending.as_mut().poll(&mut cx).is_pending());
            assert!(f.driver.drive_sync(&f.scheduler, 64) > 0);
        }
        assert!(pending.as_mut().poll(&mut cx).is_pending());
        let (_, ack) = f
            .scheduler
            .issue_reads(None, 1)
            .next()
            .ok_or_else(|| vortex_err!("missing speculative batch"))?;
        ack.complete(Err(Arc::new(vortex_err!("optional read failed"))));
        assert_eq!(f.block_on(pending)?.table().row_groups.len(), 3);
        for block in [optional, root] {
            let mut damaged = bytes.to_vec();
            let offset =
                usize::try_from(db.block_file_offset(block)?).map_err(|e| vortex_err!("{e}"))?;
            damaged[offset] ^= 1;
            let f = remote(damaged.into(), true, false, delay);
            assert_eq!(f.open("t").is_ok(), block == optional);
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
    let io = IoCx::new(&scope, &mut session);
    assert!(!io.admit_directory_batch(db.metadata_store().len(), block));
    let serial = remote(bytes, false, false, Duration::ZERO);
    let _ = serial.open("tiny")?;
    // One optional free-list seed can accompany the first required block.
    assert!(open <= serial.driver.object_bytes(serial.object) + block);
    Ok(())
}
