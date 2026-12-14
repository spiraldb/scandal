//! Ready file payloads must not outlive the acknowledgement when the
//! caller drops its task. The stream and file adapters share range checks.
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use futures::{FutureExt, stream};
use object_store::memory::InMemory;
use object_store::{GetResultPayload, ObjectStoreExt};
use scandal::budget::SegmentBudget;
use scandal::host::HostIoDriver;
use scandal::io::{
    ByteRead, DispatchPriority, FetchPriority, IoLimits, IoScheduler, MemoryPlacement, ObjectId,
    ObjectIdentity, ObjectRevision, ObjectSpec, PhysicalRead, PhysicalReadId, PhysicalReadResult,
    ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use tokio::time::Instant;
use vortex_buffer::Alignment;

use super::{ObjectStoreDriver, object_revision};

#[tokio::test(flavor = "current_thread")]
async fn an_open_file_completes_in_the_acknowledging_poll() -> Result<(), Box<dyn std::error::Error>>
{
    let store = Arc::new(InMemory::new());
    let driver = ObjectStoreDriver::new(store, None);
    let path = "extent".into();
    let content = include_bytes!("../../Cargo.toml");
    driver
        .store
        .put(&path, Bytes::from_static(content).into())
        .await?;
    let file_path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let object = ObjectId(1);
    for read in [
        ByteRead::range_aligned(1, 7, Alignment::new(64)),
        ByteRead::suffix(8),
    ] {
        let request = PhysicalRead {
            id: PhysicalReadId::pack(object, 1),
            object,
            identity: ObjectIdentity::named("extent"),
            read,
            priority: DispatchPriority::Demand,
            placement: MemoryPlacement::Host,
        };
        let mut get = driver.store.get(&path).await?;
        let range = read
            .response_range(Some(get.meta.size))
            .ok_or("missing extent")?;
        get.range = range.clone();
        get.payload = GetResultPayload::File(File::open(&file_path)?, file_path.clone());
        let (result, _) = driver
            .receive(&request, None, Instant::now(), get)
            .now_or_never()
            .ok_or("file transfer escaped its poll")??;
        assert_eq!(result.object_len_bytes, Some(content.len() as u64));
        assert_eq!(
            result.bytes.as_host().as_slice(),
            &content[usize::try_from(range.start)?..usize::try_from(range.end)?]
        );
        assert!(result.bytes.is_aligned_to(read.alignment()));
        for lengths in [[3, 0, 2], [3, 0, 6], [read.len(), 0, 1]] {
            let mut get = driver.store.get(&path).await?;
            get.range = range.clone();
            get.payload = GetResultPayload::Stream(Box::pin(stream::iter(
                lengths.map(|n| Ok(Bytes::from(vec![1; n]))),
            )));
            assert!(
                driver
                    .receive(&request, None, Instant::now(), get)
                    .await
                    .is_err()
            );
        }
    }
    assert_eq!(driver.total_bytes(), 15);
    Ok(())
}

#[tokio::test]
async fn standalone_gets_apply_only_the_requested_revision()
-> Result<(), Box<dyn std::error::Error>> {
    let driver = ObjectStoreDriver::new(Arc::new(InMemory::new()), None);
    let path = "extent".into();
    driver
        .store
        .put(&path, Bytes::from_static(b"abcd").into())
        .await?;
    let meta = driver.store.head(&path).await?;
    let tag = meta.e_tag.as_deref().ok_or("expected ETag")?;
    let object = ObjectId(1);
    for read in [ByteRead::range(2, 2), ByteRead::suffix(2)] {
        let get = |revision| {
            driver.execute_read(PhysicalRead {
                id: PhysicalReadId::pack(object, 1),
                object,
                identity: ObjectIdentity::named("extent").with_revision(revision),
                read,
                priority: DispatchPriority::Demand,
                placement: MemoryPlacement::Host,
            })
        };
        let good = ObjectRevision::validated(Some(tag), None).ok_or("missing revision")?;
        for revision in [good, ObjectRevision::immutable("does-not-exist")] {
            let result = get(revision).await?;
            assert_eq!(result.bytes.as_host().as_slice(), b"cd");
        }
        for revision in [
            ObjectRevision::validated(Some("wrong"), None),
            ObjectRevision::validated(None, Some("ignored")),
            ObjectRevision::validated(Some(tag), Some("ignored")),
        ] {
            let error = get(revision.ok_or("missing validators")?)
                .await
                .err()
                .ok_or("expected revision conflict")?;
            assert!(PhysicalReadResult::conflicts(&error), "{error}");
        }
    }
    // Unverified bytes never crossed the host boundary.
    assert_eq!(driver.total_bytes(), 8);
    Ok(())
}

#[test]
fn suffix_conditions_preserve_selector_and_strong_tag_independently() {
    let tag = r#""tag""#;
    for (input, selector, condition) in [
        (Some(tag), Some("version"), Some(tag)),
        (Some(tag), None, Some(tag)),
        (None, Some("version"), None),
        (Some("*"), Some("version"), None),
        (Some(r#"W/"weak""#), Some("version"), None),
        (Some(r#"W/"weak""#), None, None),
        (Some(""), None, None),
    ] {
        let revision = ObjectRevision::validated(input, selector).unwrap_or_default();
        assert_eq!(
            revision.is_pinned(),
            selector.is_some() || condition.is_some()
        );
        let object = ObjectId(1);
        let request = PhysicalRead {
            id: PhysicalReadId::pack(object, 1),
            object,
            identity: ObjectIdentity::named("file").with_revision(revision),
            read: ByteRead::suffix(32),
            priority: DispatchPriority::Demand,
            placement: MemoryPlacement::Host,
        };
        let opts = ObjectStoreDriver::get_options(&request);
        assert_eq!(opts.if_match.as_deref(), condition);
        assert_eq!(opts.version.as_deref(), selector);
        if let Some(v) = request.identity.revision.validators() {
            assert!(v.matches(condition, selector));
            if condition.is_some() {
                assert!(!v.matches(Some("changed"), selector));
            }
            if selector.is_some() {
                assert!(!v.matches(condition, None));
            }
        }
    }
}

#[tokio::test]
async fn issued_suffix_discovers_a_pin_that_rejects_replaced_payload()
-> Result<(), Box<dyn std::error::Error>> {
    let budget = SegmentBudget::new(64);
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = io.scope();
    let driver = ObjectStoreDriver::new(Arc::new(InMemory::new()), None);
    let path = object_store::path::Path::from("object");
    let original = driver.store.put(&path, "1234tail".into()).await?;
    let mut spec = ObjectSpec::object_storage("store://object", None);
    spec.identity = ObjectIdentity::unique("store://object");
    let probe = io.register(spec.clone());
    driver.register_path(probe, path.clone());
    let submit = |id, read| {
        let mut builder = ReadBatchBuilder::default();
        builder.add_fetch(ReadTarget::new(id, read));
        scope.submit_batch(&mut scope.session(), builder, FetchPriority::Normal)
    };
    let tail = submit(probe, ByteRead::suffix(4));
    let (read, ack) = io.issue_reads(None, 1).next().ok_or("missing suffix")?;
    assert_eq!(read.read, ByteRead::suffix(4));
    let (result, meta) = driver
        .execute_read_with_metadata(read, Some(ack.scheduler()))
        .await?;
    ack.complete(Ok(result));
    let ReadBatchStep::Ready(Ok(buffers)) = tail.poll() else {
        return Err("suffix was not delivered".into());
    };
    assert_eq!(buffers[0].as_host().as_slice(), b"tail");
    assert_eq!(meta.size, 8);
    assert_eq!(io.object_len(probe), Some(meta.size));
    assert_eq!(meta.e_tag, original.e_tag);
    assert_eq!(driver.total_gets(), 1);
    assert_eq!(driver.total_bytes(), 4);

    let mut pinned = spec.clone();
    pinned.identity.revision = object_revision(&meta);
    pinned.object_len_bytes = Some(meta.size);
    let id = io.register(pinned);
    assert_ne!(id, probe);
    assert_eq!(
        io.registration(probe).ok_or("lost probe")?.identity,
        spec.identity
    );
    driver.register_path_with_size(id, path.clone(), Some(meta.size));

    // Retire the discovery route while its caller still owns the footer.
    assert!(driver.unregister(probe));
    assert!(io.unregister(probe));
    assert_eq!(budget.total_bytes(), 4);
    drop(buffers);
    assert_eq!(budget.total_bytes(), 0);

    // A same-length overwrite cannot pair new data with the old footer.
    driver.store.put(&path, "5678tail".into()).await?;
    let payload = submit(id, ByteRead::range(0, 4));
    let (read, ack) = io.issue_reads(None, 1).next().ok_or("missing payload")?;
    assert_eq!(read.identity.scope, spec.identity.scope);
    let err = driver
        .execute_read(read)
        .await
        .err()
        .ok_or("stale payload accepted")?;
    assert!(PhysicalReadResult::conflicts(&err));
    ack.complete(Err(err));
    assert!(matches!(payload.poll(), ReadBatchStep::Ready(Err(_))));
    assert_eq!(io.in_flight_reads(), 0);
    assert_eq!(io.in_flight_bytes(), 0);
    assert_eq!(budget.total_bytes(), 0);
    Ok(())
}
