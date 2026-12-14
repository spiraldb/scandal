//! Ready file payloads must not outlive the acknowledgement when the
//! caller drops its task. The stream and file adapters share range checks.
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use futures::{FutureExt, stream};
use object_store::memory::InMemory;
use object_store::{GetResultPayload, ObjectStoreExt};
use scandal::host::HostIoDriver;
use scandal::io::{
    ByteRead, DispatchPriority, MemoryPlacement, ObjectId, ObjectIdentity, ObjectRevision,
    PhysicalRead, PhysicalReadId, PhysicalReadResult,
};
use tokio::time::Instant;
use vortex_buffer::Alignment;

use super::ObjectStoreDriver;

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
        let result = driver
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
