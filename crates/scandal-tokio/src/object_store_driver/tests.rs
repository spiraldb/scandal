//! Ready file payloads must not outlive the acknowledgement when the
//! caller drops its task. The stream and file adapters share range checks.
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use futures::{FutureExt, stream};
use object_store::memory::InMemory;
use object_store::{GetResultPayload, ObjectStoreExt};
use scandal::io::{
    ByteRead, DispatchPriority, MemoryPlacement, ObjectId, ObjectIdentity, PhysicalRead,
    PhysicalReadId,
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
