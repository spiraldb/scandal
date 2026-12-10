use futures::FutureExt;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::VortexResult;
use vortex_io::runtime::BlockingRuntime;
use vortex_io::runtime::current::CurrentThreadRuntime;
use vortex_io::std_file::FileReadAt;

use super::*;
use crate::io::{IoLimits, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget};

struct CountingReadAt {
    payload: ByteBuffer,
    read_at_calls: AtomicUsize,
    read_ranges_calls: AtomicUsize,
    truncate_after: Option<usize>,
}

impl VortexReadAt for CountingReadAt {
    fn concurrency(&self) -> usize {
        16
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let len = self.payload.len() as u64;
        async move { Ok(len) }.boxed()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        self.read_at_calls.fetch_add(1, Ordering::Relaxed);
        self.payload.read_at(offset, length, alignment)
    }

    fn read_ranges(&self, requests: Arc<[ReadAtRequest]>) -> ReadAtStream {
        self.read_ranges_calls.fetch_add(1, Ordering::Relaxed);
        let payload = self.payload.clone();
        let limit = self.truncate_after.unwrap_or(requests.len());
        let items: Vec<_> = requests
            .iter()
            .copied()
            .take(limit)
            .map(|req| {
                let s = usize::try_from(req.offset).unwrap_or(0);
                let e = s + req.length;
                let buf =
                    BufferHandle::new_host(payload.slice_unaligned(s..e).aligned(req.alignment));
                (req, Ok(buf))
            })
            .collect();
        stream::iter(items).boxed()
    }
}

/// Asserts both the live shard profile and the `registration()` view (which feeds the worker's
/// `last_object_rtt_ns` and so the 1-RTT fusion gate).
fn assert_profile(scheduler: &IoScheduler, id: ObjectId, expected: ObjectLatencyProfile) {
    assert_eq!(scheduler.latency_profile(id), Some(expected));
    let spec = scheduler.registration(id);
    assert_eq!(spec.map(|s| s.latency_profile()), Some(expected));
}

#[test]
fn register_on_profiles_local_file_reader_as_nvme_not_object_store() {
    let runtime = CurrentThreadRuntime::new();
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let reader = FileReadAt::open(path, runtime.handle()).expect("open local file");
    // Upstream's local-file coalesce window is 1 MiB, the same distance as object storage.
    assert_eq!(
        reader.coalesce_config().map(|c| c.distance),
        Some(vortex_io::CoalesceConfig::object_storage().distance)
    );

    let scheduler = IoScheduler::new(IoLimits::default(), None);
    let id = VortexReadAtDriver::new().register_on(&scheduler, path, Arc::new(reader), None);

    assert_profile(&scheduler, id, ObjectLatencyProfile::nvme());
    let coalesce = scheduler.registration(id).and_then(|s| s.coalesce);
    assert_eq!(
        coalesce.map(|c| c.distance),
        Some(crate::io::CoalesceConfig::nvme().distance)
    );
}

/// Reader that reports a fixed upstream coalesce preset and is never read.
struct PresetReadAt(Option<vortex_io::CoalesceConfig>);

impl VortexReadAt for PresetReadAt {
    fn coalesce_config(&self) -> Option<vortex_io::CoalesceConfig> {
        self.0
    }

    fn concurrency(&self) -> usize {
        1
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        async { Ok(0) }.boxed()
    }

    fn read_at(
        &self,
        _offset: u64,
        _length: usize,
        _alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        unreachable!("PresetReadAt is only registered, never read")
    }
}

#[test]
fn register_on_keeps_object_storage_and_in_memory_profiles() {
    let cases = [
        (
            Some(vortex_io::CoalesceConfig::object_storage()),
            ObjectLatencyProfile::object_store(),
        ),
        (None, ObjectLatencyProfile::in_memory()),
    ];
    let scheduler = IoScheduler::new(IoLimits::default(), None);
    let driver = VortexReadAtDriver::new();
    for (i, (preset, expected)) in cases.into_iter().enumerate() {
        let name = format!("preset-{i}");
        let id = driver.register_on(&scheduler, &name, Arc::new(PresetReadAt(preset)), None);
        assert_profile(&scheduler, id, expected);
    }
}

#[test]
fn register_with_profile_overrides_the_reader_preset() {
    let scheduler = IoScheduler::new(IoLimits::default(), None);
    let reader = Arc::new(PresetReadAt(Some(
        vortex_io::CoalesceConfig::object_storage(),
    )));
    let id = VortexReadAtDriver::new().register_with_profile(
        &scheduler,
        "local-object-store-file",
        reader,
        None,
        ObjectLatencyProfile::nvme(),
    );
    assert_profile(&scheduler, id, ObjectLatencyProfile::nvme());
}

#[tokio::test]
async fn execute_batch_groups_same_object_ranges_into_one_read_ranges_call() {
    let bytes: Vec<u8> = (0u8..=255).collect();
    let reader = Arc::new(CountingReadAt {
        payload: ByteBuffer::copy_from(&bytes),
        read_at_calls: AtomicUsize::new(0),
        read_ranges_calls: AtomicUsize::new(0),
        truncate_after: None,
    });

    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let driver = Arc::new(VortexReadAtDriver::new());
    let obj = driver.register_on(
        &scheduler,
        "counted.vortex",
        Arc::clone(&reader) as Arc<dyn VortexReadAt>,
        Some(bytes.len() as u64),
    );

    let scope = scheduler.scope();
    let mut session = scheduler.session(&scope);
    let mut builder = ReadBatchBuilder::with_capacity(4);
    let s0 = builder.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 16)));
    let s1 = builder.add_fetch(ReadTarget::new(obj, ByteRead::range(64, 24)));
    let s2 = builder.add_fetch(ReadTarget::new(obj, ByteRead::range(128, 32)));
    let s3 = builder.add_fetch(ReadTarget::new(obj, ByteRead::suffix(20)));
    let batch = builder.submit_into(&mut session, Priority::Demand);
    scheduler.flush(&mut session, Some(&scope));

    let mut reads = Vec::new();
    assert_eq!(scheduler.take_reads(32, &mut reads), 4);

    let completions: Vec<_> = Arc::clone(&driver).execute_batch(reads).collect().await;
    assert_eq!(completions.len(), 4);
    assert_eq!(reader.read_ranges_calls.load(Ordering::Relaxed), 1);
    assert_eq!(reader.read_at_calls.load(Ordering::Relaxed), 0);

    for (id, res) in completions {
        scheduler.complete(id, res);
    }
    let ReadBatchStep::Ready(Ok(bufs)) = batch.poll() else {
        unreachable!("expected ReadBatch to be Ready(Ok(..))");
    };
    assert_eq!(bufs[s0.0 as usize].as_host().as_ref(), &bytes[0..16]);
    assert_eq!(bufs[s1.0 as usize].as_host().as_ref(), &bytes[64..88]);
    assert_eq!(bufs[s2.0 as usize].as_host().as_ref(), &bytes[128..160]);
    assert_eq!(bufs[s3.0 as usize].as_host().as_ref(), &bytes[236..256]);
}

#[tokio::test]
async fn execute_batch_completes_leftovers_with_error_if_read_ranges_terminates_early() {
    let bytes: Vec<u8> = (0u8..=255).collect();
    let reader = Arc::new(CountingReadAt {
        payload: ByteBuffer::copy_from(&bytes),
        read_at_calls: AtomicUsize::new(0),
        read_ranges_calls: AtomicUsize::new(0),
        truncate_after: Some(1),
    });

    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let driver = Arc::new(VortexReadAtDriver::new());
    let obj = driver.register_on(
        &scheduler,
        "truncated.vortex",
        Arc::clone(&reader) as Arc<dyn VortexReadAt>,
        Some(bytes.len() as u64),
    );

    let scope = scheduler.scope();
    let mut session = scheduler.session(&scope);
    let mut builder = ReadBatchBuilder::with_capacity(3);
    builder.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 16)));
    builder.add_fetch(ReadTarget::new(obj, ByteRead::range(64, 16)));
    builder.add_fetch(ReadTarget::new(obj, ByteRead::range(128, 16)));
    let batch = builder.submit_into(&mut session, Priority::Demand);
    scheduler.flush(&mut session, Some(&scope));

    let mut reads = Vec::new();
    assert_eq!(scheduler.take_reads(32, &mut reads), 3);

    let completions: Vec<_> = Arc::clone(&driver).execute_batch(reads).collect().await;
    assert_eq!(completions.len(), 3);
    assert_eq!(completions.iter().filter(|(_, r)| r.is_ok()).count(), 1);
    assert_eq!(completions.iter().filter(|(_, r)| r.is_err()).count(), 2);

    for (id, res) in completions {
        scheduler.complete(id, res);
    }
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
}
