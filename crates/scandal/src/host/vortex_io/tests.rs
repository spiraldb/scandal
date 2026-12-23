use futures::FutureExt;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::VortexResult;
use vortex_io::runtime::BlockingRuntime;
use vortex_io::runtime::current::CurrentThreadRuntime;
use vortex_io::std_file::FileReadAt;

use super::*;
use crate::io::IoLimits;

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
        coalesce.map(|c| c.max_gap_bytes),
        Some(crate::io::CoalesceConfig::nvme().max_gap_bytes)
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
