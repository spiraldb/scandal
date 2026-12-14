//! End-to-end verification of Vortex v3 Alignment Slice 5:
//! 1. First-class `MemoryPlacement::{Host, Device(DeviceId)}` propagation from `LeafNode::reads`
//!    through `ScanWorker` -> `ReadBatch` -> `IoScheduler` -> `HostIoDriver` -> `ReadBuffers` ->
//!    `LeafNode::decode` with **zero** host memory bounces (`host_copy_count == 0`).
//! 2. Strict placement-isolated coalescing (`Host` + `Device(0)` never coalesce; adjacent
//!    `Device(0)` + `Device(0)` coalesce with zero-copy `DeviceBuffer::slice`; `Device(1)` stays separate).
//! 3. Split Host RAM vs per-Device GPU VRAM `SegmentBudget` ceilings (`Reserve-Before-Dispatch`,
//!    75% prefetch watermark, Pioneer overshoot, and zero-leak scope release).
//! 4. Uniform one-`ObjectId`-per-key KV / block store scan (`coalesce: None`, `range: 0..len`).
//! 5. Optional `#[cfg(feature = "vortex-io")]` `VortexReadAtDriver` & `SegmentSourceDriver` E2E
//!    preserving `BufferHandle::Device` zero-copy across `Range`, `Suffix`, and `SegmentId` fetches.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::many_single_char_names,
    clippy::new_ret_no_self,
    clippy::panic,
    clippy::redundant_clone,
    clippy::tests_outside_test_module,
    clippy::type_complexity,
    clippy::unnecessary_fallible_conversions,
    clippy::unwrap_used,
    clippy::use_debug
)]

use std::any::Any;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::buffer::{BufferHandle, DeviceBuffer};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{Alignment, Buffer, ByteBuffer};
use vortex_error::{SharedVortexResult, VortexResult, vortex_bail, vortex_err};

use scandal::budget::{HostMemoryAccountant, SegmentBudget};
#[cfg(feature = "vortex-io")]
use scandal::compile::ScanProgram;
use scandal::host::HostIoDriver;
use scandal::io::{
    ByteRead, CoalesceConfig, DeviceId, DispatchPriority, FetchPriority, IoIntent, IoLimits,
    IoRequest, IoResponse, IoScheduler, MemoryPlacement, ObjectId, ObjectIdentity, ObjectSpec,
    PhysicalRead, PhysicalReadResult, ReadBatchBuilder, ReadBatchStep, ReadHint, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    ColMask, DecodeCx, FieldId, FieldSource, IoCx, LeafNode, Plan, ReadBuffers, RowSet,
};

// ============================================================================
// Mock GPU `DeviceBuffer` tracking host-bounce count (`copy_to_host*`)
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    Measure,
    Slice,
    Align,
    Upgrade,
}

#[derive(Clone, Debug)]
struct MockDeviceBuffer {
    fault: Option<Fault>,
    device: DeviceId,
    backing: Arc<[u8]>,
    offset: usize,
    len: usize,
    align: Alignment,
    host_copy_count: Arc<AtomicUsize>,
}

impl MockDeviceBuffer {
    fn new(
        device: DeviceId,
        bytes: Vec<u8>,
        align: Alignment,
        host_copy_count: Arc<AtomicUsize>,
    ) -> Arc<Self> {
        let len = bytes.len();
        Arc::new(Self {
            fault: None,
            device,
            backing: Arc::from(bytes),
            offset: 0,
            len,
            align,
            host_copy_count,
        })
    }

    fn device_bytes(&self) -> &[u8] {
        &self.backing[self.offset..self.offset + self.len]
    }
}

impl PartialEq for MockDeviceBuffer {
    fn eq(&self, other: &Self) -> bool {
        self.device == other.device && self.device_bytes() == other.device_bytes()
    }
}

impl Eq for MockDeviceBuffer {}

impl Hash for MockDeviceBuffer {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.device.hash(state);
        self.device_bytes().hash(state);
    }
}

impl DeviceBuffer for MockDeviceBuffer {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn len(&self) -> usize {
        assert!(
            self.fault != Some(Fault::Measure),
            "injected device measurement failure"
        );
        self.len
    }

    fn alignment(&self) -> Alignment {
        assert_ne!(self.fault, Some(Fault::Align));
        self.align
    }

    fn copy_to_host_sync(&self, alignment: Alignment) -> VortexResult<ByteBuffer> {
        self.host_copy_count.fetch_add(1, Ordering::AcqRel);
        let raw = ByteBuffer::copy_from(self.device_bytes());
        Ok(raw.aligned(alignment))
    }

    fn copy_to_host(
        &self,
        alignment: Alignment,
    ) -> VortexResult<BoxFuture<'static, VortexResult<ByteBuffer>>> {
        let copied = self.copy_to_host_sync(alignment)?;
        Ok(Box::pin(async move { Ok(copied) }))
    }

    fn slice(&self, range: Range<usize>) -> Arc<dyn DeviceBuffer> {
        assert!(self.fault != Some(Fault::Slice) || range.start == 0);
        let sub_offset = self.offset + range.start;
        let sub_len = range.end - range.start;
        let base_align = usize::from(self.align);
        let effective = if range.start == 0 {
            base_align
        } else {
            let low_bit = range.start & range.start.wrapping_neg();
            base_align.min(low_bit).max(1)
        };
        let align = Alignment::try_from(effective).unwrap_or_else(|_| Alignment::of::<u8>());
        Arc::new(Self {
            fault: self.fault,
            device: self.device,
            backing: Arc::clone(&self.backing),
            offset: sub_offset,
            len: sub_len,
            align,
            host_copy_count: Arc::clone(&self.host_copy_count),
        })
    }

    fn aligned(self: Arc<Self>, alignment: Alignment) -> VortexResult<Arc<dyn DeviceBuffer>> {
        assert_ne!(self.fault, Some(Fault::Upgrade));
        if self.align.is_aligned_to(alignment) {
            return Ok(self);
        }
        if alignment > Alignment::new(64) {
            vortex_bail!("simulated device cannot realign beyond 64 bytes");
        }
        // Re-align purely inside simulated device VRAM (zero host copies!).
        Ok(Self::new(
            self.device,
            self.device_bytes().to_vec(),
            alignment,
            Arc::clone(&self.host_copy_count),
        ))
    }
}

// ============================================================================
// Placement-aware Mock `HostIoDriver`
// ============================================================================

#[derive(Debug, Default)]
struct MockDeviceIoDriver {
    objects: Mutex<FxHashMap<ObjectId, Arc<[u8]>>>,
    dispatched: Mutex<Vec<(ObjectId, ByteRead, MemoryPlacement)>>,
    host_copy_count: Arc<AtomicUsize>,
}

impl MockDeviceIoDriver {
    fn new(host_copy_count: Arc<AtomicUsize>) -> Self {
        Self {
            objects: Mutex::new(FxHashMap::default()),
            dispatched: Mutex::new(Vec::new()),
            host_copy_count,
        }
    }

    fn insert(&self, id: ObjectId, payload: Vec<u8>) {
        self.objects.lock().insert(id, Arc::from(payload));
    }

    fn take_dispatched(&self) -> Vec<(ObjectId, ByteRead, MemoryPlacement)> {
        std::mem::take(&mut *self.dispatched.lock())
    }
}

impl HostIoDriver for MockDeviceIoDriver {
    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        let data = self.objects.lock().get(&pr.object).cloned();
        self.dispatched
            .lock()
            .push((pr.object, pr.read, pr.placement));
        let host_copy_count = Arc::clone(&self.host_copy_count);
        Box::pin(async move {
            let Some(blob) = data else {
                return Err(Arc::new(vortex_err!("missing object {:?}", pr.object)));
            };
            let total_len = blob.len() as u64;
            let align = pr.read.alignment();
            let slice_bytes = match pr.read {
                ByteRead::Range {
                    byte_offset: offset,
                    len_bytes: len,
                    ..
                } => {
                    let s = usize::try_from(offset).unwrap_or(0);
                    let e = s.saturating_add(usize::try_from(len).unwrap_or(0));
                    if e > blob.len() {
                        return Err(Arc::new(vortex_err!("EOF {s}..{e} > {}", blob.len())));
                    }
                    blob[s..e].to_vec()
                }
                ByteRead::Suffix { len_bytes: len } => {
                    let n = usize::try_from(len).unwrap_or(0).min(blob.len());
                    blob[blob.len() - n..].to_vec()
                }
            };
            let handle =
                match pr.placement {
                    MemoryPlacement::Host => {
                        let buf = ByteBuffer::from(Bytes::from(slice_bytes)).aligned(align);
                        BufferHandle::new_host(buf)
                    }
                    MemoryPlacement::Device(dev) => BufferHandle::new_device(
                        MockDeviceBuffer::new(dev, slice_bytes, align, host_copy_count),
                    ),
                };
            Ok(PhysicalReadResult::new(handle, Some(total_len)))
        })
    }

    fn drive_sync(&self, _scheduler: &IoScheduler, _max_batch: usize) -> usize {
        0
    }
}

// ============================================================================
// Device-Placed `LeafNode` & Minimal `FieldSource` + `Scan` Runner
// ============================================================================

#[derive(Debug)]
struct PlacedI64Leaf {
    object: ObjectId,
    byte_offset: u64,
    row_count: u64,
    placement: MemoryPlacement,
    alignment: Alignment,
    dtype: DType,
}

impl PlacedI64Leaf {
    fn new(
        object: ObjectId,
        byte_offset: u64,
        row_count: u64,
        placement: MemoryPlacement,
        alignment: Alignment,
    ) -> Arc<Self> {
        Arc::new(Self {
            object,
            byte_offset,
            row_count,
            placement,
            alignment,
            dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
        })
    }

    fn target(&self) -> ReadTarget {
        let byte_len = u32::try_from(self.row_count * 8).unwrap_or(0);
        ReadTarget::new(
            self.object,
            ByteRead::range_aligned(self.byte_offset, byte_len, self.alignment),
        )
    }
}

impl LeafNode for PlacedI64Leaf {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if rows.is_empty() {
            return;
        }
        out.push(
            IoRequest::new(self.target(), IoIntent::Fetch(FetchPriority::Normal))
                .with_placement(self.placement)
                .with_alignment(self.alignment),
        );
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let target = self.target();
        let Some(handle) = bufs.get_placed(&target, self.placement) else {
            vortex_bail!(
                "missing placed buffer for {:?} at {:?}",
                target,
                self.placement
            );
        };
        if !handle.is_aligned_to(self.alignment) {
            vortex_bail!("buffer alignment {:?} < {:?}", handle, self.alignment);
        }

        let raw_bytes: &[u8] = match self.placement {
            MemoryPlacement::Device(expected_dev) => {
                if !handle.is_on_device() {
                    vortex_bail!("expected Device BufferHandle, got Host!");
                }
                let Some(dev_buf) = handle.as_device_opt() else {
                    vortex_bail!("missing DeviceBuffer ref");
                };
                let Some(mock) = dev_buf.as_any().downcast_ref::<MockDeviceBuffer>() else {
                    vortex_bail!("unexpected DeviceBuffer concrete type");
                };
                if mock.device != expected_dev {
                    vortex_bail!(
                        "DeviceId mismatch: got {:?}, expected {:?}",
                        mock.device,
                        expected_dev
                    );
                }
                mock.device_bytes()
            }
            MemoryPlacement::Host => {
                if !handle.is_on_host() {
                    vortex_bail!("expected Host BufferHandle, got Device!");
                }
                let Some(host_buf) = handle.as_host_opt() else {
                    vortex_bail!("missing Host ByteBuffer");
                };
                host_buf.as_ref()
            }
        };

        let mut selected = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
        for r in 0..self.row_count {
            let single = RowSet::from_range(r..r + 1);
            if !rows.intersect(&single).is_empty() {
                let idx = usize::try_from(r * 8).unwrap_or(0);
                let mut arr = [0u8; 8];
                arr.copy_from_slice(&raw_bytes[idx..idx + 8]);
                selected.push(i64::from_le_bytes(arr));
            }
        }
        Ok(PrimitiveArray::new(Buffer::from(selected), Validity::NonNullable).into_array())
    }
}

#[derive(Debug)]
struct SingleColTable {
    dtype: DType,
    col: Arc<Plan>,
}

impl SingleColTable {
    fn new(name: &'static str, col: Arc<Plan>) -> Arc<Self> {
        let dtype = DType::Struct(
            vortex_array::dtype::StructFields::new(
                [name].into_iter().collect(),
                vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        Arc::new(Self { dtype, col })
    }
}

impl FieldSource for SingleColTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(
        &self,
        masks: &[scandal::plan::FieldMask],
    ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let indices = scandal::plan::FieldMaskOps::resolve_struct_indices(&self.dtype, masks);
        if indices.contains(&0) {
            Ok(vec![(0, Arc::clone(&self.col))])
        } else {
            Ok(Vec::new())
        }
    }
}

fn poll_ready<T>(mut fut: BoxFuture<'_, SharedVortexResult<T>>) -> SharedVortexResult<T> {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res,
        Poll::Pending => Err(Arc::new(vortex_err!(
            "expected immediate Ready future in synchronous mock driver"
        ))),
    }
}

fn drive_scan(scan: &Scan, driver: &dyn HostIoDriver, nworkers: usize) -> VortexResult<Vec<i64>> {
    let mut workers: Vec<_> = (0..nworkers).map(|_| scan.worker()).collect();
    let mut out_vals = Vec::new();
    let mut reads_buf = Vec::new();
    let mut exec_ctx = ExecutionCtx::new(vortex_session::VortexSession::empty());

    for _ in 0..512 {
        let mut all_done = true;
        for w in &mut workers {
            match w.step()? {
                ScanWorkerProgress::Compute(work) => {
                    w.complete(work.execute()?)?;
                    all_done = false;
                }
                ScanWorkerProgress::Batch(arr) => {
                    all_done = false;
                    if !arr.is_empty() {
                        let st = arr.execute::<StructArray>(&mut exec_ctx)?;
                        let col = st
                            .unmasked_field(0)
                            .clone()
                            .execute::<PrimitiveArray>(&mut exec_ctx)?;
                        out_vals.extend_from_slice(col.as_slice::<i64>());
                    }
                }
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                    all_done = false;
                }
                ScanWorkerProgress::Done => {}
            }
        }
        reads_buf.clear();
        scan.scheduler().take_reads(32, &mut reads_buf);
        for pr in reads_buf.drain(..) {
            let id = pr.id;
            let res = poll_ready(driver.execute_read(pr));
            scan.scheduler().complete(id, res);
        }
        if all_done {
            break;
        }
    }
    Ok(out_vals)
}

fn encode_i64s(vals: &[i64]) -> Vec<u8> {
    let mut out = Vec::with_capacity(vals.len() * 8);
    for &v in vals {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out
}

#[cfg(feature = "vortex-io")]
mod vortex_io_mocks {
    use super::*;
    use vortex_io::VortexReadAt;
    use vortex_io::segments::{SegmentFuture, SegmentId, SegmentSource};

    pub(super) struct MockGpuVortexReadAt {
        pub(super) device: DeviceId,
        pub(super) payload: Arc<[u8]>,
        pub(super) host_copy_count: Arc<AtomicUsize>,
    }

    impl VortexReadAt for MockGpuVortexReadAt {
        fn coalesce_config(&self) -> Option<vortex_io::CoalesceConfig> {
            Some(vortex_io::CoalesceConfig::new(4096, 65536))
        }

        fn concurrency(&self) -> usize {
            16
        }

        fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
            let len = self.payload.len() as u64;
            Box::pin(async move { Ok(len) })
        }

        fn read_at(
            &self,
            offset: u64,
            length: usize,
            alignment: Alignment,
        ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
            let dev = self.device;
            let blob = Arc::clone(&self.payload);
            let copies = Arc::clone(&self.host_copy_count);
            Box::pin(async move {
                let s = usize::try_from(offset).unwrap_or(0);
                let e = s.saturating_add(length);
                if e > blob.len() {
                    vortex_bail!("read_at out of bounds {s}..{e} > {}", blob.len());
                }
                Ok(BufferHandle::new_device(MockDeviceBuffer::new(
                    dev,
                    blob[s..e].to_vec(),
                    alignment,
                    copies,
                )))
            })
        }
    }

    pub(super) struct MockHybridSegmentSource {
        pub(super) segments: FxHashMap<SegmentId, BufferHandle>,
    }

    impl SegmentSource for MockHybridSegmentSource {
        fn request(&self, id: SegmentId) -> SegmentFuture {
            let found = self.segments.get(&id).cloned();
            Box::pin(async move { found.ok_or_else(|| vortex_err!("unknown SegmentId({})", *id)) })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placement_is_conserved_across_reversed_completion_and_consumer_drop() {
        let devices = [DeviceId(0), DeviceId(1 << 22), DeviceId(u32::MAX)];
        let budget = SegmentBudget::new(1024);
        for &id in &devices {
            budget.set_device_limit(id, 32);
        }
        let io = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let object = io.register(ObjectSpec::new(
            ObjectIdentity::named("placement"),
            8,
            None,
            Some(32),
        ));
        let target = ReadTarget::new(object, ByteRead::range(0, 32));
        let scope = io.scope();
        for &id in &devices {
            let mut session = scope.session();
            let placement = MemoryPlacement::Device(id);
            let _ =
                session.submit_placed(target, IoIntent::Fetch(FetchPriority::Normal), placement);
            let mut b = ReadBatchBuilder::default();
            b.add_fetch_placed(target, placement);
            let batch = scope.submit_batch(&mut session, b, FetchPriority::Normal);
            drop(session);
            assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
            drop(batch);
            assert_eq!(io.resource_snapshot().queued_logical_reads, 0);
            assert!(!io.has_pending_io());
        }
        let mut b = ReadBatchBuilder::default();
        for id in devices {
            b.add_fetch_placed(target, MemoryPlacement::Device(id));
        }
        let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(3, &mut reads), 3);
        for id in devices {
            assert_eq!(budget.device_active_bytes(id), 32);
        }
        for read in reads.into_iter().rev() {
            let id = read.placement.device_id().expect("device");
            let value = devices.iter().position(|&d| d == id).unwrap() as u8;
            io.complete(
                read.id,
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_device(MockDeviceBuffer::new(
                        id,
                        vec![value; 32],
                        Alignment::new(1),
                        Arc::default(),
                    )),
                    None,
                )),
            );
            assert_eq!(budget.device_active_bytes(id), 0);
        }
        let ReadBatchStep::Ready(Ok(entries)) = batch.poll() else {
            panic!("device slots failed")
        };
        assert_eq!(entries.len(), devices.len());
        for (index, buffer) in entries.into_iter().enumerate() {
            let value = buffer
                .as_device_opt()
                .and_then(|d| d.as_any().downcast_ref::<MockDeviceBuffer>())
                .unwrap();
            assert_eq!(value.device, devices[index]);
            assert_eq!(value.device_bytes(), &[index as u8; 32]);
        }
        assert!(!io.has_pending_io());
    }

    #[test]
    fn device_measurement_panic_closes_the_issued_batch_before_unwind() {
        let device = DeviceId(4);
        let budget = SegmentBudget::new(8).with_device_limit(device, 8);
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget.clone())));
        let scope = io.scope();
        let object = io.register(ObjectSpec::nvme("length", Some(8)));
        let mut b = ReadBatchBuilder::default();
        b.add_fetch_placed(
            ReadTarget::new(object, ByteRead::range(0, 8)),
            MemoryPlacement::Device(device),
        );
        let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
        let waiter = batch.waiter().unwrap();
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        let mut device_buffer =
            MockDeviceBuffer::new(device, vec![7; 8], Alignment::new(1), Arc::default());
        Arc::get_mut(&mut device_buffer).unwrap().fault = Some(Fault::Measure);
        let read = PhysicalReadResult::new(BufferHandle::new_device(device_buffer), None);
        assert!(catch_unwind(AssertUnwindSafe(|| ack.complete(Ok(read)))).is_err());
        assert!(waiter.has_advanced());
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        assert_eq!(budget.device_active_bytes(device), 0);
        assert!(!io.has_pending_io());
    }

    #[test]
    fn device_publication_wakes_another_driver_without_refunding_the_cache() {
        let device = DeviceId(5);
        let pool = SegmentBudget::new(8).with_device_limit(device, 16);
        let [a, b] = std::array::from_fn(|_| {
            Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())))
        });
        let submit = |io: &Arc<IoScheduler>, len, retain| {
            let id = io.register(ObjectSpec::nvme("device", Some(16)));
            let scope = io.scope();
            let mut batch = ReadBatchBuilder::default();
            batch.add_fetch_placed_opts(
                ReadTarget::new(id, ByteRead::range(0, len)),
                MemoryPlacement::Device(device),
                retain,
            );
            let pending = scope.submit_batch(&mut scope.session(), batch, FetchPriority::Normal);
            (scope, pending)
        };
        let (owner, first) = submit(&a, 8, true);
        let (_, ack) = a.issue_reads(None, 1).next().unwrap();
        let (_peer, other) = submit(&b, 16, false);
        let waiting = pool.waiter();
        assert_eq!(b.issue_reads(None, 1).len(), 0);
        assert!(!waiting.has_advanced());
        let bytes = MockDeviceBuffer::new(device, vec![7; 8], Alignment::new(1), Arc::default());
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_device(bytes),
            None,
        )));
        assert!(waiting.has_advanced());
        assert!(matches!(first.poll(), ReadBatchStep::Ready(Ok(_))));
        assert_eq!(pool.device_active_bytes(device), 0);
        assert_eq!(pool.device_resident_bytes(device), 8);
        let (_, second) = b.issue_reads(None, 1).next().unwrap();
        assert_eq!(pool.device_active_bytes(device), 16);
        drop(second);
        assert!(matches!(other.poll(), ReadBatchStep::Ready(Err(_))));
        owner.clear();
        assert_eq!(pool.device_active_bytes(device), 0);
        assert_eq!(pool.device_resident_bytes(device), 0);
    }

    #[test]
    fn device_callbacks_cannot_interrupt_independent_delivery_or_credit_transfer() {
        for fault in [Fault::Slice, Fault::Align, Fault::Upgrade] {
            let device = DeviceId(9);
            let budget = SegmentBudget::new(16).with_device_limit(device, 32);
            let io = Arc::new(IoScheduler::new(
                IoLimits::unlimited(),
                Some(budget.clone()),
            ));
            let object = io.register(ObjectSpec::nvme("callbacks", Some(16)));
            let scope = io.scope();
            let submit = |offset, align, retain| {
                let mut b = ReadBatchBuilder::default();
                b.add_fetch_placed_opts(
                    ReadTarget::new(
                        object,
                        ByteRead::range_aligned(offset, 8, Alignment::new(align)),
                    ),
                    MemoryPlacement::Device(device),
                    retain,
                );
                scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal)
            };
            let original = submit(0, 1, true);
            let mut second = (fault == Fault::Slice).then(|| submit(8, 1, false));
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            assert_eq!(read.read.len(), if second.is_some() { 16 } else { 8 });
            if second.is_none() {
                second = Some(submit(0, 8, false));
            }
            let second = second.unwrap();
            let signal = second.waiter().unwrap();
            let mut bytes = MockDeviceBuffer::new(
                device,
                vec![7; read.read.len()],
                Alignment::new(1),
                Arc::default(),
            );
            Arc::get_mut(&mut bytes).unwrap().fault = Some(fault);
            let parent = PhysicalReadResult::new(BufferHandle::new_device(bytes), None);
            assert!(catch_unwind(AssertUnwindSafe(|| ack.complete(Ok(parent)))).is_err());
            assert!(signal.has_advanced());
            assert!(matches!(second.poll(), ReadBatchStep::Ready(Err(_))));
            assert_eq!(
                matches!(original.poll(), ReadBatchStep::Ready(Ok(_))),
                fault != Fault::Align
            );
            assert_eq!(budget.device_active_bytes(device), 0);
            assert_eq!(
                budget.device_resident_bytes(device),
                if fault == Fault::Upgrade { 8 } else { 0 }
            );
            scope.clear();
            assert_eq!(budget.device_resident_bytes(device), 0);
            assert!(!io.has_pending_io());
        }
    }

    #[derive(Debug, Default)]
    struct OneHostSlot(AtomicUsize);

    impl HostMemoryAccountant for OneHostSlot {
        fn try_grow(&self, bytes: usize) -> VortexResult<()> {
            self.0
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |used| {
                    (used + bytes <= 8).then_some(used + bytes)
                })
                .map(|_| ())
                .map_err(|_| vortex_err!("host full"))
        }
        fn shrink(&self, bytes: usize) {
            assert!(self.0.fetch_sub(bytes, Ordering::SeqCst) >= bytes);
        }
    }

    #[test]
    fn format_replay_preserves_interleaved_devices_and_duplicate_slots() {
        let host = Arc::new(OneHostSlot::default());
        let budget = SegmentBudget::new(8).with_accountant(host.clone());
        let device = DeviceId(7);
        budget.set_device_limit(device, 8);
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
        let copies = Arc::new(AtomicUsize::new(0));
        let driver = MockDeviceIoDriver::new(copies.clone());
        let target = |name| {
            let object = io.register(ObjectSpec::nvme(name, Some(8)));
            driver.insert(object, vec![7; 8]);
            ReadTarget::new(object, ByteRead::range(0, 8))
        };
        let scope = io.scope();
        let mut session = scope.session();
        let a = target("mixed");
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(a);
        b.add_fetch_placed(a, MemoryPlacement::Device(device));
        b.add_fetch(a);
        let mut cx = IoCx::new(&scope, &mut session);
        let mut batch = cx.submit_batch(b, FetchPriority::Normal);
        let drive = |count| {
            let reads = io.issue_reads(None, count);
            assert_eq!(reads.len(), count);
            for (read, ack) in reads {
                ack.complete(poll_ready(driver.execute_read(read)));
            }
        };
        drive(2);
        let mut other = cx.submit_fetch([target("evict")], FetchPriority::Pioneer);
        drive(1);
        assert!(matches!(other.poll(), ReadBatchStep::Ready(Ok(_))));
        assert!(matches!(batch.poll(), ReadBatchStep::Blocked(_)));
        drive(1);
        let ReadBatchStep::Ready(Ok(buffers)) = batch.poll() else {
            panic!("replay did not finish")
        };
        assert_eq!(
            buffers
                .iter()
                .map(BufferHandle::is_on_device)
                .collect::<Vec<_>>(),
            [false, true, false]
        );
        assert_eq!(
            driver
                .take_dispatched()
                .iter()
                .filter(|(_, _, p)| !p.is_host())
                .count(),
            1
        );
        assert_eq!(copies.load(Ordering::SeqCst), 0);
        assert_eq!(host.0.load(Ordering::SeqCst), 8);
        drop(buffers);
        assert_eq!(host.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn device_scan_zero_host_bounce_end_to_end() -> VortexResult<()> {
        let host_copies = Arc::new(AtomicUsize::new(0));
        let driver = MockDeviceIoDriver::new(Arc::clone(&host_copies));
        let budget = SegmentBudget::new(16 << 20).with_device_limit(DeviceId(0), 4 << 20);
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));

        let obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("gpu_col.vtx"),
            16,
            Some(CoalesceConfig::new(4096, 65536)),
            None,
        ));
        let expected: Vec<i64> = (0..128).map(|i| i * 10 + 7).collect();
        driver.insert(obj, encode_i64s(&expected));

        let leaf = PlacedI64Leaf::new(
            obj,
            0,
            128,
            MemoryPlacement::Device(DeviceId(0)),
            Alignment::new(64),
        );
        let table = SingleColTable::new("val", Arc::new(Plan::Leaf(leaf)));
        let root = Arc::new(Plan::Struct {
            row_count: 128,
            fields: table,
        });
        let request = ScanRequest::project_columns(
            root.dtype(),
            None,
            ColMask::from_indices(vec![FieldId(0)]),
        )?;
        let scan = Scan::open_with_scheduler(
            root,
            request,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?;
        let actual = drive_scan(&scan, &driver, 2)?;

        assert_eq!(actual, expected);
        assert_eq!(
            host_copies.load(Ordering::Acquire),
            0,
            "Device BufferHandle must flow end-to-end with ZERO host copies"
        );
        let dispatched = driver.take_dispatched();
        assert_eq!(dispatched.len(), 1);
        assert_eq!(dispatched[0].2, MemoryPlacement::Device(DeviceId(0)));
        assert_eq!(dispatched[0].1.alignment(), Alignment::new(64));
        assert_eq!(budget.device_active_bytes(DeviceId(0)), 0);
        assert_eq!(budget.active_bytes(), 0);
        Ok(())
    }

    #[test]
    fn weak_device_buffer_requires_an_aligned_fetch_without_host_copy() -> VortexResult<()> {
        for (cached, failed) in [(true, false), (false, false), (false, true)] {
            let copies = Arc::new(AtomicUsize::new(0));
            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj = scheduler.register(ObjectSpec::nvme("device-alignment.bin", Some(8)));
            let scope = scheduler.scope();
            let mut session = scope.session();
            let device = DeviceId(0);
            let placement = MemoryPlacement::Device(device);
            let weak = ReadTarget::new(obj, ByteRead::range(0, 8));
            let strong = IoRequest::new(weak, IoIntent::Fetch(FetchPriority::Normal))
                .with_placement(placement)
                .with_alignment(Alignment::new(128));
            let handle = BufferHandle::new_device(MockDeviceBuffer::new(
                device,
                vec![42; 8],
                Alignment::of::<u8>(),
                Arc::clone(&copies),
            ));
            let mut carried =
                ReadBuffers::from_placed_entries(vec![((weak, placement), handle.clone())]);
            assert!(carried.get_request(&strong).is_none());
            assert!(!carried.satisfies_request(&strong));
            assert!(!carried.ensure_subrange_entry(&strong));

            session.submit_placed(weak, IoIntent::Hint(ReadHint::Prefetch), placement);
            scope.flush(&mut session);
            let mut reads = Vec::new();
            assert_eq!(scheduler.take_reads(1, &mut reads), 1);
            if cached {
                scheduler.complete(
                    reads[0].id,
                    Ok(PhysicalReadResult::new(handle.clone(), None)),
                );
            }
            session.submit_placed(strong.target, strong.intent, placement);
            scope.flush(&mut session);
            if !cached {
                scheduler.complete(
                    reads[0].id,
                    if failed {
                        Err(Arc::new(vortex_err!("prefetch failed")))
                    } else {
                        Ok(PhysicalReadResult::new(handle, None))
                    },
                );
            }
            let mut done = Vec::new();
            assert_eq!(session.poll_completions(&mut done), 0);
            assert_eq!(scheduler.take_reads(1, &mut reads), 1);
            assert_eq!(reads[1].priority, DispatchPriority::Demand);
            assert_eq!(reads[1].read.alignment(), strong.alignment());
            let aligned =
                MockDeviceBuffer::new(device, vec![42; 8], strong.alignment(), Arc::clone(&copies));
            scheduler.complete(
                reads[1].id,
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_device(aligned),
                    None,
                )),
            );
            assert_eq!(session.poll_completions(&mut done), 1);
            let buffer = done[0].result.as_ref().map_err(|e| vortex_err!("{e}"))?;
            assert!(buffer.is_on_device());
            assert!(buffer.is_aligned_to(strong.alignment()));
            assert_eq!(copies.load(Ordering::Acquire), 0);
        }
        Ok(())
    }

    #[test]
    fn a_late_device_alignment_upgrade_isolates_just_the_affected_member() {
        for contained in [false, true] {
            let io = Arc::new(IoScheduler::default());
            let object = io.register(ObjectSpec::nvme("upgrade", Some(256)));
            let scope = io.scope();
            let mut session = scope.session();
            let device = MemoryPlacement::Device(DeviceId(0));
            let fetch = IoIntent::Fetch(FetchPriority::Normal);
            let key = ReadTarget::new(object, ByteRead::range(8, 8));
            let (required, announcement) = if contained {
                (ReadTarget::new(object, ByteRead::range(0, 16)), key)
            } else {
                (key, ReadTarget::new(object, ByteRead::range(0, 8)))
            };
            let weak = session.submit_placed(required, fetch, device);
            let _ = session.submit_placed(announcement, IoIntent::Hint(ReadHint::Announce), device);
            scope.flush(&mut session);
            let mut reads = Vec::new();
            assert_eq!(io.take_reads(1, &mut reads), 1);
            assert_eq!(reads[0].read.len(), 16);
            let strong =
                session.submit_placed(key.with_alignment(Alignment::new(128)), fetch, device);
            scope.flush(&mut session);
            let copies = Arc::new(AtomicUsize::new(0));
            let bytes = MockDeviceBuffer::new(
                DeviceId(0),
                vec![1; 16],
                Alignment::of::<u8>(),
                Arc::clone(&copies),
            );
            io.complete(
                reads[0].id,
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_device(bytes),
                    None,
                )),
            );
            let mut done = Vec::new();
            assert_eq!(session.poll_completions(&mut done), 1);
            assert_eq!(done[0].request_id, weak);
            assert!(done[0].result.as_ref().is_ok_and(|buf| buf.is_on_device()));
            assert_eq!(io.take_reads(1, &mut reads), 1);
            assert_eq!(reads[1].read, key.read);
            assert_eq!(reads[1].read.alignment(), Alignment::new(128));
            assert_eq!(reads[1].placement, device);
            io.complete(reads[1].id, Err(Arc::new(vortex_err!("isolated failure"))));
            assert_eq!(session.poll_completions(&mut done), 1);
            assert_eq!(done[1].request_id, strong);
            assert!(done[1].result.is_err());
            assert_eq!(copies.load(Ordering::Acquire), 0);
            assert!(!io.has_pending_io());
        }
    }

    #[test]
    fn withdrawing_an_alignment_retry_cannot_restart_a_spent_prefetch() {
        for cached in [false, true] {
            let device = DeviceId(3);
            let placement = MemoryPlacement::Device(device);
            let budget = SegmentBudget::new(256).with_device_limit(device, 256);
            let io = Arc::new(IoScheduler::new(
                IoLimits::unlimited(),
                Some(budget.clone()),
            ));
            let obj = io.register(ObjectSpec::nvme("spent", Some(8)));
            let scope = io.scope();
            let mut session = scope.session();
            let key = ReadTarget::new(obj, ByteRead::range(0, 8));
            let _ = session.submit_placed(key, IoIntent::Hint(ReadHint::Prefetch), placement);
            scope.flush(&mut session);
            let mut reads = Vec::new();
            assert_eq!(io.take_reads(1, &mut reads), 1);
            let finish = || {
                let bytes =
                    MockDeviceBuffer::new(device, vec![1; 8], Alignment::new(1), Arc::default());
                io.complete(
                    reads[0].id,
                    Ok(PhysicalReadResult::new(
                        BufferHandle::new_device(bytes),
                        None,
                    )),
                );
            };
            if cached {
                finish();
            }
            let mut builder = ReadBatchBuilder::default();
            builder.add_fetch_placed(key.with_alignment(Alignment::new(128)), placement);
            let owner = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
            if !cached {
                finish();
            }
            assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
            drop(owner);
            assert_eq!(io.resource_snapshot().queued_logical_reads, 0);
            assert_eq!(io.take_reads(1, &mut reads), 0);
            assert_eq!(budget.device_active_bytes(device), 0);
            assert_eq!(budget.device_resident_bytes(device), 0);
            // A fresh publication can fund another attempt.
            let _ = session.submit_placed(key, IoIntent::Hint(ReadHint::Prefetch), placement);
            scope.flush(&mut session);
            assert_eq!(io.take_reads(1, &mut reads), 1);
            io.complete(reads[1].id, Err(Arc::new(vortex_err!("finished"))));
            assert!(!io.has_pending_io());
        }
    }

    #[test]
    fn unsupported_device_upgrade_only_fails_its_waiter() {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let object = scheduler.register(ObjectSpec::nvme("device-upgrade.bin", Some(8)));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let placement = MemoryPlacement::Device(DeviceId(0));
        let demand = IoIntent::Fetch(FetchPriority::Normal);
        let weak = ReadTarget::new(object, ByteRead::range(0, 8));
        let strong = ReadTarget::new(object, ByteRead::range_aligned(0, 8, Alignment::new(128)));
        let id = session.submit_placed(weak, demand, placement);
        scope.flush(&mut session);
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        session.submit_placed(strong, IoIntent::Hint(ReadHint::Announce), placement);
        session.submit_placed(strong, demand, placement);
        scope.flush(&mut session);
        let copies = Arc::new(AtomicUsize::new(0));
        let bytes = MockDeviceBuffer::new(
            DeviceId(0),
            vec![1; 8],
            Alignment::of::<u8>(),
            Arc::clone(&copies),
        );
        scheduler.complete(
            reads[0].id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_device(bytes),
                None,
            )),
        );
        let mut done = Vec::new();
        assert_eq!(session.poll_completions(&mut done), 2);
        for completion in done {
            assert_eq!(completion.result.is_ok(), completion.request_id == id);
        }
        assert_eq!(copies.load(Ordering::Acquire), 0);
    }

    #[test]
    fn coalescing_strictly_isolated_by_memory_placement() -> VortexResult<()> {
        let host_copies = Arc::new(AtomicUsize::new(0));
        let driver = MockDeviceIoDriver::new(Arc::clone(&host_copies));
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));

        let obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("mixed_placement.bin"),
            16,
            Some(CoalesceConfig::new(4096, 65536)),
            Some(8192),
        ));
        let payload: Vec<u8> = (0..8192_usize).map(|i| (i % 251) as u8).collect();
        driver.insert(obj, payload.clone());

        let scope = scheduler.scope();
        let mut session = scope.session();

        // 1. Adjacent Host [0..1024) + Device(0) [1024..2048) MUST NOT coalesce!
        let id_host = session.submit_placed(
            ReadTarget::new(obj, ByteRead::range(0, 1024)),
            IoIntent::Fetch(FetchPriority::Normal),
            MemoryPlacement::Host,
        );
        let id_dev0_a = session.submit_placed(
            ReadTarget::new(obj, ByteRead::range(1024, 1024)),
            IoIntent::Fetch(FetchPriority::Normal),
            MemoryPlacement::Device(DeviceId(0)),
        );

        // 2. Adjacent Device(0) [4096..5120) + Device(0) [5120..6144) MUST coalesce,
        //    while adjacent Device(1) [6144..7168) MUST stay separate!
        let id_dev0_b1 = session.submit_placed(
            ReadTarget::new(obj, ByteRead::range_aligned(4096, 1024, Alignment::new(32))),
            IoIntent::Fetch(FetchPriority::Normal),
            MemoryPlacement::Device(DeviceId(0)),
        );
        let id_dev0_b2 = session.submit_placed(
            ReadTarget::new(obj, ByteRead::range_aligned(5120, 1024, Alignment::new(64))),
            IoIntent::Fetch(FetchPriority::Normal),
            MemoryPlacement::Device(DeviceId(0)),
        );
        let id_dev1 = session.submit_placed(
            ReadTarget::new(obj, ByteRead::range(6144, 1024)),
            IoIntent::Fetch(FetchPriority::Normal),
            MemoryPlacement::Device(DeviceId(1)),
        );
        scope.flush(&mut session);

        let mut phys = Vec::new();
        scheduler.take_reads(16, &mut phys);
        for pr in phys {
            let id = pr.id;
            let res = poll_ready(driver.execute_read(pr));
            scheduler.complete(id, res);
        }

        let dispatched = driver.take_dispatched();
        // Verify ZERO cross-placement coalescing:
        // - Host read is strictly [0..1024)
        // - Device(1) read is strictly [6144..7168)
        // - Device(0) reads coalesced [1024..6144) with upgraded Alignment::new(64)
        assert_eq!(dispatched.len(), 3);
        assert!(
            dispatched
                .iter()
                .any(|(_, r, p)| *p == MemoryPlacement::Host && *r == ByteRead::range(0, 1024))
        );
        assert!(dispatched.iter().any(|(_, r, p)| {
            *p == MemoryPlacement::Device(DeviceId(1)) && *r == ByteRead::range(6144, 1024)
        }));
        assert!(dispatched.iter().any(|(_, r, p)| {
            *p == MemoryPlacement::Device(DeviceId(0))
                && *r == ByteRead::range(1024, 5120)
                && r.alignment() == Alignment::new(64)
        }));

        let mut completions: Vec<IoResponse> = Vec::new();
        assert_eq!(session.poll_completions(&mut completions), 5);
        for c in &completions {
            let bh = c.result.as_ref().map_err(|e| vortex_err!("{e}"))?;
            if c.request_id == id_host {
                assert!(bh.is_on_host());
                assert_eq!(
                    bh.as_host_opt().map(|b| b.as_ref()),
                    Some(&payload[0..1024])
                );
            } else if c.request_id == id_dev0_a {
                assert!(bh.is_on_device());
                let mb = bh
                    .as_device_opt()
                    .and_then(|d| d.as_any().downcast_ref::<MockDeviceBuffer>());
                assert_eq!(
                    mb.map(MockDeviceBuffer::device_bytes),
                    Some(&payload[1024..2048])
                );
            } else if c.request_id == id_dev0_b1 {
                assert!(bh.is_on_device());
                assert!(bh.is_aligned_to(Alignment::new(32)));
                let mb = bh
                    .as_device_opt()
                    .and_then(|d| d.as_any().downcast_ref::<MockDeviceBuffer>());
                assert_eq!(
                    mb.map(MockDeviceBuffer::device_bytes),
                    Some(&payload[4096..5120])
                );
            } else if c.request_id == id_dev0_b2 {
                assert!(bh.is_on_device());
                assert!(bh.is_aligned_to(Alignment::new(64)));
                let mb = bh
                    .as_device_opt()
                    .and_then(|d| d.as_any().downcast_ref::<MockDeviceBuffer>());
                assert_eq!(
                    mb.map(MockDeviceBuffer::device_bytes),
                    Some(&payload[5120..6144])
                );
            } else if c.request_id == id_dev1 {
                assert!(bh.is_on_device());
                let mb = bh
                    .as_device_opt()
                    .and_then(|d| d.as_any().downcast_ref::<MockDeviceBuffer>());
                assert_eq!(mb.map(|m| m.device), Some(DeviceId(1)));
                assert_eq!(
                    mb.map(MockDeviceBuffer::device_bytes),
                    Some(&payload[6144..7168])
                );
            } else {
                vortex_bail!("unexpected completion request_id {:?}", c.request_id);
            }
        }
        assert_eq!(
            host_copies.load(Ordering::Acquire),
            0,
            "Coalesced DeviceBuffer slicing must perform ZERO host copies"
        );
        drop(scope);
        Ok(())
    }

    #[test]
    fn split_host_and_device_segment_budget_enforced_without_cross_interference() -> VortexResult<()>
    {
        let host_copies = Arc::new(AtomicUsize::new(0));
        let driver = MockDeviceIoDriver::new(Arc::clone(&host_copies));
        // Host cap = 1 MiB; GPU 0 cap = 8,192 bytes (fits at most two 4,096-byte reads at once).
        let budget = SegmentBudget::new(1024 * 1024).with_device_limit(DeviceId(0), 8_192);
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));

        let dev_objs: Vec<ObjectId> = (0..3)
            .map(|i| {
                let name = format!("gpu_seg_{i}");
                let id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::unique(&name),
                    8,
                    None,
                    Some(4_096),
                ));
                driver.insert(id, vec![u8::try_from(i + 1).unwrap_or(1); 4_096]);
                id
            })
            .collect();
        let host_obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("host_seg"),
            8,
            None,
            Some(16_384),
        ));
        driver.insert(host_obj, vec![0xAA; 16_384]);

        let scope = scheduler.scope();
        let mut session = scope.session();

        for &obj in &dev_objs {
            let _ = session.submit_placed(
                ReadTarget::new(obj, ByteRead::range(0, 4_096)),
                IoIntent::Fetch(FetchPriority::Normal),
                MemoryPlacement::Device(DeviceId(0)),
            );
        }
        let _ = session.submit_placed(
            ReadTarget::new(host_obj, ByteRead::range(0, 16_384)),
            IoIntent::Fetch(FetchPriority::Normal),
            MemoryPlacement::Host,
        );
        scope.flush(&mut session);

        let mut wave1 = Vec::new();
        scheduler.take_reads(16, &mut wave1);
        // Two 4 KiB Device(0) reads fill the 8 KiB VRAM cap; the 3rd 4 KiB Device(0) read is held back,
        // while the 16 KiB Host read dispatches freely!
        let dev_wave1: Vec<_> = wave1
            .iter()
            .filter(|pr| pr.placement == MemoryPlacement::Device(DeviceId(0)))
            .collect();
        let host_wave1: Vec<_> = wave1
            .iter()
            .filter(|pr| pr.placement == MemoryPlacement::Host)
            .collect();
        assert_eq!(
            dev_wave1.len(),
            2,
            "GPU 0 8 KiB cap allows only 2x 4 KiB in flight"
        );
        assert_eq!(
            host_wave1.len(),
            1,
            "Host read proceeds unaffected by full GPU 0 budget"
        );
        assert_eq!(budget.device_active_bytes(DeviceId(0)), 8_192);
        assert_eq!(budget.active_bytes(), 16_384);
        assert!(
            !budget.allows_prefetch_for(1_024, MemoryPlacement::Device(DeviceId(0))),
            "GPU 0 at 100% must suppress Device(0) prefetch"
        );
        assert!(
            budget.allows_prefetch_for(1_024, MemoryPlacement::Host),
            "Host at 25% (< 75%) must still allow Host prefetch"
        );

        // Complete Wave 1 -> frees GPU 0 reservation so the 3rd Device(0) read can now dispatch!
        for pr in wave1 {
            let id = pr.id;
            let res = poll_ready(driver.execute_read(pr));
            scheduler.complete(id, res);
        }
        assert_eq!(budget.device_active_bytes(DeviceId(0)), 0);

        let mut wave2 = Vec::new();
        scheduler.take_reads(16, &mut wave2);
        assert_eq!(
            wave2.len(),
            1,
            "Deferred 3rd Device(0) read dispatches once VRAM frees"
        );
        assert_eq!(wave2[0].placement, MemoryPlacement::Device(DeviceId(0)));
        assert_eq!(budget.device_active_bytes(DeviceId(0)), 4_096);

        for pr in wave2 {
            let id = pr.id;
            let res = poll_ready(driver.execute_read(pr));
            scheduler.complete(id, res);
        }

        let mut done = Vec::new();
        assert_eq!(session.poll_completions(&mut done), 4);
        drop(done);
        assert_eq!(budget.active_bytes(), 0);

        // Verify forward-progress invariant on an oversized single `Demand` Device(0) segment
        // (`12,288 B > 8,192 B` cap when `device_active_bytes == 0`) AND strict decline of oversized `Prefetch`!
        let oversized_obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("gpu_oversized_seg"),
            8,
            None,
            Some(12_288),
        ));
        driver.insert(oversized_obj, vec![0x77; 12_288]);
        let oversized_pf_obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("gpu_oversized_prefetch"),
            8,
            None,
            Some(12_288),
        ));
        driver.insert(oversized_pf_obj, vec![0x55; 12_288]);

        let _ = session.submit_placed(
            ReadTarget::new(oversized_pf_obj, ByteRead::range(0, 12_288)),
            IoIntent::Hint(ReadHint::Prefetch),
            MemoryPlacement::Device(DeviceId(0)),
        );
        let oversized_id = session.submit_placed(
            ReadTarget::new(oversized_obj, ByteRead::range(0, 12_288)),
            IoIntent::Fetch(FetchPriority::Normal),
            MemoryPlacement::Device(DeviceId(0)),
        );
        scope.flush(&mut session);

        let mut wave3 = Vec::new();
        scheduler.take_reads(16, &mut wave3);
        assert_eq!(
            wave3.len(),
            1,
            "Oversized single Demand Device(0) read must overshoot when VRAM in-use == 0, while oversized Prefetch is declined"
        );
        assert_eq!(wave3[0].object, oversized_obj);
        assert_eq!(budget.device_active_bytes(DeviceId(0)), 12_288);

        for pr in wave3 {
            let id = pr.id;
            let res = poll_ready(driver.execute_read(pr));
            scheduler.complete(id, res);
        }
        let mut oversized_done = Vec::new();
        assert_eq!(session.poll_completions(&mut oversized_done), 1);
        assert_eq!(oversized_done[0].request_id, oversized_id);
        assert_eq!(
            oversized_done[0]
                .result
                .as_ref()
                .map(BufferHandle::len)
                .unwrap_or(0),
            12_288
        );
        assert_eq!(budget.device_active_bytes(DeviceId(0)), 0);

        drop(scope);
        assert_eq!(budget.device_active_bytes(DeviceId(0)), 0);
        assert_eq!(budget.device_resident_bytes(DeviceId(0)), 0);
        assert_eq!(budget.active_bytes(), 0);
        Ok(())
    }

    #[test]
    fn uniform_one_object_id_per_key_kv_block_scan() -> VortexResult<()> {
        let host_copies = Arc::new(AtomicUsize::new(0));
        let driver = MockDeviceIoDriver::new(Arc::clone(&host_copies));
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));

        let mut children = Vec::new();
        let mut expected = Vec::new();
        let mut struct_dt_opt = None;
        for blk in 0..4_i64 {
            let key = format!("kv://bucket/block_{blk}");
            let obj = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique(&key),
                4,
                None,
                Some(32),
            ));
            let vals = [blk * 100 + 1, blk * 100 + 2, blk * 100 + 3, blk * 100 + 4];
            expected.extend_from_slice(&vals);
            driver.insert(obj, encode_i64s(&vals));

            let placement = if blk % 2 == 0 {
                MemoryPlacement::Device(DeviceId(0))
            } else {
                MemoryPlacement::Host
            };
            let leaf = PlacedI64Leaf::new(obj, 0, 4, placement, Alignment::new(8));
            let table = SingleColTable::new("v", Arc::new(Plan::Leaf(leaf)));
            if struct_dt_opt.is_none() {
                struct_dt_opt = Some(table.dtype().clone());
            }
            children.push(Arc::new(Plan::Struct {
                row_count: 4,
                fields: table,
            }));
        }

        let Some(struct_dt) = struct_dt_opt else {
            vortex_bail!("missing child dtype");
        };
        let root = Plan::from_partitions(struct_dt, children);
        let request = ScanRequest::project_columns(
            root.dtype(),
            None,
            ColMask::from_indices(vec![FieldId(0)]),
        )?;
        let scan = Scan::open_with_scheduler(
            root,
            request,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?;
        let actual = drive_scan(&scan, &driver, 2)?;

        assert_eq!(actual, expected);
        assert_eq!(
            driver.take_dispatched().len(),
            4,
            "1 physical read per KV block key"
        );
        assert_eq!(host_copies.load(Ordering::Acquire), 0);
        Ok(())
    }

    #[cfg(feature = "vortex-io")]
    #[test]
    fn vortex_read_at_and_segment_source_drivers_preserve_device_buffers() -> VortexResult<()> {
        use scandal::host::{SegmentSourceDriver, VortexReadAtDriver};
        use vortex_io::VortexReadAt;
        use vortex_io::segments::{SegmentId, SegmentSource};
        use vortex_io_mocks::{MockGpuVortexReadAt, MockHybridSegmentSource};

        let host_copies = Arc::new(AtomicUsize::new(0));

        // Part A: `VortexReadAtDriver` (`ByteRead::Range` via `Scan` + `ByteRead::Suffix` via `IoSession`)
        let scheduler_a = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let read_at_driver = VortexReadAtDriver::new();
        let vals_a: Vec<i64> = (1..=32).collect();
        let raw_a = encode_i64s(&vals_a);
        let reader: Arc<dyn VortexReadAt> = Arc::new(MockGpuVortexReadAt {
            device: DeviceId(0),
            payload: Arc::from(raw_a.clone()),
            host_copy_count: Arc::clone(&host_copies),
        });
        let obj_a = read_at_driver.register_on(&scheduler_a, "gpu_vortex_file", reader, None);

        // Verify `ByteRead::Suffix` resolves `reader.size()` once and returns `BufferHandle::Device` zero-copy.
        let scope = scheduler_a.scope();
        let mut sess = scope.session();
        let tail_id = sess.submit_placed(
            ReadTarget::new(obj_a, ByteRead::suffix(16)),
            IoIntent::Fetch(FetchPriority::Pioneer),
            MemoryPlacement::Device(DeviceId(0)),
        );
        scope.flush(&mut sess);
        let mut prs = Vec::new();
        scheduler_a.take_reads(4, &mut prs);
        assert_eq!(prs.len(), 1);
        let pr_id = prs[0].id;
        let res = poll_ready(read_at_driver.execute_read(prs.remove(0)));
        scheduler_a.complete(pr_id, res);
        let mut tail_done = Vec::new();
        assert_eq!(sess.poll_completions(&mut tail_done), 1);
        assert_eq!(tail_done[0].request_id, tail_id);
        let tail_bh = tail_done[0]
            .result
            .as_ref()
            .map_err(|e| vortex_err!("{e}"))?;
        assert!(tail_bh.is_on_device());
        assert_eq!(tail_bh.len(), 16);
        drop(scope);

        // Run full `Scan` over `VortexReadAtDriver`
        let leaf_a = PlacedI64Leaf::new(
            obj_a,
            0,
            32,
            MemoryPlacement::Device(DeviceId(0)),
            Alignment::new(64),
        );
        let root_a = Arc::new(Plan::Struct {
            row_count: 32,
            fields: SingleColTable::new("x", Arc::new(Plan::Leaf(leaf_a))),
        });
        let program_a = Arc::new(ScanProgram::compile(
            root_a.dtype(),
            None,
            ColMask::from_indices(vec![FieldId(0)]),
        )?);
        let scan_a = Scan::open_with_scheduler(
            root_a,
            ScanRequest::from(program_a),
            scheduler_a,
            ScanOrder::RowOrdered,
        )?;
        let out_a = drive_scan(&scan_a, &read_at_driver, 2)?;
        assert_eq!(out_a, vals_a);
        assert_eq!(read_at_driver.total_gets(), 2);

        // Part B: `SegmentSourceDriver` one-`ObjectId`-per-`SegmentId` (Device + Host hybrid segments)
        let scheduler_b = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let seg_driver = SegmentSourceDriver::new();

        let seg0_vals = [10_i64, 20, 30, 40];
        let seg1_vals = [50_i64, 60, 70, 80];
        let mut segments = FxHashMap::default();
        segments.insert(
            SegmentId::from(0_u32),
            BufferHandle::new_device(MockDeviceBuffer::new(
                DeviceId(0),
                encode_i64s(&seg0_vals),
                Alignment::new(64),
                Arc::clone(&host_copies),
            )),
        );
        segments.insert(
            SegmentId::from(1_u32),
            BufferHandle::new_host(
                ByteBuffer::from(Bytes::from(encode_i64s(&seg1_vals))).aligned(Alignment::new(64)),
            ),
        );
        let source: Arc<dyn SegmentSource> = Arc::new(MockHybridSegmentSource { segments });

        let obj_s0 = seg_driver.register_segment(
            &scheduler_b,
            "hybrid_layout",
            Arc::clone(&source),
            SegmentId::from(0_u32),
            Some(32),
        );
        let obj_s1 = seg_driver.register_segment(
            &scheduler_b,
            "hybrid_layout",
            Arc::clone(&source),
            SegmentId::from(1_u32),
            Some(32),
        );

        let tbl_s0 = SingleColTable::new(
            "x",
            Arc::new(Plan::Leaf(PlacedI64Leaf::new(
                obj_s0,
                0,
                4,
                MemoryPlacement::Device(DeviceId(0)),
                Alignment::new(64),
            ))),
        );
        let struct_dt = tbl_s0.dtype().clone();
        let c0 = Arc::new(Plan::Struct {
            row_count: 4,
            fields: tbl_s0,
        });
        let c1 = Arc::new(Plan::Struct {
            row_count: 4,
            fields: SingleColTable::new(
                "x",
                Arc::new(Plan::Leaf(PlacedI64Leaf::new(
                    obj_s1,
                    0,
                    4,
                    MemoryPlacement::Host,
                    Alignment::new(64),
                ))),
            ),
        });
        let root_b = Plan::from_partitions(struct_dt, vec![c0, c1]);
        let program_b = Arc::new(ScanProgram::compile(
            root_b.dtype(),
            None,
            ColMask::from_indices(vec![FieldId(0)]),
        )?);
        let scan_b = Scan::open_with_scheduler(
            root_b,
            ScanRequest::from(program_b),
            scheduler_b,
            ScanOrder::RowOrdered,
        )?;
        let out_b = drive_scan(&scan_b, &seg_driver, 2)?;
        assert_eq!(out_b, vec![10, 20, 30, 40, 50, 60, 70, 80]);
        assert_eq!(seg_driver.total_requests(), 2);
        assert_eq!(
            host_copies.load(Ordering::Acquire),
            0,
            "VortexReadAtDriver + SegmentSourceDriver must preserve DeviceBuffer with ZERO host copies"
        );
        Ok(())
    }
}
