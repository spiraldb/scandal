use super::*;
use crate::io::{DeviceId, MemoryPlacement};
use vortex_buffer::Alignment;

#[test]
fn read_batch_waiter_is_nondestructive_when_already_ready() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let mut session = scope.session();
    let mut builder = ReadBatchBuilder::with_capacity(2);
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("waiter"),
        2,
        None,
        Some(8),
    ));
    for offset in [0, 4] {
        builder.add_fetch(ReadTarget::new(object, ByteRead::range(offset, 4)));
    }
    let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(2, &mut reads), 2);
    for read in reads.into_iter().rev() {
        assert!(batch.waiter().is_some());
        let value = if read.read == ByteRead::range(0, 4) {
            b'a'
        } else {
            b'b'
        };
        io.complete(
            read.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(value, 4)),
                None,
            )),
        );
    }
    // Non-destructive waiter check must observe readiness without draining buffers.
    assert!(batch.waiter().is_none());
    assert!(batch.waiter().is_none());

    match batch.poll() {
        crate::io::ReadBatchStep::Ready(Ok(bufs)) => {
            assert_eq!(bufs.len(), 2);
            assert_eq!(bufs[0].as_host().as_slice(), b"aaaa");
            assert_eq!(bufs[1].as_host().as_slice(), b"bbbb");
        }
        other => panic!("expected Ready with 2 intact buffers, got {other:?}"),
    }
}

#[test]
fn read_buffers_binary_search_wide_and_placements() {
    let mut entries = Vec::new();
    for i in (0_u64..48).rev() {
        let target = ReadTarget::new(ObjectId(1), ByteRead::range(i * 64, 64));
        let buf = BufferHandle::new_host(ByteBuffer::from(vec![u8::try_from(i).unwrap(); 8]));
        entries.push(((target, MemoryPlacement::Host), buf));
    }
    // Insert a Device placement BEFORE Host for target (2, 0..64) to verify `get()` still prefers Host!
    let mixed_target = ReadTarget::new(ObjectId(2), ByteRead::range(0, 64));
    entries.push((
        (mixed_target, MemoryPlacement::Device(DeviceId(7))),
        BufferHandle::new_host(ByteBuffer::from(vec![0xDD_u8; 8])),
    ));
    entries.push((
        (mixed_target, MemoryPlacement::Host),
        BufferHandle::new_host(ByteBuffer::from(vec![0xAA_u8; 8])),
    ));
    let suffix_target = ReadTarget::new(ObjectId(3), ByteRead::suffix(128));
    entries.push((
        (suffix_target, MemoryPlacement::Host),
        BufferHandle::new_host(ByteBuffer::from(vec![0x55_u8; 8])),
    ));

    let bufs = ReadBuffers::from_placed_entries(entries);
    assert_eq!(bufs.len(), 51);

    for i in 0_u64..48 {
        // Lookup with a different alignment must still match (matching `ReadTarget`'s `PartialEq`).
        let probe = ReadTarget::new(
            ObjectId(1),
            ByteRead::range_aligned(i * 64, 64, Alignment::new(64)),
        );
        let found = bufs.get(&probe).expect("host buffer must be found");
        assert_eq!(found.as_host().as_slice()[0], u8::try_from(i).unwrap());
    }
    assert_eq!(
        bufs.get(&mixed_target)
            .expect("host preferred over device")
            .as_host()
            .as_slice()[0],
        0xAA
    );
    assert_eq!(
        bufs.get_placed(&mixed_target, MemoryPlacement::Device(DeviceId(7)))
            .expect("device buffer found")
            .as_host()
            .as_slice()[0],
        0xDD
    );
    assert_eq!(
        bufs.get(&suffix_target)
            .expect("suffix buffer found")
            .as_host()
            .as_slice()[0],
        0x55
    );
    assert!(
        bufs.get(&ReadTarget::new(ObjectId(999), ByteRead::range(0, 8)))
            .is_none()
    );
}
