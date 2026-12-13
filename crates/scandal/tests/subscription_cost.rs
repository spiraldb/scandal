//! Isolated cost of staging, dispatch and fan-out. Run this same file on
//! both revisions. The direct control always requires all slots. In the
//! withdrawal case only the overlapping read is useful after publication.

#![cfg(test)]

use std::sync::Arc;
use std::time::Instant;

use scandal::io::{
    ByteRead, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, Priority, ReadBatchStep,
    ReadResult, ReadTarget,
};
use scandal::plan::IoCx;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

#[test]
#[ignore = "paired local CPU timings"]
fn subscription_lifetimes() {
    println!("wave,columns,withdraw,round,waves,issued,total_ns");
    for width in [1_usize, 8, 64, 512] {
        let waves = 2048 / width;
        for round in 0..13 {
            for withdraw in [round % 2 == 0, round % 2 != 0] {
                let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
                let object = io.register(ObjectSpec::new(
                    ObjectIdentity::named("wave"),
                    width,
                    None,
                    Some(width as u64 * 128),
                ));
                let scope = io.scope();
                let mut session = scope.session();
                let target =
                    |slot: usize| ReadTarget::new(object, ByteRead::range(slot as u64 * 128, 64));
                let buffer = BufferHandle::new_host(ByteBuffer::full(17, 64));
                let mut issued = 0;
                let mut reads = Vec::with_capacity(width);
                let started = Instant::now();
                for _ in 0..waves {
                    let mut cx = IoCx::new(&scope, &mut session);
                    let batch = cx.submit_fetch((0..width).map(target), Priority::Demand);
                    let mut shared = cx.submit_fetch([target(0)], Priority::Demand);
                    let active = if withdraw {
                        drop(batch);
                        None
                    } else {
                        Some(batch)
                    };
                    issued += io.take_reads(width, &mut reads);
                    for read in reads.drain(..) {
                        io.complete(read.id, Ok(ReadResult::new(buffer.clone(), None)));
                    }
                    assert!(matches!(shared.poll(), ReadBatchStep::Ready(Ok(b)) if b.len()==1));
                    if let Some(mut batch) = active {
                        assert!(
                            matches!(batch.poll(), ReadBatchStep::Ready(Ok(b)) if b.len()==width)
                        );
                    }
                }
                let elapsed = started.elapsed().as_nanos();
                assert_eq!(io.in_flight_bytes(), 0);
                if !withdraw {
                    assert_eq!(issued, waves * width);
                }
                if round > 0 {
                    println!("wave,{width},{withdraw},{round},{waves},{issued},{elapsed}");
                }
            }
        }
    }
}
