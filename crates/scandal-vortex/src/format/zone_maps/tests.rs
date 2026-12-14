//! Exercise the real footer and zone readers with and without retention credit.
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use futures::poll;
use scandal::budget::{HostMemoryAccountant, SegmentBudget};
use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
use scandal::plan::{FieldId, IoCx};
use vortex_array::IntoArray;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_buffer::ByteBufferMut;
use vortex_error::VortexResult;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::runtime::single::block_on;
use vortex_io::session::RuntimeSessionExt;

use super::VortexFileNode;
use crate::tests::{ObjectStoreIoPump, make_vortex_session};

#[derive(Debug, Default)]
struct Accountant(AtomicUsize);

impl HostMemoryAccountant for Accountant {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        self.0.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        self.0.fetch_sub(bytes, Ordering::Relaxed);
    }
}

#[test]
fn only_zone_bytes_survive_a_metered_open() -> VortexResult<()> {
    block_on(|handle| async move {
        let session = make_vortex_session().with_handle(handle);
        let table = StructArray::from_fields(&[
            ("a", PrimitiveArray::from_iter(0..4096_i64).into_array()),
            ("b", PrimitiveArray::from_iter(0..4096_i32).into_array()),
        ])?
        .into_array();
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(256)
            .with_data_block_target_bytes(None)
            .build();
        let mut out = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, table.to_array_stream())
            .await?;
        let bytes = out.freeze();
        let len = bytes.len();
        let host = Arc::new(Accountant::default());
        for (budget, reuse) in [
            (SegmentBudget::new(2 * len), true),
            (SegmentBudget::new(len), false),
            (
                SegmentBudget::new(2 * len).with_accountant(host.clone()),
                false,
            ),
        ] {
            let file = {
                let scheduler = Arc::new(IoScheduler::new(
                    IoLimits::object_storage(),
                    Some(budget.clone()),
                ));
                let object = ObjectSpec::object_storage("zones.vortex", Some(len as u64));
                let scope = scheduler.scope();
                let mut sess = scope.session();
                let mut io = IoCx::new(&scope, &mut sess);
                let mut open = pin!(VortexFileNode::open(&object, session.clone(), &mut io));
                let mut reads = 0;
                loop {
                    if let Poll::Ready(result) = poll!(&mut open) {
                        assert_eq!(reads == 1, reuse, "unexpected read count {reads}");
                        break result?;
                    }
                    let n = ObjectStoreIoPump::pump_in_memory(&scheduler, &bytes);
                    assert!(n > 0, "stalled while holding the footer");
                    reads += n;
                    assert!(reads <= 3);
                }
            };
            let maps = file.zone_segments();
            assert_eq!(maps.len(), 2);
            assert!(file.prefetched_zone_table(FieldId(0)).is_some());
            let alias = maps.values().next().unwrap().as_host().clone();
            if reuse {
                let retained: usize = maps.values().map(|m| m.as_host().len()).sum();
                assert_eq!(budget.total_bytes(), retained);
                assert!(retained < len);
            }
            drop(file);
            if reuse {
                assert_eq!(budget.total_bytes(), alias.len());
            }
            drop(alias);
            assert_eq!(budget.total_bytes(), 0);
            drop(budget);
            assert_eq!(host.0.load(Ordering::Relaxed), 0);
        }
        Ok(())
    })
}
