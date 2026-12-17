use super::{IcebergDeletes, PuffinDvLocation};
use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
use scandal::plan::IoContext;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Waker};
use vortex_error::vortex_err;

#[test]
fn cancelling_a_puffin_read_releases_its_only_slot_on_acknowledgement() {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
    let source = IcebergDeletes::PuffinDv(PuffinDvLocation {
        object: ObjectSpec::nvme("deletes.puffin", Some(64)),
        offset: 0,
        length: 64,
    })
    .source(&Arc::new(OnceLock::new()), 100, None);
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    {
        let mut io = IoContext::new(&scope, &mut session);
        let rows = scandal::plan::RowSet::from_range(0..100);
        let mut future = source.fetch_deleted(&rows, &mut io);
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        assert!(!scheduler.retire_if_unused(reads[0].id));
    }
    drop(scope);
    let id = reads[0].id;
    assert!(scheduler.retire_if_unused(id));
    assert_eq!(scheduler.in_flight_reads(), 1);
    scheduler.complete(id, Err(Arc::new(vortex_err!("cancelled"))));
    assert_eq!(scheduler.in_flight_reads(), 0);
}
