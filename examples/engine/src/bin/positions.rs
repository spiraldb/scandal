use std::sync::Arc;
use std::task::Poll;

use scandal::gather::Gather;
use scandal::session::new_scan_session;
use tutorial_engine::{local_config, now, open_orders};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_error::{VortexResult, vortex_err};

fn main() -> VortexResult<()> {
    let session = new_scan_session();
    let (file, plan) = open_orders(&session)?;
    let mut ctx = ExecutionCtx::new(session.clone());
    let gather = Gather::open(plan, vec![2], local_config(session))?; // customer
    let requests = [[5_008, 40_000, 2, 5_008], [19, 0, 8, 2], [39_999, 7, 5, 4]];
    for (id, rows) in requests.iter().enumerate() {
        gather.announce(id as u64, Arc::from(*rows))?;
    }
    gather.end();

    let mut delivered = 0;
    loop {
        let batch = match gather.pop()? {
            Poll::Ready(Some(batch)) => batch,
            Poll::Ready(None) => break,
            Poll::Pending => {
                if !gather.turn()? {
                    let read = gather
                        .next_read(now())
                        .ok_or_else(|| vortex_err!("gather stalled"))?;
                    let sent = now();
                    let bytes = file.pread(read.span());
                    read.complete_timed(sent, now, bytes);
                }
                continue;
            }
        };

        assert_eq!(batch.id, delivered as u64);
        let rows = requests[delivered];
        let array = batch.array.clone().execute::<StructArray>(&mut ctx)?;
        let customers = array
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        let mut values = customers.as_slice::<i64>().iter();
        // Missing ordinals refer to slots in the request. The array skips them.
        let mut result = Vec::new();
        let mut missing = batch.missing().iter().copied().peekable();
        for (slot, row) in (0u32..).zip(rows) {
            if missing.next_if_eq(&slot).is_some() {
                assert_eq!(row, 40_000);
                result.push("missing".to_owned());
            } else {
                let customer = values.next().ok_or_else(|| vortex_err!("short batch"))?;
                assert_eq!(*customer, i64::try_from(row % 2_000 + 1)?);
                result.push(customer.to_string());
            }
        }
        assert!(values.next().is_none());
        println!(
            "batch {}: {rows:?} -> customers [{}]",
            batch.id,
            result.join(", ")
        );
        delivered += 1;
    }
    assert_eq!(delivered, requests.len());
    Ok(())
}
