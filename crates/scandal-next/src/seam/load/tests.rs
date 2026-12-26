use std::sync::{Arc, Mutex, mpsc};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use scandal::session::new_scan_session;
use scandal_next_core::seam::serial::Serial;
use scandal_next_core::seam::{Failure, Name, Span as Range};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::plan::{Cell, Span, Step};
use crate::seam::{Bytes, Engine, Object, load, load_many};
use super::Bind;

fn part(object: u32, offset: u64, len: u32) -> Span { Span { object, offset, len } }

fn objects(n: usize) -> Vec<Object> {
    (0..n).map(|i| Object { name: format!("part-{i}").into_bytes(), revision: b"v1".to_vec() }).collect()
}

#[test]
fn only_required_bytes_join_across_cells_and_keep_argument_order() -> VortexResult<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let shared = Cell::read_likely(part(0, 4, 2), vec![part(0, 6, 1)], move |bytes| {
        count.fetch_add(1, SeqCst);
        Ok(Step::Ready(bytes[1], 1))
    });
    let root = Cell::read((part(0, 8, 1), (shared.clone(), (part(0, 2, 2), shared))), |(a, (b, (c, d)))| {
        Ok(Step::Ready([a[0], *b, c[1], *d], 4))
    });
    let mut reads = vec![];
    let result = load(&root, &new_scan_session(), |span| {
        reads.push(span);
        Ok(ByteBuffer::from((span.offset..span.offset + u64::from(span.len)).map(|i| i as u8).collect::<Vec<_>>()))
    })?;
    reads.sort();
    assert_eq!(reads, [part(0, 2, 4), part(0, 8, 1)]);
    assert_eq!(*result, [8, 5, 3, 5]);
    assert_eq!(calls.load(SeqCst), 1);
    Ok(())
}

#[test]
fn more_keeps_previous_inputs_and_only_reads_the_missing_union() -> VortexResult<()> {
    let root = Cell::read((Cell::ready(7), vec![part(0, 0, 2)]), |(tag, parts)| {
        match parts.len() {
            1 => Ok(Step::More(vec![part(0, 3, 2), part(0, 1, 2)])),
            3 => Ok(Step::More(vec![part(0, 0, 5)])),
            _ => Ok(Step::Ready((*tag, parts.map(|p| p.to_vec()).collect::<Vec<_>>()), 0)),
        }
    });
    let mut reads = vec![];
    let result = load(&root, &new_scan_session(), |s| {
        reads.push(s);
        Ok(ByteBuffer::copy_from(&b"abcde"[s.offset as usize..][..s.len as usize]))
    })?;
    assert_eq!(reads, [part(0, 0, 2), part(0, 2, 3)]);
    assert_eq!(*result, (7, vec![b"ab".to_vec(), b"de".to_vec(), b"bc".to_vec(), b"abcde".to_vec()]));
    Ok(())
}

#[test]
fn a_busy_device_slot_does_not_block_refill_or_reorder_the_table() -> VortexResult<()> {
    let roots = (0..9).map(|i| Cell::read(part(i, 4, 1), |b| Ok(Step::Ready(b[0], 1)))).collect::<Vec<_>>();
    let root = Cell::read(roots, |parts| Ok(Step::Ready(parts.map(|p| *p).collect::<Vec<_>>(), 9)));
    let (send, recv) = mpsc::channel();
    let recv = Mutex::new(recv);
    let active = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    let calls = AtomicUsize::new(0);
    let result = load_many(&root, &new_scan_session(), &objects(9), 3, |s| {
        let live = active.fetch_add(1, SeqCst) + 1;
        peak.fetch_max(live, SeqCst);
        let n = calls.fetch_add(1, SeqCst);
        if n < 2 {
            recv.lock().unwrap().recv_timeout(Duration::from_secs(5)).map_err(|_| vortex_err!("no refill"))?;
        } else if n == 3 {
            send.send(()).unwrap();
            send.send(()).unwrap();
        }
        active.fetch_sub(1, SeqCst);
        Ok(ByteBuffer::from(vec![s.object as u8]))
    })?;
    assert_eq!(peak.load(SeqCst), 3);
    assert_eq!(calls.load(SeqCst), 9);
    assert_eq!(*result, (0..9).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn required_failures_keep_the_kind_source_and_cause() {
    let session = new_scan_session();
    let files = objects(2);
    let bad = Cell::<u8>::read(part(1, 20, 2), |_| Err(vortex_err!("bad magic")));
    let root = Cell::<()>::read(bad, |_| panic!("failed input ran its parent"));
    for (reply, expected) in [
        (Ok(ByteBuffer::zeroed(2)), "bad magic"),
        (Ok(ByteBuffer::zeroed(1)), "Short"),
        (Err(vortex_err!("disk error")), "disk error"),
    ] {
        let error = load_many(&root, &session, &files, 2, |_| reply.clone()).unwrap_err().to_string();
        assert!(error.contains(expected) && error.contains("part-1"), "{error}");
    }
}

#[test]
fn empty_more_and_panics_are_named_failures() {
    let empty = Cell::<()>::read(vec![part(0, 0, 1)], |_| Ok(Step::More(vec![])));
    let panic = Cell::<()>::read(part(0, 0, 1), |_| panic!("parser"));
    for (root, kind) in [(empty, "EmptyMore"), (panic, "Lost")] {
        let error = load_many(&root, &new_scan_session(), &objects(1), 1, |_| Ok(ByteBuffer::zeroed(1)))
            .unwrap_err().to_string();
        assert!(error.contains(kind) && error.contains("part-0"), "{error}");
    }
}

#[test]
fn more_can_use_another_revision_but_cannot_read_an_unknown_source() -> VortexResult<()> {
    let mut files = objects(2);
    files[1].name = files[0].name.clone();
    files[1].revision = b"v2".to_vec();
    let root = Cell::read((part(0, 0, 1), None::<Span>), |(a, b)| match b {
        None => Ok(Step::More(part(1, 0, 1))),
        Some(b) => Ok(Step::Ready((a[0], b[0]), 2)),
    });
    let session = new_scan_session();
    let read = |s: Span| Ok(ByteBuffer::from(vec![s.object as u8]));
    assert_eq!(*load_many(&root, &session, &files, 2, read)?, (0, 1));
    let error = load_many(&root, &session, &files[..1], 2, read).unwrap_err().to_string();
    assert!(error.contains("unknown object 1"), "{error}");
    Ok(())
}

#[test]
fn serial_runs_the_same_frontier_and_reports_each_failure() -> VortexResult<()> {
    let files = objects(2);
    let root = Cell::read((part(1, 4, 1), None::<Span>), |(a, b)| match b {
        None => Ok(Step::More(part(1, 8, 1))),
        Some(b) => Ok(Step::Ready(a[0] + b[0], 1)),
    });
    let session = new_scan_session();
    let bind = Bind::new(root.erase(), &session, Some(&files))?;
    let name = Name { object: b"part-1", revision: b"v1" };
    let mut fetch = |n: Name<'_>, s: &Range| {
        assert_eq!(n, name);
        Ok(Bytes(ByteBuffer::from(vec![s.bytes.start as u8])))
    };
    let mut out = Serial::<Engine> { fetch: &mut fetch, clock: &|| 0, pick: None }.run(&bind).unwrap();
    assert_eq!((out.counts.reads, out.counts.bytes, out.counts.recipes), (2, 2, 2));
    let batch = out.batches.pop().unwrap().unwrap();
    let value = batch.value.downcast_ref::<crate::plan::Value>().unwrap();
    assert_eq!(value.downcast_ref::<u8>(), Some(&12));
    let span = Range::new(name.source(), 4..5);
    for (failure, label) in [
        (Failure::Dropped(span), "Dropped"),
        (Failure::Stuck(0..1, "bad wait"), "Stuck"),
        (Failure::Lost(0..1), "Lost"),
    ] {
        let error = bind.failure(failure).to_string();
        assert!(error.contains(label), "{error}");
    }
    Ok(())
}
