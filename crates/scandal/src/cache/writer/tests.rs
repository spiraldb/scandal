//! Exercise the lifetime of a write independently of queue membership.
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Waker};

use futures::future::{BoxFuture, pending};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use super::{CacheWriteDriver, CacheWriteJob, CacheWritePayload, CacheWriteSink};
use crate::cache::{CacheKey, CacheNamespace, KvCache, KvCacheStats};
use crate::kernel::RowSet;

fn raw(bytes: usize) -> CacheWriteJob {
    CacheWriteJob::new(
        CacheKey::new(CacheNamespace::Block, [1; 32]),
        CacheWritePayload::Raw(ByteBuffer::full(7, bytes)),
        None,
        0,
    )
}

#[derive(Debug, Default)]
struct Backend(AtomicUsize);

impl KvCache for Backend {
    fn get(&self, _: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>> {
        Box::pin(pending())
    }
    fn put(
        &self,
        _: CacheKey,
        bytes: ByteBuffer,
        _: Option<u64>,
        _: u8,
    ) -> BoxFuture<'_, VortexResult<()>> {
        let n = self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if n == 0 {
                pending::<()>().await;
            }
            assert_eq!(bytes.len(), 8);
            if n == 1 {
                return Err(vortex_err!("injected backend failure"));
            }
            Ok(())
        })
    }
}

#[test]
fn a_pending_put_owns_credit_even_after_dequeue_and_refunds_on_cancel() {
    for background in [true, false] {
        for (jobs, bytes) in [(1, 16), (2, 8)] {
            let sink = Arc::new(CacheWriteSink::new(jobs, bytes));
            let stats = Arc::new(KvCacheStats::new());
            let backend = Arc::new(Backend::default());
            let mut cx = Context::from_waker(Waker::noop());
            assert!(sink.try_enqueue(raw(8), &stats));
            let mut driver: BoxFuture<'_, ()> = if background {
                Box::pin(CacheWriteDriver::run(
                    sink.clone(),
                    backend.clone(),
                    stats.clone(),
                    4,
                ))
            } else {
                Box::pin(CacheWriteDriver::drain_all_pending(
                    &sink,
                    backend.as_ref(),
                    &stats,
                ))
            };
            assert!(driver.as_mut().poll(&mut cx).is_pending());
            assert_eq!(backend.0.load(Ordering::SeqCst), 1);
            assert_eq!((sink.pending_jobs(), sink.pending_bytes()), (1, 8));
            assert!(!sink.try_enqueue_with(1, &stats, || panic!("unfunded factory")));
            drop(driver);
            assert_eq!((sink.pending_jobs(), sink.pending_bytes()), (0, 0));
            for _ in 0..2 {
                assert!(sink.try_enqueue(raw(8), &stats));
                let run = CacheWriteDriver::drain_all_pending(&sink, backend.as_ref(), &stats);
                assert!(std::pin::pin!(run).poll(&mut cx).is_ready());
                assert_eq!((sink.pending_jobs(), sink.pending_bytes()), (0, 0));
            }
            assert_eq!(stats.writes_failed.load(Ordering::SeqCst), 1);
            assert_eq!(stats.writes_completed.load(Ordering::SeqCst), 1);
            assert_eq!(stats.writes_dropped_full.load(Ordering::SeqCst), 1);
        }
    }
}

#[test]
fn factory_reentry_close_and_encoding_growth_cannot_overcommit_the_sink() {
    let sink = CacheWriteSink::new(1, 32);
    let stats = KvCacheStats::new();
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            sink.try_enqueue_with(4, &stats, || {
                assert!(!sink.try_enqueue_with(1, &stats, || panic!("reentrant allocation")));
                panic!("factory");
            })
        }))
        .is_err()
    );
    assert_eq!((sink.pending_jobs(), sink.pending_bytes()), (0, 0));
    assert!(!sink.try_enqueue_with(1, &stats, || raw(33)));
    let mut job = raw(1);
    job.payload = CacheWritePayload::RowSet(RowSet::indexed(Arc::from([1, 3])).unwrap());
    assert!(!sink.try_enqueue(job, &stats));
    let backend = Backend::default();
    let run = CacheWriteDriver::drain_all_pending(&sink, &backend, &stats);
    assert!(
        std::pin::pin!(run)
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );
    assert_eq!(backend.0.load(Ordering::SeqCst), 0);
    assert!(!sink.try_enqueue_with(8, &stats, || {
        sink.close();
        raw(8)
    }));
    assert_eq!((sink.pending_jobs(), sink.pending_bytes()), (0, 0));
    assert_eq!(stats.writes_dropped_full.load(Ordering::SeqCst), 4);
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn scoped_writer_retirement_cancels_a_stalled_put_and_preserves_shared_queue() {
    for cancel_shutdown in [false, true] {
        let backend = Arc::new(Backend::default());
        let cache = crate::cache::ScanKvCache::new(backend.clone());
        let sink = cache.write_sink();
        let stats = cache.stats_ref();
        let guard = cache
            .spawn_scoped_background_writer_with_concurrency(&tokio::runtime::Handle::current(), 1);
        assert!(sink.try_enqueue(raw(8), stats));
        for _ in 0..32 {
            if backend.0.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(backend.0.load(Ordering::SeqCst), 1);
        if cancel_shutdown {
            let mut shutdown = Box::pin(guard.shutdown());
            assert!(futures::poll!(&mut shutdown).is_pending());
            drop(shutdown);
        } else {
            drop(guard);
        }
        for _ in 0..32 {
            if sink.pending_jobs() == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!((sink.pending_jobs(), sink.pending_bytes()), (0, 0));
        assert!(!sink.is_closed());
        let next = cache.spawn_scoped_background_writer(&tokio::runtime::Handle::current());
        for _ in 0..2 {
            assert!(sink.try_enqueue(raw(8), stats));
        }
        next.shutdown().await;
        assert_eq!(backend.0.load(Ordering::SeqCst), 3);
        assert_eq!((sink.pending_jobs(), sink.pending_bytes()), (0, 0));
        assert_eq!(stats.writes_completed.load(Ordering::SeqCst), 1);
    }
}
