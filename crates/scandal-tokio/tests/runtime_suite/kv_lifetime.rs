//! Compare backend ownership to the host ledger across a suspended lookup.
use super::*;
use scandal::cache::{CacheKey, KvCache, ReadOnlyPolicy, ScanKvCache};
use scandal::host::MemoryObjectDriver;

#[derive(Debug, Default)]
struct Probe {
    calls: AtomicUsize,
    first: Arc<AtomicUsize>,
    resume: Notify,
}

struct Owner(Arc<AtomicUsize>);
impl AsRef<[u8]> for Owner {
    fn as_ref(&self) -> &[u8] {
        b"abcdefgh-extra-private-storage"
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl KvCache for Probe {
    fn get(&self, _: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first.fetch_add(1, Ordering::SeqCst);
                let first = Bytes::from_owner(Owner(self.first.clone()));
                return Ok(Some(ByteBuffer::from(first.slice(..8))));
            }
            self.resume.notified().await;
            Ok(Some(ByteBuffer::copy_from(b"ijk")))
        })
    }
    fn put(
        &self,
        _: CacheKey,
        _: ByteBuffer,
        _: Option<u64>,
        _: u8,
    ) -> BoxFuture<'_, VortexResult<()>> {
        panic!("read only")
    }
}

#[test]
fn a_cross_block_probe_owns_only_one_transient_block() -> VortexResult<()> {
    block_on_rt(async {
        for (limit, cancel) in [(9, false), (10, true), (10, false)] {
            let accountant = StrictHostAccountant::new(limit);
            let backend = Arc::new(Probe::default());
            let kv = ScanKvCache::new(backend.clone()).with_policy(Arc::new(ReadOnlyPolicy::new()));
            let rt = ScanRuntime::builder()
                .with_accountant(accountant.clone())
                .with_memory_budget_bytes(16)
                .with_block_cache_tiered(16, 16, 8)
                .with_kv_cache(Arc::new(kv))
                .build();
            let io = rt.scheduler();
            let driver = YieldingAsyncDriver::new(0);
            let id = rt
                .register_custom_object(
                    ObjectSpec::new(ObjectIdentity::immutable("span", "1"), 1, None, Some(11)),
                    driver.clone(),
                )
                .expect("compatible scheduler");
            driver.insert(id, Bytes::from_static(b"abcdefghijk"));
            let scope = io.scope();
            let mut b = ReadBatchBuilder::default();
            b.add_fetch(ReadTarget::new(id, ByteRead::range(7, 2)));
            let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            let mut task = rt.io_router().execute_read_with_scheduler(read, Some(io));
            if limit == 10 {
                assert!(futures::poll!(&mut task).is_pending());
                assert_eq!(backend.calls.load(Ordering::SeqCst), 2);
                assert_eq!(backend.first.load(Ordering::SeqCst), 0);
                assert_eq!(accountant.reserved_bytes(), 5);
                assert_eq!(accountant.peak_bytes(), 10);
                backend.resume.notify_one();
            }
            if cancel {
                drop(task);
                assert_eq!(accountant.reserved_bytes(), 2);
                drop(ack);
                assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
            } else {
                ack.complete(task.await);
                let ReadBatchStep::Ready(Ok(buffers)) = batch.poll() else {
                    panic!("missing bytes")
                };
                assert_eq!(buffers[0].as_host().as_slice(), b"hi");
                assert_eq!(driver.physical_reads(), usize::from(limit == 9));
                assert_eq!(
                    backend.calls.load(Ordering::SeqCst),
                    if limit == 9 { 0 } else { 2 }
                );
            }
            let _ = rt.clear_caches();
            assert_eq!(accountant.reserved_bytes(), 0);
            assert_eq!(accountant.underflows(), 0);
        }
        Ok(())
    })
}

#[test]
fn a_sync_route_stays_local_when_the_pump_changes_driver_mode() -> VortexResult<()> {
    block_on_rt(async {
        let backend = Arc::new(Probe::default());
        let kv = ScanKvCache::new(backend.clone()).with_policy(Arc::new(ReadOnlyPolicy::new()));
        let rt = ScanRuntime::builder()
            .without_block_cache()
            .with_kv_cache(Arc::new(kv))
            .build();
        let driver = Arc::new(MemoryObjectDriver::new());
        let id = rt
            .register_custom_object(
                ObjectSpec::new(ObjectIdentity::immutable("local", "1"), 1, None, Some(8)),
                driver.clone(),
            )
            .expect("compatible scheduler");
        driver.insert(id, Bytes::from_static(b"12345678"));
        let io = rt.scheduler();
        let scope = io.scope();
        for mixed in [false, true] {
            if mixed {
                let _ = rt
                    .register_custom_object(
                        ObjectSpec::nvme("remote", Some(1)),
                        YieldingAsyncDriver::new(1),
                    )
                    .expect("compatible scheduler");
            }
            let mut b = ReadBatchBuilder::default();
            b.add_fetch(ReadTarget::new(id, ByteRead::range(0, 8)));
            let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
            assert_eq!(rt.io_router().mode().is_synchronous(), !mixed);
            rt.pump().kick();
            // No await on this thread. A background handoff would still be pending.
            assert!(!rt.pump().is_background_active());
            let ReadBatchStep::Ready(Ok(buffers)) = batch.poll() else {
                panic!("missing local bytes")
            };
            assert_eq!(buffers[0].as_host().as_slice(), b"12345678");
        }
        assert_eq!(driver.total_gets(), 2);
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        Ok(())
    })
}

#[test]
fn a_driver_view_cannot_pin_its_owner_after_route_retirement() -> VortexResult<()> {
    block_on_rt(async {
        for expanded in [false, true] {
            for sync in [false, true] {
                let accountant = StrictHostAccountant::new(9);
                let mut builder = ScanRuntime::builder()
                    .with_accountant(accountant.clone())
                    .with_memory_budget_bytes(16);
                if expanded {
                    builder = builder.with_block_cache_tiered(16, 16, 8);
                }
                let rt = builder.build();
                let driver = Arc::new(MemoryObjectDriver::new());
                let data = Arc::new(AtomicUsize::new(1));
                let source = Bytes::from_owner(Owner(data.clone()));
                let lease = rt
                    .register_custom_object_leased(
                        ObjectSpec::new(
                            ObjectIdentity::immutable("owned", "v"),
                            1,
                            None,
                            Some(source.len() as u64),
                        ),
                        driver.clone(),
                    )
                    .expect("compatible scheduler");
                driver.insert(lease.id(), source);
                let io = rt.scheduler();
                let scope = io.scope();
                let mut b = ReadBatchBuilder::default();
                b.add_fetch(ReadTarget::new(lease.id(), ByteRead::range(2, 1)));
                let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
                let (read, ack) = io.issue_reads(None, 1).next().unwrap();
                ack.complete(if sync {
                    rt.io_router().execute_read_sync(&read).unwrap()
                } else {
                    rt.io_router().execute_read(read).await
                });
                let ReadBatchStep::Ready(Ok(buffers)) = batch.poll() else {
                    panic!("missing input")
                };
                assert_eq!(driver.total_bytes(), if expanded { 8 } else { 1 });
                drop(lease);
                assert_eq!(data.load(Ordering::SeqCst), 0);
                assert_eq!(buffers[0].as_host().as_slice(), b"c");
                assert_eq!(accountant.reserved_bytes(), if expanded { 9 } else { 1 });
                assert_eq!(rt.clear_caches(), if expanded { 8 } else { 0 });
                assert_eq!(accountant.reserved_bytes(), 1);
                drop(buffers);
                assert_eq!(accountant.reserved_bytes(), 0);
            }
        }
        Ok(())
    })
}

#[test]
fn warm_async_block_completes_during_kick() -> VortexResult<()> {
    block_on_rt(async {
        let rt = ScanRuntime::builder()
            .with_block_cache_tiered(32, 32, 8)
            .build();
        let remote = YieldingAsyncDriver::new(1);
        let id = rt
            .register_custom_object(
                ObjectSpec::new(ObjectIdentity::immutable("remote", "1"), 1, None, Some(8)),
                remote.clone(),
            )
            .expect("compatible scheduler");
        remote.insert(id, Bytes::from_static(b"abcdefgh"));
        let io = rt.scheduler();
        for warm in [false, true] {
            let scope = io.scope();
            let mut b = ReadBatchBuilder::default();
            b.add_fetch(ReadTarget::new(id, ByteRead::range(1, 6)));
            let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
            if warm {
                rt.pump().kick();
                assert!(!rt.pump().is_background_active());
            } else {
                let (read, ack) = io.issue_reads(None, 1).next().unwrap();
                ack.complete(
                    rt.io_router()
                        .execute_read_with_scheduler(read, Some(io))
                        .await,
                );
            }
            let ReadBatchStep::Ready(Ok(buffers)) = batch.poll() else {
                panic!("expected a completed read");
            };
            assert_eq!(buffers[0].as_host().as_slice(), b"bcdefg");
        }
        assert_eq!(remote.physical_reads(), 1);
        assert_eq!(rt.block_cache_hits(), 1);
        Ok(())
    })
}
