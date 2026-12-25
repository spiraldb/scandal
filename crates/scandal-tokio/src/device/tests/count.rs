use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result};

use super::*;

pub(super) struct Count {
    pub inner: Arc<dyn ObjectStore>,
    pub gets: AtomicUsize,
    pub stop: Mutex<Option<Remote<Flight>>>,
}

impl fmt::Display for Count {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("count GETs") }
}
impl fmt::Debug for Count {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { fmt::Display::fmt(self,f) }
}

#[async_trait]
impl ObjectStore for Count {
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        self.gets.fetch_add(1, Relaxed);
        drop(self.stop.lock().unwrap().take());
        self.inner.get_opts(path, opts).await
    }

    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> { unreachable!() }
    async fn put_multipart_opts(&self, _: &Path, _: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        unreachable!()
    }
    fn delete_stream(&self, _: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        unreachable!()
    }
    fn list(&self, _: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> { unreachable!() }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> { unreachable!() }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> { unreachable!() }
}

#[tokio::test(start_paused = true)]
async fn stop_inside_first_get_prevents_remaining_dispatch() {
    let (store, meta) = store().await;
    let (send, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let dev = Remote::new(Handle::current(),store.clone(),[(source(1),meta)],Instant::now(),
        move |p: Packet<Flight>| send.send(p).unwrap());
    dev.submit_flights(wave(&mut core()));
    *store.stop.lock().unwrap() = Some(dev);
    let mut count = 0;
    while let Some(packet) = rx.recv().await {
        for (_,l) in packet {
            assert!(matches!(l.result,Err(Error::Cancelled)));
            count += 1;
        }
    }
    assert_eq!(count,64);
    assert_eq!(store.gets.load(Relaxed),1);
}
