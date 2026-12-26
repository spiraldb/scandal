//! Immutable, memory-backed range GETs. One event loop shares the link.
//! The simulator clock and thread belong to the store, outside both engines.
use std::fmt;
use std::sync::{Arc,Mutex,mpsc};
use std::thread;
use std::time::{Duration,Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self,BoxStream};
use object_store::path::Path;
use object_store::{CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result};
use tokio::sync::{Semaphore,oneshot};

use super::wire::Wire;

type Request = (u64,u64,oneshot::Sender<()>);

#[derive(Debug)]
pub struct Store {
    data: Arc<Vec<Bytes>>,
    permits: Semaphore,
    tx: mpsc::Sender<Request>,
    pub events: Mutex<Vec<[u64;6]>>,
    pub epoch: Instant,
    profile: String,
}

fn serve(rx: mpsc::Receiver<Request>, epoch: Instant, disk: bool) {
    let mut w = Wire::default();
    w.disk = disk;
    let mut replies = vec![];
    loop {
        let next = w.next();
        let now = epoch.elapsed().as_nanos() as u64;
        if next <= now {
            for id in w.advance(next) {
                let tx: &mut Option<oneshot::Sender<()>> = &mut replies[id];
                let _ = tx.take().unwrap().send(());
            }
            continue;
        }
        match rx.recv_timeout(Duration::from_nanos(next-now)) {
            Ok((first,n,tx)) => {
                w.add(first,n,replies.len());
                replies.push(Some(tx));
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(_) => break,
        }
    }
}

impl Store {
    pub fn new(data: Arc<Vec<Bytes>>, slots: usize, profile: &str) -> Arc<Self> {
        let epoch = Instant::now();
        let (tx,rx) = mpsc::channel();
        let disk = profile == "disk";
        thread::spawn(move || serve(rx,epoch,disk));
        Arc::new(Self { data,permits:Semaphore::new(slots),tx,events:Mutex::default(),epoch,profile:profile.into() })
    }

    pub fn meta(&self, i: usize) -> ObjectMeta {
        ObjectMeta { location:Path::from(i.to_string()),last_modified:Default::default(),
            size:self.data[i].len() as u64,e_tag:None,version:None }
    }

    pub fn full(&self) -> bool { self.permits.available_permits()==0 }
    pub fn now(&self) -> u64 { self.epoch.elapsed().as_nanos() as u64 }

    fn latency(&self, file: usize, offset: u64, trailer: bool) -> u64 {
        let mut k = (offset ^ ((file as u64+1)<<40)).wrapping_mul(0x9e3779b97f4a7c15);
        k ^= k >> 31;
        match self.profile.as_str() {
            "disk" => 100_000,
            "head" if file == 0 && trailer => 200_000_000,
            "64" | "256" if k.is_multiple_of(100) => 200_000_000,
            _ => 30_000_000,
        }
    }
}

impl fmt::Display for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("memory link") }
}

#[async_trait]
impl ObjectStore for Store {
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        let i = path.as_ref().parse::<usize>().unwrap();
        let Some(GetRange::Bounded(range)) = opts.range else { unreachable!() };
        let meta = self.meta(i);
        let n = range.end-range.start;
        let latency = self.latency(i,range.start,range.end==meta.size);
        let _permit = self.permits.acquire().await.unwrap();
        let start = self.now();
        let (tx,rx) = oneshot::channel();
        self.tx.send((start+latency,n,tx)).unwrap();
        rx.await.unwrap();
        let end = self.now();
        self.events.lock().unwrap().push([start,end,i as u64,range.start,n,latency]);
        let bytes = self.data[i].slice(range.start as usize..range.end as usize);
        let payload = GetResultPayload::Stream(Box::pin(stream::once(async move { Ok(bytes) })));
        Ok(GetResult { meta,range,payload,attributes:Default::default(),extensions:Default::default() })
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
