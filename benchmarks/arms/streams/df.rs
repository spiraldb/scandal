use super::*;
use futures::stream::BoxStream;
use object_store::{
    self, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, local, path::Path as ObjectPath,
};
use parking_lot::Mutex;
use scandal_next::values::Store;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
#[derive(Debug, Default)]
struct Counts {
    live: AtomicU64,
    peak: AtomicU64,
    calls: AtomicU64,
    bytes: AtomicU64,
}
struct Finish<'a>(&'a Counts);
impl Drop for Finish<'_> {
    fn drop(&mut self) {
        self.0.live.fetch_sub(1, Relaxed);
    }
}
#[derive(Debug)]
struct CountingObjectStore {
    inner: local::LocalFileSystem,
    delay: Duration,
    rate: f64,
    until: Mutex<Instant>,
    counts: Arc<Counts>,
}
impl std::fmt::Display for CountingObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "count")
    }
}
#[async_trait::async_trait]
impl ObjectStore for CountingObjectStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let c = &self.counts;
        if std::env::var_os("TRACE_STREAM").is_some() {
            let method = if options.head { "HEAD" } else { "GET" };
            eprintln!(
                "{method} {:?} {location} {:?}",
                Instant::now(),
                options.range
            );
        }
        c.peak.fetch_max(c.live.fetch_add(1, Relaxed) + 1, Relaxed);
        let _finish = Finish(c);
        c.calls.fetch_add(1, Relaxed);
        tokio::time::sleep(self.delay).await;
        let head = options.head;
        let result = self.inner.get_opts(location, options).await?;
        if !head {
            let len = result.range.end - result.range.start;
            c.bytes.fetch_add(len, Relaxed);
            let until = {
                let mut end = self.until.lock();
                *end = (*end).max(Instant::now()) + Duration::from_secs_f64(len as f64 / self.rate);
                *end
            };
            tokio::time::sleep_until(until.into()).await;
        }
        Ok(result)
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

pub(super) async fn run(args: Args, n: usize) -> Result<()> {
    let store = Store::with_workers(256 << 20, 8);
    let counts = Arc::new(Counts::default());
    let root = std::env::var_os("DELAY_ROOT");
    let delay = std::env::var("LINK_MS").map_or(30, |v| v.parse().unwrap());
    let rate = std::env::var("LINK_RATE").map_or(104857600., |v| v.parse().unwrap());
    let contexts = futures::future::try_join_all((0..n).map(|_| {
        let server = root.as_ref().map(|r| {
            Arc::new(CountingObjectStore {
                inner: local::LocalFileSystem::new_with_prefix(r).unwrap(),
                counts: Arc::clone(&counts),
                delay: Duration::from_millis(delay),
                rate,
                until: Mutex::new(Instant::now()),
            })
        });
        context(
            &args,
            &args.engines[0],
            None,
            Some(Arc::clone(&store)),
            server.map(|s| s as Arc<dyn ObjectStore>),
        )
    }))
    .await?;
    let queries: Arc<Vec<_>> = Arc::new(
        args.sql
            .split("-- ")
            .skip(1)
            .map(|s| {
                let (q, sql) = s.trim().split_once('\n').unwrap();
                (q.to_string(), sql.trim_end_matches(';').to_string())
            })
            .collect(),
    );
    counts.peak.store(0, Relaxed);
    counts.calls.store(0, Relaxed);
    counts.bytes.store(0, Relaxed);
    println!("begin,{},{}", cpu_ns() / 1000, store.hits());
    let tasks: Vec<_> = contexts
        .into_iter()
        .enumerate()
        .map(|(id, ctx)| {
            let queries = Arc::clone(&queries);
            tokio::spawn(async move {
                for j in 0..queries.len() {
                    let (q, sql) = &queries[(id + j * (1 + id / queries.len())) % queries.len()];
                    let t = Instant::now();
                    if std::env::var_os("TRACE_STREAM").is_some() {
                        eprintln!("QUERY {q} {t:?}");
                    }
                    let batches = ctx.sql(sql).await?.collect().await?;
                    let elapsed = t.elapsed().as_micros();
                    let answer = rows(&batches)?;
                    println!("query,{id},{q},{elapsed},{}", answer.len());
                    answer.write(format!("{id}-{q}.out").into())?;
                }
                Ok::<_, DataFusionError>(())
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap()?;
    }
    println!(
        "end,{},{},{},{},{}",
        cpu_ns() / 1000,
        store.hits(),
        counts.peak.load(Relaxed),
        counts.calls.load(Relaxed),
        counts.bytes.load(Relaxed)
    );
    Ok(())
}
