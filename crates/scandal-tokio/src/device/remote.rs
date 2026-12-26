use std::collections::HashMap;

use futures::stream::{FuturesUnordered, StreamExt};
use object_store::{GetOptions, GetRange};
use tokio::sync::watch;

use super::*;

pub struct Remote<T = Read> {
    runtime: Handle,
    routes: Arc<Routes>,
    epoch: Instant,
    land: Return<T>,
    end: watch::Sender<()>,
}

struct Routes {
    store: Arc<dyn ObjectStore>,
    objects: HashMap<Source, ObjectMeta>,
}

impl Routes {
    async fn get(&self, span: Span) -> Result<Data, Error> {
        let meta = self.objects.get(&span.source).ok_or(Error::Missing)?;
        let options = GetOptions {
            range: Some(GetRange::Bounded(span.bytes.clone())),
            if_match: meta.e_tag.clone(),
            version: meta.version.clone(),
            ..Default::default()
        };
        let response = self.store.get_opts(&meta.location, options).await
            .map_err(|e| Error::Store(Arc::new(e)))?;
        let actual = &response.meta;
        if (meta.e_tag.is_some() && actual.e_tag != meta.e_tag)
            || (meta.version.is_some() && actual.version != meta.version)
            || actual.size != meta.size
            || response.range.start != span.bytes.start
            || response.range.end > span.bytes.end
            || response.range.end < response.range.start
        {
            return Err(Error::InvalidResponse);
        }
        let len = response.range.end - response.range.start;
        let bytes = response.bytes().await.map_err(|e| Error::Store(Arc::new(e)))?;
        if bytes.len() as u64 != len { return Err(Error::InvalidResponse); }
        Ok(Data(Storage::Store(bytes)))
    }
}

// Constructed before spawn so even a runtime that never polls the task
// returns ownership. Only removing a token disarms its fallback.
struct Pending<T> {
    reads: Vec<Option<T>>,
    epoch: Instant,
    land: Return<T>,
    end: watch::Receiver<()>,
}

impl<T> Drop for Pending<T> {
    fn drop(&mut self) {
        let error = if self.end.has_changed().is_err() { Error::Cancelled } else { Error::Dropped };
        let now_ns = now(self.epoch);
        let packet: Packet<_> = self.reads.drain(..).flatten().map(|read| {
            (read, Landing { result: Err(error.clone()), now_ns })
        }).collect();
        if !packet.is_empty() { (self.land)(packet); }
    }
}

impl<T: Token> Pending<T> {
    async fn run(mut self, routes: Arc<Routes>) {
        let end = self.end.clone();
        let gets = FuturesUnordered::new();
        for (i, read) in self.reads.iter().enumerate() {
            let span = read.as_ref().unwrap().span().clone();
            let routes = &routes;
            let end = &end;
            gets.push(async move {
                // A single poll may start the whole turn. Stop even if a
                // previous GET closed the scan inside that same poll.
                if end.has_changed().is_err() {
                    return (i, Err(Error::Cancelled));
                }
                (i, routes.get(span).await)
            });
        }
        let mut packets = gets.ready_chunks(self.reads.len());
        loop {
            tokio::select! {
                biased;
                _ = self.end.changed() => break,
                ready = packets.next() => {
                    let Some(ready) = ready else { break };
                    let now_ns = now(self.epoch);
                    let packet = ready.into_iter().map(|(i,result)| {
                        (self.reads[i].take().unwrap(), Landing { result, now_ns })
                    }).collect();
                    (self.land)(packet);
                }
            }
        }
    }
}

impl<T: Token> Remote<T> {
    /// Supply listing metadata for each exact source. The store client owns
    /// retry and timeout policy. Unversioned objects must be immutable.
    pub fn new(
        runtime: Handle,
        store: Arc<dyn ObjectStore>,
        objects: impl IntoIterator<Item = (Source, ObjectMeta)>,
        epoch: Instant,
        land: impl Fn(Packet<T>) + Send + Sync + 'static,
    ) -> Self {
        let routes = Arc::new(Routes { store, objects: objects.into_iter().collect() });
        Self { runtime, routes, epoch, land: Arc::new(land), end: watch::channel(()).0 }
    }

    fn enqueue(&self, reads: Vec<T>) {
        if reads.is_empty() { return; }
        let pending = Pending {
            reads: reads.into_iter().map(Some).collect(),
            epoch: self.epoch, land: self.land.clone(), end: self.end.subscribe(),
        };
        self.runtime.spawn(pending.run(self.routes.clone()));
    }
}

impl Device for Remote {
    fn submit<'n>(&mut self, reads: Vec<Read>, _: &'n dyn Fn(Source) -> Option<scandal_next_core::seam::Name<'n>>) { self.enqueue(reads); }
}

impl Remote<Flight> {
    pub fn submit_flights(&self, reads: Vec<Flight>) { self.enqueue(reads); }
}
