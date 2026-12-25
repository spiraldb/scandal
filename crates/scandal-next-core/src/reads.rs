//! A pinned object has one ordered set of disjoint extents across all regions.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::mem;
use std::sync::{Arc, Mutex, OnceLock};

use crate::block::Request;
use crate::region::Error;
use crate::scan::{Device, EventCount, Scan, Stage};
use crate::{Bank, ScanId, Span, Teller, Who};

pub type Budget = Arc<Mutex<Bank>>;

pub(crate) struct Charge {
    bank: Budget,
    bytes: usize,
}

impl Charge {
    pub fn new(bank: &Budget, bytes: usize) -> Self {
        Self { bank: bank.clone(), bytes }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.bank.lock().unwrap_or_else(|e| e.into_inner()).give(self.bytes, &mut vec![]);
    }
}

pub(crate) struct Backing {
    data: Arc<[u8]>,
    _charge: Charge,
}

pub(crate) struct Extent {
    span: Span,
    users: Mutex<Vec<Request>>,
    made: OnceLock<Result<Backing, Error>>,
}

pub(crate) struct Landing(Arc<Extent>, Result<Backing, Error>);

/// An owned flight. A device that drops it reports a failed read.
pub struct Read {
    extent: Arc<Extent>,
    charge: Option<Charge>,
    scan: ScanId,
    landed: Arc<Stage<Landing>>,
    epoch: Arc<EventCount>,
}

impl Read {
    pub fn span(&self) -> Span { self.extent.span }

    fn complete(&mut self, data: Result<Arc<[u8]>, Error>) {
        if let Some(charge) = self.charge.take() {
            let bank = charge.bank.clone();
            let result = data.and_then(|data| {
                if data.len() as u64 != self.span().len() { return Err(u32::MAX); }
                Ok(Backing { data, _charge: charge })
            });
            self.landed.push(Landing(self.extent.clone(), result));
            let ended = {
                let mut bank = bank.lock().unwrap_or_else(|e| e.into_inner());
                bank.account(self.scan).landed(&mut vec![]);
                bank.ended(self.scan)
            };
            if ended { drop(self.landed.take()); }
            self.epoch.notify();
        }
    }
}

impl Drop for Read {
    fn drop(&mut self) { self.complete(Err(u32::MAX)); }
}

#[derive(Default)]
pub(crate) struct Reads(HashMap<u32, BTreeMap<u64, Arc<Extent>>>);

impl Reads {
    fn cover(&mut self, span: Span, issue: &mut Vec<Arc<Extent>>) -> Vec<Arc<Extent>> {
        let object = self.0.entry(span.object).or_default();
        let mut parts = vec![];
        let mut start = span.start;
        while start < span.end {
            if let Some((_, found)) = object.range(..=start).next_back() && found.span.end > start {
                start = found.span.end;
                parts.push(found.clone());
            } else {
                let end = object.range(start..).next().map_or(span.end, |(&next, _)| next.min(span.end));
                let extent = Arc::new(Extent {
                    span: Span::new(span.object, start, end), users: Mutex::default(), made: OnceLock::new(),
                });
                object.insert(start, extent.clone());
                issue.push(extent.clone());
                parts.push(extent);
                start = end;
            }
        }
        parts
    }

    fn remove(&mut self, extent: &Arc<Extent>) {
        let span = extent.span;
        if let Some(map) = self.0.get_mut(&span.object) {
            map.remove(&span.start);
        }
    }

    fn evict(&mut self) -> Vec<Arc<Extent>> {
        self.0.values_mut().flat_map(|map| map.extract_if(.., |_, e| {
            e.made.get().is_some() && Arc::strong_count(e) == 1
        }).map(|(_, e)| e)).collect()
    }
}

pub(crate) struct Bytes {
    span: Span,
    parts: Vec<Arc<Extent>>,
}

impl Bytes {
    pub fn slice(&self) -> Cow<'_, [u8]> {
        let mut slices = self.parts.iter().map(|part| {
            let start = part.span.start;
            let lo = self.span.start.max(start) - start;
            let hi = self.span.end.min(part.span.end) - start;
            &part.made.get().unwrap().as_ref().unwrap().data[lo as usize..hi as usize]
        });
        if self.parts.len() == 1 { return Cow::Borrowed(slices.next().unwrap()); }
        Cow::Owned(slices.flatten().copied().collect())
    }
}

impl Scan {
    pub(crate) fn evict(&self) -> bool {
        let dead = self.reads.lock().unwrap().evict();
        !dead.is_empty()
    }

    pub fn land(&self, mut read: Read, bytes: Result<Arc<[u8]>, Error>, _now_ns: u64) {
        read.complete(bytes);
    }

    fn supply(&self, request: Request, error: Option<Error>) {
        if let Some(block) = request.block.upgrade() {
            block.receive(request.at, error, self);
        }
    }

    pub(crate) fn settle(&self, Landing(extent, data): Landing) {
        let error = data.as_ref().err().copied();
        if error.is_some() { self.reads.lock().unwrap().remove(&extent); }
        let users = {
            let mut users = extent.users.lock().unwrap();
            let _ = extent.made.set(data);
            mem::take(&mut *users)
        };
        for user in users { self.supply(user, error); }
    }

    fn attach(&self, req: Request, parts: Vec<Arc<Extent>>) {
        let Some(block) = req.block.upgrade() else { return };
        {
            let mut wait = block.wait.lock().unwrap();
            let state = wait.state(req.at);
            state.lacks += parts.len();
            state.bytes.push(Bytes { span: req.span, parts: parts.clone() });
        }
        for part in parts {
            let mut users = part.users.lock().unwrap();
            if let Some(result) = part.made.get() {
                drop(users);
                self.supply(req.clone(), result.as_ref().err().copied());
            } else {
                users.push(req.clone());
            }
        }
        self.supply(req, None);
    }

    pub(crate) fn issue(&self, requests: Vec<Request>, worker: usize, dev: &mut dyn Device, allow_debt: bool) -> bool {
        let mut pending = mem::take(&mut *self.refused.lock().unwrap());
        let active = !requests.is_empty();
        let requests = requests.into_iter().filter(|r| r.block.upgrade().is_some_and(|b| self.wanted(&b))).collect::<Vec<_>>();
        if active {
            let mut reads = self.reads.lock().unwrap();
            let bindings: Vec<_> = requests.into_iter().filter(|r| r.block.strong_count() > 0)
                .map(|r| { let parts = reads.cover(r.span, &mut pending); (r, parts) }).collect();
            drop(reads);
            for (req, parts) in bindings { self.attach(req, parts); }
        }
        if pending.is_empty() { return active; }
        let head = self.head();
        let mut candidates = vec![];
        for extent in pending {
            let users = extent.users.lock().unwrap().clone();
            let pos = users.iter().filter(|u| u.block.upgrade().is_some_and(|b| self.wanted(&b)))
                .map(|u| u.row).min();
            if let Some(pos) = pos {
                candidates.push((pos, extent));
            } else {
                let mut reads = self.reads.lock().unwrap();
                if Arc::strong_count(&extent) == 2 {
                    reads.remove(&extent);
                } else {
                    // A covering ask can already pin this extent before it joins the users.
                    drop(reads);
                    self.refused.lock().unwrap().push(extent);
                }
            }
        }
        candidates.sort_by_key(|(pos, _)| *pos);
        let mut packet = vec![];
        for retry in [false, true] {
            let mut bank = self.bank.lock().unwrap();
            let mut account = bank.account(self.id);
            candidates.retain(|(pos, extent)| {
                let debt = allow_debt && head.is_some_and(|h| *pos <= h);
                let size = extent.span.len() as usize;
                if account.fly(size, 0, debt, Who(worker as u64)).is_err() { return true; }
                packet.push(Read {
                    extent: extent.clone(), charge: Some(Charge::new(&self.bank, size)),
                    scan: self.id, landed: self.landed.clone(), epoch: self.epoch.clone(),
                });
                false
            });
            drop(bank);
            if candidates.is_empty() || retry || !self.evict() { break; }
        }
        if !candidates.is_empty() {
            self.refused.lock().unwrap().extend(candidates.into_iter().map(|(_, e)| e));
        }
        if packet.is_empty() { return active; }
        dev.submit(packet);
        true
    }
}
