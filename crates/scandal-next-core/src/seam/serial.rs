//! The serial reference core as one call: [`Stepped`] taken to the end, with reads that land when
//! they are issued or one at a time in a given order.

use std::ops::Range;

pub use super::step::Stepped;
use super::{Batch, Failure, Frontier, Kinds, Name, Read, Span};

/// What a run did. `hits` are asks that found their slot already asked.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub reads: u64,
    pub bytes: u64,
    pub recipes: u64,
    pub hits: u64,
    pub regions: u64,
    pub laid: u64,
    pub asked: u64,
}

/// A rule of [`Ask`] that the frontier broke, and the region that broke it.
#[derive(Debug, PartialEq, Eq)]
pub struct Broken {
    pub rule: &'static str,
    pub rows: Range<u64>,
}

/// What is held now: scopes with a region below them, their keys, the bytes that their values
/// keep, and landed bytes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Held {
    pub scopes: usize,
    pub keys: usize,
    pub values: usize,
    pub bytes: u64,
}

/// Closed regions in the order of their rows. A failed emit is in its place.
pub struct Outcome<K: Kinds> {
    pub batches: Vec<Result<Batch<K>, Failure<K>>>,
    pub counts: Counts,
}

pub struct Serial<'a, K: Kinds> {
    /// The bytes of a span of the source with this name, as the device would land them.
    pub fetch: &'a mut dyn FnMut(Name<'_>, &Span) -> Result<K::Bytes, K::Error>,
    /// `None`: a read lands when it is issued. Otherwise it is given the number of reads in
    /// flight, once nothing else can run, and answers which lands.
    pub pick: Option<&'a mut dyn FnMut(usize) -> usize>,
    /// Nanoseconds, for [`super::Made::ns`] and [`Read::issued_ns`].
    pub clock: &'a dyn Fn() -> u64,
}

impl<K: Kinds> Serial<'_, K> {
    /// An ordered scan: every waiting region is held at once, batches in the order of rows.
    pub fn run<F: Frontier<K>>(self, frontier: &F) -> Result<Outcome<K>, Broken> {
        let clock = self.clock;
        self.drive(Stepped::start(frontier, clock))
    }

    /// A scan that is not ordered: at most `at_once` regions are held, the best by
    /// [`Frontier::rank`] first, batches in the order of closing.
    pub fn run_by_rank<F: Frontier<K>>(self, frontier: &F, at_once: usize) -> Result<Outcome<K>, Broken> {
        let clock = self.clock;
        self.drive(Stepped::start(frontier, clock).by_rank(at_once))
    }

    fn drive<F: Frontier<K>>(self, mut core: Stepped<K, &F, &dyn Fn() -> u64>) -> Result<Outcome<K>, Broken> {
        let Serial { fetch, mut pick, .. } = self;
        let (mut flying, mut batches): (Vec<Read>, _) = (vec![], vec![]);
        loop {
            let progress = core.turn(&mut flying)?;
            batches.extend(std::iter::from_fn(|| core.next()));
            let land = match &pick {
                None => flying.len(),
                Some(_) => usize::from(!progress && !flying.is_empty()),
            };
            if !progress && land == 0 { break; }
            for _ in 0..land {
                let last = flying.len() - 1;
                let read = flying.remove(pick.as_mut().map_or(last, |pick| pick(last + 1).min(last)));
                // A read of a source that no held scope brings has no name: the device lets go of it.
                core.blocked();
                let Some(bytes) = core.name(read.span.source).map(|name| fetch(name, &read.span)) else { continue };
                core.land(read, bytes);
            }
        }
        match core.stuck() {
            Some(broken) => Err(broken),
            None => Ok(Outcome { batches, counts: core.counts().clone() }),
        }
    }
}
