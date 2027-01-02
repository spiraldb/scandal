//! Decide how much grouping to do before allocating any slots. A sample
//! chooses a representation only. Every emitted boundary is checked again.
use super::*;
use crate::group_by::cost::{GATHER_NS, host_row_ns};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_array::arrays::Primitive;

pub(super) enum Shape {
    Runs,
    Indexed { by_run: bool },
    Singles,
}

pub(super) const SAMPLE: usize = 256;

/// One row per stratum, varying the offset to avoid sampling the same
/// position in every repeated sequence.
pub(super) fn points(n: usize, len: usize) -> impl Iterator<Item = usize> {
    let len = len as u64;
    (0..len).map(move |i| {
        let offset = u64::from((i as u32).wrapping_mul(0x9e37_79b9) >> 16);
        ((i * n as u64 + ((offset * n as u64) >> 16)) / len) as usize
    })
}

/// What a sample says about the whole batch.
pub(super) struct Estimate {
    runs: usize,
    /// Good–Turing takes the next key to be new as often as a sampled key
    /// was seen only once. This overstates a domain the sample barely covers.
    most: usize,
    /// Matching pairs give the size of a domain of equally frequent keys.
    /// Popular keys make this understate the long tail behind them.
    least: usize,
}

impl Estimate {
    /// Read each of `len` sampled rows and the row before it.
    pub(super) fn new<T: Copy + Ord>(n: usize, len: usize, value: impl Fn(usize) -> T) -> Self {
        let mut sample = SmallVec::<[_; SAMPLE]>::with_capacity(len);
        let mut equal = 0;
        for row in points(n, len) {
            let key = value(row);
            let start = row == 0 || value(row - 1) != key;
            sample.push((key, start));
            equal += usize::from(!start);
        }
        // Row zero starts a run unconditionally. Project transitions only
        // from samples that have a preceding row.
        let interior = len - 1;
        let changes = (n - 1) as u128 * (interior - equal) as u128 / interior as u128;
        // Keep one observation per sampled run before counting recurrences.
        sample.dedup_by_key(|p| p.0);
        sample.sort_unstable_by_key(|p| p.0);
        let sampled = sample.len();
        let mut observed = 0;
        let mut singletons = 0;
        let mut collisions = 0;
        for group in sample.chunk_by(|a, b| a.0 == b.0) {
            observed += 1;
            singletons += usize::from(group.len() == 1);
            // Long runs are more likely to be sampled, so credit at most one
            // pair of run starts per key.
            collisions += usize::from(group.iter().filter(|p| p.1).nth(1).is_some());
        }
        let runs = (1 + changes as usize).max(sampled);
        let fresh = (runs - sampled) as u128 * singletons as u128 / sampled as u128;
        let most = observed + fresh as usize;
        let least = (sampled * (sampled - 1) / 2)
            .checked_div(collisions)
            .map_or(most, |domain| most.min(domain.max(observed)));
        Self { runs, most, least }
    }
}

/// Compare all three alternatives in host merge, gather and probe work.
/// Look at a few rows first. If that leaves the number of keys too uncertain
/// to choose, read one row in sixteen, a fraction of the index it may avoid.
pub(super) fn try_shape(
    n: usize,
    keys: usize,
    states: usize,
    can_index_runs: bool,
    mut estimate: impl FnMut(usize) -> VortexResult<Option<Estimate>>,
) -> VortexResult<Option<Shape>> {
    if n <= 1 {
        return Ok(Some(Shape::Singles));
    }
    let merge = host_row_ns(keys + states);
    let export = merge + GATHER_NS * (keys + states) as f64;
    let stream = n as f64 * merge;
    let few = n.min(SAMPLE);
    let Some(mut sample) = estimate(few)? else {
        return Ok(None);
    };
    let indexes = |distinct: usize, runs: usize| {
        // Packed run ends let the index probe just once per run.
        let collapse = runs as f64 * export;
        let probes = if can_index_runs && collapse < stream {
            runs
        } else {
            n
        };
        let index = distinct as f64 * export + probes as f64 * keys as f64 * GATHER_NS;
        index < stream.min(collapse)
    };
    if indexes(sample.most, sample.runs) != indexes(sample.least, sample.runs)
        && n / 16 > few
        && let Some(larger) = estimate(n / 16)?
    {
        sample = larger;
    }
    let collapses = sample.runs as f64 * export < stream;
    Ok(Some(if indexes(sample.least, sample.runs) {
        Shape::Indexed {
            by_run: can_index_runs && collapses,
        }
    } else if collapses {
        Shape::Runs
    } else {
        Shape::Singles
    }))
}

pub(super) fn shape<T: Copy + Ord>(
    n: usize,
    keys: usize,
    states: usize,
    can_index_runs: bool,
    value: impl Fn(usize) -> T,
) -> VortexResult<Shape> {
    let shape = try_shape(n, keys, states, can_index_runs, |len| {
        Ok(Some(Estimate::new(n, len, &value)))
    })?;
    Ok(shape.expect("every sample has an estimate"))
}

pub(super) fn integer(
    batch: &ArrayRef,
    key: &ArrayRef,
    aggs: &[AggRequest],
    scratch: &mut GroupScratch,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    // Equal codes imply equal keys. Aliases can only split a partial.
    let dict = key.as_opt::<Dict>();
    let values = dict.as_ref().map_or(key, |d| d.codes());
    if !values.all_valid(ctx)? {
        return Ok(None);
    }
    let prim = values.clone().execute::<PrimitiveArray>(ctx)?;
    let first = match_each_integer_ptype!(prim.ptype(), |T| {
        let values = prim.as_slice::<T>();
        match shape(values.len(), 1, aggs.len(), dict.is_none(), |i| values[i])? {
            Shape::Singles => {
                return singleton_groups(batch, vec![key.clone()], aggs, ctx).map(Some);
            }
            Shape::Indexed { by_run: true }
                if dict.is_none() && batch.len() <= u32::MAX as usize =>
            {
                // Prefer direct slots when resident bounds already justify them.
                if dense::resident_domain(key).is_some_and(|(_, size)| size <= values.len()) {
                    return Ok(None);
                }
                // Probe once per change. Keep stable row IDs for the existing
                // measure kernels instead of exporting each run to the host.
                let groups = &mut scratch.groups;
                groups.reset();
                let track = aggs.iter().any(|a| !a.is_row_count());
                if track {
                    groups.rows.reserve(values.len());
                }
                let mut ids = FxHashMap::default();
                let mut start = 0;
                for end in adaptive::run_ends(values, batch.len(), ctx).set_indices() {
                    let id = *ids.entry(values[start]).or_insert_with(|| {
                        let id = groups.first.len() as u32;
                        groups.first.push(start as u32);
                        groups.counts.push(0);
                        id
                    });
                    let next = end + 1;
                    groups.counts[id as usize] += (next - start) as u64;
                    if track {
                        groups.rows.resize(next, id);
                    }
                    start = next;
                }
                scratch.unique_integers = true;
                if !track && key.is::<Primitive>() {
                    let representatives = PrimitiveArray::new(
                        output::buffer(
                            ctx.allocator(),
                            groups.first.iter().map(|&i| values[i as usize]),
                        ),
                        Validity::from(key.dtype().nullability()),
                    );
                    return adaptive::count_partials(
                        std::iter::once(representatives.into_array()),
                        groups.counts.iter().copied(),
                        aggs.len(),
                        ctx,
                    )
                    .map(Some);
                }
                let out = groups.aggregate(batch, std::slice::from_ref(key), aggs, ctx)?;
                return out.map(|out| adaptive::compact(out, 1, ctx)).transpose();
            }
            Shape::Runs if key.is::<Primitive>() && aggs.iter().all(AggRequest::is_row_count) => {
                let keys = std::slice::from_ref(key);
                if let Some(out) = adaptive::bitmap_runs(batch, keys, aggs, ctx)? {
                    return Ok(Some(out));
                }
                return singleton_groups(batch, keys.to_vec(), aggs, ctx).map(Some);
            }
            Shape::Indexed { .. } => return Ok(None),
            Shape::Runs => {
                let mut first = Vec::with_capacity(values.len() / 4);
                first.push(0);
                for (i, pair) in values.windows(2).enumerate() {
                    if pair[0] != pair[1] {
                        first.push((i + 1) as u64);
                    }
                }
                first
            }
        }
    });
    // The sample already priced an index above these runs.
    if !adaptive::pays(batch.len(), first.len(), 1, aggs.len()) {
        return singleton_groups(batch, vec![key.clone()], aggs, ctx).map(Some);
    }
    let keys = std::slice::from_ref(key);
    adaptive::emit_runs(batch, keys, aggs, scratch, first, ctx).map(Some)
}
