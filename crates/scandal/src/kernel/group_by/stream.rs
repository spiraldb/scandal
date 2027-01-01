//! Decide how much grouping to do before allocating any slots. A sample
//! chooses a representation only. Every emitted boundary is checked again.
use super::*;
use rustc_hash::FxHashMap;
use vortex_array::arrays::Primitive;

pub(super) enum Shape {
    Runs,
    RepeatedRuns,
    Singles,
    Indexed,
}

pub(super) const SAMPLE: usize = 256;

pub(super) fn shape<T: Copy + Ord>(
    n: usize,
    keys: usize,
    aggs: &[AggRequest],
    value: impl Fn(usize) -> T,
) -> Shape {
    let states = aggs.len();
    if n <= 1 {
        return Shape::Singles;
    }
    let mut sample = [value(0); SAMPLE];
    let len = n.min(SAMPLE);
    let mut equal = 0;
    // One point per stratum, varying the offset to avoid sampling the
    // same position in every repeated sequence.
    for (i, point) in sample[..len].iter_mut().enumerate() {
        let offset = (i as u32).wrapping_mul(0x9e37_79b9) >> 16;
        let row =
            ((i as u64 * n as u64 + ((u64::from(offset) * n as u64) >> 16)) / len as u64) as usize;
        *point = value(row);
        equal += usize::from(row > 0 && value(row - 1) == *point);
    }
    let sample = &mut sample[..len];
    if equal > 0 && (sample.is_sorted() || sample.iter().rev().is_sorted()) {
        return Shape::Runs;
    }
    // Row zero starts a run unconditionally. Project transitions only
    // from samples that have a preceding row.
    let interior = len - 1;
    let changes = (n - 1) as u128 * (interior - equal) as u128 / interior as u128;
    let runs = 1 + changes as usize;
    // Keep one observation per sampled run before counting recurrences.
    let mut sampled = 1;
    for i in 1..len {
        if sample[i] != sample[sampled - 1] {
            sample[sampled] = sample[i];
            sampled += 1;
        }
    }
    let runs_sample = &mut sample[..sampled];
    runs_sample.sort_unstable();
    let mut observed = 0;
    let mut singletons = 0;
    for group in runs_sample.chunk_by(|a, b| a == b) {
        observed += 1;
        singletons += usize::from(group.len() == 1);
    }
    // Price the expected reduction here and check the actual run count
    // before gathering. The estimate excludes scan and probe costs.
    if adaptive::pays(n, runs, keys, states) {
        // An unsorted sample cannot prove that each key occupies one run.
        if !aggs.iter().all(|agg| agg.permits_run_partials(n)) {
            return Shape::RepeatedRuns;
        }
        if observed == sampled {
            return Shape::Runs;
        }
        let runs = runs.max(sampled);
        // Good–Turing estimates the chance of a new key in the next run
        // by the fraction of sampled runs whose key appeared only once.
        let fresh = (runs - sampled) as u128 * singletons as u128 / sampled as u128;
        let distinct = observed + fresh as usize;
        return if adaptive::pays(runs, distinct, keys, states) {
            Shape::RepeatedRuns
        } else {
            Shape::Runs
        };
    }
    let duplicates = len - observed;
    // At low occupancy the number of matching pairs scales quadratically
    // with sample size. Extrapolate only to decide whether to index.
    let matches = (duplicates as f64 * (n as f64 / len as f64).powi(2)) as usize;
    if adaptive::pays(n, n.saturating_sub(matches), keys, states) {
        Shape::Indexed
    } else {
        Shape::Singles
    }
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
        match shape(values.len(), 1, aggs, |i| values[i]) {
            Shape::Indexed => return Ok(None),
            Shape::Singles => {
                return singleton_groups(batch, vec![key.clone()], aggs, ctx).map(Some);
            }
            Shape::RepeatedRuns if dict.is_none() && batch.len() <= u32::MAX as usize => {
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
                return adaptive::bitmap_runs(batch, std::slice::from_ref(key), aggs, ctx);
            }
            Shape::RepeatedRuns => return Ok(None),
            Shape::Runs => {
                // A sample cannot prove that a key occupies only one run.
                // Sorted codes can still be aliases of the same value.
                if !aggs.iter().all(|agg| agg.permits_run_partials(batch.len()))
                    && (dict.is_some() || !(values.is_sorted() || values.iter().rev().is_sorted()))
                {
                    return Ok(None);
                }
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
    if !adaptive::pays(batch.len(), first.len(), 1, aggs.len()) {
        return singleton_groups(batch, vec![key.clone()], aggs, ctx).map(Some);
    }
    let keys = std::slice::from_ref(key);
    adaptive::emit_runs(batch, keys, aggs, scratch, first, ctx).map(Some)
}
