//! Decide how much grouping to do before allocating any slots. A sample
//! chooses a representation only. Every emitted boundary is checked again.
use super::*;

enum Shape {
    Runs,
    Singles,
    Indexed,
}

pub(super) const SAMPLE: usize = 256;

fn shape<T: Copy + Ord>(values: &[T], states: usize) -> Shape {
    let n = values.len();
    let mut sample = [values[0]; SAMPLE];
    let len = n.min(SAMPLE);
    let mut equal = 0;
    // One point per stratum, varying the offset to avoid sampling the
    // same position in every repeated sequence.
    for (i, point) in sample[..len].iter_mut().enumerate() {
        let offset = (i as u32).wrapping_mul(0x9e37_79b9) >> 16;
        let row =
            ((i as u64 * n as u64 + ((u64::from(offset) * n as u64) >> 16)) / len as u64) as usize;
        *point = values[row];
        equal += usize::from(row > 0 && values[row - 1] == *point);
    }
    if equal * 2 >= len {
        return Shape::Runs;
    }
    let sample = &mut sample[..len];
    if equal > 0 && (sample.is_sorted() || sample.iter().rev().is_sorted()) {
        return Shape::Runs;
    }
    sample.sort_unstable();
    let duplicates = sample.windows(2).filter(|p| p[0] == p[1]).count();
    // At low occupancy the number of matching pairs scales quadratically
    // with sample size. Extrapolate only to decide whether to index.
    let matches = (duplicates as f64 * (n as f64 / len as f64).powi(2)) as usize;
    if adaptive::pays(n, n.saturating_sub(matches), 1, states) {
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
        match shape(values, aggs.len()) {
            Shape::Indexed => return Ok(None),
            Shape::Singles => {
                return singleton_groups(batch, vec![key.clone()], aggs, ctx).map(Some);
            }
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
    if aggs.iter().all(AggRequest::is_row_count)
        && !adaptive::pays(batch.len(), first.len(), 1, aggs.len())
    {
        return singleton_groups(batch, vec![key.clone()], aggs, ctx).map(Some);
    }
    let keys = std::slice::from_ref(key);
    adaptive::emit_runs(batch, keys, aggs, scratch, first, ctx).map(Some)
}
