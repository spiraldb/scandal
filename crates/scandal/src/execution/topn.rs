//! A seat and the inclusive predicate sent to the lattice use the same
//! lexicographic order. A predicate always sees one complete tuple.
use crate::kernel::RowSet;
use arc_swap::ArcSwapOption;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use vortex_array::arrays::listview::ListViewArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, DecimalArray, VarBinViewArray};
use vortex_array::arrays::{ExtensionArray, PrimitiveArray, extension::ExtensionArrayExt};
use vortex_array::arrays::{StructArray, VarBinView};
use vortex_array::dtype::DType;
use vortex_array::dtype::NativePType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator as Op};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_float_ptype};
use vortex_array::{match_each_decimal_value_type, match_each_native_ptype};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_expr::{and, col, compare_with_mode, is_not_null, lit, or};
use vortex_functions::dynamic_expression::{DynamicExpressionSource, input_field_name};
use vortex_functions::expr::{bound_dynamic_expression, is_null};
use vortex_mask::Mask;
use vortex_row::{RowEncoder, RowSortField};

use crate::condition::Advice;
use crate::plan::{BoundFieldExt, FloatOrder};
use crate::scan::TopN;

#[derive(Debug)]
struct Cut {
    generation: u64,
    key: Vec<u8>,
    values: Vec<Scalar>,
}

#[derive(Debug)]
pub(crate) struct Order {
    pub request: TopN,
    spec: RowEncoder,
    prune: bool,
    bound: ArcSwapOption<Cut>,
}

impl Order {
    pub fn bind(
        request: TopN,
        root: &DType,
        prune: bool,
    ) -> VortexResult<(Arc<Self>, Vec<Advice>)> {
        vortex_ensure!(!request.keys.is_empty(), "Top-N needs a leading order key");
        vortex_ensure!(
            matches!(
                request.float_order,
                FloatOrder::TotalOrder | FloatOrder::ZerosEqual | FloatOrder::Canonical
            ),
            "unordered float comparison"
        );
        for key in &request.keys {
            vortex_ensure!(key.expr.is_root_bound_to(root), "wrong order key root");
            vortex_ensure!(key.supported(), "unsupported order key {}", key.expr);
        }
        let spec = RowEncoder::new(
            request
                .keys
                .iter()
                .map(|k| RowSortField::new(k.descending, k.nulls_first)),
        );
        let result = Arc::new(Self {
            request,
            spec,
            prune,
            bound: Default::default(),
        });
        // The leading bound can reject a page before any trailing key
        // is bought. Both predicates read the same published tuple.
        let bound = |n| {
            Advice::new(bound_dynamic_expression(
                Arc::new(Prefix(result.clone())),
                result.request.keys.iter().take(n).map(|k| k.expr.clone()),
            ))
        };
        let n = result.request.keys.len();
        let mut cuts = vec![];
        if n > 1 {
            cuts.push(bound(1)?)
        }
        cuts.push(bound(n)?);
        Ok((result, cuts))
    }

    pub fn k(&self) -> u64 {
        if self.request.limit == 0 {
            0
        } else {
            self.request.offset.saturating_add(self.request.limit)
        }
    }

    fn publish(&self, row: &Row, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let key = row.key();
        if !self.prune {
            return Ok(());
        }
        self.publish_key(key, || {
            row.batch
                .columns
                .iter()
                .map(|a| a.execute_scalar(row.index, ctx))
                .collect()
        })
    }

    fn publish_key(
        &self,
        key: &[u8],
        mut values: impl FnMut() -> VortexResult<Vec<Scalar>>,
    ) -> VortexResult<()> {
        let mut old = self.bound.load();
        loop {
            if old.as_ref().is_some_and(|c| c.key.as_slice() <= key) {
                return Ok(());
            }
            let next = Cut {
                generation: old.as_ref().map_or(1, |c| c.generation + 1),
                key: key.to_vec(),
                values: values()?,
            };
            let prev = self.bound.compare_and_swap(&old, Some(Arc::new(next)));
            if old.as_ref().map(Arc::as_ptr) == prev.as_ref().map(Arc::as_ptr) {
                return Ok(());
            }
            old = prev;
        }
    }
}

/// Distinct order prefixes are a lower bound on the number of qualifying
/// groups. A repeated partial or retried batch therefore cannot fill a seat.
pub(crate) struct GroupOrder {
    pub order: Arc<Order>,
    indices: Vec<usize>,
    group_keys: usize,
    best: Mutex<BTreeMap<Vec<u8>, Vec<Scalar>>>,
}

impl GroupOrder {
    pub fn bind(
        mut request: TopN,
        root: &DType,
        keys: &[BoundExpression],
    ) -> VortexResult<(Option<Arc<Self>>, Vec<Advice>)> {
        let indices = request
            .keys
            .iter()
            .map_while(|order| {
                // The host's grouping equivalence may collapse distinct float
                // encodings, even when its sort distinguishes them.
                if order.expr.dtype().is_float() || !order.supported() {
                    return None;
                }
                let path = order.expr.pure_field_path()?;
                keys.iter()
                    .position(|key| key.pure_field_path().as_ref() == Some(&path))
            })
            .collect::<Vec<_>>();
        if indices.is_empty() {
            return Ok((None, vec![]));
        }
        request.keys.truncate(indices.len());
        let (order, cut) = Order::bind(request, root, true)?;
        Ok((
            Some(Arc::new(Self {
                order,
                indices,
                group_keys: keys.len(),
                best: Default::default(),
            })),
            cut,
        ))
    }

    // Vortex accumulates row widths in u32 even in its size-only pass.
    // Charge against the whole buffer before invoking either encoder pass.
    fn observation_prefix<I: Iterator<Item = u32>>(
        rows: usize,
        fixed_fields: usize,
        mut footprint: u64,
        lengths: impl Fn(usize) -> I,
    ) -> usize {
        // A decimal256 plus its sentinel bounds every supported fixed field.
        let fixed = (fixed_fields as u64).saturating_mul(33);
        let mut remaining = u64::from(u32::MAX);
        (0..rows)
            .take_while(|&i| {
                let Some(mut left) = remaining.checked_sub(fixed) else {
                    return false;
                };
                for len in lengths(i) {
                    // One sentinel, then 32-byte blocks with one marker each.
                    // A null view may overestimate, which only shortens the prefix.
                    let bytes = 1 + u64::from(len).div_ceil(32) * 33;
                    if bytes > footprint || bytes > left {
                        return false;
                    }
                    footprint -= bytes;
                    left -= bytes;
                }
                remaining = left;
                true
            })
            .count()
    }

    pub fn prune(&self, partials: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        // Earlier predicates can already have selected just the winning codes.
        // Price dictionary retention even when this cutoff removes no more rows.
        let kept = self.select(partials, ctx)?;
        if kept.is_empty() {
            return Ok(kept);
        }
        scandal_vortex_kernels::group_by::compact(kept, self.group_keys, ctx)
    }

    fn select(&self, partials: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let k = self.order.k();
        if k == 0 || partials.is_empty() {
            return Ok(partials);
        }
        let batch = partials.clone().execute::<StructArray>(ctx)?;
        let columns = self
            .indices
            .iter()
            .map(|&i| {
                batch
                    .unmasked_field(i)
                    .clone()
                    .execute::<Canonical>(ctx)
                    .map(IntoArray::into_array)
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let mut normalized = columns
            .iter()
            .map(|a| normalize(a, self.order.request.float_order, ctx))
            .collect::<VortexResult<Vec<_>>>()?;
        // Dictionary values may repeat enough to exceed the encoder's u32
        // offsets. Observe just the prefix whose variable bytes fit in the
        // input footprint. Missing witnesses only delays pruning.
        let variable = normalized
            .iter()
            .filter_map(|a| a.as_opt::<VarBinView>())
            .collect::<Vec<_>>();
        let n = if variable.is_empty() {
            // No per-row sizing pass needed for fixed-width keys.
            partials
                .len()
                .min(u32::MAX as usize / 33 / normalized.len())
        } else {
            Self::observation_prefix(
                partials.len(),
                normalized.len() - variable.len(),
                partials.nbytes(),
                |i| variable.iter().map(move |a| a.views()[i].len()),
            )
        };
        if n == 0 {
            return Ok(partials);
        }
        if n < partials.len() {
            for column in &mut normalized {
                *column = column.slice(0..n)?;
            }
        }
        let Ok(encoded) = self.order.spec.encode(&normalized, ctx) else {
            return Ok(partials);
        };
        let offsets = encoded.offsets().clone().execute::<PrimitiveArray>(ctx)?;
        let sizes = encoded.sizes().clone().execute::<PrimitiveArray>(ctx)?;
        let bytes = encoded.elements().clone().execute::<PrimitiveArray>(ctx)?;
        let key_at = |i: usize| {
            let start = offsets.as_slice::<u32>()[i] as usize;
            let size = sizes.as_slice::<u32>()[i] as usize;
            &bytes.as_slice::<u8>()[start..start + size]
        };
        // A busy worker can still prove a cutoff from this batch alone.
        let mut local = BTreeMap::new();
        let mut shared = self.best.try_lock();
        let best = shared.as_deref_mut().unwrap_or(&mut local);
        for i in 0..n {
            let key = key_at(i);
            if best.len() as u64 == k && key >= best.last_key_value().unwrap().0.as_slice()
                || best.contains_key(key)
            {
                continue;
            }
            let values = columns
                .iter()
                .map(|a| {
                    let v = a.execute_scalar(i, ctx)?;
                    Ok(match v.dtype() {
                        DType::Utf8(nulls) if !v.is_null() => {
                            Scalar::utf8(v.as_utf8().value().unwrap().to_string(), *nulls)
                        }
                        DType::Binary(nulls) if !v.is_null() => {
                            Scalar::binary(v.as_binary().value().unwrap().to_vec(), *nulls)
                        }
                        _ => v,
                    })
                })
                .collect::<VortexResult<_>>()?;
            best.insert(key.to_vec(), values);
            if best.len() as u64 > k {
                best.pop_last();
            }
        }
        if best.len() as u64 == k {
            let (key, values) = best.last_key_value().unwrap();
            self.order.publish_key(key, || Ok(values.clone()))?;
        }
        drop(shared);

        // Apply the tightest published proof to this batch too. Equal
        // prefixes may carry other groups or more state for a winner.
        // The unencoded tail has no comparison and must pass through.
        let Some(cut) = self.order.bound.load_full() else {
            return Ok(partials);
        };
        let keep =
            Mask::from_iter((0..partials.len()).map(|i| i >= n || key_at(i) <= cut.key.as_slice()));
        match keep.true_count() {
            0 => partials.slice(0..0),
            n if n == partials.len() => Ok(partials),
            _ => partials.filter(keep),
        }
    }
}

// Each key prefix defines a distinct predicate over the published cutoff.
#[derive(Debug)]
struct Prefix(Arc<Order>);

impl fmt::Display for Prefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Top-N")
    }
}

impl DynamicExpressionSource for Prefix {
    fn generation(&self) -> u64 {
        self.0.bound.load().as_ref().map_or(0, |c| c.generation)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let bound = self.0.bound.load();
        let Some(cut) = bound.as_ref() else {
            return lit(true).bind(scope);
        };
        let mut tail = None;
        let mode = CompareMode::new(self.0.request.float_order);
        let pairs = self.0.request.keys.iter().zip(&cut.values);
        for (i, (k, v)) in pairs
            .take(scope.as_struct_fields().nfields())
            .enumerate()
            .rev()
        {
            let x = col(input_field_name(i));
            let test = if v.is_null() {
                let same = is_null(x.clone());
                let ties = tail.map_or_else(|| same.clone(), |t| and(same.clone(), t));
                if k.nulls_first {
                    ties
                } else {
                    or(is_not_null(x), ties)
                }
            } else {
                let cmp = |op| compare_with_mode(op, mode, x.clone(), lit(v.clone()));
                let earlier = if let Some(t) = tail {
                    or(
                        cmp(if k.descending { Op::Gt } else { Op::Lt }),
                        and(cmp(Op::Eq), t),
                    )
                } else {
                    cmp(if k.descending { Op::Gte } else { Op::Lte })
                };
                if k.nulls_first {
                    or(is_null(x), earlier)
                } else {
                    earlier
                }
            };
            tail = Some(test);
        }
        tail.unwrap().bind(scope)
    }
}

// The encoder uses total-order bits. Fold just the equivalence classes
// specified by the caller before encoding. Keep the original output arrays.
fn normalize(a: &ArrayRef, mode: FloatOrder, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    if matches!(a.dtype(), DType::Extension(_)) {
        return Ok(a
            .clone()
            .execute::<ExtensionArray>(ctx)?
            .storage_array()
            .clone());
    }
    if !a.dtype().is_float() || mode == FloatOrder::TotalOrder {
        return Ok(a.clone());
    }
    let a = a.clone().execute::<PrimitiveArray>(ctx)?;
    Ok(match_each_float_ptype!(a.ptype(), |T| {
        let zero = T::default();
        let data: Vec<T> = a
            .as_slice::<T>()
            .iter()
            .map(|&x| {
                if x == zero {
                    zero
                } else if mode == FloatOrder::Canonical && x.is_nan() {
                    T::NAN
                } else {
                    x
                }
            })
            .collect();
        PrimitiveArray::new::<T>(data, a.validity()?.clone()).into_array()
    }))
}

pub(crate) type Site = (usize, usize);

// Partition once, keeping the cutoff at k-1 and any necessary ties after it.
fn retain_best<T>(rows: &mut [T], k: usize, ties: bool, cmp: impl Fn(&T, &T) -> Ordering) -> usize {
    if rows.len() < k {
        return rows.len();
    }
    let (_, cut, tail) = rows.select_nth_unstable_by(k - 1, &cmp);
    let mut n = 0;
    if ties {
        for i in 0..tail.len() {
            if cmp(&tail[i], cut).is_eq() {
                tail.swap(i, n);
                n += 1;
            }
        }
    }
    k + n
}

struct Keys {
    site: Site,
    columns: Vec<ArrayRef>,
    bytes: PrimitiveArray,
}

#[derive(Clone)]
struct Row {
    batch: Arc<Keys>,
    index: usize,
    pos: u64,
    start: u32,
    size: u32,
}

impl Row {
    fn key(&self) -> &[u8] {
        &self.batch.bytes.as_slice::<u8>()[self.start as usize..][..self.size as usize]
    }
}

// The previous worst leading value is a virtual last element. It stays
// local even when a fallible filter makes publishing a bound unsafe.
fn leading(
    order: &Order,
    first: &ArrayRef,
    worst: Option<&Row>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<usize>> {
    let key = &order.request.keys[0];
    let ties = !order.request.complete || order.request.keys.len() > 1;
    let n = first.len();
    let mode = order.request.float_order;
    let next = normalize(first, mode, ctx)?;
    let old = worst
        .map(|r| normalize(&r.batch.columns[0].slice(r.index..r.index + 1)?, mode, ctx))
        .transpose()?;
    let valid = next.validity()?.execute_mask(n, ctx)?;
    let previous = old.as_ref().map(|a| a.is_valid(0, ctx)).transpose()?;
    let present = |i| {
        if i == n {
            previous.unwrap()
        } else {
            valid.value(i)
        }
    };
    macro_rules! select {
        ($compare:expr) => {{
            let compare = $compare;
            let cmp = |&a: &usize, &b: &usize| match (present(a), present(b)) {
                (true, true) => {
                    let ord: Ordering = compare(a, b);
                    if key.descending { ord.reverse() } else { ord }
                }
                (x, y) => {
                    if key.nulls_first {
                        x.cmp(&y)
                    } else {
                        y.cmp(&x)
                    }
                }
            };
            let mut rows: Vec<_> = (0..n)
                .filter(|i| {
                    previous.is_none()
                        || if ties {
                            !cmp(i, &n).is_gt()
                        } else {
                            cmp(i, &n).is_lt()
                        }
                })
                .collect();
            if rows.len() as u64 > order.k() {
                let keep = retain_best(&mut rows, order.k() as usize, ties, cmp);
                rows.truncate(keep);
            }
            rows
        }};
    }
    macro_rules! arrays {
        ($ty:ty) => {{
            let new = next.clone().execute::<$ty>(ctx)?;
            let old = old.map(|a| a.execute::<$ty>(ctx)).transpose()?;
            (new, old)
        }};
    }
    Ok(match next.dtype() {
        DType::Primitive(..) => {
            let (a, b) = arrays!(PrimitiveArray);
            match_each_native_ptype!(a.ptype(), |T| {
                let data = a.as_slice::<T>();
                let bound = b.as_ref().map(|a| a.as_slice::<T>()[0]);
                let value = |i: usize| if i == n { bound.unwrap() } else { data[i] };
                select!(|i, j| value(i).total_compare(value(j)))
            })
        }
        DType::Decimal(..) => {
            let (a, b) = arrays!(DecimalArray);
            match_each_decimal_value_type!(a.values_type(), |D| {
                let data = a.buffer::<D>();
                let bound = b.as_ref().map(|a| a.buffer::<D>()[0]);
                let value = |i: usize| if i == n { bound.unwrap() } else { data[i] };
                select!(|i, j| value(i).cmp(&value(j)))
            })
        }
        DType::Bool(_) => {
            let (a, b) = arrays!(BoolArray);
            let data = a.into_bit_buffer();
            let bound = b.map(|a| a.into_bit_buffer().value(0));
            let value = |i| {
                if i == n {
                    bound.unwrap()
                } else {
                    data.value(i)
                }
            };
            select!(|i, j| value(i).cmp(&value(j)))
        }
        DType::Utf8(_) | DType::Binary(_) => {
            let (a, b) = arrays!(VarBinViewArray);
            let views = a.views();
            let buffers: Vec<&[u8]> = (0..a.data_buffers().len())
                .map(|i| &a.buffer(i)[..])
                .collect();
            let bound = b.map(|a| a.bytes_at(0));
            let value = |i: usize| {
                if i == n {
                    &bound.as_ref().unwrap()[..]
                } else {
                    views[i].bytes(&buffers)
                }
            };
            select!(|i, j| value(i).cmp(value(j)))
        }
        _ => unreachable!("checked order key"),
    })
}

/// A partition per seat. Shared key buffers and counts by stretch let
/// eviction retire the last reference without a tree lookup per insert.
#[derive(Clone, Default)]
pub(crate) struct Best {
    rows: Vec<Row>,
    counts: FxHashMap<Site, usize>,
}

impl Best {
    // Any k distinct rows prove an inclusive cutoff. Each seat visits
    // disjoint stretches, so a busy seat can simply be omitted.
    pub fn tighten(
        order: &Order,
        seats: &[Mutex<Self>],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        if !order.prune {
            return Ok(());
        }
        let k = order.k() as usize;
        let mut rows = vec![];
        for seat in seats {
            if let Some(best) = seat.try_lock() {
                rows.extend(best.rows.iter().take(k).cloned());
            }
        }
        if k > 0 && rows.len() > k {
            let (_, cut, _) = rows.select_nth_unstable_by(k - 1, |a, b| a.key().cmp(b.key()));
            order.publish(cut, ctx)?;
        }
        Ok(())
    }

    pub fn enter(
        &mut self,
        order: &Order,
        site: Site,
        live: &RowSet,
        batch: &ArrayRef,
        ctx: &mut ExecutionCtx,
        mut release: impl FnMut(Site),
    ) -> VortexResult<RowSet> {
        let k = order.k() as usize;
        if k == 0 {
            return Ok(RowSet::empty());
        }
        let mut keys = order.request.keys.iter();
        let first = scandal_vortex_kernels::recipes::apply(batch, &keys.next().unwrap().expr, ctx)?;
        let at = leading(order, &first, self.rows.get(k - 1), ctx)?;
        if at.is_empty() {
            return Ok(RowSet::empty());
        }
        let take = PrimitiveArray::from_iter(at.iter().map(|&i| i as u64)).into_array();
        let mut columns = vec![
            first
                .take(take.clone())?
                .execute::<Canonical>(ctx)?
                .into_array(),
        ];
        for key in keys {
            columns.push(
                scandal_vortex_kernels::recipes::apply(batch, &key.expr, ctx)?
                    .take(take.clone())?
                    .execute::<Canonical>(ctx)?
                    .into_array(),
            );
        }
        let normalized = columns
            .iter()
            .map(|v| normalize(v, order.request.float_order, ctx))
            .collect::<VortexResult<Vec<_>>>()?;
        let encoded = order.spec.encode(&normalized, ctx)?;
        let offsets = encoded.offsets().clone().execute::<PrimitiveArray>(ctx)?;
        let sizes = encoded.sizes().clone().execute::<PrimitiveArray>(ctx)?;
        let bytes = encoded.elements().clone().execute::<PrimitiveArray>(ctx)?;
        let batch = Arc::new(Keys {
            site,
            columns,
            bytes,
        });
        let ranks = live.ranks();
        self.counts.insert(site, at.len());
        self.rows
            .extend(at.into_iter().enumerate().map(|(index, i)| Row {
                batch: batch.clone(),
                index,
                pos: ranks.select(i as u64).unwrap(),
                start: offsets.as_slice::<u32>()[index],
                size: sizes.as_slice::<u32>()[index],
            }));
        let n = retain_best(&mut self.rows, k, !order.request.complete, |a, b| {
            a.key().cmp(b.key())
        });
        for row in self.rows.drain(n..) {
            let origin = row.batch.site;
            let left = self.counts.get_mut(&origin).unwrap();
            *left -= 1;
            if *left == 0 {
                self.counts.remove(&origin);
                if origin != site {
                    release(origin)
                }
            }
        }
        if let Some(row) = self.rows.get(k - 1) {
            order.publish(row, ctx)?
        }
        RowSet::from_indices(
            self.rows
                .iter()
                .filter(|r| r.batch.site == site)
                .map(|r| r.pos)
                .collect(),
        )
    }

    pub fn merge(
        order: &Order,
        seats: impl Iterator<Item = Self>,
    ) -> VortexResult<Vec<(Site, RowSet)>> {
        let mut sites = BTreeMap::new();
        let mut rows = vec![];
        for seat in seats {
            sites.extend(seat.counts.into_keys().map(|s| (s, vec![])));
            rows.extend(seat.rows);
        }
        if !rows.is_empty() {
            let n = retain_best(
                &mut rows,
                order.k() as usize,
                !order.request.complete,
                |a, b| a.key().cmp(b.key()),
            );
            for row in rows.into_iter().take(n) {
                sites.get_mut(&row.batch.site).unwrap().push(row.pos);
            }
        }
        sites
            .into_iter()
            .map(|(s, rows)| Ok((s, RowSet::from_indices(rows)?)))
            .collect()
    }
}

#[cfg(test)]
mod bench {
    use super::*;
    use crate::scan::OrderKey;
    use std::time::Instant;
    use vortex_expr::root;

    // cargo test --release -p scandal --lib rank_10m -- --ignored --nocapture
    #[test]
    #[ignore = "kernel timing"]
    fn rank_10m() {
        const N: usize = 10_000_000;
        const BATCH: usize = 65_536;
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        for text in [false, true] {
            for shape in ["random", "ascending", "descending"] {
                let mut seed = 1u64;
                let arrays: Vec<_> = (0..N)
                    .step_by(BATCH)
                    .map(|start| {
                        let values = (start..N.min(start + BATCH)).map(|i| match shape {
                            "ascending" => i as i64,
                            "descending" => (N - i) as i64,
                            _ => {
                                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                                (seed >> 1) as i64
                            }
                        });
                        if text {
                            VarBinViewArray::from_iter_str(values.map(|i| format!("{i:019}")))
                                .into_array()
                        } else {
                            PrimitiveArray::from_iter(values).into_array()
                        }
                    })
                    .collect();
                let ty = arrays[0].dtype();
                for limit in [10, 100_000] {
                    let request = TopN {
                        keys: vec![OrderKey {
                            expr: root().bind(ty).unwrap(),
                            descending: false,
                            nulls_first: false,
                        }],
                        limit,
                        offset: 0,
                        complete: true,
                        float_order: FloatOrder::TotalOrder,
                    };
                    let (order, _) = Order::bind(request, ty, true).unwrap();
                    let mut best = Best::default();
                    let start = Instant::now();
                    for (i, a) in arrays.iter().enumerate() {
                        let live = RowSet::from_range(0..a.len() as u64);
                        best.enter(&order, (0, i), &live, a, &mut ctx, |_| {})
                            .unwrap();
                    }
                    let elapsed = start.elapsed();
                    assert_eq!(best.rows.len() as u64, limit);
                    eprintln!(
                        "{ty} {shape} {limit} {:.2} ns/row",
                        elapsed.as_nanos() as f64 / N as f64
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod grouped_tests {
    use super::*;
    use crate::scan::OrderKey;
    use vortex_array::arrays::DictArray;
    use vortex_array::validity::Validity;

    #[test]
    fn incomplete_order_detaches_sparse_dictionary_and_keeps_tied_counts() {
        let discarded = "z".repeat(1 << 16);
        let entries = [discarded.as_str(), "one", "two", "three", "four"];
        let phrases = DictArray::try_new(
            PrimitiveArray::from_iter([0u8, 1, 2, 3, 4]).into_array(),
            VarBinViewArray::from_iter_str(entries).into_array(),
        )
        .unwrap()
        .into_array();
        let batch = StructArray::try_new(
            ["a", "b", "count"].into(),
            vec![
                PrimitiveArray::from_option_iter([Some(3i32), None, Some(1), Some(1), None])
                    .into_array(),
                phrases,
                PrimitiveArray::from_iter([11u64, 12, 13, 14, 15]).into_array(),
            ],
            5,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array();
        let a = col("a").bind(batch.dtype()).unwrap();
        let b = col("b").bind(batch.dtype()).unwrap();
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        for (nulls_first, expected) in [(true, [12, 15]), (false, [13, 14])] {
            let (groups, _) = GroupOrder::bind(
                TopN {
                    keys: vec![OrderKey {
                        expr: a.clone(),
                        descending: false,
                        nulls_first,
                    }],
                    limit: 1,
                    offset: 0,
                    complete: false,
                    float_order: FloatOrder::Canonical,
                },
                batch.dtype(),
                &[a.clone(), b.clone()],
            )
            .unwrap();
            let groups = groups.unwrap();
            // The lattice may have already applied the cutoff to a later batch.
            let winners = batch
                .filter(Mask::from_iter([
                    false,
                    nulls_first,
                    !nulls_first,
                    !nulls_first,
                    nulls_first,
                ]))
                .unwrap();
            // Prove the bound locally under contention, then retry with shared state.
            for (_guard, input) in [
                (Some(groups.best.lock()), batch.clone()),
                (None, batch.clone()),
                (None, winners),
            ] {
                let kept = groups
                    .prune(input, &mut ctx)
                    .unwrap()
                    .execute::<StructArray>(&mut ctx)
                    .unwrap();
                let counts = kept
                    .unmasked_field(2)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)
                    .unwrap();
                assert_eq!(counts.as_slice::<u64>(), &expected);
                let strings = kept.unmasked_field(1);
                assert!(crate::decode::backing::sizes(strings).1 < discarded.len());
                for (row, count) in expected.into_iter().enumerate() {
                    let value = strings.execute_scalar(row, &mut ctx).unwrap();
                    assert_eq!(
                        value.as_utf8().value().unwrap().as_str(),
                        entries[count as usize - 11]
                    );
                }
            }
        }
    }

    #[test]
    fn repeated_key_width_and_batch_offsets_are_checked_before_encoding() {
        // Simulate repeated references without allocating their payloads.
        let prefix = |rows, copies| {
            GroupOrder::observation_prefix(rows, 1, u64::MAX, |_| {
                std::iter::repeat_n(64 << 20, copies)
            })
        };
        assert_eq!(prefix(1, 63), 0);
        assert_eq!(prefix(2, 62), 1);
        assert_eq!(prefix(63, 1), 62);
        assert_eq!(
            GroupOrder::observation_prefix(1, 0, u64::MAX, |_| std::iter::once(u32::MAX)),
            0
        );
    }

    #[test]
    fn repeated_dictionary_witnesses_share_one_detached_cut() {
        // Expanding these codes into row keys would exceed u32 offsets.
        let text = "z".repeat(1 << 16);
        let entries = VarBinViewArray::from_iter_str([text.as_str()]).into_array();
        let codes = PrimitiveArray::from_iter(std::iter::repeat_n(0u8, 1 << 16)).into_array();
        let dict = DictArray::try_new(codes, entries.clone())
            .unwrap()
            .into_array();
        let batch = StructArray::try_new(["s"].into(), vec![dict], 1 << 16, Validity::NonNullable)
            .unwrap()
            .into_array();
        let key = col("s").bind(batch.dtype()).unwrap();
        let (groups, _) = GroupOrder::bind(
            TopN {
                keys: vec![OrderKey {
                    expr: key.clone(),
                    descending: false,
                    nulls_first: false,
                }],
                limit: 1,
                offset: 0,
                complete: true,
                float_order: FloatOrder::Canonical,
            },
            batch.dtype(),
            &[key],
        )
        .unwrap();
        let groups = groups.unwrap();
        let start = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
                    start.wait();
                    let _ = groups.prune(batch.clone(), &mut ctx).unwrap();
                });
            }
        });
        let cut = groups.order.bound.load_full().unwrap();
        let value = cut.values[0].as_utf8().value().unwrap();
        assert_eq!(value.as_str(), text);
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let original = entries.execute_scalar(0, &mut ctx).unwrap();
        assert_ne!(value.as_ptr(), original.as_utf8().value().unwrap().as_ptr());
    }
}
