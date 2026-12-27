//! A seat and the inclusive predicate sent to the lattice use the same
//! lexicographic order. A predicate always sees one complete tuple.
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use arc_swap::ArcSwapOption;
use rustc_hash::FxHashMap;
use scandal::kernel::RowSet;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_float_ptype};
use vortex_array::arrays::{ExtensionArray, PrimitiveArray, extension::ExtensionArrayExt};
use vortex_array::arrays::listview::{ListViewArrayExt, ListViewArraySlotsExt};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator as Op};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_expr::{and, col, compare_with_mode, is_not_null, lit, or};
use vortex_functions::dynamic_expression::{DynamicExpressionSource, input_field_name};
use vortex_functions::expr::{bound_dynamic_expression, is_null};
use vortex_row::{RowEncoder, RowSortField};

use crate::condition::Advice;
use crate::plan::FloatOrder;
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
    pub fn bind(request: TopN, root: &DType, prune: bool) -> VortexResult<(Arc<Self>, Advice)> {
        vortex_ensure!(!request.keys.is_empty(), "Top-N needs a leading order key");
        vortex_ensure!(matches!(request.float_order, FloatOrder::TotalOrder
            | FloatOrder::ZerosEqual | FloatOrder::Canonical), "unordered float comparison");
        for key in &request.keys {
            let ty = key.expr.dtype();
            vortex_ensure!(key.expr.is_root_bound_to(root), "wrong order key root");
            vortex_ensure!(matches!(ty, DType::Primitive(..) | DType::Bool(_) | DType::Utf8(_)
                | DType::Binary(_) | DType::Decimal(..)) || matches!(ty, DType::Extension(e) if e.storage_dtype().is_int()),
                "unsupported order key {ty}");
        }
        let spec = RowEncoder::new(request.keys.iter().map(|k| RowSortField::new(k.descending, k.nulls_first)));
        let result = Arc::new(Self { request, spec, prune, bound: Default::default() });
        let expr = bound_dynamic_expression(result.clone(),
            result.request.keys.iter().map(|k| k.expr.clone()));
        Ok((result, Advice::new(expr)?))
    }

    pub fn k(&self) -> u64 {
        if self.request.limit == 0 { 0 }
        else { self.request.offset.saturating_add(self.request.limit) }
    }

    fn publish(&self, key: &[u8], values: &[Scalar]) {
        if !self.prune { return }
        let mut old = self.bound.load();
        loop {
            if old.as_ref().is_some_and(|c| c.key.as_slice() <= key) { return }
            let next = Cut {
                generation: old.as_ref().map_or(1, |c| c.generation + 1),
                key: key.to_vec(), values: values.to_vec(),
            };
            let prev = self.bound.compare_and_swap(&old, Some(Arc::new(next)));
            if old.as_ref().map(Arc::as_ptr) == prev.as_ref().map(Arc::as_ptr) { return }
            old = prev;
        }
    }
}

impl fmt::Display for Order {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("Top-N") }
}

impl DynamicExpressionSource for Order {
    fn generation(&self) -> u64 {
        self.bound.load().as_ref().map_or(0, |c| c.generation)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let bound = self.bound.load();
        let Some(cut) = bound.as_ref() else { return lit(true).bind(scope) };
        let mut tail = None;
        let mode = CompareMode::new(self.request.float_order);
        for (i, (k, v)) in self.request.keys.iter().zip(&cut.values).enumerate().rev() {
            let x = col(input_field_name(i));
            let test = if v.is_null() {
                let same = is_null(x.clone());
                let ties = tail.map_or_else(|| same.clone(), |t| and(same.clone(), t));
                if k.nulls_first { ties } else { or(is_not_null(x), ties) }
            } else {
                let cmp = |op| compare_with_mode(op, mode, x.clone(), lit(v.clone()));
                let earlier = if let Some(t) = tail {
                    or(cmp(if k.descending { Op::Gt } else { Op::Lt }), and(cmp(Op::Eq), t))
                } else {
                    cmp(if k.descending { Op::Gte } else { Op::Lte })
                };
                if k.nulls_first { or(is_null(x), earlier) } else { earlier }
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
        return Ok(a.clone().execute::<ExtensionArray>(ctx)?.storage_array().clone());
    }
    if !a.dtype().is_float() || mode == FloatOrder::TotalOrder { return Ok(a.clone()) }
    let a = a.clone().execute::<PrimitiveArray>(ctx)?;
    Ok(match_each_float_ptype!(a.ptype(), |T| {
        let zero = T::default();
        let data: Vec<T> = a.as_slice::<T>().iter().map(|&x| {
            if x == zero { zero }
            else if mode == FloatOrder::Canonical && x.is_nan() { T::NAN }
            else { x }
        }).collect();
        PrimitiveArray::new::<T>(data, a.validity()?.clone()).into_array()
    }))
}

pub(crate) type Site = (usize, usize);
type Bucket = (Vec<Scalar>, Vec<(Site, u64)>);

/// A bounded ordered set per seat. Only the last bucket can spill over k.
/// A stretch whose last position leaves the set can retire immediately.
#[derive(Default)]
pub(crate) struct Best {
    keys: BTreeMap<Vec<u8>, Bucket>,
    rows: FxHashMap<Site, BTreeSet<u64>>,
    len: u64,
    pub seen: u64,
}

impl Best {
    pub fn enter(
        &mut self, order: &Order, site: Site, live: &RowSet, batch: &ArrayRef,
        ctx: &mut ExecutionCtx, mut release: impl FnMut(Site),
    ) -> VortexResult<RowSet> {
        let cols = order.request.keys.iter()
            .map(|k| crate::recipes::apply(batch, &k.expr, ctx))
            .collect::<VortexResult<Vec<_>>>()?;
        let normalized = cols.iter().map(|v| normalize(v, order.request.float_order, ctx))
            .collect::<VortexResult<Vec<_>>>()?;
        let keys = order.spec.encode(&normalized, ctx)?;
        let bytes = keys.elements().clone().execute::<PrimitiveArray>(ctx)?;
        let ranks = live.ranks();
        self.seen += live.len();
        let k = order.k();
        let ties = !order.request.complete;
        for i in 0..keys.len() {
            let start = keys.offset_at(i, ctx);
            let key = &bytes.as_slice::<u8>()[start..start + keys.size_at(i, ctx)];
            if self.len >= k {
                let worst = self.keys.last_key_value().unwrap().0.as_slice();
                if key > worst || key == worst && !ties { continue }
            }
            let pos = ranks.select(i as u64).unwrap();
            let bucket = match self.keys.get_mut(key) {
                Some(b) => b,
                None => {
                    let values = cols.iter().map(|a| a.execute_scalar(i, ctx))
                        .collect::<VortexResult<Vec<_>>>()?;
                    self.keys.entry(key.to_vec()).or_insert((values, vec![]))
                }
            };
            bucket.1.push((site, pos));
            self.rows.entry(site).or_default().insert(pos);
            self.len += 1;
            if self.len <= k { continue }
            let mut worst = self.keys.last_entry().unwrap();
            let positions = &mut worst.get_mut().1;
            if ties && self.len - (positions.len() as u64) < k { continue }
            let n = if ties { positions.len() } else { 1 };
            self.len -= n as u64;
            for _ in 0..n {
                let (origin, row) = positions.pop().unwrap();
                let rows = self.rows.get_mut(&origin).unwrap();
                rows.remove(&row);
                if rows.is_empty() {
                    self.rows.remove(&origin);
                    if origin != site { release(origin) }
                }
            }
            if positions.is_empty() { worst.remove(); }
        }
        if self.len >= k {
            let (key, (values, _)) = self.keys.last_key_value().unwrap();
            order.publish(key, values);
        }
        RowSet::from_indices(self.rows.get(&site).into_iter().flatten().copied().collect())
    }

    pub fn merge(order: &Order, seats: impl Iterator<Item = Self>) -> VortexResult<Vec<(Site, RowSet)>> {
        let mut sites = BTreeMap::new();
        let mut groups = vec![];
        for seat in seats {
            sites.extend(seat.rows.into_keys().map(|s| (s, vec![])));
            groups.extend(seat.keys);
        }
        groups.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut left = order.k();
        let mut cut = None;
        for (key, (_, rows)) in groups {
            if left == 0 && (order.request.complete || cut.as_ref() != Some(&key)) { break }
            for (site, pos) in rows {
                if left == 0 && order.request.complete { break }
                sites.get_mut(&site).unwrap().push(pos);
                left = left.saturating_sub(1);
            }
            cut = Some(key);
        }
        sites.into_iter().map(|(s, rows)| Ok((s, RowSet::from_indices(rows)?))).collect()
    }
}
