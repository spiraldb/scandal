//! Immutable plan handles and the facts available without I/O.
mod directory;
pub use directory::*;

use std::ptr::null_mut;
use std::sync::Arc;

use prost::Message;
use scandal::operator::scan::{Cardinality, ScanEstimate};
use scandal::plan::{
    BoundExpression, Count, FieldOrdinal, FloatOrder, NullsOrder, Order, Plan, SortDirection,
    SortKey,
};
use vortex_array::ExecutionCtx;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_expr::Expression;
use vortex_session::VortexSession;

use crate::ffi::*;

#[derive(Clone)]
pub struct PlanHandle {
    pub session: VortexSession,
    pub plan: Arc<Plan>,
}

pub struct scandal_estimate {
    input: PlanHandle,
    estimate: Option<ScanEstimate>,
}

impl scandal_bytes {
    pub(crate) unsafe fn static_filter(
        self,
        session: &VortexSession,
        root: &DType,
    ) -> VortexResult<Option<(Expression, BoundExpression)>> {
        if self.len == 0 {
            return Ok(None);
        }
        // SAFETY: The host lends a filter message for the duration of binding.
        let expr = unsafe { self.expr(session)? };
        let bound = expr.bind(root)?;
        vortex_ensure!(bound.dtype().is_boolean(), "expected a boolean filter");
        Ok(Some((expr, bound)))
    }
}

impl From<Option<Cardinality>> for scandal_cardinality {
    fn from(value: Option<Cardinality>) -> Self {
        Self {
            known: value.is_some(),
            exact: value.and_then(Cardinality::exact_rows).is_some(),
            rows: value.map_or(0, Cardinality::rows),
        }
    }
}

impl From<Count> for scandal_count {
    fn from(
        Count {
            physical,
            lower,
            upper,
        }: Count,
    ) -> Self {
        Self {
            physical,
            lower,
            upper,
        }
    }
}

impl From<scandal_count> for Count {
    fn from(
        scandal_count {
            physical,
            lower,
            upper,
        }: scandal_count,
    ) -> Self {
        Self {
            physical,
            lower,
            upper,
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_clone(p: *const scandal_plan) -> *mut scandal_plan {
    // SAFETY: The host lends a live plan for the duration of the clone.
    unsafe { guard(|| owned(get(p).clone())) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_objects_len(p: *const scandal_plan) -> usize {
    // SAFETY: The host lends a live plan.
    unsafe { guard(|| get(p).plan.objects().len()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_object(
    p: *const scandal_plan,
    i: usize,
) -> scandal_numbered_object {
    // SAFETY: The plan lives as long as the borrowed object.
    unsafe {
        guard(|| {
            let (number, object) = &get(p).plan.objects()[i];
            scandal_numbered_object {
                number: *number,
                object: object.into(),
            }
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_with_objects(
    p: *const scandal_plan,
    objects: *const scandal_numbered_object,
    len: usize,
    err: *mut *mut scandal_error,
) -> *mut scandal_plan {
    // SAFETY: The host lends a plan, the object list and an optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let input = get(p);
            let bindings = slice(objects, len)
                .iter()
                .map(|o| (o.number, o.object.to_object()));
            Ok(owned(PlanHandle {
                session: input.session.clone(),
                plan: Arc::new(input.plan.as_ref().clone().with_objects(bindings)?),
            }))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_dtype(
    p: *const scandal_plan,
    err: *mut *mut scandal_error,
) -> *mut scandal_message {
    // SAFETY: The host lends a live plan and an optional error slot.
    unsafe {
        call(err, null_mut(), || {
            encode_dtype(get(p).plan.dtype()).map(owned)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_positions(p: *const scandal_plan) -> u64 {
    // SAFETY: The host lends a live plan.
    unsafe { guard(|| get(p).plan.rows()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_is_dense(p: *const scandal_plan) -> bool {
    // SAFETY: The host lends a live plan.
    unsafe { guard(|| get(p).plan.is_dense()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_dense_prefix(p: *const scandal_plan, out: *mut u64) -> bool {
    // SAFETY: The host lends a plan and a distinct writable output slot.
    unsafe {
        guard(|| {
            let Some(prefix) = get(p).plan.dense_prefix() else {
                return false;
            };
            out.write(prefix);
            true
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_count(p: *const scandal_plan) -> scandal_count {
    // SAFETY: The host lends a live plan.
    unsafe {
        guard(|| {
            let p = get(p);
            p.plan.count(&p.session).into()
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_with_counts(
    p: *const scandal_plan,
    counts: *const scandal_count,
    len: usize,
    err: *mut *mut scandal_error,
) -> *mut scandal_plan {
    // SAFETY: The host lends a plan, the counts and an optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let input = get(p);
            let counts = slice(counts, len)
                .iter()
                .copied()
                .map(Count::from)
                .collect();
            Ok(owned(PlanHandle {
                session: input.session.clone(),
                plan: Arc::new(input.plan.as_ref().clone().with_counts(counts)?),
            }))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_column_facts(
    p: *const scandal_plan,
    field: usize,
    out: *mut scandal_column_facts,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: The host lends a plan and distinct writable outputs.
    unsafe {
        call(err, false, || {
            let p = get(p);
            let facts = p.plan.column_facts(
                FieldOrdinal(field),
                &mut ExecutionCtx::new(p.session.clone()),
            );
            let mut result = scandal_column_facts {
                nulls_known: facts.null_count().is_some(),
                nulls: facts.null_count().unwrap_or_default(),
                ..Default::default()
            };
            if let Some((lo, hi)) = facts.scalar_bounds() {
                let lo = lo.to_proto()?.encode_to_vec();
                let hi = hi.to_proto()?.encode_to_vec();
                result.min = owned(lo);
                result.max = owned(hi);
            }
            out.write(result);
            Ok(true)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_estimate(
    p: *const scandal_plan,
    filter: scandal_bytes,
    err: *mut *mut scandal_error,
) -> *mut scandal_estimate {
    // SAFETY: The host lends the plan, filter bytes and an optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let p = get(p);
            let root = p.plan.dtype();
            let filter = filter
                .static_filter(&p.session, root)?
                .map(|(expr, _)| expr);
            let estimate = p.plan.cardinality(&p.session).map(|input| {
                let mut ctx = ExecutionCtx::new(p.session.clone());
                input.estimate(root, filter.iter(), |field| {
                    p.plan.column_facts(field, &mut ctx)
                })
            });
            Ok(owned(scandal_estimate {
                input: p.clone(),
                estimate,
            }))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_estimate_rows(e: *const scandal_estimate) -> scandal_cardinality {
    // SAFETY: The host lends a live estimate.
    unsafe {
        guard(|| {
            get(e)
                .estimate
                .as_ref()
                .map(ScanEstimate::cardinality)
                .into()
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_estimate_distinct(
    e: *const scandal_estimate,
    field: usize,
    limit: u64,
) -> scandal_cardinality {
    // SAFETY: The host lends a live estimate.
    unsafe {
        guard(|| {
            let e = get(e);
            e.estimate
                .as_ref()
                .and_then(|scan| {
                    let field = FieldOrdinal(field);
                    let facts = e
                        .input
                        .plan
                        .column_facts(field, &mut ExecutionCtx::new(e.input.session.clone()));
                    scan.distinct(field, &facts, Some(limit))
                })
                .into()
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_estimate_rejects_null(
    e: *const scandal_estimate,
    field: usize,
) -> bool {
    // SAFETY: The host lends a live estimate.
    unsafe {
        guard(|| {
            get(e)
                .estimate
                .as_ref()
                .is_some_and(|scan| scan.rejects_null(FieldOrdinal(field)))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_orders_len(p: *const scandal_plan) -> usize {
    // SAFETY: The host lends a live plan.
    unsafe { guard(|| get(p).plan.orders().len()) }
}

impl TryFrom<SortKey> for scandal_sort_key {
    type Error = ();
    fn try_from(key: SortKey) -> Result<Self, ()> {
        Ok(Self {
            descending: key.direction == SortDirection::Descending,
            nulls_known: key.nulls.is_some(),
            nulls_first: key.nulls == Some(NullsOrder::First),
            float_order: match key.comparator {
                FloatOrder::ZerosEqual => SCANDAL_FLOAT_ZEROS_EQUAL,
                FloatOrder::TotalOrder => SCANDAL_FLOAT_TOTAL_ORDER,
                FloatOrder::Canonical => SCANDAL_FLOAT_CANONICAL,
                // IEEE unordered comparisons do not declare a sort order.
                _ => return Err(()),
            },
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_order(
    p: *const scandal_plan,
    i: usize,
    field: usize,
    out: *mut scandal_sort_key,
) -> bool {
    // SAFETY: The host lends a plan and a distinct writable output slot.
    unsafe {
        guard(|| {
            let field = FieldOrdinal(field);
            let key = match &get(p).plan.orders()[i] {
                Order::Run(key) => (key.field == field).then_some(*key),
                Order::ByField(order) => order(field),
            };
            let Some(key) = key.and_then(|key| key.try_into().ok()) else {
                return false;
            };
            out.write(key);
            true
        })
    }
}
