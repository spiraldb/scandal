//! Bind whole-file sums only after the host accepts the footer row count.
use scandal::plan::{AggRequest, Emit, FieldOrdinal, IntegerSum, Plan, SumWidth};
use scandal::scan::{Config, Query, Scan};
use std::sync::Arc;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::count::Count};
use vortex_array::arrays::{StructArray, struct_::StructArrayExt};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{Handle, Request, State};

pub(super) struct Offer {
    pub plan: Arc<Plan>,
    pub query: Query,
    pub aggregate: Emit,
}

impl Handle {
    pub(super) fn start(
        &mut self,
        plan: Arc<Plan>,
        query: Query,
        remaining: Option<u64>,
    ) -> VortexResult<()> {
        let mut config = Config::new(self.session.clone());
        config.reads = 1;
        config.bank = Some(Arc::clone(&self.bank));
        let scan = Scan::open(plan, query, config)?;
        let worker = scan.worker();
        self.state = State::Running(scan, worker, remaining);
        Ok(())
    }
}

pub(super) fn aggregate(
    plan: &Plan,
    columns: &[FieldOrdinal],
    count_only: &[bool],
) -> Option<Emit> {
    let fields = plan.dtype().as_struct_fields();
    let mut measures = vec![AggRequest::row_count()];
    for (&c, &counted) in columns.iter().zip(count_only) {
        let dtype = fields.field_by_index(c.0)?;
        if !counted && !dtype.is_signed_int() {
            return None;
        }
        measures.push(AggRequest::top_field(plan.dtype(), c, Count.bind(Default::default())).ok()?);
        if counted {
            continue;
        }
        measures
            .push(AggRequest::top_field(plan.dtype(), c, IntegerSum.bind(SumWidth::Wide)).ok()?);
    }
    Some(Emit::scalar_aggregate(measures))
}

pub(super) fn partial(
    array: ArrayRef,
    ctx: &mut ExecutionCtx,
    remaining: &mut u64,
    out: &mut Vec<i128>,
    count_only: &[bool],
) -> VortexResult<u64> {
    let fields = array.execute::<StructArray>(ctx)?;
    if fields.len() != 1 {
        vortex_bail!("expected one aggregate partial")
    }
    let count = |i, ctx: &mut ExecutionCtx| {
        fields
            .unmasked_field(i)
            .execute_scalar(0, ctx)?
            .as_primitive()
            .as_::<u64>()
            .ok_or_else(|| vortex_err!("missing aggregate count"))
    };
    let rows = count(0, ctx)?;
    *remaining = remaining
        .checked_sub(rows)
        .ok_or_else(|| vortex_err!("aggregate exceeds footer row count"))?;
    if rows == 0 {
        return Ok(0);
    }
    let mut i = 1;
    for &counted in count_only {
        if count(i, ctx)? != rows {
            vortex_bail!("null values unsupported")
        }
        i += 1;
        if counted {
            out.push(0);
            continue;
        }
        let scalar = fields.unmasked_field(i).execute_scalar(0, ctx)?;
        i += 1;
        out.push(
            IntegerSum::wide_value(&scalar)?.ok_or_else(|| vortex_err!("missing integer sum"))?,
        );
    }
    Ok(rows)
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_request_totals(h: &mut Handle) -> i32 {
    h.call(|h| {
        if !matches!(h.state, State::Opening(_)) {
            vortex_bail!("request totals before binding")
        }
        if matches!(h.request, Request::TopN { .. }) {
            vortex_bail!("totals and TopN are mutually exclusive")
        }
        h.request = Request::Totals;
        Ok(0)
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_answer_totals(h: &mut Handle, accept: i32) -> i32 {
    h.call(|h| {
        let State::Offering(offer) = std::mem::replace(&mut h.state, State::Done) else {
            vortex_bail!("no totals offer")
        };
        let Offer {
            plan,
            mut query,
            aggregate,
        } = *offer;
        let remaining = if accept != 0 {
            query.emit = aggregate;
            Some(plan.rows())
        } else {
            None
        };
        h.start(plan, query, remaining)?;
        Ok(0)
    })
}

/// # Safety
/// Both output words must be writable, aligned and non-overlapping.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_integer_sum(
    h: &mut Handle,
    i: usize,
    high: *mut i64,
    low: *mut u64,
) -> i32 {
    h.call(|h| {
        let &total = h
            .sums
            .get(i)
            .ok_or_else(|| vortex_err!("invalid total column"))?;
        // SAFETY: the host supplies distinct writable words.
        unsafe {
            high.write((total >> 64) as i64);
            // The ABI splits the two's-complement representation into words.
            #[allow(clippy::cast_possible_truncation, reason = "low 64 bits of the total")]
            low.write(total as u64);
        }
        Ok(0)
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_count_only(h: &mut Handle, i: usize) -> i32 {
    h.call(|h| {
        if !matches!(h.state, State::Opening(_)) {
            vortex_bail!("mark count columns before binding")
        }
        *h.count_only
            .get_mut(i)
            .ok_or_else(|| vortex_err!("invalid count column"))? = true;
        Ok(0)
    })
}
