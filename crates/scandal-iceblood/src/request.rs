//! Build a single ScanDAL request after the file's schema is known.
use super::descriptor;
use super::{Builder, Partial, Wanted, expr};
use prost::Message;
use scandal::plan::{IntegerSum, SumWidth};
use scandal_c::*;
use std::io::{self, Write};
use std::ptr::null_mut;
use vortex_array::aggregate_fn::{
    AggregateFnVTableExt,
    fns::{count::Count, max::Max, min::Min},
};
use vortex_array::arrays::{StructArray, struct_::StructArrayExt};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::{Expression, col, pack, proto::ExprSerializeProtoExt};

// C workers also write to stderr. Submit each complete record in one write.
fn trace_expression(kind: &str, wire: &[u8]) {
    let mut line = format!("scandal {kind}=");
    for ch in String::from_utf8_lossy(wire).chars() {
        if ch.is_control() {
            line.extend(ch.escape_default());
        } else {
            line.push(ch);
        }
    }
    line.push('\n');
    let _ = io::stderr().write_all(line.as_bytes());
}

pub(super) fn check(err: *mut scandal_error) -> VortexResult<()> {
    if !err.is_null() {
        // SAFETY: caller transfers a fresh error from the preceding ABI call.
        vortex_bail!("{}", unsafe { take(err) }.to_string_lossy());
    }
    Ok(())
}

enum Total {
    Count,
    Sum,
    Min,
    Max,
}

impl Partial {
    fn extremum(&self, value: &Scalar) -> VortexResult<Option<i64>> {
        let scale = match value.dtype() {
            t if t.is_signed_int() => 1,
            t => crate::schema::temporal_scale(t)
                .ok_or_else(|| vortex_err!("unsupported extremum {t}"))?,
        };
        let Some(v) = value.value() else {
            vortex_ensure!(self.count == 0, "missing extremum");
            return Ok(None);
        };
        let raw = v.as_primitive().cast::<i64>()?;
        raw.checked_mul(scale)
            .map(Some)
            .ok_or_else(|| vortex_err!("timestamp overflow"))
    }
}

impl Builder {
    // The merger returns measures in request order after the leading row count.
    fn totals(&self) -> impl Iterator<Item = (usize, Total)> {
        self.projections
            .iter()
            .zip(&self.measures)
            .enumerate()
            .filter(|(_, (wire, _))| !self.rows_only && wire.as_slice() != b"skip")
            .flat_map(|(i, (_, &flags))| {
                [
                    Some(Total::Count),
                    (flags & 1 != 0).then_some(Total::Sum),
                    (flags & 2 != 0).then_some(Total::Min),
                    (flags & 4 != 0).then_some(Total::Max),
                ]
                .into_iter()
                .flatten()
                .map(move |total| (i, total))
            })
    }

    pub(super) fn values(&self, root: &DType) -> VortexResult<Vec<Expression>> {
        self.names
            .iter()
            .zip(&self.projections)
            .map(|(name, wire)| {
                if wire.is_empty() {
                    Ok(col(name.clone()))
                } else {
                    descriptor::project(wire, root)
                }
            })
            .collect()
    }

    // Top-N ranks group keys. Each retained group still carries its full count.
    fn group_count(
        &self,
        mode: i32,
        keys: &[Expression],
    ) -> VortexResult<Option<scandal_agg_request>> {
        vortex_ensure!(!keys.is_empty(), "grouping requires keys");
        match (mode, &self.wanted) {
            (2, Wanted::All | Wanted::Top(..)) => Ok(Some(scandal_agg_request::default())),
            (3, Wanted::All) => Ok(None),
            _ => vortex_bail!("unsupported row selection for grouping"),
        }
    }

    pub(super) fn publish(&self) -> VortexResult<()> {
        if let (Some((i, descending)), Some(dtype), Some(bytes)) =
            (self.cutoff, &self.dtype, &self.bound)
        {
            let field = dtype
                .as_struct_fields()
                .field(&self.names[i])
                .ok_or_else(|| vortex_err!("missing cutoff field"))?;
            expr::update(self.dynamic, &field, descending, bytes)?;
        }
        Ok(())
    }

    pub(super) fn start(
        &mut self,
        session: *const scandal_session,
        plan: &scandal_plan,
        config: &scandal_config,
        mode: i32,
    ) -> VortexResult<*mut scandal_scan> {
        let root = plan.plan.dtype();
        vortex_ensure!(self.dtype.is_none(), "invalid request");
        let (filter, dynamic) = expr::filters(session, root, &self.names, &self.filters)?;
        self.dynamic = dynamic;
        self.dtype = Some(root.clone());
        self.publish()?;
        let dynamics = [dynamic.cast_const()];
        let mut query = scandal_query {
            filter: filter.as_slice().into(),
            dynamics: dynamics.as_ptr(),
            dynamics_len: usize::from(!dynamic.is_null()),
            ..Default::default()
        };
        let selection;
        if let Some(ranges) = &self.selection {
            selection = scandal_rows {
                ranges: ranges.as_ptr(),
                len: ranges.len(),
            };
            query.rows = &selection;
        }
        let projection;
        let inputs;
        let mut measures = Vec::new();
        let count;
        let sum;
        let min;
        let max;
        let keys;
        let values = if self.rows_only {
            vortex_ensure!(mode == 1, "row count requires totals");
            Vec::new()
        } else {
            self.values(root)?
        };
        match mode {
            0 => {
                let fields = values
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(i, value)| (format!("c{i}"), value));
                projection = pack(fields, Nullability::NonNullable)
                    .serialize_proto()?
                    .encode_to_vec();
                query.emit.projection = projection.as_slice().into();
            }
            1 => {
                vortex_ensure!(
                    matches!(self.wanted, Wanted::All) && self.selection.is_none(),
                    "unexpected row selection for totals"
                );
                query.emit.kind = SCANDAL_AGGREGATE;
                // A nullable measure cannot tell us how many rows passed the filter.
                measures.push(scandal_agg_request::default());
                if !self.rows_only {
                    count = Count
                        .bind(Default::default())
                        .serialize_proto()?
                        .encode_to_vec();
                    sum = IntegerSum
                        .bind(SumWidth::Wide)
                        .serialize_proto()?
                        .encode_to_vec();
                    min = Min
                        .bind(Default::default())
                        .serialize_proto()?
                        .encode_to_vec();
                    max = Max
                        .bind(Default::default())
                        .serialize_proto()?
                        .encode_to_vec();
                    inputs = values
                        .iter()
                        .map(|n| n.serialize_proto().map(|e| e.encode_to_vec()))
                        .collect::<VortexResult<Vec<_>>>()?;
                    for (i, total) in self.totals() {
                        let function = match total {
                            Total::Count => &count,
                            Total::Sum => &sum,
                            Total::Min => &min,
                            Total::Max => &max,
                        };
                        measures.push(scandal_agg_request {
                            input: inputs[i].as_slice().into(),
                            function: function.as_slice().into(),
                            accept_reordered: 0,
                        });
                    }
                    vortex_ensure!(measures.len() > 1, "missing total measures");
                }
            }
            2 | 3 => {
                measures.extend(self.group_count(mode, &values)?);
                inputs = values
                    .iter()
                    .map(|n| n.serialize_proto().map(|e| e.encode_to_vec()))
                    .collect::<VortexResult<Vec<_>>>()?;
                keys = inputs
                    .iter()
                    .map(|input| scandal_bytes::from(input.as_slice()))
                    .collect::<Vec<_>>();
                query.emit.kind = SCANDAL_AGGREGATE;
                query.emit.keys = keys.as_ptr();
                query.emit.keys_len = keys.len();
            }
            _ => vortex_bail!("unknown output mode"),
        }
        query.emit.measures = measures.as_ptr();
        query.emit.measures_len = measures.len();
        let order;
        let order_expr;
        let top;
        if let Wanted::First(limit) = self.wanted {
            query.ordered = 1;
            query.wanted.kind = SCANDAL_FIRST;
            query.wanted.first = limit;
        } else if let Wanted::Top(i, desc, nulls, limit) = self.wanted {
            order_expr = values[i].serialize_proto()?.encode_to_vec();
            order = scandal_order_key {
                expr: order_expr.as_slice().into(),
                descending: desc.into(),
                nulls_first: nulls.into(),
            };
            top = scandal_top_n {
                keys: &order,
                keys_len: 1,
                float_order: SCANDAL_FLOAT_TOTAL_ORDER,
                limit,
                offset: 0,
                complete: 0,
            };
            query.wanted.kind = SCANDAL_TOP_N;
            query.wanted.top_n = &top;
        }
        let mut err = null_mut();
        // SAFETY: all descriptors and their message storage outlive both binding calls.
        unsafe {
            if mode == 1 {
                self.merger = scandal_merger_new(plan, &query, &mut err);
                check(err)?;
            }
            let scan = scandal_scan_open(plan, &query, config, &mut err);
            check(err)?;
            if std::env::var_os("SCANDAL_TRACE").is_some() {
                for wire in &self.projections {
                    if !self.rows_only && !wire.is_empty() && wire != b"skip" {
                        trace_expression("project", wire);
                    }
                }
                for filter in &self.filters {
                    if let expr::Filter::Expression(wire) = filter {
                        trace_expression("filter", wire);
                    }
                }
            }
            Ok(scan)
        }
    }

    pub(super) fn finish(&mut self, whole: &mut u64) -> VortexResult<()> {
        let mut err = null_mut();
        let merger = std::mem::replace(&mut self.merger, null_mut());
        // SAFETY: finish takes ownership even on error.
        let result = unsafe { scandal_merger_finish(merger, &mut err) };
        check(err)?;
        // SAFETY: success transfers one owned scalar batch.
        let (batch, mut ctx) = unsafe { take(result) }.into_parts();
        let fields = batch.array.execute::<StructArray>(&mut ctx)?;
        *whole = fields
            .unmasked_field(0)
            .execute_scalar(0, &mut ctx)?
            .as_primitive()
            .as_::<u64>()
            .ok_or_else(|| vortex_err!("missing row count"))?;
        let mut results = vec![Partial::default(); self.projections.len()];
        for (field, (i, total)) in self.totals().enumerate() {
            let value = fields
                .unmasked_field(field + 1)
                .execute_scalar(0, &mut ctx)?;
            let result = &mut results[i];
            match total {
                Total::Count => {
                    result.count = value
                        .as_primitive()
                        .as_::<u64>()
                        .ok_or_else(|| vortex_err!("missing count"))?;
                }
                Total::Sum => {
                    let wide = IntegerSum::wide_value(&value)?;
                    vortex_ensure!(wide.is_some() || result.count == 0, "missing sum");
                    result.sum = wide.unwrap_or_default();
                }
                Total::Min | Total::Max => {
                    let Some(v) = result.extremum(&value)? else {
                        continue;
                    };
                    if matches!(total, Total::Min) {
                        result.min = v;
                    } else {
                        result.max = v;
                    }
                }
            }
        }
        self.results = results;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Builder, Partial, Wanted};
    use crate::ibq_topn;
    use vortex_array::dtype::{DType, Nullability};
    use vortex_array::scalar::Scalar;
    use vortex_expr::col;
    use vortex_temporal::datetime::{Date, TimeUnit, Timestamp, TimestampOptions};

    #[test]
    fn temporal_totals_follow_host_units_and_require_exact_conversion() {
        let timestamp = |unit, tz, raw: i64| {
            Scalar::extension::<Timestamp>(TimestampOptions { unit, tz }, Scalar::from(raw))
        };
        let accepts = |value: &Scalar, flags| {
            let schema = DType::struct_(
                [("event", value.dtype().as_nullable())],
                Nullability::NonNullable,
            );
            let mut request = Builder::default();
            request.names.push("event".into());
            request.projections.push(vec![]);
            request.measures.push(flags);
            request.can_sum(&schema, false)
        };
        let partial = Partial {
            count: 1,
            ..Default::default()
        };
        for (value, expected) in [
            (
                Scalar::extension::<Date>(TimeUnit::Days, Scalar::from(-7i32)),
                -7,
            ),
            (timestamp(TimeUnit::Seconds, None, -7), -7_000_000),
            (timestamp(TimeUnit::Milliseconds, None, -7), -7_000),
            (timestamp(TimeUnit::Microseconds, None, -7), -7),
        ] {
            for flags in [2, 4, 6] {
                assert!(accepts(&value, flags));
            }
            assert!(!accepts(&value, 7));
            assert_eq!(partial.extremum(&value).unwrap(), Some(expected));
            let null = Scalar::null(value.dtype().as_nullable());
            assert_eq!(Partial::default().extremum(&null).unwrap(), None);
            assert!(partial.extremum(&null).is_err());
        }
        for value in [
            timestamp(TimeUnit::Nanoseconds, None, 1),
            timestamp(TimeUnit::Seconds, Some("UTC".into()), 1),
        ] {
            assert!(!accepts(&value, 6));
            assert!(partial.extremum(&value).is_err());
        }
        let overflow = timestamp(TimeUnit::Seconds, None, i64::MAX);
        assert!(partial.extremum(&overflow).is_err());
    }

    #[test]
    fn grouped_top_n_keeps_count_and_rejects_input_limits() {
        let mut request = Builder::default();
        request.names.extend(["a".to_owned(), "b".to_owned()]);
        let keys = [col("a"), col("b")];
        assert_eq!(ibq_topn(&mut request, 1, 1, 0, 10), 0);
        let count = request.group_count(2, &keys).unwrap().unwrap();
        assert_eq!(count.function.len, 0);
        assert_eq!(count.input.len, 0);
        assert!(request.group_count(3, &keys).is_err());
        request.wanted = Wanted::First(10);
        assert!(request.group_count(2, &keys).is_err());
    }
}
