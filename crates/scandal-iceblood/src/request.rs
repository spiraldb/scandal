//! Build a single ScanDAL request after the file's schema is known.
use super::descriptor;
use super::{Builder, Wanted, expr};
use prost::Message;
use scandal::plan::{IntegerSum, SumWidth};
use scandal_c::*;
use std::ptr::null_mut;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::count::Count};
use vortex_array::arrays::{StructArray, struct_::StructArrayExt};
use vortex_array::dtype::Nullability;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::{col, pack, proto::ExprSerializeProtoExt};

pub(super) fn check(err: *mut scandal_error) -> VortexResult<()> {
    if !err.is_null() {
        // SAFETY: caller transfers a fresh error from the preceding ABI call.
        vortex_bail!("{}", unsafe { take(err) }.to_string_lossy());
    }
    Ok(())
}

impl Builder {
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
        self.rows = plan.plan.rows();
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
        let key;
        let key_bytes;
        let values = self
            .names
            .iter()
            .zip(&self.projections)
            .map(|(name, wire)| {
                if wire.is_empty() {
                    Ok(col(name.clone()))
                } else {
                    descriptor::project(wire, root)
                }
            })
            .collect::<VortexResult<Vec<_>>>()?;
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
                    filter.is_empty()
                        && matches!(self.wanted, Wanted::All)
                        && self.selection.is_none(),
                    "totals require all rows"
                );
                count = Count
                    .bind(Default::default())
                    .serialize_proto()?
                    .encode_to_vec();
                sum = IntegerSum
                    .bind(SumWidth::Wide)
                    .serialize_proto()?
                    .encode_to_vec();
                inputs = self
                    .names
                    .iter()
                    .map(|n| col(n.clone()).serialize_proto().map(|e| e.encode_to_vec()))
                    .collect::<VortexResult<Vec<_>>>()?;
                for (input, only_count) in inputs.iter().zip(&self.counted) {
                    let mut measure = scandal_agg_request {
                        input: input.as_slice().into(),
                        function: count.as_slice().into(),
                        accept_reordered: 0,
                    };
                    measures.push(measure);
                    if !only_count {
                        measure.function = sum.as_slice().into();
                        measures.push(measure);
                    }
                }
                query.emit.kind = SCANDAL_AGGREGATE;
            }
            2 => {
                vortex_ensure!(
                    self.names.len() == 1 && matches!(self.wanted, Wanted::All),
                    "expected one group key"
                );
                key_bytes = values[0].serialize_proto()?.encode_to_vec();
                key = key_bytes.as_slice().into();
                measures.push(scandal_agg_request::default());
                query.emit.kind = SCANDAL_AGGREGATE;
                query.emit.keys = &key;
                query.emit.keys_len = 1;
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
                    if !wire.is_empty() && wire != b"skip" {
                        eprintln!("scandal project={}", String::from_utf8_lossy(wire));
                    }
                }
                for filter in &self.filters {
                    if let expr::Filter::Expression(wire) = filter {
                        eprintln!("scandal filter={}", String::from_utf8_lossy(wire));
                    }
                }
            }
            Ok(scan)
        }
    }

    pub(super) fn finish(&mut self) -> VortexResult<()> {
        let mut err = null_mut();
        let merger = std::mem::replace(&mut self.merger, null_mut());
        // SAFETY: finish takes ownership even on error.
        let result = unsafe { scandal_merger_finish(merger, &mut err) };
        check(err)?;
        // SAFETY: success transfers one owned scalar batch.
        let (batch, mut ctx) = unsafe { take(result) }.into_parts();
        let fields = batch.array.execute::<StructArray>(&mut ctx)?;
        let mut i = 0;
        for &only_count in &self.counted {
            let count = fields.unmasked_field(i).execute_scalar(0, &mut ctx)?;
            vortex_ensure!(
                count.as_primitive().as_::<u64>() == Some(self.rows),
                "nulls in non-null Iceblood input"
            );
            i += 1;
            let sum = if only_count {
                0
            } else {
                let value = fields.unmasked_field(i).execute_scalar(0, &mut ctx)?;
                i += 1;
                IntegerSum::wide_value(&value)?.ok_or_else(|| vortex_err!("missing sum"))?
            };
            self.sums.push(sum);
        }
        Ok(())
    }
}
