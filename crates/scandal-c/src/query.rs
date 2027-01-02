//! Bind each expression in the scope of the Rust request that consumes it.
use std::ptr::null_mut;

use prost::Message;
use scandal::condition::Advice;
use scandal::plan::{
    AggRequest, AggregateFnRef, BoundExpression, Emit, Field, FloatOrder, RowSet,
    UnnestNullHandling, UnnestSpec,
};
use scandal::scan::{OrderKey, Query, TopN, Wanted};
use vortex_array::dtype::{DType, FieldPath};
use vortex_array::proto::expr::AggregateFn;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::dynamic::Decoder;
use crate::ffi::*;

impl TryFrom<&scandal_range> for std::ops::Range<u64> {
    type Error = vortex_error::VortexError;

    fn try_from(range: &scandal_range) -> VortexResult<Self> {
        vortex_ensure!(range.start <= range.end, "reversed row range");
        Ok(range.start..range.end)
    }
}

impl scandal_query {
    pub(crate) unsafe fn bind(&self, plan: &scandal_plan) -> VortexResult<Query> {
        let root = plan.plan.dtype();
        // SAFETY: the host lends the request and all selected variants until return.
        unsafe {
            let mut decoder = Decoder::new(&plan.session, self.dynamics, self.dynamics_len);
            let rows = self
                .rows
                .as_ref()
                .map(|rows| {
                    slice(rows.ranges, rows.len)
                        .iter()
                        .map(std::ops::Range::try_from)
                        .collect::<VortexResult<Vec<_>>>()
                        .map(RowSet::from_ranges)
                })
                .transpose()?;
            let ordered = self.ordered != 0;
            let filter = decoder.optional(self.filter, root)?;
            let emit = self.emit.bind(&mut decoder, root)?;
            let wanted = self.wanted.bind(&mut decoder, root, &emit)?;
            Ok(Query {
                rows,
                filter,
                emit,
                ordered,
                wanted,
            })
        }
    }
}

impl Decoder<'_> {
    unsafe fn optional(
        &mut self,
        bytes: scandal_bytes,
        root: &DType,
    ) -> VortexResult<Option<BoundExpression>> {
        // SAFETY: caller lends every nonempty message to the decoder.
        (bytes.len != 0)
            .then(|| self.bind(unsafe { bytes.as_slice() }, root))
            .transpose()
    }
}

impl scandal_emit {
    unsafe fn bind(&self, decoder: &mut Decoder<'_>, root: &DType) -> VortexResult<Emit> {
        // SAFETY: only descriptors for the selected emit variant are borrowed.
        unsafe {
            match self.kind {
                SCANDAL_PROJECT => Ok(Emit::Project(
                    decoder.bind(self.projection.as_slice(), root)?,
                )),
                SCANDAL_AGGREGATE => Ok(Emit::Aggregate {
                    keys: slice(self.keys, self.keys_len)
                        .iter()
                        .map(|key| decoder.bind(key.as_slice(), root))
                        .collect::<VortexResult<_>>()?,
                    measures: slice(self.measures, self.measures_len)
                        .iter()
                        .map(|req| req.bind(decoder, root))
                        .collect::<VortexResult<_>>()?,
                }),
                SCANDAL_UNNEST => Ok(Emit::unnest(get(self.unnest).bind(decoder, root, &[])?)),
                SCANDAL_ZIPPED_UNNEST | SCANDAL_PROJECTED_UNNEST => {
                    // Both extensions begin with the original UNNEST descriptor.
                    let lists = get(self.unnest.cast::<scandal_zipped_unnest>());
                    let paths = slice(lists.zip_paths, lists.zip_paths_len);
                    let mut spec = lists.first.bind(decoder, root, paths)?;
                    if self.kind == SCANDAL_PROJECTED_UNNEST {
                        let request = get(self.unnest.cast::<scandal_projected_unnest>());
                        spec.output_fields =
                            slice(request.output_fields, request.output_fields_len)
                                .iter()
                                .map(|path| path.bind())
                                .collect::<VortexResult<_>>()?;
                    }
                    Ok(Emit::unnest(spec))
                }
                kind => vortex_bail!("invalid emit kind {kind}"),
            }
        }
    }
}

impl scandal_agg_request {
    unsafe fn bind(&self, decoder: &mut Decoder<'_>, root: &DType) -> VortexResult<AggRequest> {
        if self.input.len == 0 && self.function.len == 0 {
            return Ok(AggRequest::row_count());
        }
        vortex_ensure!(
            self.input.len != 0 && self.function.len != 0,
            "aggregate needs both input and function"
        );
        // SAFETY: the host supplies the serialized input and function for this measure.
        let (input, function) = unsafe { (self.input.as_slice(), self.function.as_slice()) };
        let proto =
            AggregateFn::decode(function).map_err(|e| vortex_err!("invalid aggregate: {e}"))?;
        let request = AggRequest::expr(
            decoder.bind(input, root)?,
            AggregateFnRef::from_proto(&proto, decoder.session)?,
        );
        Ok(if self.accept_reordered != 0 {
            request.with_float_reassociation()
        } else {
            request
        })
    }
}

impl scandal_field_path {
    unsafe fn bind(&self) -> VortexResult<FieldPath> {
        // SAFETY: the host lends the path and each non-null name until return.
        unsafe {
            slice(self.parts, self.len)
                .iter()
                .map(|&part| match part.as_ref() {
                    Some(name) => name.text().map(Field::from),
                    None => Ok(Field::ElementType),
                })
                .collect()
        }
    }
}

impl scandal_unnest {
    unsafe fn bind(
        &self,
        decoder: &mut Decoder<'_>,
        root: &DType,
        siblings: &[scandal_list_path],
    ) -> VortexResult<UnnestSpec> {
        let null_handling = match self.null_handling {
            SCANDAL_DROP => UnnestNullHandling::Drop,
            SCANDAL_PRESERVE_NULLS => UnnestNullHandling::PreserveNulls,
            SCANDAL_PRESERVE_NULLS_AND_EMPTY => UnnestNullHandling::PreserveNullsAndEmpty,
            kind => vortex_bail!("invalid null handling {kind}"),
        };
        // SAFETY: the UNNEST request owns the field names and expressions through binding.
        unsafe {
            let path = |ptr: *const scandal_bytes, len| {
                slice(ptr, len)
                    .iter()
                    .map(|part| part.text().map(Field::from))
                    .collect::<VortexResult<FieldPath>>()
            };
            let list_path = path(self.list_path, self.list_path_len)?;
            let zip_paths = siblings
                .iter()
                .map(|p| path(p.names, p.len))
                .collect::<VortexResult<Vec<_>>>()?;
            let element = UnnestSpec::elem_dtype(root, &list_path)?;
            let row =
                UnnestSpec::virtual_row_dtype_zipped(root, &list_path, &zip_paths, null_handling)?;
            Ok(UnnestSpec {
                list_path,
                zip_paths,
                null_handling,
                element_filter: decoder.optional(self.element_filter, &element)?,
                post_filter: decoder.optional(self.post_filter, &row)?,
                projection: decoder.bind(self.projection.as_slice(), &row)?,
                output_fields: Vec::new(),
            })
        }
    }
}

impl scandal_wanted {
    unsafe fn bind(
        &self,
        decoder: &mut Decoder<'_>,
        root: &DType,
        emit: &Emit,
    ) -> VortexResult<Wanted> {
        // SAFETY: only the selected order or advice descriptors are borrowed.
        unsafe {
            match self.kind {
                SCANDAL_ALL => Ok(Wanted::All),
                SCANDAL_FIRST => Ok(Wanted::First(self.first)),
                SCANDAL_TOP_N => Ok(Wanted::TopN(get(self.top_n).bind(decoder, root)?)),
                SCANDAL_HAVING => {
                    vortex_ensure!(
                        matches!(emit, Emit::Aggregate { keys, .. } if !keys.is_empty()),
                        "HAVING requires grouped aggregation"
                    );
                    vortex_ensure!(
                        self.advice_len == 1 && !self.advice.is_null(),
                        "HAVING requires one predicate"
                    );
                    let dtype = Query {
                        rows: None,
                        filter: None,
                        emit: emit.clone(),
                        ordered: false,
                        wanted: Wanted::All,
                    }
                    .dtype(root)?;
                    let predicate = decoder.bind(get(self.advice).as_slice(), &dtype)?;
                    vortex_ensure!(
                        matches!(predicate.dtype(), DType::Bool(_)),
                        "HAVING requires a boolean predicate"
                    );
                    Ok(Wanted::Having(predicate))
                }
                SCANDAL_CANDIDATES => {
                    let has_lookup = crate::session::has_integer_lookup(decoder.session);
                    Ok(Wanted::Candidates(
                        slice(self.advice, self.advice_len)
                            .iter()
                            .map(|expr| {
                                let advice = Advice::new(decoder.bind(expr.as_slice(), root)?)?;
                                Ok(if has_lookup {
                                    advice.with_integer_lookup(crate::session::c_integer_lookup)
                                } else {
                                    advice
                                })
                            })
                            .collect::<VortexResult<_>>()?,
                    ))
                }
                kind => vortex_bail!("invalid wanted kind {kind}"),
            }
        }
    }
}

impl scandal_top_n {
    unsafe fn bind(&self, decoder: &mut Decoder<'_>, root: &DType) -> VortexResult<TopN> {
        let float_order = match self.float_order {
            SCANDAL_FLOAT_ZEROS_EQUAL => FloatOrder::ZerosEqual,
            SCANDAL_FLOAT_TOTAL_ORDER => FloatOrder::TotalOrder,
            SCANDAL_FLOAT_CANONICAL => FloatOrder::Canonical,
            kind => vortex_bail!("invalid float order {kind}"),
        };
        // SAFETY: the host lends all order keys and their messages until return.
        let keys = unsafe {
            slice(self.keys, self.keys_len)
                .iter()
                .map(|key| {
                    Ok(OrderKey {
                        expr: decoder.bind(key.expr.as_slice(), root)?,
                        descending: key.descending != 0,
                        nulls_first: key.nulls_first != 0,
                    })
                })
                .collect::<VortexResult<_>>()?
        };
        Ok(TopN {
            keys,
            float_order,
            limit: self.limit,
            offset: self.offset,
            complete: self.complete != 0,
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_order_key_supported(
    plan: *const scandal_plan,
    expr: scandal_bytes,
    supported: *mut bool,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: the host lends the plan and message and provides separate output storage.
    unsafe {
        call(err, false, || {
            let plan = get(plan);
            let expr = expr.expr(&plan.session)?.bind(plan.plan.dtype())?;
            supported.write(
                OrderKey {
                    expr,
                    descending: false,
                    nulls_first: false,
                }
                .supported(),
            );
            Ok(true)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_query_dtype(
    plan: *const scandal_plan,
    query: *const scandal_query,
    err: *mut *mut scandal_error,
) -> *mut scandal_message {
    // SAFETY: the host lends the plan and query through binding.
    unsafe {
        call(err, null_mut(), || {
            let plan = get(plan);
            let dtype = get(query).bind(plan)?.dtype(plan.plan.dtype())?;
            Ok(owned(encode_dtype(&dtype)?))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::ptr;

    use prost::Message;
    use scandal::FieldOrdinal;
    use scandal::condition::{Conditions, InclusiveUpper, Zone, ZoneTable};
    use scandal::session::new_scan_session;
    use vortex_array::ExecutionCtx;
    use vortex_array::aggregate_fn::combined::PairOptions;
    use vortex_array::aggregate_fn::fns::mean::Mean;
    use vortex_array::aggregate_fn::fns::sum::Sum;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
    use vortex_array::dtype::DecimalDType;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::scalar::{DecimalValue, Scalar};
    use vortex_error::VortexResult;
    use vortex_expr::proto::ExprSerializeProtoExt;
    use vortex_expr::root;
    use vortex_expr::{and, cast, col, eq, gt, lit, or};
    use vortex_functions::expr::like;

    use crate::dynamic::Decoder;
    use crate::ffi::{SCANDAL_AGGREGATE, scandal_agg_request, scandal_emit};

    #[test]
    fn serialized_decimal_filter_prunes_stored_zones() -> VortexResult<()> {
        let session = new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let stored = DecimalDType::new(6, 2);
        let wide = DecimalDType::new(9, 3);
        let ty = DType::Decimal(stored, Nullability::Nullable);
        let root = DType::struct_(
            [("d", ty.clone()), ("s", DType::Utf8(Nullability::Nullable))],
            Nullability::NonNullable,
        );
        let value = |n, ty| Scalar::decimal(DecimalValue::I32(n), ty, Nullability::NonNullable);
        let x = cast(col("d"), DType::Decimal(wide, Nullability::Nullable));
        let threshold = lit(value(1260, wide));
        let tie = and(eq(x.clone(), threshold.clone()), like(col("s"), lit("ab%")));
        let lex = or(gt(x.clone(), threshold), tie);
        for (test, last_uncertain) in [(gt(x, lit(value(1255, wide))), 3), (lex, 7)] {
            let bytes = test.serialize_proto()?.encode_to_vec();
            // SAFETY: the request has no dynamic sources, and bytes outlive binding.
            let filter = unsafe {
                Decoder::new(&session, ptr::null(), 0).optional(bytes.as_slice().into(), &root)?
            };
            let tests = Conditions::compile(&root, filter.as_ref(), &[])?;
            let table = ZoneTable::from_zones(
                ty.clone(),
                [3, 7, 9].into(),
                &[125, 126, 127].map(|n| Zone {
                    min: Some(value(n, stored)),
                    upper: Some(InclusiveUpper(value(n, stored))),
                    null_count: Some(0),
                    ..Zone::default()
                }),
                &mut ctx,
            )?;
            let proof = tests
                .iter()
                .next()
                .ok_or_else(|| vortex_error::vortex_err!("missing decimal filter"))?
                .prove(0..9, &[(&FieldOrdinal(0).into(), &table)], &mut ctx)?;
            for row in 0..9 {
                assert_eq!(proof.permits(row, true), row >= 3);
                assert_eq!(proof.permits(row, false), row < last_uncertain);
            }
        }
        Ok(())
    }

    #[test]
    fn float_reassociation_is_per_measure() -> VortexResult<()> {
        let session = new_scan_session();
        let dtype = DType::Primitive(PType::F64, Nullability::NonNullable);
        let input = root().serialize_proto()?.encode_to_vec();
        let opts = NumericalAggregateOpts::default();
        for func in [
            Sum.bind(opts),
            Mean::combined().bind(PairOptions(opts, opts)),
        ] {
            let function = func.serialize_proto()?.encode_to_vec();
            let measures = [0, 1].map(|accept_reordered| scandal_agg_request {
                input: input.as_slice().into(),
                function: function.as_slice().into(),
                accept_reordered,
            });
            let emit = scandal_emit {
                kind: SCANDAL_AGGREGATE,
                measures: measures.as_ptr(),
                measures_len: measures.len(),
                ..Default::default()
            };
            // SAFETY: no dynamic sources, and both messages live through binding.
            let bound = unsafe {
                let mut decoder = Decoder::new(&session, ptr::null(), 0);
                emit.bind(&mut decoder, &dtype)?
            };
            assert!(!bound.aggregates()[0].allows_float_reassociation());
            assert!(bound.aggregates()[1].allows_float_reassociation());
        }
        Ok(())
    }
}
