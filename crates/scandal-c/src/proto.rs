//! Borrow protobuf bytes only while decoding into owned Vortex expressions.
use crate::{Handle, Request, State};
use prost::Message;
use vortex_array::proto::expr::Expr;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::Expression;

pub(super) struct Order {
    pub expr: Expression,
    pub descending: bool,
    pub nulls_first: bool,
}

#[repr(C)]
pub struct OrderKey {
    expr: *const u8,
    len: usize,
    descending: i32,
    nulls_first: i32,
}

impl Handle {
    /// # Safety
    /// A non-null input points to len readable bytes until return.
    unsafe fn decode_expr(&self, data: *const u8, len: usize) -> VortexResult<Expression> {
        if data.is_null() || len == 0 || len > isize::MAX as usize {
            vortex_bail!("invalid expression buffer")
        }
        // SAFETY: caller guarantees readable storage and we checked the size.
        let bytes = unsafe { std::slice::from_raw_parts(data, len) };
        let expr = Expr::decode(bytes).map_err(|e| vortex_err!("invalid expression: {e}"))?;
        Expression::from_proto(&expr, &self.session)
    }
}

/// # Safety
/// A non-null input points to len readable bytes until return.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_filter_expr(h: &mut Handle, data: *const u8, len: usize) -> i32 {
    h.call(|h| {
        if !matches!(h.state, State::Opening(_)) {
            vortex_bail!("filter requires an opening scan")
        }
        // SAFETY: the caller supplies the expression bytes.
        let expr = unsafe { h.decode_expr(data, len)? };
        h.filters.push(super::Filter::Expr(expr));
        Ok(0)
    })
}

/// # Safety
/// Non-null keys point to n aligned descriptors. Each non-null expression
/// points to len readable bytes. All inputs remain valid until return.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_request_topn_exprs(
    h: &mut Handle,
    keys: *const OrderKey,
    n: usize,
    want: u64,
) -> i32 {
    h.call(|h| {
        if !matches!(h.state, State::Opening(_))
            || !matches!(h.request, Request::All)
            || keys.is_null()
            || n == 0
            || n > isize::MAX as usize / size_of::<OrderKey>()
        {
            vortex_bail!("invalid TopN request")
        }
        // SAFETY: caller supplies aligned descriptors and we checked the size.
        let keys = unsafe { std::slice::from_raw_parts(keys, n) };
        let keys = keys
            .iter()
            .map(|key| {
                Ok(Order {
                    // SAFETY: caller guarantees each expression's lifetime.
                    expr: unsafe { h.decode_expr(key.expr, key.len)? },
                    descending: key.descending != 0,
                    nulls_first: key.nulls_first != 0,
                })
            })
            .collect::<VortexResult<Vec<_>>>()?;
        if want == 0 {
            return Ok(0);
        }
        h.request = Request::TopN { keys, want };
        Ok(1)
    })
}

#[cfg(test)]
mod tests {
    use super::{OrderKey, scandal_filter_expr, scandal_request_topn_exprs};
    use crate::{
        Event, Handle, Values, scandal_close, scandal_complete, scandal_open, scandal_project,
        scandal_release, scandal_step,
    };
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use parquet::arrow::ArrowWriter;
    use prost::Message;
    use std::sync::Arc;
    use vortex_array::scalar::NumericOperator;
    use vortex_expr::proto::ExprSerializeProtoExt;
    use vortex_expr::{Expression, binary, col, gt, lit, root};

    fn encode(expr: Expression) -> Vec<u8> {
        expr.serialize_proto().unwrap().encode_to_vec()
    }

    fn scan(configure: impl FnOnce(&mut Handle)) -> Result<Vec<i64>, String> {
        let groups =
            StringArray::from(vec![Some("b"), None, Some("a"), Some("a"), Some("a"), None]);
        let scores = Int64Array::from(vec![8, 1, 4, 4, 2, 99]);
        let batch = RecordBatch::try_from_iter([
            ("g", Arc::new(groups) as ArrayRef),
            ("s", Arc::new(scores) as ArrayRef),
        ])
        .unwrap();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let mut rows = Vec::new();
        // SAFETY: the handle is unique and read buffers outlive their calls.
        unsafe {
            let h = &mut *scandal_open(bytes.len() as u64);
            assert_eq!(scandal_project(h, b"s".as_ptr(), 1), 0);
            configure(h);
            let mut e = Event::default();
            let result = loop {
                match scandal_step(h, 0, &mut e) {
                    -1 => break Err(h.error.as_ref().unwrap().to_string_lossy().into_owned()),
                    0 => break Ok(rows),
                    1 => continue,
                    2 => {
                        let part = &bytes[usize::try_from(e.offset).unwrap()..]
                            [..usize::try_from(e.length).unwrap()];
                        assert_eq!(scandal_complete(h, 0, part.as_ptr(), part.len()), 0);
                    }
                    3 => {
                        let Values::Int(data) = &h.batch[0] else {
                            panic!("expected integers")
                        };
                        rows.extend_from_slice(data);
                        scandal_release(h);
                    }
                    _ => panic!("unexpected scan event"),
                }
            };
            scandal_close(h);
            result
        }
    }

    fn request(h: &mut Handle, first: Expression) -> i32 {
        let a = encode(first);
        let b = encode(col("s"));
        let keys = [
            OrderKey {
                expr: a.as_ptr(),
                len: a.len(),
                descending: 0,
                nulls_first: 1,
            },
            OrderKey {
                expr: b.as_ptr(),
                len: b.len(),
                descending: 1,
                nulls_first: 0,
            },
        ];
        // SAFETY: both buffers and descriptors are live until return.
        unsafe { scandal_request_topn_exprs(h, keys.as_ptr(), keys.len(), 2) }
    }

    #[test]
    fn protobuf_orders_hidden_nulls_first_then_descending_with_ties() {
        let mut rows = scan(|h| {
            let filter = encode(gt(lit(90_i64), col("s")));
            // SAFETY: filter bytes remain live until return.
            unsafe { assert_eq!(scandal_filter_expr(h, filter.as_ptr(), filter.len()), 0) };
            assert_eq!(request(h, col("g")), 1);
        })
        .unwrap();
        rows.sort_unstable();
        assert_eq!(rows, [1, 4, 4]);
    }

    #[test]
    fn earlier_range_guards_fallible_protobuf_filter() {
        let denominator = binary(NumericOperator::Sub, col("s"), lit(1i64));
        let ratio = binary(NumericOperator::Div, lit(12i64), denominator);
        let filter = encode(gt(ratio, lit(1i64)));
        let mut rows = scan(|h| {
            assert_eq!(crate::range::scandal_range(h, 0, 2, i64::MAX, 0, 0), 0);
            // SAFETY: filter bytes live through the call.
            unsafe {
                assert_eq!(scandal_filter_expr(h, filter.as_ptr(), filter.len()), 0);
            }
        })
        .unwrap();
        rows.sort();
        assert_eq!(rows, [2, 4, 4]);
    }

    #[test]
    fn malformed_and_unsupported_expressions_are_terminal() {
        for filter in [vec![0xff], encode(col("s"))] {
            // SAFETY: filter bytes remain live until return.
            let result = scan(|h| unsafe {
                scandal_filter_expr(h, filter.as_ptr(), filter.len());
            });
            assert!(result.is_err());
        }
        let error = scan(|h| assert_eq!(request(h, root()), 1)).unwrap_err();
        assert!(error.contains("unsupported TopN key"), "{error}");
    }
}
