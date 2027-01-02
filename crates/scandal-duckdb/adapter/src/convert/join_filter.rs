// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Optional hash-join prefilter. Only DuckDB's hash table can confirm a match.

use scandal::condition::MayContain;
use scandal::plan::{Arity, ChildName, ExecutionArgs, ScalarFnExprExt, ScalarFnId, ScalarFnVTable};
use std::fmt;
use std::ptr;
use vortex::array::arrays::{BoolArray, PrimitiveArray};
use vortex::array::kernel::SupportsFn;
use vortex::array::match_each_integer_ptype;
use vortex::array::scalar_fn::builtin::get_item::GetItem;
use vortex::array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex::buffer::{BitBuffer, BitBufferMut};
use vortex::dtype::{DType, Nullability, PType};
use vortex::error::{VortexResult, vortex_ensure};
use vortex::expr::{BoundExpression, Expression};
use vortex::extension::datetime::{Date, TimeUnit};
use vortex::mask::Mask;
use vortex::session::VortexSession;
use vortex::session::registry::CachedId;

use super::dtype::FromLogicalType;
use crate::cpp;
use crate::duckdb::{ExpressionClass, ExpressionRef, LogicalType, Vector};
use crate::exporter::{ConversionCache, canonical};

#[derive(Debug, Clone)]
struct JoinFilter;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Options {
    id: u64,
    key: DType,
    drop_nulls: bool,
    supports_range: bool,
}

impl fmt::Display for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "join#{}", self.id)
    }
}

pub(super) fn bind(expr: &ExpressionRef, column: &Expression) -> Option<Expression> {
    if !column.is_root() && (!column.is::<GetItem>() || !column.child(0).is_root()) {
        return None;
    }
    let ExpressionClass::BoundFunction(function) = expr.as_class()? else {
        return None;
    };
    let ty = function.children().next()?.return_type();
    let key = DType::from_logical_type(ty, Nullability::Nullable).ok()?;
    if !(key.is_int()
        || matches!(&key, DType::Utf8(_) | DType::Decimal(..))
        || key.as_extension_opt().is_some_and(|e| e.is::<Date>()))
    {
        return None;
    }
    let mut drop_nulls = false;
    let mut supports_range = false;
    // SAFETY: the bound function is borrowed for this call. Only a handle escapes.
    let id = unsafe {
        cpp::duckdb_vx_bind_join_filter(expr.as_ptr(), &raw mut drop_nulls, &raw mut supports_range)
    };
    (id != 0).then(|| {
        JoinFilter.new_expr(
            Options {
                id,
                key,
                drop_nulls,
                supports_range,
            },
            [column.clone()],
        )
    })
}

/// DuckDB marks a range only when the prefix bitmap excludes every key.
/// The hash join checks all candidates if the handle or a cast is unavailable.
pub(crate) fn bitmap(expr: &BoundExpression, _: &VortexSession) -> Option<MayContain> {
    let Options {
        id,
        key,
        drop_nulls,
        supports_range,
    } = expr.as_opt::<JoinFilter>()?;
    if !supports_range || (!drop_nulls && expr.child(0).dtype().is_nullable()) {
        return None;
    }
    let key = match key {
        DType::Primitive(key, _) => *key,
        DType::Extension(ext)
            if ext
                .metadata_opt::<Date>()
                .is_some_and(|u| *u == TimeUnit::Days)
                && matches!(ext.storage_dtype(), DType::Primitive(PType::I32, _)) =>
        {
            PType::I32
        }
        _ => return None,
    };
    let id = *id;
    let lookup: MayContain = match_each_integer_ptype!(key, |T| {
        Box::new(move |lo: i128, hi: i128| {
            let (Ok(lo), Ok(hi)) = (T::try_from(lo), T::try_from(hi)) else {
                return true;
            };
            let mut excluded = 0u8;
            // SAFETY: both endpoints have the bound source type. Each buffer
            // and the output byte live through this synchronous one-lane call.
            let available = unsafe {
                cpp::duckdb_vx_join_lookup(
                    id,
                    (&raw const lo).cast(),
                    (&raw const hi).cast(),
                    1,
                    size_of::<T>(),
                    &raw mut excluded,
                )
            };
            !available || excluded == 0
        })
    });
    Some(lookup)
}

impl ScalarFnVTable for JoinFilter {
    type Options = Options;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.duckdb.join_filter");
        *ID
    }

    fn arity(&self, _: &Options) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _: &Options, _: usize) -> ChildName {
        "key".into()
    }

    fn return_dtype(&self, options: &Options, args: &[DType]) -> VortexResult<DType> {
        vortex_ensure!(
            matches!(args, [arg] if arg.eq_ignore_nullability(&options.key)),
            "Unexpected DuckDB join key type"
        );
        Ok(DType::Bool(Nullability::NonNullable))
    }

    fn supports(&self, _: SupportsFn<'_>, options: &Options, args: &[DType]) -> bool {
        self.return_dtype(options, args).is_ok()
    }

    // Every matching key is legal. An unavailable DuckDB lookup discards
    // partial writes and keeps all candidates, including nulls.
    fn is_infallible(&self, _: &Options) -> bool {
        true
    }

    fn execute(
        &self,
        options: &Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let len = args.row_count();
        let keys = args.get(0)?;
        vortex_ensure!(
            keys.len() == len && keys.dtype().eq_ignore_nullability(&options.key),
            "Invalid DuckDB join key buffer"
        );
        let valid = keys.validity()?.execute_mask(len, ctx)?;
        if matches!(valid, Mask::AllFalse(_)) {
            return Ok(BoolArray::from(if options.drop_nulls {
                BitBuffer::new_unset(len)
            } else {
                BitBuffer::new_set(len)
            })
            .into_array());
        }
        let mut out = BitBufferMut::new_unset(len);
        let mut lookup = |data, width| {
            // SAFETY: the canonical buffer has len values of the bound DuckDB
            // type and remains live through this synchronous call.
            unsafe {
                cpp::duckdb_vx_join_lookup(
                    options.id,
                    data,
                    ptr::null(),
                    len,
                    width,
                    out.as_mut_slice().as_mut_ptr(),
                )
            }
        };
        let available = if let DType::Primitive(key, _) = options.key {
            let keys = keys.execute::<PrimitiveArray>(ctx)?;
            match_each_integer_ptype!(key, |T| {
                lookup(keys.as_slice::<T>().as_ptr().cast(), size_of::<T>())
            })
        } else {
            // Use the output conversion for DuckDB's date, decimal width and
            // string layout. Hashing Vortex views would hash buffer offsets.
            let ty = LogicalType::try_from(&options.key)?;
            let mut vector = Vector::with_capacity(&ty, len);
            canonical::new_exporter(keys, &ConversionCache::default(), ctx)?.export(
                0,
                len,
                &mut vector,
                ctx,
            )?;
            lookup(vector.as_ptr().cast(), 0)
        };
        let keep_nulls = !options.drop_nulls;
        let bits = if !available {
            BitBuffer::new_set(len)
        } else {
            match valid {
                Mask::AllTrue(_) => out.freeze(),
                Mask::AllFalse(_) if keep_nulls => BitBuffer::new_set(len),
                Mask::AllFalse(_) => BitBuffer::new_unset(len),
                Mask::Values(v) if keep_nulls => out.freeze() | !v.bit_buffer(),
                Mask::Values(v) => out.freeze() & v.bit_buffer(),
            }
        };
        Ok(BoolArray::from(bits).into_array())
    }
}
