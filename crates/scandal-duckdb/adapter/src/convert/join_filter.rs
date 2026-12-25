// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Optional hash-join prefilter. Only DuckDB's hash table can confirm a match.

use parking_lot::Mutex;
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
use vortex::expr::stats::StatsSession;
use vortex::expr::stats::rewrite::{StatsRewriteRule, helpers};
use vortex::expr::{BoundExpression, Expression, bound};
use vortex::mask::Mask;
use vortex::session::SessionExt;
use vortex::session::VortexSession;
use vortex::session::registry::CachedId;

use super::dtype::FromLogicalType;
use crate::cpp;
use crate::duckdb::{ExpressionClass, ExpressionRef};

#[derive(Debug, Clone)]
struct JoinFilter;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Test {
    Keys {
        drop_nulls: bool,
        supports_range: bool,
    },
    Disjoint,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Options {
    id: u64,
    key: PType,
    test: Test,
}

impl fmt::Display for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "join#{}", self.id)
    }
}

pub(super) fn bind(expr: &ExpressionRef, column: &Expression) -> Option<Expression> {
    if !column.is::<GetItem>() || !column.child(0).is_root() {
        return None;
    }
    let ExpressionClass::BoundFunction(function) = expr.as_class()? else {
        return None;
    };
    let ty = function.children().next()?.return_type();
    let DType::Primitive(key, _) = DType::from_logical_type(ty, Nullability::Nullable).ok()? else {
        return None;
    };
    if !key.is_int() {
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
                test: Test::Keys {
                    drop_nulls,
                    supports_range,
                },
            },
            [column.clone()],
        )
    })
}

pub(crate) fn register(session: &VortexSession) {
    // A session without statistics uses Scandal's built-in pruning rules.
    let Some(stats) = session.get_opt::<StatsSession>() else {
        return;
    };
    if stats.has_rewrite_for(JoinFilter.id()) {
        return;
    }
    // Table functions can be registered concurrently on a shared session.
    static REGISTER: Mutex<()> = Mutex::new(());
    let _guard = REGISTER.lock();
    if !stats.has_rewrite_for(JoinFilter.id()) {
        stats.register_rewrite(JoinFilter);
    }
}

impl StatsRewriteRule for JoinFilter {
    fn scalar_fn_id(&self) -> ScalarFnId {
        self.id()
    }

    fn is_cacheable(&self) -> bool {
        false
    }

    fn falsify(
        &self,
        expr: &BoundExpression,
        session: &VortexSession,
    ) -> VortexResult<Option<BoundExpression>> {
        let options = expr.as_::<Self>();
        let Test::Keys {
            drop_nulls,
            supports_range: true,
        } = options.test
        else {
            return Ok(None);
        };
        let key = expr.child(0);
        let (Some(lo), Some(hi)) = (helpers::min(key, session), helpers::max(key, session)) else {
            return Ok(None);
        };
        let disjoint = self.try_new_bound_expr(
            Options {
                test: Test::Disjoint,
                ..*options
            },
            [lo, hi],
        )?;
        // Min/max describe only non-null keys. If DuckDB preserves nulls or
        // cast errors, both endpoints must convert and every key must be valid.
        if drop_nulls || !key.dtype().is_nullable() {
            return Ok(Some(disjoint));
        }
        Ok(helpers::all_non_null(key, session).map(|valid| bound::and(valid, disjoint)))
    }
}

impl ScalarFnVTable for JoinFilter {
    type Options = Options;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.duckdb.join_filter");
        *ID
    }

    fn arity(&self, options: &Options) -> Arity {
        Arity::Exact(if options.test == Test::Disjoint { 2 } else { 1 })
    }

    fn child_name(&self, _: &Options, idx: usize) -> ChildName {
        if idx == 0 {
            "key".into()
        } else {
            "upper".into()
        }
    }

    fn return_dtype(&self, options: &Options, args: &[DType]) -> VortexResult<DType> {
        vortex_ensure!(
            args.iter()
                .all(|arg| matches!(arg, DType::Primitive(p, _) if *p == options.key)),
            "Unexpected DuckDB join key type"
        );
        Ok(DType::Bool(Nullability::NonNullable))
    }

    fn supports(&self, _: SupportsFn<'_>, options: &Options, args: &[DType]) -> bool {
        self.return_dtype(options, args).is_ok()
    }

    // Every integer key is legal. An unavailable DuckDB lookup discards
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
        let mut input = |i| -> VortexResult<PrimitiveArray> {
            let a = args.get(i)?.execute::<PrimitiveArray>(ctx)?;
            vortex_ensure!(
                a.len() == len && a.ptype() == options.key,
                "Invalid DuckDB join key buffer"
            );
            Ok(a)
        };
        let keys = input(0)?;
        let upper = (options.test == Test::Disjoint)
            .then(|| input(1))
            .transpose()?;
        let mut valid = keys.validity()?.execute_mask(len, ctx)?;
        if let Some(hi) = &upper {
            valid = &valid & &hi.validity()?.execute_mask(len, ctx)?;
        }
        let mut out = BitBufferMut::new_unset(len);
        let available = match_each_integer_ptype!(options.key, |T| {
            let data = |a: &PrimitiveArray| a.as_slice::<T>().as_ptr().cast::<u8>();
            // SAFETY: inputs have len entries and out has len zeroed bits
            // and remain live throughout this synchronous lookup.
            unsafe {
                cpp::duckdb_vx_join_lookup(
                    options.id,
                    data(&keys),
                    upper.as_ref().map_or(ptr::null(), data),
                    len,
                    size_of::<T>(),
                    out.as_mut_slice().as_mut_ptr(),
                )
            }
        });
        let keep_nulls = matches!(
            options.test,
            Test::Keys {
                drop_nulls: false,
                ..
            }
        );
        let bits = if !available {
            // Discard partial writes. Unavailable hints may never exclude rows.
            if upper.is_none() {
                BitBuffer::new_set(len)
            } else {
                BitBuffer::new_unset(len)
            }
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
