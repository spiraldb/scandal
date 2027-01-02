// SPDX-License-Identifier: Apache-2.0
//! A bound DuckDB scalar with one argument per distinct scan column.

use std::cell::RefCell;
use std::fmt;
use std::ptr;
use std::sync::Arc;

use prost::Message;
use scandal::plan::{Arity, ChildName, ExecutionArgs, ScalarFnExprExt, ScalarFnId, ScalarFnVTable};
use vortex::array::arrays::ChunkedArray;
use vortex::array::kernel::SupportsFn;
use vortex::array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex::dtype::{DType, Nullability};
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::expr::Expression;
use vortex::proto::dtype as pb;
use vortex::session::VortexSession;
use vortex::session::registry::CachedId;

use super::dtype::FromLogicalType;
use super::vector::flat_vector_to_vortex;
use crate::cpp;
use crate::duckdb::{
    self, DataChunk, ExpressionRef, LogicalType, Vector, VectorRef, check_vx_error,
    duckdb_vector_size,
};
use crate::exporter::{ConversionCache, new_array_exporter};
use crate::projection::DuckdbField;

thread_local! {
    static ACTIVE_CACHE: RefCell<Option<Arc<ConversionCache>>> = const { RefCell::new(None) };
}

pub(crate) struct CacheScope(Option<Arc<ConversionCache>>);

impl Drop for CacheScope {
    fn drop(&mut self) {
        ACTIVE_CACHE.with(|cell| {
            *cell.borrow_mut() = self.0.take();
        });
    }
}

pub(crate) fn enter_cache(cache: &Arc<ConversionCache>) -> CacheScope {
    let prev = ACTIVE_CACHE.with(|cell| cell.borrow_mut().replace(Arc::clone(cache)));
    CacheScope(prev)
}

#[derive(Clone, Debug)]
pub(crate) struct DuckScalar;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct Bound {
    tree: Vec<u8>,
    inputs: Vec<DType>,
    output: DType,
    can_throw: bool,
    strict: bool,
    name: String,
}

impl fmt::Display for Bound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)
    }
}

// Reductions bind from the wire description even on the first execution.
// Keep the serialized bound tree in the key, never an address or SQL text.
#[derive(Clone, PartialEq, Message)]
struct Saved {
    #[prost(bytes, tag = "1")]
    tree: Vec<u8>,
    #[prost(message, repeated, tag = "2")]
    inputs: Vec<pb::DType>,
    #[prost(message, required, tag = "3")]
    output: pb::DType,
    #[prost(bool, tag = "4")]
    can_throw: bool,
    #[prost(bool, tag = "5")]
    strict: bool,
    #[prost(string, tag = "6")]
    name: String,
}

struct Binding(*mut std::ffi::c_void);

impl Drop for Binding {
    fn drop(&mut self) {
        // SAFETY: scalar_bind transferred ownership of the temporary inputs.
        unsafe { cpp::duckdb_vx_scalar_free(self.0) }
    }
}

pub(crate) fn bind(value: &ExpressionRef, fields: &[DuckdbField]) -> Option<Expression> {
    let output = DType::from_logical_type(value.return_type(), Nullability::Nullable).ok()?;
    if !crate::table_function::duckdb_type_matches(value.return_type(), &output) {
        return None;
    }
    let mut raw = std::mem::MaybeUninit::uninit();
    // SAFETY: the source lives through the call. Success initializes raw and
    // returns the sole owner of the columns and serialized tree.
    let owner = Binding(unsafe { cpp::duckdb_vx_scalar_bind(value.as_ptr(), raw.as_mut_ptr()) });
    if owner.0.is_null() {
        return None;
    }
    // SAFETY: owner keeps both nonempty slices live until copied below.
    let raw = unsafe { raw.assume_init() };
    let refs = unsafe { std::slice::from_raw_parts(raw.inputs, raw.count) };
    let mut inputs = Vec::with_capacity(raw.count);
    let mut args = Vec::with_capacity(raw.count);
    for &column in refs {
        // SAFETY: each reference is a column owned by the binding.
        let col = unsafe { duckdb::Expression::borrow(column) };
        let duckdb::ExpressionClass::BoundColumnRef(input) = col.as_class()? else {
            return None;
        };
        let field = fields.get(usize::try_from(input.index).ok()?)?;
        if !crate::table_function::duckdb_type_matches(col.return_type(), &field.dtype) {
            return None;
        }
        inputs.push(field.dtype.clone());
        args.push(field.expression());
    }
    let bound = Bound {
        tree: unsafe { std::slice::from_raw_parts(raw.bytes, raw.len) }.to_vec(),
        inputs,
        output,
        can_throw: raw.can_throw,
        strict: raw.strict,
        name: value.to_string(),
    };
    Some(DuckScalar.new_expr(Arc::new(bound), args))
}

impl ScalarFnVTable for DuckScalar {
    type Options = Arc<Bound>;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.duckdb.scalar");
        *ID
    }

    fn serialize(&self, call: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(
            Saved {
                tree: call.tree.clone(),
                inputs: call
                    .inputs
                    .iter()
                    .map(pb::DType::try_from)
                    .collect::<VortexResult<_>>()?,
                output: pb::DType::try_from(&call.output)?,
                can_throw: call.can_throw,
                strict: call.strict,
                name: call.name.clone(),
            }
            .encode_to_vec(),
        ))
    }

    fn deserialize(&self, bytes: &[u8], session: &VortexSession) -> VortexResult<Self::Options> {
        let call = Saved::decode(bytes).map_err(|e| vortex_err!("invalid DuckDB scalar: {e}"))?;
        Ok(Arc::new(Bound {
            tree: call.tree,
            inputs: call
                .inputs
                .iter()
                .map(|ty| DType::from_proto(ty, session))
                .collect::<VortexResult<_>>()?,
            output: DType::from_proto(&call.output, session)?,
            can_throw: call.can_throw,
            strict: call.strict,
            name: call.name,
        }))
    }

    fn arity(&self, call: &Self::Options) -> Arity {
        Arity::Exact(call.inputs.len())
    }

    fn child_name(&self, _: &Self::Options, idx: usize) -> ChildName {
        ChildName::from(Arc::<str>::from(format!("input_{idx}")))
    }

    fn return_dtype(&self, call: &Self::Options, args: &[DType]) -> VortexResult<DType> {
        vortex_ensure!(
            args.len() == call.inputs.len()
                && args
                    .iter()
                    .zip(&call.inputs)
                    .all(|(x, y)| x.eq_ignore_nullability(y)),
            "DuckDB scalar input type changed"
        );
        Ok(call.output.clone())
    }

    fn supports(&self, _: SupportsFn<'_>, call: &Self::Options, args: &[DType]) -> bool {
        self.return_dtype(call, args).is_ok()
    }

    fn is_infallible(&self, call: &Self::Options) -> bool {
        !call.can_throw
    }

    fn is_strict(&self, call: &Self::Options) -> bool {
        call.strict
    }

    fn execute(
        &self,
        call: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let len = args.row_count();
        let cached = ACTIVE_CACHE.with(|cell| cell.borrow().clone());
        let fallback;
        let cache = match cached.as_deref() {
            Some(cache) => cache,
            None => {
                fallback = ConversionCache::default();
                &fallback
            }
        };
        let columns = (0..call.inputs.len())
            .map(|i| new_array_exporter(args.get(i)?, cache, ctx))
            .collect::<VortexResult<Vec<_>>>()?;
        let types = call
            .inputs
            .iter()
            .map(LogicalType::try_from)
            .collect::<VortexResult<Vec<_>>>()?;
        let mut input = DataChunk::new(types);
        let ty = LogicalType::try_from(&call.output)?;
        let mut chunks = Vec::new();
        for start in (0..len).step_by(duckdb_vector_size()) {
            let n = (len - start).min(duckdb_vector_size());
            let mut result = Vector::with_capacity(&ty, duckdb_vector_size());
            input.reset();
            for (idx, column) in columns.iter().enumerate() {
                column.export(start, n, input.get_vector_mut(idx), ctx)?;
            }
            input.set_len(n);
            call.evaluate(&input, &mut result)?;
            chunks.push(flat_vector_to_vortex(&result, n)?);
        }
        if chunks.len() == 1 {
            return Ok(chunks.swap_remove(0));
        }
        Ok(ChunkedArray::try_new(chunks, call.output.clone())?.into_array())
    }
}

impl Bound {
    fn evaluate(&self, input: &DataChunk, result: &mut VectorRef) -> VortexResult<()> {
        let tree = &self.tree;
        let mut error = ptr::null_mut();
        // SAFETY: the executor borrows the typed chunk and destination only
        // during this call. Both have a DuckDB vector's capacity.
        let state = unsafe {
            cpp::duckdb_vx_scalar_execute(
                tree.as_ptr(),
                tree.len(),
                input.as_ptr(),
                result.as_ptr(),
                self.can_throw,
                self.strict,
                &raw mut error,
            )
        };
        // SAFETY: TryWrap transfers any exception message to this caller.
        unsafe { check_vx_error(error)? };
        vortex_ensure!(
            state == cpp::duckdb_state::DuckDBSuccess,
            "DuckDB expression execution failed"
        );
        Ok(())
    }
}
