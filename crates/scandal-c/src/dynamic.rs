//! Resolve process-local sources while decoding Vortex expressions.
use std::collections::BTreeMap;
use std::ptr::null_mut;
use std::sync::Arc;

use prost::Message;
use scandal::condition::Predicate;
use scandal::condition::join::{JoinFilter, JoinKeys};
use scandal::plan::{BoundExpression, ScalarFnId, ScalarFnVTableExt};
use vortex_array::dtype::DType;
use vortex_array::proto::expr::Expr;
use vortex_array::scalar_fn::session::ScalarFnSessionExt;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::Expression;
use vortex_functions::dynamic_expression::{
    DynamicExpression, DynamicExpressionOptions, DynamicExpressionSource,
};
use vortex_session::VortexSession;

use crate::ffi::*;

pub enum scandal_dynamic {
    Predicate {
        session: VortexSession,
        source: Arc<Predicate>,
    },
    Join(Arc<JoinFilter>),
}
pub type scandal_join_keys = JoinKeys;

/// One decoder per request, so a source retains its identity across all
/// expressions, even when it occurs in several slots in the C array.
pub(crate) struct Decoder<'a> {
    pub session: &'a VortexSession,
    sources: Vec<&'a scandal_dynamic>,
    joins: BTreeMap<*const JoinFilter, DType>,
    dependencies: Vec<Arc<Predicate>>,
}

impl scandal_bytes {
    pub(crate) unsafe fn expr(self, session: &VortexSession) -> VortexResult<Expression> {
        // SAFETY: the caller provides the message bytes through return.
        let proto = Expr::decode(unsafe { self.as_slice() })
            .map_err(|e| vortex_err!("invalid expression: {e}"))?;
        Expression::from_proto(&proto, session)
    }
}

impl<'a> Decoder<'a> {
    pub(crate) unsafe fn new(
        session: &'a VortexSession,
        sources: *const *const scandal_dynamic,
        len: usize,
    ) -> Self {
        // SAFETY: each entry names a live source for the whole call.
        let sources = unsafe { slice(sources, len).iter().map(|&p| get(p)).collect() };
        Self {
            session,
            sources,
            joins: BTreeMap::new(),
            dependencies: vec![],
        }
    }

    pub(crate) fn bind(&mut self, bytes: &[u8], root: &DType) -> VortexResult<BoundExpression> {
        let expr = Expr::decode(bytes).map_err(|e| vortex_err!("invalid expression: {e}"))?;
        self.node(&expr, root)
    }

    fn node(&mut self, expr: &Expr, root: &DType) -> VortexResult<BoundExpression> {
        if expr.id == "vortex.root" {
            vortex_ensure!(expr.children.is_empty(), "root must have no children");
            return Ok(BoundExpression::new_root(root.clone()));
        }
        let children = expr
            .children
            .iter()
            .map(|e| self.node(e, root))
            .collect::<VortexResult<Vec<_>>>()?;
        let function = if expr.id == "vortex.dynamic_expression" {
            let index = u32::from_le_bytes(
                expr.metadata()
                    .try_into()
                    .map_err(|_| vortex_err!("expected four bytes for dynamic index"))?,
            ) as usize;
            let source = self
                .sources
                .get(index)
                .ok_or_else(|| vortex_err!("invalid dynamic index {index}"))?;
            let source: Arc<dyn DynamicExpressionSource> = match source {
                scandal_dynamic::Predicate { source, .. } => {
                    let fields = source
                        .scope()
                        .as_struct_fields_opt()
                        .ok_or_else(|| vortex_err!("invalid dynamic scope"))?;
                    vortex_ensure!(
                        fields
                            .fields()
                            .eq(children.iter().map(|child| child.dtype().as_nullable())),
                        "incompatible dynamic inputs"
                    );
                    self.dependencies.push(Arc::clone(source));
                    Arc::clone(source) as Arc<dyn DynamicExpressionSource>
                }
                scandal_dynamic::Join(join) => {
                    let [child] = children.as_slice() else {
                        vortex_bail!("a join needs one key")
                    };
                    let dtype = child.dtype().as_nullable();
                    vortex_ensure!(dtype.is_int(), "expected an integer join key");
                    vortex_ensure!(
                        self.joins
                            .insert(Arc::as_ptr(join), dtype.clone())
                            .is_none_or(|prior| prior == dtype),
                        "incompatible join keys"
                    );
                    Arc::clone(join) as Arc<dyn DynamicExpressionSource>
                }
            };
            DynamicExpression.bind(DynamicExpressionOptions::new(source))
        } else {
            let id = ScalarFnId::new(expr.id.as_str());
            self.session
                .scalar_fns()
                .registry()
                .get(&id)
                .ok_or_else(|| vortex_err!("unknown expression id: {id}"))?
                .deserialize(expr.metadata(), self.session)?
        };
        BoundExpression::try_new(function, children)
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_dynamic_new(
    session: *const scandal_session,
    inputs: *const scandal_bytes,
    len: usize,
    err: *mut *mut scandal_error,
) -> *mut scandal_dynamic {
    // SAFETY: the session and dtype descriptors stay live during decoding.
    unsafe {
        call(err, null_mut(), || {
            let session = get(session);
            let types = slice(inputs, len)
                .iter()
                .map(|input| input.dtype(session))
                .collect::<VortexResult<Vec<_>>>()?;
            Ok(owned(scandal_dynamic::Predicate {
                session: session.clone(),
                source: Predicate::new(&types),
            }))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_dynamic_set(
    dynamic: *const scandal_dynamic,
    expr: scandal_bytes,
    sources: *const *const scandal_dynamic,
    len: usize,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: dynamic handles and serialized expression live through the call.
    unsafe {
        call(err, false, || {
            let scandal_dynamic::Predicate { session, source } = get(dynamic) else {
                vortex_bail!("cannot replace a join predicate")
            };
            let mut decoder = Decoder::new(session, sources, len);
            let body = decoder.bind(expr.as_slice(), source.scope())?;
            source.set(body, decoder.dependencies)?;
            Ok(true)
        })
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_dynamic_join() -> *mut scandal_dynamic {
    guard(|| owned(scandal_dynamic::Join(Arc::new(JoinFilter::default()))))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_join_keys_new(
    join: *const scandal_dynamic,
    rows: u64,
    bytes: usize,
    err: *mut *mut scandal_error,
) -> *mut scandal_join_keys {
    // SAFETY: the host borrows the join source through this call.
    unsafe {
        call(err, null_mut(), || {
            let scandal_dynamic::Join(source) = get(join) else {
                vortex_bail!("expected a join source")
            };
            Ok(owned(source.build(rows, bytes)))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_join_keys_needed(keys: *const scandal_join_keys) -> bool {
    // SAFETY: the caller holds a live builder.
    guard(|| unsafe { get(keys).needed() })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_join_keys_extend_i64(
    keys: *mut scandal_join_keys,
    values: *const i64,
    len: usize,
) {
    // SAFETY: keys is exclusive and values is readable for len elements.
    guard(|| unsafe { get_mut(keys).extend(slice(values, len).iter().copied()) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_join_keys_extend_u64(
    keys: *mut scandal_join_keys,
    values: *const u64,
    len: usize,
) {
    // SAFETY: keys is exclusive and values is readable for len elements.
    guard(|| unsafe { get_mut(keys).extend(slice(values, len).iter().copied()) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_join_keys_finish(keys: *mut scandal_join_keys) {
    // SAFETY: the caller transfers the unique builder.
    guard(|| unsafe { take(keys).finish() })
}
