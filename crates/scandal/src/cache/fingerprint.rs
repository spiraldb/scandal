// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Deterministic, collision-resistant BLAKE3 fingerprinting for [`Plan`](crate::Plan) storage identities,
//! static [`BoundExpression`] conjuncts, and [`Emit`] scan outputs (`Project`, `Aggregate`,
//! `Unnest`).

use std::ops::Range;

use blake3::Hasher;
use vortex_array::dtype::{DType, Field, FieldPath, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{DecimalValue, PValue, Scalar, ScalarValue};
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_array::scalar_fn::{ScalarFnRef, ScalarFnVTable};
use vortex_expr::{BoundLambda, Expression, Lambda};
use vortex_functions::dynamic::DynamicComparison;
use vortex_functions::dynamic_expression::DynamicExpression;
use vortex_functions::list_transform::{ListTransform, ListTransformOptions};
use vortex_functions::lower_bound::{LowerBound as LowerBoundFn, LowerBoundKind};

use crate::compile::membership::literal_value;
use crate::compile::{ScanProgram, program::PartialMergeStrategy};
use crate::io::{ObjectIdentity, ObjectRevision};
use crate::kernel::RowSet;
use crate::operator::scan::ScanRequest;
use crate::plan::{AggRequest, Emit, UnnestNullHandling, UnnestSpec};

use super::{CacheKey, CacheNamespace};

// A v1 key could contain another object's data if its scope ended in a latency suffix.
const FP_DOMAIN_VERSION: &[u8] = b"scandal.kv.fp.v2";

/// Pre-hashed prefix for [`CacheNamespace::Block`] keys sharing one `(identity, object_len)`.
///
/// Cloning the internal `blake3::Hasher` per block avoids re-hashing `ObjectIdentity` strings
/// on every block probe of a multi-block read.
#[derive(Clone, Debug)]
pub struct BlockKeyHasher {
    hasher: Hasher,
}

impl BlockKeyHasher {
    /// Finalizes a [`CacheNamespace::Block`] key for `(block_idx, block_size)` from the
    /// pre-hashed `(identity, object_len)` state.
    #[inline]
    #[must_use]
    pub fn key(&self, block_idx: u64, block_size: u32) -> CacheKey {
        let mut h = self.hasher.clone();
        h.update(&block_idx.to_le_bytes());
        h.update(&block_size.to_le_bytes());
        CacheKey::new(CacheNamespace::Block, *h.finalize().as_bytes())
    }
}

/// Epoch of expression-evaluation semantics folded into every *derived* key
/// ([`CanonicalFingerprint::conjunct_key`], [`CanonicalFingerprint::scan_result_key`]).
///
/// Raw-byte keys (`metadata_key`, `block_key`) omit it: their values do not depend on evaluation.
/// Bump it on any change that can alter an evaluated value: a scalar-function or aggregate
/// kernel fix, a change to encoding compute, or an upgrade of the pinned Vortex revision
/// ([`EVAL_SEMANTICS_VORTEX_REV`]). A bump orphans old derived entries instead of serving them.
pub const EVAL_SEMANTICS_EPOCH: u32 = 1;

/// The Vortex revision [`EVAL_SEMANTICS_EPOCH`] was last reviewed against. A test compares it
/// with the workspace manifest, so upgrading Vortex fails until someone reviews new scalar
/// functions for determinism, updates this revision and decides whether to bump the epoch.
pub const EVAL_SEMANTICS_VORTEX_REV: &str = "f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f";

/// Restrict shared keys to the pinned Vortex namespace. Exclude functions
/// that depend on row position, plan structure, runtime filters or host state.
/// Check the namespace once per scalar node, including in nested expressions.
pub(crate) fn is_deterministic_scalar_fn(id: &str) -> bool {
    let Some(name) = id.strip_prefix("vortex.") else {
        return false;
    };
    !(name.starts_with("row_idx")
        || name.starts_with("row_count")
        || name.starts_with("plan.")
        || name.starts_with("dynamic")
        || name.starts_with("datafusion.")
        || name.starts_with("test."))
}

/// Physical storage identity of a cacheable [`crate::plan::Plan`] slice.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PlanCacheIdentity {
    pub object: ObjectIdentity,
    pub row_range: Range<u64>,
    pub delete_digest: Option<[u8; 32]>,
    pub format_tag: &'static str,
    pub extra: Vec<u8>,
}

impl PlanCacheIdentity {
    /// Creates a [`PlanCacheIdentity`] for `(format_tag, object, row_range)`.
    #[must_use]
    pub fn new(format_tag: &'static str, object: ObjectIdentity, row_range: Range<u64>) -> Self {
        Self {
            object,
            row_range,
            delete_digest: None,
            format_tag,
            extra: Vec::new(),
        }
    }

    /// Attaches or folds a 32-byte deletion-vector / selection digest into this identity.
    ///
    /// If a `delete_digest` is already present (e.g. nested `Plan::Deleted`), combines both
    /// deterministically via BLAKE3 so outer delete layers can never overwrite inner ones.
    #[must_use]
    pub fn with_delete_digest(mut self, digest: [u8; 32]) -> Self {
        self.delete_digest = Some(match self.delete_digest {
            None => digest,
            Some(prev) => {
                let mut h = Hasher::new();
                h.update(FP_DOMAIN_VERSION);
                h.update(b":chained_deletes:");
                h.update(&prev);
                h.update(&digest);
                *h.finalize().as_bytes()
            }
        });
        self
    }

    /// Attaches format-specific disambiguating metadata bytes (e.g. projected layout sub-root or
    /// schema evolution mapping).
    #[must_use]
    pub fn with_extra(mut self, extra: Vec<u8>) -> Self {
        self.extra = extra;
        self
    }

    /// Returns `true` iff the underlying [`ObjectIdentity`] is pinned to a revision.
    #[inline]
    #[must_use]
    pub fn has_version_token(&self) -> bool {
        self.object.revision.is_pinned()
    }

    /// Computes a canonical 32-byte BLAKE3 digest of this plan slice identity.
    #[must_use]
    pub fn fingerprint_bytes(&self) -> [u8; 32] {
        let mut h = Hasher::new();
        h.update(FP_DOMAIN_VERSION);
        h.update(b":plan_identity:");
        hash_str(&mut h, self.format_tag);
        hash_object_identity(&mut h, &self.object);
        h.update(&self.row_range.start.to_le_bytes());
        h.update(&self.row_range.end.to_le_bytes());
        match &self.delete_digest {
            None => {
                h.update(&[0u8]);
            }
            Some(d) => {
                h.update(&[1u8]);
                h.update(d);
            }
        }
        hash_bytes(&mut h, &self.extra);
        *h.finalize().as_bytes()
    }
}

/// Namespace of deterministic BLAKE3 fingerprinting routines for metadata, blocks, predicate
/// bitmaps, scan projections, and aggregate partials.
#[derive(Copy, Clone, Debug, Default)]
pub struct CanonicalFingerprint;

impl CanonicalFingerprint {
    /// Fingerprints a single static filter conjunct against `(plan_id, root_dtype)` into a
    /// [`CacheNamespace::PredicateBitmap`] key, returning `None` if `conjunct` is dynamic or
    /// unserializable.
    ///
    /// Commutative `AND` / `OR` subtrees inside `conjunct` are canonicalized so equivalent
    /// boolean reorderings produce identical keys.
    #[must_use]
    pub fn conjunct_key(
        plan_id: &PlanCacheIdentity,
        conjunct: &BoundExpression,
        root_dtype: &DType,
    ) -> Option<CacheKey> {
        let expr_hash = digest_bound_expr(conjunct)?;
        let mut h = Hasher::new();
        h.update(FP_DOMAIN_VERSION);
        h.update(b":conjunct_bitmap:");
        h.update(&EVAL_SEMANTICS_EPOCH.to_le_bytes());
        h.update(&plan_id.fingerprint_bytes());
        if !hash_dtype(&mut h, root_dtype) {
            return None;
        }
        h.update(&expr_hash);
        Some(CacheKey::new(
            CacheNamespace::PredicateBitmap,
            *h.finalize().as_bytes(),
        ))
    }

    /// Fingerprints all compiled predicates and the normalized output of a request
    /// into [`CacheNamespace::AggregatePartial`] (for scalar aggregates) or
    /// [`CacheNamespace::ScanResult`] (for projections, grouped partials and `Unnest`).
    ///
    /// Dynamic expressions and file-relative deletes awaiting placement have
    /// no stable result key. A plan with stored deletes includes their digest
    /// in its identity after the format binds them to the physical rows.
    ///
    /// Flattens top-level `BooleanOperator::And` trees and sorts individual conjunct digests
    /// lexicographically + deduplicates them so `WHERE a AND b` and `WHERE b AND a` always map to
    /// the **exact same** [`CacheKey`].
    #[must_use]
    pub fn scan_result_key(
        plan_id: &PlanCacheIdentity,
        request: &ScanRequest,
        root_dtype: &DType,
    ) -> Option<CacheKey> {
        // A request-level delete has file coordinates. Its extent and
        // relationship to this plan are unknown until expansion.
        if request.deletes.is_some() {
            return None;
        }
        let program = &request.program;
        Self::residual_result_key(
            plan_id,
            program.conjuncts().iter().map(|c| &c.eval),
            program,
            root_dtype,
        )
    }

    /// Only the worker can discharge predicates using local evidence.
    pub(crate) fn residual_result_key<'a>(
        plan_id: &PlanCacheIdentity,
        static_conjuncts: impl ExactSizeIterator<Item = &'a BoundExpression>,
        request: &ScanProgram,
        root_dtype: &DType,
    ) -> Option<CacheKey> {
        // A rechecked predicate can be omitted on a subset of morsels.
        // The resulting rows cannot be reused as the exact result.
        if request.conjuncts().iter().any(|c| c.is_advisory()) {
            return None;
        }
        let mut flat_conjuncts = Vec::with_capacity(static_conjuncts.len());
        for c in static_conjuncts {
            collect_and_leaves(c, &mut flat_conjuncts);
        }

        let mut conjunct_digests = Vec::with_capacity(flat_conjuncts.len());
        for leaf in flat_conjuncts {
            conjunct_digests.push(digest_bound_expr(leaf)?);
        }
        conjunct_digests.sort_unstable();
        conjunct_digests.dedup();

        let mut h = Hasher::new();
        h.update(FP_DOMAIN_VERSION);
        h.update(b":scan_output:v3:");
        h.update(&EVAL_SEMANTICS_EPOCH.to_le_bytes());
        h.update(&plan_id.fingerprint_bytes());
        if !hash_dtype(&mut h, root_dtype) {
            return None;
        }
        hash_usize(&mut h, conjunct_digests.len());
        for d in &conjunct_digests {
            h.update(d);
        }
        let emit = request.emit();
        // A result produced with permission to reassociate floating sums
        // cannot satisfy a stricter execution of the same expressions.
        hash_usize(&mut h, request.aggregates().len());
        for slot in 0..request.aggregates().len() {
            h.update(&[match request.partial_merge_strategy(slot) {
                PartialMergeStrategy::Reorderable => 0,
                PartialMergeStrategy::Positioned => 1,
                PartialMergeStrategy::Ordered => 2,
                PartialMergeStrategy::NeedsProof => 3,
            }]);
        }
        if !hash_emit(&mut h, emit) {
            return None;
        }

        let namespace = if emit.is_scalar_aggregate() {
            CacheNamespace::AggregatePartial
        } else {
            CacheNamespace::ScanResult
        };
        Some(CacheKey::new(namespace, *h.finalize().as_bytes()))
    }

    /// Computes a [`CacheNamespace::Metadata`] key for `(identity, tag)`.
    #[must_use]
    pub fn metadata_key(identity: &ObjectIdentity, tag: &str) -> CacheKey {
        let mut h = Hasher::new();
        h.update(FP_DOMAIN_VERSION);
        h.update(b":metadata:");
        hash_object_identity(&mut h, identity);
        hash_str(&mut h, tag);
        CacheKey::new(CacheNamespace::Metadata, *h.finalize().as_bytes())
    }

    /// Pre-hashes the `(identity, object_len)` prefix for [`Self::block_key`] so multi-block
    /// lookups/publishes avoid re-hashing the object identity on every block.
    #[must_use]
    pub fn block_key_hasher(identity: &ObjectIdentity, object_len: Option<u64>) -> BlockKeyHasher {
        let mut h = Hasher::new();
        h.update(FP_DOMAIN_VERSION);
        h.update(b":block:");
        hash_object_identity(&mut h, identity);
        match object_len {
            Some(len) => {
                h.update(&[1]);
                h.update(&len.to_le_bytes());
            }
            None => {
                h.update(&[0]);
            }
        }
        BlockKeyHasher { hasher: h }
    }

    /// Include the object extent in a [`CacheNamespace::Block`] key. A later
    /// registration with a contradictory length must miss, even when its
    /// purported tail coincides with an entire cached interior block.
    #[must_use]
    pub fn block_key(
        identity: &ObjectIdentity,
        object_len: Option<u64>,
        block_idx: u64,
        block_size: u32,
    ) -> CacheKey {
        Self::block_key_hasher(identity, object_len).key(block_idx, block_size)
    }

    /// Computes a canonical 32-byte digest of a delete or keep [`RowSet`].
    ///
    /// Canonicalizes via sorted disjoint intervals (`to_runs_vec()`) so identical logical row sets
    /// represented as `Range`, `Runs`, `Bitmap`, `Indices`, or `Roaring` hash identically, while
    /// domain-separating `is_included` (`true` = surviving keep-set vs `false` = excluded delete-mask).
    #[must_use]
    pub fn delete_rowset_digest(rows: &RowSet, is_included: bool) -> [u8; 32] {
        let mut h = Hasher::new();
        h.update(FP_DOMAIN_VERSION);
        h.update(b":delete_rowset:");
        h.update(&[u8::from(is_included)]);
        let runs = rows.to_runs_vec();
        hash_usize(&mut h, runs.len());
        for r in &runs {
            h.update(&r.start.to_le_bytes());
            h.update(&r.end.to_le_bytes());
        }
        *h.finalize().as_bytes()
    }
}

fn collect_and_leaves<'a>(expr: &'a BoundExpression, out: &mut Vec<&'a BoundExpression>) {
    if expr.as_opt::<Boolean>() == Some(&BooleanOperator::And) && expr.children().len() == 2 {
        collect_and_leaves(expr.child(0), out);
        collect_and_leaves(expr.child(1), out);
    } else {
        out.push(expr);
    }
}

fn collect_boolean_op_leaves<'a>(
    expr: &'a BoundExpression,
    op: BooleanOperator,
    out: &mut Vec<&'a BoundExpression>,
) {
    if expr.as_opt::<Boolean>() == Some(&op) && expr.children().len() == 2 {
        collect_boolean_op_leaves(expr.child(0), op, out);
        collect_boolean_op_leaves(expr.child(1), op, out);
    } else {
        out.push(expr);
    }
}

fn digest_bound_expr(expr: &BoundExpression) -> Option<[u8; 32]> {
    let mut h = Hasher::new();
    h.update(FP_DOMAIN_VERSION);
    h.update(b":bound_expr:");
    if !hash_bound_expr(&mut h, expr) {
        return None;
    }
    Some(*h.finalize().as_bytes())
}

fn hash_bound_expr(h: &mut Hasher, expr: &BoundExpression) -> bool {
    if expr.is::<DynamicExpression>() || expr.is::<DynamicComparison>() {
        return false;
    }
    if expr.is_root() {
        h.update(&[0u8]);
        return hash_dtype(h, expr.dtype());
    }
    let Some(scalar_fn) = expr.as_scalar() else {
        return false;
    };

    // Commutative & associative flattening for `BooleanOperator::And` and `BooleanOperator::Or`:
    // `(a AND b) AND c` and `c AND (b AND a)` hash identically!
    if let Some(&op @ (BooleanOperator::And | BooleanOperator::Or)) = expr.as_opt::<Boolean>()
        && expr.children().len() == 2
    {
        let mut leaves = Vec::new();
        collect_boolean_op_leaves(expr, op, &mut leaves);
        let mut leaf_digests = Vec::with_capacity(leaves.len());
        for leaf in leaves {
            let mut sub = Hasher::new();
            if !hash_bound_expr(&mut sub, leaf) {
                return false;
            }
            leaf_digests.push(*sub.finalize().as_bytes());
        }
        leaf_digests.sort_unstable();
        leaf_digests.dedup();
        h.update(&[2u8]);
        h.update(&[match op {
            BooleanOperator::And => 1u8,
            BooleanOperator::Or => 2u8,
        }]);
        if !hash_dtype(h, expr.dtype()) {
            return false;
        }
        hash_usize(h, leaf_digests.len());
        for d in &leaf_digests {
            h.update(d);
        }
        return true;
    }

    h.update(&[1u8]);
    if !hash_dtype(h, expr.dtype()) {
        return false;
    }
    if !hash_scalar_fn(h, scalar_fn) {
        return false;
    }
    hash_usize(h, expr.children().len());
    for child in expr.children() {
        if !hash_bound_expr(h, child) {
            return false;
        }
    }
    true
}

fn hash_unbound_expr(h: &mut Hasher, expr: &Expression) -> bool {
    match expr {
        Expression::Root => {
            h.update(&[0u8]);
            true
        }
        Expression::Variable(name) => {
            h.update(&[1u8]);
            hash_str(h, name.as_ref());
            true
        }
        Expression::Scalar {
            scalar_fn,
            children,
        } => {
            if scalar_fn.is::<DynamicExpression>() || scalar_fn.is::<DynamicComparison>() {
                return false;
            }
            h.update(&[2u8]);
            if !hash_scalar_fn(h, scalar_fn) {
                return false;
            }
            hash_usize(h, children.len());
            for c in children.iter() {
                if !hash_unbound_expr(h, c) {
                    return false;
                }
            }
            true
        }
    }
}

fn hash_scalar_fn(h: &mut Hasher, scalar_fn: &ScalarFnRef) -> bool {
    if scalar_fn.is::<DynamicExpression>() || scalar_fn.is::<DynamicComparison>() {
        return false;
    }
    // Exact typed literal hashing: avoids protobuf `Int64Value` conflation of i8/i16/i32/i64 and
    // preserves exact IEEE-754 bit patterns (`-0.0` vs `+0.0`, NaN payloads) + exact `DType`!
    if let Some(scalar) = literal_value(scalar_fn) {
        hash_str(h, Literal.id().as_ref());
        h.update(&[1u8]);
        return hash_scalar(h, scalar);
    }

    let fn_id = scalar_fn.id();
    if !is_deterministic_scalar_fn(fn_id.as_ref()) {
        return false;
    }
    hash_str(h, fn_id.as_ref());

    // `ListTransform` lambdas don't implement protobuf `serialize()`, so hash `Lambda`/`BoundLambda`
    // structurally!
    if let Some(lt_opts) = scalar_fn.as_opt::<ListTransform>() {
        h.update(&[2u8]);
        return match lt_opts {
            ListTransformOptions::Lambda(lambda) => {
                h.update(&[0u8]);
                hash_lambda(h, lambda)
            }
            ListTransformOptions::Bound(bound) => {
                h.update(&[1u8]);
                hash_bound_lambda(h, bound)
            }
        };
    }

    if let Some(kind) = scalar_fn.as_opt::<LowerBoundFn>() {
        h.update(&[3u8]);
        h.update(&[match kind {
            LowerBoundKind::Min => 0u8,
            LowerBoundKind::Max => 1u8,
        }]);
        return true;
    }

    match scalar_fn.options().serialize() {
        Ok(Some(meta_bytes)) => {
            h.update(&[4u8]);
            hash_bytes(h, &meta_bytes);
            true
        }
        // Fail closed when a custom/process-local `ScalarFnVTable` returns `Ok(None)` or `Err`.
        Ok(None) | Err(_) => false,
    }
}

fn hash_lambda(h: &mut Hasher, lambda: &Lambda) -> bool {
    hash_usize(h, lambda.params().len());
    for p in lambda.params() {
        hash_str(h, p.as_ref());
    }
    hash_unbound_expr(h, lambda.body())
}

fn hash_bound_lambda(h: &mut Hasher, bound: &BoundLambda) -> bool {
    let params = bound.params();
    hash_usize(h, params.nfields());
    for (name, dt) in params.names().iter().zip(params.fields()) {
        hash_str(h, name.as_ref());
        if !hash_dtype(h, &dt) {
            return false;
        }
    }
    hash_bound_expr(h, bound.body())
}

fn hash_emit(h: &mut Hasher, emit: &Emit) -> bool {
    match emit {
        Emit::Project(proj) => {
            h.update(&[1u8]);
            hash_bound_expr(h, proj)
        }
        Emit::Aggregate {
            keys,
            measures: aggs,
        } => {
            // Preserve both wire formats. Scalar tag 7 omits the key count
            // and excludes legacy signed sums that could hide overflow.
            // Grouped tag 5 excludes legacy finalized singleton states.
            if keys.is_empty() {
                h.update(&[7u8]);
            } else {
                h.update(&[5u8]);
                hash_usize(h, keys.len());
                for key in keys {
                    if !hash_bound_expr(h, key) {
                        return false;
                    }
                }
            }
            hash_usize(h, aggs.len());
            for req in aggs {
                if !hash_agg_request(h, req) {
                    return false;
                }
            }
            true
        }
        Emit::Unnest(spec) => {
            h.update(&[4u8]);
            hash_unnest_spec(h, spec)
        }
    }
}

fn hash_agg_request(h: &mut Hasher, req: &AggRequest) -> bool {
    hash_str(h, req.func().id().as_ref());
    let Ok(Some(opts_bytes)) = req.func().options().serialize() else {
        return false;
    };
    hash_bytes(h, &opts_bytes);
    match req.input() {
        None => {
            h.update(&[0u8]);
            true
        }
        Some(expr) => {
            h.update(&[1u8]);
            hash_bound_expr(h, expr)
        }
    }
}

fn hash_unnest_spec(h: &mut Hasher, spec: &UnnestSpec) -> bool {
    hash_field_path(h, &spec.list_path);
    h.update(&[match spec.null_handling {
        UnnestNullHandling::Drop => 0u8,
        UnnestNullHandling::PreserveNulls => 1u8,
        UnnestNullHandling::PreserveNullsAndEmpty => 2u8,
    }]);
    match &spec.element_filter {
        None => {
            h.update(&[0u8]);
        }
        Some(ef) => {
            h.update(&[1u8]);
            if !hash_bound_expr(h, ef) {
                return false;
            }
        }
    }
    match &spec.post_filter {
        None => {
            h.update(&[0u8]);
        }
        Some(pf) => {
            h.update(&[1u8]);
            if !hash_bound_expr(h, pf) {
                return false;
            }
        }
    }
    hash_bound_expr(h, &spec.projection)
}

fn hash_field_path(h: &mut Hasher, path: &FieldPath) {
    hash_usize(h, path.parts().len());
    for part in path.parts() {
        match part {
            Field::Name(name) => {
                h.update(&[1u8]);
                hash_str(h, name.as_ref());
            }
            Field::ElementType => {
                h.update(&[2u8]);
            }
        }
    }
}

fn hash_scalar(h: &mut Hasher, scalar: &Scalar) -> bool {
    if !hash_dtype(h, scalar.dtype()) {
        return false;
    }
    hash_opt_scalar_value(h, scalar.dtype(), scalar.value())
}

fn hash_opt_scalar_value(h: &mut Hasher, dtype: &DType, val: Option<&ScalarValue>) -> bool {
    let Some(v) = val else {
        h.update(&[0u8]);
        return true;
    };
    h.update(&[1u8]);
    let effective_dt = match dtype {
        DType::Extension(ext) => ext.storage_dtype(),
        other => other,
    };
    match v {
        ScalarValue::Bool(b) => {
            h.update(&[1u8, u8::from(*b)]);
            true
        }
        ScalarValue::Primitive(pv) => {
            h.update(&[2u8]);
            hash_pvalue(h, *pv);
            true
        }
        ScalarValue::Decimal(dv) => {
            h.update(&[3u8]);
            match dv {
                DecimalValue::I8(x) => {
                    h.update(&[1u8]);
                    h.update(&x.to_le_bytes());
                }
                DecimalValue::I16(x) => {
                    h.update(&[2u8]);
                    h.update(&x.to_le_bytes());
                }
                DecimalValue::I32(x) => {
                    h.update(&[3u8]);
                    h.update(&x.to_le_bytes());
                }
                DecimalValue::I64(x) => {
                    h.update(&[4u8]);
                    h.update(&x.to_le_bytes());
                }
                DecimalValue::I128(x) => {
                    h.update(&[5u8]);
                    h.update(&x.to_le_bytes());
                }
                DecimalValue::I256(x) => {
                    h.update(&[6u8]);
                    h.update(&x.to_le_bytes());
                }
            }
            true
        }
        ScalarValue::Utf8(s) => {
            h.update(&[4u8]);
            hash_str(h, s.as_str());
            true
        }
        ScalarValue::Binary(b) => {
            h.update(&[5u8]);
            hash_bytes(h, b.as_slice());
            true
        }
        ScalarValue::Tuple(elems) => {
            h.update(&[6u8]);
            hash_usize(h, elems.len());
            match effective_dt {
                DType::List(edt, _) | DType::FixedSizeList(edt, ..) => elems
                    .iter()
                    .all(|e| hash_opt_scalar_value(h, edt, e.as_ref())),
                DType::Struct(sf, _) => {
                    if elems.len() != sf.nfields() {
                        return false;
                    }
                    elems
                        .iter()
                        .zip(sf.fields())
                        .all(|(e, fdt)| hash_opt_scalar_value(h, &fdt, e.as_ref()))
                }
                DType::Map(mdt, _) => {
                    let entry_dt = mdt.entries_dtype();
                    elems
                        .iter()
                        .all(|e| hash_opt_scalar_value(h, &entry_dt, e.as_ref()))
                }
                _ => false,
            }
        }
        ScalarValue::Union(uv) => {
            h.update(&[7u8, uv.type_id()]);
            let DType::Union(variants, _) = effective_dt else {
                return false;
            };
            let Some(child_idx) = variants.tag_to_child_index(uv.type_id()) else {
                return false;
            };
            let Some(child_dt) = variants.variant_by_index(child_idx) else {
                return false;
            };
            hash_opt_scalar_value(h, &child_dt, uv.child_value())
        }
        ScalarValue::Variant(inner) => {
            h.update(&[8u8]);
            hash_scalar(h, inner)
        }
    }
}

fn hash_pvalue(h: &mut Hasher, pv: PValue) {
    match pv {
        PValue::U8(v) => {
            h.update(&[1u8, v]);
        }
        PValue::U16(v) => {
            h.update(&[2u8]);
            h.update(&v.to_le_bytes());
        }
        PValue::U32(v) => {
            h.update(&[3u8]);
            h.update(&v.to_le_bytes());
        }
        PValue::U64(v) => {
            h.update(&[4u8]);
            h.update(&v.to_le_bytes());
        }
        PValue::I8(v) => {
            h.update(&[5u8]);
            h.update(&v.to_le_bytes());
        }
        PValue::I16(v) => {
            h.update(&[6u8]);
            h.update(&v.to_le_bytes());
        }
        PValue::I32(v) => {
            h.update(&[7u8]);
            h.update(&v.to_le_bytes());
        }
        PValue::I64(v) => {
            h.update(&[8u8]);
            h.update(&v.to_le_bytes());
        }
        PValue::F16(v) => {
            h.update(&[9u8]);
            h.update(&v.to_bits().to_le_bytes());
        }
        PValue::F32(v) => {
            h.update(&[10u8]);
            h.update(&v.to_bits().to_le_bytes());
        }
        PValue::F64(v) => {
            h.update(&[11u8]);
            h.update(&v.to_bits().to_le_bytes());
        }
    };
}

fn hash_dtype(h: &mut Hasher, dtype: &DType) -> bool {
    match dtype {
        DType::Null => {
            h.update(&[0u8]);
            true
        }
        DType::Bool(n) => {
            h.update(&[1u8, nullability_byte(*n)]);
            true
        }
        DType::Primitive(pt, n) => {
            h.update(&[2u8, ptype_byte(*pt), nullability_byte(*n)]);
            true
        }
        DType::Decimal(dec, n) => {
            h.update(&[
                3u8,
                dec.precision(),
                dec.scale().cast_unsigned(),
                nullability_byte(*n),
            ]);
            true
        }
        DType::Utf8(n) => {
            h.update(&[4u8, nullability_byte(*n)]);
            true
        }
        DType::Binary(n) => {
            h.update(&[5u8, nullability_byte(*n)]);
            true
        }
        DType::FixedSizeBinary(sz, n) => {
            h.update(&[6u8, nullability_byte(*n)]);
            h.update(&sz.to_le_bytes());
            true
        }
        DType::List(elem, n) => {
            h.update(&[7u8, nullability_byte(*n)]);
            hash_dtype(h, elem)
        }
        DType::FixedSizeList(elem, sz, n) => {
            h.update(&[8u8, nullability_byte(*n)]);
            h.update(&sz.to_le_bytes());
            hash_dtype(h, elem)
        }
        DType::Map(mdt, n) => {
            h.update(&[9u8, nullability_byte(*n), u8::from(mdt.keys_sorted())]);
            hash_dtype(h, &mdt.key_dtype()) && hash_dtype(h, &mdt.value_dtype())
        }
        DType::Struct(sf, n) => {
            h.update(&[10u8, nullability_byte(*n)]);
            hash_usize(h, sf.nfields());
            for (name, fdt) in sf.names().iter().zip(sf.fields()) {
                hash_str(h, name.as_ref());
                if !hash_dtype(h, &fdt) {
                    return false;
                }
            }
            true
        }
        DType::Union(variants, n) => {
            h.update(&[11u8, nullability_byte(*n)]);
            hash_usize(h, variants.names().len());
            for ((name, &tid), idx) in variants
                .names()
                .iter()
                .zip(variants.type_ids())
                .zip(0..variants.names().len())
            {
                hash_str(h, name.as_ref());
                h.update(&[tid]);
                let Some(vdt) = variants.variant_by_index(idx) else {
                    return false;
                };
                if !hash_dtype(h, &vdt) {
                    return false;
                }
            }
            true
        }
        DType::Variant(n) => {
            h.update(&[12u8, nullability_byte(*n)]);
            true
        }
        DType::Extension(ext) => {
            let Ok(meta) = ext.serialize_metadata() else {
                return false;
            };
            h.update(&[13u8]);
            hash_str(h, ext.id().as_ref());
            hash_bytes(h, &meta);
            hash_dtype(h, ext.storage_dtype())
        }
    }
}

#[inline]
const fn nullability_byte(n: Nullability) -> u8 {
    match n {
        Nullability::NonNullable => 0,
        Nullability::Nullable => 1,
    }
}

#[inline]
const fn ptype_byte(pt: PType) -> u8 {
    match pt {
        PType::U8 => 1,
        PType::U16 => 2,
        PType::U32 => 3,
        PType::U64 => 4,
        PType::I8 => 5,
        PType::I16 => 6,
        PType::I32 => 7,
        PType::I64 => 8,
        PType::F16 => 9,
        PType::F32 => 10,
        PType::F64 => 11,
    }
}

fn hash_object_identity(h: &mut Hasher, obj: &ObjectIdentity) {
    hash_str(h, &obj.location);
    // Retain the existing encoding of unversioned and host-asserted objects.
    // Tag conditional reads separately, including which validator is present.
    match &obj.revision {
        ObjectRevision::Unversioned => {
            h.update(&[0]);
        }
        ObjectRevision::Immutable(token) => {
            h.update(&[1]);
            hash_str(h, token.as_ref());
        }
        ObjectRevision::Validated(conditions) => {
            h.update(&[2]);
            // Empty strings cannot be stored and represent absent fields.
            hash_str(h, conditions.etag().unwrap_or_default());
            hash_str(h, conditions.version().unwrap_or_default());
        }
    }
    hash_bytes(h, &obj.scope);
}

#[inline]
fn hash_usize(h: &mut Hasher, n: usize) {
    let n64 = u64::try_from(n).unwrap_or(u64::MAX);
    h.update(&n64.to_le_bytes());
}

#[inline]
fn hash_bytes(h: &mut Hasher, bytes: &[u8]) {
    hash_usize(h, bytes.len());
    h.update(bytes);
}

#[inline]
fn hash_str(h: &mut Hasher, s: &str) {
    hash_bytes(h, s.as_bytes());
}
