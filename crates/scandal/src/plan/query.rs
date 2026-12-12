// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Subtree-scoped [`ScanQuery`] (`filters` + `Option<Emit>` + `field_masks`).
//!
//! Unifies root and nested layout lowering around one vocabulary ([`BoundExpression`] filters,
//! [`Emit`] output mode `Project | Aggregate | GroupBy`, and [`FieldMask`]s), narrowing cleanly as
//! layout lowering steps into `Struct` fields and `List` elements.

use std::sync::Arc;

use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_session::VortexSession;

use crate::compile::evidence::{CompiledProof, EvidenceEvaluator};
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::{DType, Field, FieldMask, FieldName, FieldNames, FieldPath, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::compare::{Compare, CompareOptions};
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::mask::Mask as MaskScalarFn;
use vortex_array::scalar_fn::builtin::operators::{BooleanOperator, CompareOperator};
use vortex_array::scalar_fn::builtin::pack::{Pack, PackOptions};
use vortex_error::VortexResult;
use vortex_expr::{BoundLambda, Expression, Lambda};
use vortex_functions::list_contains::ListContains;
use vortex_functions::list_length::ListLength;
use vortex_functions::list_sum::ListSum;
use vortex_functions::list_transform::{ListTransform, ListTransformOptions};
use vortex_functions::select::Select;

use crate::compile::Blueprint;
use crate::plan::{AggRequest, Emit, FieldMaskOps, UnnestSpec};

/// Subtree-scoped query descriptor forwarded through layout lowering at every tree depth.
///
/// # `List` Element Filter Semantics
///
/// When narrowed through [`ScanQuery::narrow_list_elements`] / [`ScanQuery::narrow_list_elements_for_layout`],
/// element `filters` (derived from `ListContains` or `ListTransform`) represent **existential
/// zone-pruning predicates only** (e.g. falsifying dead element zones where zero elements match, or
/// substituting constant witness zones when `output == None`). Custom element lowerers **must
/// never** drop or compact individual element rows out of `Plan::List::elements`, because
/// `Plan::List::offsets` indexes into the uncompacted element coordinate space.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanQuery {
    pub(crate) filters: Vec<BoundExpression>,
    pub(crate) output: Option<Emit>,
    pub(crate) field_masks: Vec<FieldMask>,
    /// `true` when an ancestor filter conjunct (e.g. a sibling predicate `country = 'US'` or
    /// cross-column predicate `a.x < b.y`), outer list window, nullable list validity, or
    /// `ListView` layout restricts which rows of this subtree participate in the parent query
    /// without being represented in `self.filters`.
    pub(crate) has_opaque_filters: bool,
    /// Pure-element zone-pruning predicate carried down `UnnestSpec::list_path` after
    /// `narrow_struct_field` lowers `Emit::Unnest` to `Emit::Project` (`P0-6`), so
    /// [`Self::narrow_list_elements_for_layout`] still attaches element zone evidence on
    /// `ListLayout::elements`.
    unnest_element_filter: Option<(FieldPath, BoundExpression)>,
    /// `true` when an enclosing node (`Plan::Deleted`, `Plan::List::elements`, etc.) requires
    /// uncompacted row coordinates so downstream lowerers must not drop/compact rows.
    disallow_compaction: bool,
}

fn extract_unnest_element_filter(
    output: &Option<Emit>,
    snapshot_dynamic: bool,
) -> Option<(FieldPath, BoundExpression)> {
    let Some(Emit::Unnest(spec)) = output else {
        return None;
    };
    let ef = spec.element_filter.as_ref()?;
    let expr = if snapshot_dynamic {
        Blueprint::snapshot_dynamic_expr(ef)
    } else {
        ef.clone()
    };
    Some((spec.list_path.clone(), expr))
}

impl ScanQuery {
    /// Predicates expressed in this subtree's coordinates.
    #[must_use]
    pub fn filters(&self) -> &[BoundExpression] {
        &self.filters
    }

    /// Fields needed to evaluate this subtree.
    #[must_use]
    pub fn field_masks(&self) -> &[FieldMask] {
        &self.field_masks
    }

    /// Output requested here, or `None` for a filter-only subtree.
    #[must_use]
    pub fn output(&self) -> Option<&Emit> {
        self.output.as_ref()
    }

    /// Whether ancestor restrictions are missing from the local predicates.
    #[must_use]
    pub fn has_opaque_filters(&self) -> bool {
        self.has_opaque_filters
    }

    /// Strip explicit masks for a virtual field supplied by a wrapper.
    /// Wildcards still select all physical fields in the wrapped layout.
    #[must_use]
    pub fn without_virtual_field_mask(mut self, name: &str) -> Self {
        self.field_masks.retain(|mask| match mask {
            FieldMask::All => true,
            FieldMask::Exact(path) | FieldMask::Prefix(path) => {
                !matches!(path.parts().first(), Some(Field::Name(field)) if field.as_ref() == name)
            }
        });
        self
    }

    /// Discover layout dependencies even when a dynamic predicate currently
    /// snapshots to a literal. Execution still needs a generation-specific view.
    #[must_use]
    pub fn for_layout_discovery(blueprint: &Blueprint, root_dtype: &DType) -> Self {
        let mut query = Self::from_blueprint(blueprint, root_dtype);
        for ((filter, conjunct), updates) in query
            .filters
            .iter_mut()
            .zip(blueprint.conjuncts())
            .zip(blueprint.dyn_updates().iter())
        {
            if updates.is_some() && filter.is::<Literal>() {
                *filter = conjunct.eval.clone();
            }
        }
        query
    }

    /// Creates a new [`ScanQuery`] from explicit `filters`, `output`, and `field_masks`.
    #[must_use]
    pub fn new(
        filters: Vec<BoundExpression>,
        output: Option<Emit>,
        field_masks: Vec<FieldMask>,
    ) -> Self {
        let unnest_element_filter = extract_unnest_element_filter(&output, false);
        Self {
            filters,
            output,
            field_masks,
            has_opaque_filters: false,
            unnest_element_filter,
            disallow_compaction: false,
        }
    }

    /// Creates a [`ScanQuery`] carrying only `field_masks` (`filters = []`, `output = None`).
    #[must_use]
    pub fn from_field_masks(field_masks: Vec<FieldMask>) -> Self {
        Self {
            filters: Vec::new(),
            output: None,
            field_masks,
            has_opaque_filters: false,
            unnest_element_filter: None,
            disallow_compaction: false,
        }
    }

    /// Builds the root [`ScanQuery`] from a compiled [`Blueprint`] and `root_dtype`, snapshotting
    /// any live `DynamicComparison` or `DynamicExpression` conjuncts into their current concrete
    /// [`BoundExpression`]s at expansion time.
    #[must_use]
    pub fn from_blueprint(blueprint: &Blueprint, root_dtype: &DType) -> Self {
        Self::from_snapshots(
            blueprint,
            root_dtype,
            blueprint
                .conjuncts
                .iter()
                .map(|c| Blueprint::snapshot_dynamic_expr(&c.eval))
                .collect(),
        )
    }

    pub(crate) fn from_snapshots(
        blueprint: &Blueprint,
        root_dtype: &DType,
        filters: Vec<BoundExpression>,
    ) -> Self {
        let output = Some(blueprint.emit.clone());
        let unnest_element_filter = extract_unnest_element_filter(&output, true);
        let field_masks = blueprint.masks.total_cols.to_field_masks(root_dtype);
        Self {
            filters,
            output,
            field_masks,
            has_opaque_filters: false,
            unnest_element_filter,
            disallow_compaction: false,
        }
    }

    /// Replaces `self.filters`.
    #[must_use]
    pub fn with_filters(mut self, filters: Vec<BoundExpression>) -> Self {
        self.filters = filters;
        self
    }

    /// Compiles a falsification proof for the current filter using the caller's pruning rules.
    pub fn falsify_proof(
        &self,
        idx: usize,
        session: Option<&VortexSession>,
    ) -> Option<Arc<CompiledProof>> {
        let filter = self.filters.get(idx)?;
        let raw = match session {
            Some(s) => EvidenceEvaluator::compile_falsify_with_session(filter, s),
            None => EvidenceEvaluator::compile_falsify(filter),
        };
        raw.and_then(|p| CompiledProof::compile(p).ok().map(Arc::new))
    }

    /// Compiles a satisfaction proof for the current filter using the caller's pruning rules.
    pub fn satisfy_proof(
        &self,
        idx: usize,
        session: Option<&VortexSession>,
    ) -> Option<Arc<CompiledProof>> {
        let filter = self.filters.get(idx)?;
        let raw = match session {
            Some(s) => EvidenceEvaluator::compile_satisfy_with_session(filter, s),
            None => EvidenceEvaluator::compile_satisfy(filter),
        };
        raw.and_then(|p| CompiledProof::compile(p).ok().map(Arc::new))
    }

    /// Replaces `self.has_opaque_filters`.
    #[must_use]
    pub const fn with_has_opaque_filters(mut self, has_opaque_filters: bool) -> Self {
        self.has_opaque_filters = has_opaque_filters;
        self
    }

    /// Returns `true` when downstream lowerers/adapters may compact or drop rows (e.g. via
    /// pushed-down filters). Automatically `false` under `Plan::Deleted` or inside `Plan::List`
    /// elements where uncompacted row coordinates must be preserved.
    #[inline]
    #[must_use]
    pub const fn compaction_allowed(&self) -> bool {
        !self.disallow_compaction
    }

    /// An enclosing selection addresses physical rows and may exclude rows even
    /// when every local filter is true. Keep their positions and defer reductions.
    #[must_use]
    pub const fn with_row_restriction(self) -> Self {
        self.with_has_opaque_filters(true)
            .with_compaction_allowed(false)
    }

    /// Keep ancestor constraints when replacing filters with a fresh snapshot.
    pub fn inherit_restrictions(&mut self, parent: &Self) {
        self.has_opaque_filters |= parent.has_opaque_filters;
        self.disallow_compaction |= parent.disallow_compaction;
    }

    /// Sets whether downstream lowerers/adapters may compact rows.
    #[must_use]
    pub const fn with_compaction_allowed(mut self, allowed: bool) -> Self {
        self.disallow_compaction = !allowed;
        self
    }

    /// Returns `true` when `filters` is empty, `output` is `None`, `field_masks` is empty, and
    /// `has_opaque_filters` is `false`.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.filters.is_empty()
            && self.output.is_none()
            && self.field_masks.is_empty()
            && !self.has_opaque_filters
    }

    /// Returns the narrowed projection [`BoundExpression`] when `self.output` is `Some(Emit::Project(_))`.
    #[inline]
    #[must_use]
    pub const fn projection(&self) -> Option<&BoundExpression> {
        match &self.output {
            Some(Emit::Project(expr)) => Some(expr),
            None | Some(Emit::Aggregate(_) | Emit::GroupBy { .. } | Emit::Unnest(_)) => None,
        }
    }

    /// Returns the narrowed [`AggRequest`] slice when `self.output` is `Aggregate` or `GroupBy`.
    #[inline]
    #[must_use]
    pub fn aggregates(&self) -> &[AggRequest] {
        match &self.output {
            Some(Emit::Aggregate(reqs) | Emit::GroupBy { aggs: reqs, .. }) => reqs,
            None | Some(Emit::Project(_) | Emit::Unnest(_)) => &[],
        }
    }

    /// Returns `(keys, aggs)` when `self.output` is `Some(Emit::GroupBy { .. })`.
    #[inline]
    #[must_use]
    pub fn group_by(&self) -> Option<(&[BoundExpression], &[AggRequest])> {
        match &self.output {
            Some(Emit::GroupBy { keys, aggs }) => Some((keys.as_slice(), aggs.as_slice())),
            None | Some(Emit::Project(_) | Emit::Aggregate(_) | Emit::Unnest(_)) => None,
        }
    }

    /// Returns the [`UnnestSpec`] when `self.output` is `Some(Emit::Unnest(_))`.
    #[inline]
    #[must_use]
    pub fn unnest(&self) -> Option<&UnnestSpec> {
        match &self.output {
            Some(Emit::Unnest(spec)) => Some(spec.as_ref()),
            None | Some(Emit::Project(_) | Emit::Aggregate(_) | Emit::GroupBy { .. }) => None,
        }
    }

    /// Steps one level into `Struct` child `(field_name, field_dtype)`:
    /// - Narrows `field_masks` via [`FieldMaskOps::step`].
    /// - Strips outer `GetItem(field_name, Root)` (and `Select` / `Pack` wrappers), producing
    ///   child-rooted `filters` and `output: Option<Emit>` bound to `field_dtype`.
    /// - Sets `has_opaque_filters = true` (and downgrades `Aggregate` / `GroupBy` to `Project`)
    ///   whenever any ancestor filter conjunct fails to narrow solely into `field_name`.
    #[must_use]
    pub fn narrow_struct_field(
        &self,
        field_name: impl Into<FieldName>,
        field_dtype: &DType,
    ) -> Self {
        let name: FieldName = field_name.into();
        let field_masks = FieldMaskOps::step(&self.field_masks, &Field::Name(name.clone()));

        let mut filters = Vec::new();
        let mut has_opaque_filters = self.has_opaque_filters;
        if let Some(Emit::Unnest(spec)) = &self.output
            && spec.list_path.parts().first() != Some(&Field::Name(name.clone()))
        {
            // Parent row multiplicity depends on unnested list lengths, so sibling columns cannot
            // push down aggregates.
            has_opaque_filters = true;
        }
        for f in &self.filters {
            let mut conjuncts = Vec::new();
            split_and_conjuncts(f, &mut conjuncts);
            for c in conjuncts {
                if let Some(narrowed) = narrow_expr_to_struct_field(c, &name, field_dtype) {
                    push_unique(&mut filters, narrowed);
                } else {
                    has_opaque_filters = true;
                }
            }
        }

        let unnest_element_filter = self.unnest_element_filter.as_ref().and_then(|(path, ef)| {
            match path.parts().split_first() {
                Some((Field::Name(first), rest)) if *first == name => {
                    Some((FieldPath::from(rest.to_vec()), ef.clone()))
                }
                _ => None,
            }
        });

        let output = self.output.as_ref().and_then(|emit| {
            narrow_emit_to_struct_field(emit, &name, field_dtype, has_opaque_filters)
        });

        Self {
            filters,
            output,
            field_masks,
            has_opaque_filters,
            unnest_element_filter,
            disallow_compaction: self.disallow_compaction,
        }
    }

    /// Steps one level into non-nullable, full-range `List` / `FixedSizeList` elements (`elem_dtype`).
    ///
    /// Narrowed element `filters` (from `ListContains` or `ListTransform`) are **existential
    /// zone-pruning predicates only** and must never compact individual elements out of
    /// `Plan::List::elements`. For `ListView`, nullable lists, or outer row windows, call
    /// [`Self::narrow_list_elements_for_layout`] with `allow_agg_pushdown = false`.
    #[must_use]
    pub fn narrow_list_elements(&self, elem_dtype: &DType) -> Self {
        self.narrow_list_elements_for_layout(elem_dtype, true)
    }

    /// Steps one level into `List` / `ListView` elements (`elem_dtype`), controlling whether
    /// outer `ListSum` aggregates may push down as element-level `Emit::Aggregate`.
    ///
    /// Element-level aggregate/group-by pushdown is enabled ONLY when `allow_agg_pushdown` is
    /// `true` (non-nullable `vortex.list` over the full outer row range) AND zero outer or
    /// list-level filters exist (`!self.has_opaque_filters && self.filters.is_empty()`).
    #[must_use]
    pub fn narrow_list_elements_for_layout(
        &self,
        elem_dtype: &DType,
        allow_agg_pushdown: bool,
    ) -> Self {
        let field_masks = FieldMaskOps::step(&self.field_masks, &Field::ElementType);

        let mut filters = Vec::new();
        let mut has_opaque_filters = self.has_opaque_filters || !allow_agg_pushdown;
        let mut had_any_parent_filter = false;
        for f in &self.filters {
            let mut conjuncts = Vec::new();
            split_and_conjuncts(f, &mut conjuncts);
            for c in conjuncts {
                had_any_parent_filter = true;
                if let Some(narrowed) = narrow_filter_to_list_elements(c, elem_dtype) {
                    push_unique(&mut filters, narrowed);
                } else {
                    has_opaque_filters = true;
                }
            }
        }
        // Even an existential list predicate (`list_contains(items, 500)`) filters outer list
        // rows rather than individual elements within surviving lists, so `SUM(elements) !=
        // SUM(list_sum(items))` whenever any parent list filter is present.
        if had_any_parent_filter {
            has_opaque_filters = true;
        }
        if let Some((path, ef)) = &self.unnest_element_filter
            && path.is_root()
        {
            has_opaque_filters = true;
            let mut ef_conjuncts = Vec::new();
            split_and_conjuncts(ef, &mut ef_conjuncts);
            for c in ef_conjuncts {
                if c.dtype().is_boolean() {
                    push_unique(&mut filters, c.clone());
                }
            }
        } else if let Some(Emit::Unnest(spec)) = &self.output
            && spec.list_path.is_root()
        {
            has_opaque_filters = true;
            if let Some(ef) = &spec.element_filter {
                let mut ef_conjuncts = Vec::new();
                split_and_conjuncts(ef, &mut ef_conjuncts);
                for c in ef_conjuncts {
                    if c.dtype().is_boolean() {
                        push_unique(&mut filters, c.clone());
                    }
                }
            }
        }
        let can_push_agg = allow_agg_pushdown
            && !has_opaque_filters
            && !matches!(self.output, Some(Emit::Unnest(_)));

        let output = self
            .output
            .as_ref()
            .and_then(|emit| narrow_emit_to_list_elements(emit, elem_dtype, can_push_agg));

        Self {
            filters,
            output,
            field_masks,
            has_opaque_filters,
            unnest_element_filter: None,
            disallow_compaction: true,
        }
    }
}

fn push_unique(dst: &mut Vec<BoundExpression>, expr: BoundExpression) {
    if !dst.contains(&expr) {
        dst.push(expr);
    }
}

fn pack_expressions(exprs: Vec<BoundExpression>) -> Option<BoundExpression> {
    match exprs.len() {
        0 => None,
        1 => exprs.into_iter().next(),
        n => {
            let names: FieldNames = (0..n).map(|i| FieldName::from(format!("__f{i}"))).collect();
            let sf = Pack.bind(PackOptions {
                names,
                nullability: Nullability::NonNullable,
            });
            BoundExpression::try_new(sf, exprs).ok()
        }
    }
}

fn split_and_conjuncts<'a>(expr: &'a BoundExpression, out: &mut Vec<&'a BoundExpression>) {
    if expr.as_opt::<Boolean>() == Some(&BooleanOperator::And) && expr.children().len() == 2 {
        split_and_conjuncts(expr.child(0), out);
        split_and_conjuncts(expr.child(1), out);
    } else {
        out.push(expr);
    }
}

fn references_solely_struct_field(expr: &BoundExpression, field_name: &FieldName) -> bool {
    let mut saw_field = false;
    let mut valid = true;
    inspect_sole_struct_field(expr, field_name, &mut saw_field, &mut valid);
    saw_field && valid
}

fn inspect_sole_struct_field(
    node: &BoundExpression,
    field_name: &FieldName,
    saw_field: &mut bool,
    valid: &mut bool,
) {
    if !*valid {
        return;
    }
    if let Some(name) = node.as_opt::<GetItem>()
        && node.children().len() == 1
        && node.child(0).is_root()
    {
        if name == field_name {
            *saw_field = true;
        } else {
            *valid = false;
        }
        return;
    }
    if node.is_root() {
        *valid = false;
        return;
    }
    for child in node.children() {
        inspect_sole_struct_field(child, field_name, saw_field, valid);
    }
}

fn narrow_expr_to_struct_field(
    expr: &BoundExpression,
    field_name: &FieldName,
    field_dtype: &DType,
) -> Option<BoundExpression> {
    if !references_solely_struct_field(expr, field_name) {
        return None;
    }
    rewrite_getitem_root_to_child(expr, field_name, field_dtype).ok()
}

fn rewrite_getitem_root_to_child(
    expr: &BoundExpression,
    field_name: &FieldName,
    target_dtype: &DType,
) -> VortexResult<BoundExpression> {
    if let Some(name) = expr.as_opt::<GetItem>()
        && expr.children().len() == 1
        && expr.child(0).is_root()
        && name == field_name
    {
        return Ok(BoundExpression::new_root(target_dtype.clone()));
    }
    if expr.is_root() {
        return Ok(BoundExpression::new_root(target_dtype.clone()));
    }
    let children: Vec<BoundExpression> = expr
        .children()
        .iter()
        .map(|c| rewrite_getitem_root_to_child(c, field_name, target_dtype))
        .collect::<VortexResult<_>>()?;
    rebuild_scalar_expr_with_children(expr, children)
}

fn narrow_emit_to_struct_field(
    emit: &Emit,
    field_name: &FieldName,
    field_dtype: &DType,
    has_opaque_filters: bool,
) -> Option<Emit> {
    match emit {
        Emit::Project(proj) => {
            let mut exprs = Vec::new();
            collect_struct_field_projections(proj, field_name, field_dtype, &mut exprs);
            pack_expressions(exprs).map(Emit::Project)
        }
        Emit::Aggregate(reqs) => {
            if has_opaque_filters {
                let mut exprs = Vec::new();
                for req in reqs {
                    if let Some(input) = &req.input {
                        collect_struct_field_projections(
                            input,
                            field_name,
                            field_dtype,
                            &mut exprs,
                        );
                    }
                }
                return pack_expressions(exprs).map(Emit::Project);
            }
            let mut child_reqs = Vec::new();
            let mut fallback_exprs = Vec::new();
            let mut has_cross_col_agg = false;
            for req in reqs {
                if let Some(input) = &req.input {
                    if let Some(narrowed) =
                        narrow_expr_to_struct_field(input, field_name, field_dtype)
                    {
                        push_unique(&mut fallback_exprs, narrowed.clone());
                        let cr = AggRequest::expr(narrowed, req.func.clone());
                        if !child_reqs.contains(&cr) {
                            child_reqs.push(cr);
                        }
                    } else {
                        let before = fallback_exprs.len();
                        collect_struct_field_projections(
                            input,
                            field_name,
                            field_dtype,
                            &mut fallback_exprs,
                        );
                        if fallback_exprs.len() > before {
                            has_cross_col_agg = true;
                        }
                    }
                }
            }
            if has_cross_col_agg {
                pack_expressions(fallback_exprs).map(Emit::Project)
            } else {
                (!child_reqs.is_empty()).then_some(Emit::Aggregate(child_reqs))
            }
        }
        Emit::GroupBy { keys, aggs } => {
            let mut child_keys = Vec::new();
            let mut narrowed_key_count = 0usize;
            for k in keys {
                if let Some(nk) = narrow_expr_to_struct_field(k, field_name, field_dtype) {
                    narrowed_key_count += 1;
                    push_unique(&mut child_keys, nk);
                }
            }
            let mut child_aggs = Vec::new();
            let mut has_cross_col_agg = false;
            for req in aggs {
                if let Some(input) = &req.input {
                    if let Some(narrowed) =
                        narrow_expr_to_struct_field(input, field_name, field_dtype)
                    {
                        let cr = AggRequest::expr(narrowed, req.func.clone());
                        if !child_aggs.contains(&cr) {
                            child_aggs.push(cr);
                        }
                    } else {
                        let mut tmp = Vec::new();
                        collect_struct_field_projections(input, field_name, field_dtype, &mut tmp);
                        if !tmp.is_empty() {
                            has_cross_col_agg = true;
                        }
                    }
                }
            }
            // Soundness: `Emit::GroupBy` may be forwarded ONLY when 100% of grouping keys live
            // inside `field_name`, zero opaque parent filters exist, and no aggregate input
            // mixes `field_name` with sibling columns. Otherwise downgrade to `Emit::Project`
            // (never `Emit::Aggregate` or a partial-key `Emit::GroupBy`).
            if !has_opaque_filters
                && !keys.is_empty()
                && narrowed_key_count == keys.len()
                && !has_cross_col_agg
            {
                return Some(Emit::GroupBy {
                    keys: child_keys,
                    aggs: child_aggs,
                });
            }
            let mut exprs = Vec::new();
            for k in keys {
                collect_struct_field_projections(k, field_name, field_dtype, &mut exprs);
            }
            for req in aggs {
                if let Some(input) = &req.input {
                    collect_struct_field_projections(input, field_name, field_dtype, &mut exprs);
                }
            }
            pack_expressions(exprs).map(Emit::Project)
        }
        Emit::Unnest(spec) => match spec.list_path.parts().split_first() {
            Some((Field::Name(first), rest)) if first == field_name => {
                let stepped_path = FieldPath::from(rest.to_vec());
                if let Ok(virtual_dt) =
                    UnnestSpec::virtual_row_dtype(field_dtype, &stepped_path, spec.null_handling)
                {
                    let mut exprs = Vec::new();
                    if let Some(pf) = &spec.post_filter {
                        collect_struct_field_projections(pf, field_name, &virtual_dt, &mut exprs);
                    }
                    collect_struct_field_projections(
                        &spec.projection,
                        field_name,
                        &virtual_dt,
                        &mut exprs,
                    );
                    if exprs.is_empty() {
                        return Some(Emit::Project(BoundExpression::new_root(
                            field_dtype.clone(),
                        )));
                    }
                }
                // Soundness (`P0-6`): stepping into the struct child along `list_path` must NEVER
                // forward a mutilated `Emit::Unnest` that drops `post_filter` or binds virtual-row
                // projections against un-unnested `field_dtype`! Mirror `Emit::GroupBy` by lowering
                // to a child `Emit::Project` covering the narrowed I/O field masks (`stepped_path`
                // element subfields + any sibling subfields inside `field_name`), while the root
                // scan executes the actual `UNNEST` + `post_filter` + `projection`.
                let split = crate::compile::QueryMasks::split_unnest_masks(spec);
                let sub_masks = FieldMaskOps::step(
                    &split.physical_root_masks,
                    &Field::Name(field_name.clone()),
                );
                if sub_masks.is_empty() {
                    Some(Emit::Project(BoundExpression::new_root(
                        field_dtype.clone(),
                    )))
                } else {
                    Emit::project_masks(field_dtype, &sub_masks).ok()
                }
            }
            _ => {
                let mut exprs = Vec::new();
                if let Some(pf) = &spec.post_filter {
                    collect_struct_field_projections(pf, field_name, field_dtype, &mut exprs);
                }
                collect_struct_field_projections(
                    &spec.projection,
                    field_name,
                    field_dtype,
                    &mut exprs,
                );
                pack_expressions(exprs).map(Emit::Project)
            }
        },
    }
}

fn collect_struct_field_projections(
    proj: &BoundExpression,
    field_name: &FieldName,
    field_dtype: &DType,
    out: &mut Vec<BoundExpression>,
) {
    if proj.is_root() {
        push_unique(out, BoundExpression::new_root(field_dtype.clone()));
        return;
    }
    if proj.as_opt::<MaskScalarFn>().is_some()
        && proj.children().len() == 2
        && proj.child(1).as_opt::<IsNotNull>().is_some()
        && proj.child(1).children().len() == 1
        && proj.child(1).child(0).is_root()
    {
        collect_struct_field_projections(proj.child(0), field_name, field_dtype, out);
        return;
    }
    if let Some(selection) = proj.as_opt::<Select>()
        && proj.children().len() == 1
        && proj.child(0).is_root()
    {
        if let Some(sf) = proj.child(0).dtype().as_struct_fields_opt()
            && let Ok(included) = selection.normalize_to_included_fields(sf.names())
            && included.iter().any(|inc| inc == field_name)
        {
            push_unique(out, BoundExpression::new_root(field_dtype.clone()));
        }
        return;
    }
    if let Some(name) = proj.as_opt::<GetItem>()
        && proj.children().len() == 1
        && proj.child(0).is_root()
    {
        if name == field_name {
            push_unique(out, BoundExpression::new_root(field_dtype.clone()));
        }
        return;
    }
    if proj.as_opt::<Pack>().is_some() {
        for child in proj.children() {
            collect_struct_field_projections(child, field_name, field_dtype, out);
        }
        return;
    }
    if let Some(narrowed) = narrow_expr_to_struct_field(proj, field_name, field_dtype) {
        push_unique(out, narrowed);
        return;
    }
    for child in proj.children() {
        collect_struct_field_projections(child, field_name, field_dtype, out);
    }
}

fn unwrap_list_transform_on_root(
    expr: &BoundExpression,
    elem_dtype: &DType,
) -> Option<BoundExpression> {
    let opts = expr.as_opt::<ListTransform>()?;
    if expr.children().len() != 1 || !expr.child(0).is_root() {
        return None;
    }
    match opts {
        ListTransformOptions::Bound(bound_lambda) => {
            rebind_lambda_body_to_elem_root(bound_lambda, elem_dtype).ok()
        }
        ListTransformOptions::Lambda(lambda) => {
            let bound = lambda.bind(std::slice::from_ref(elem_dtype)).ok()?;
            rebind_lambda_body_to_elem_root(&bound, elem_dtype).ok()
        }
    }
}

fn rebind_lambda_body_to_elem_root(
    bound_lambda: &BoundLambda,
    elem_dtype: &DType,
) -> VortexResult<BoundExpression> {
    let Some(param_name) = bound_lambda.params().names().as_ref().first() else {
        return Ok(bound_lambda.body().clone());
    };
    rewrite_getitem_root_to_child(bound_lambda.body(), param_name, elem_dtype)
}

fn narrow_filter_to_list_elements(
    conjunct: &BoundExpression,
    elem_dtype: &DType,
) -> Option<BoundExpression> {
    if let Some(body) = unwrap_list_transform_on_root(conjunct, elem_dtype)
        && matches!(body.dtype(), DType::Bool(_))
    {
        return Some(body);
    }

    if let Some(cmp_mode) = conjunct.as_opt::<ListContains>()
        && conjunct.children().len() == 2
    {
        let list_arg = conjunct.child(0);
        let needle_arg = conjunct.child(1);
        let needle_lit = needle_arg.as_opt::<Literal>()?;
        if needle_lit.is_null() {
            return None;
        }
        if list_arg.is_root() {
            return BoundExpression::try_new(
                Compare.bind(CompareOptions::new(CompareOperator::Eq, *cmp_mode)),
                [
                    BoundExpression::new_root(elem_dtype.clone()),
                    needle_arg.clone(),
                ],
            )
            .ok();
        }
        if let Some(elem_expr) = unwrap_list_transform_on_root(list_arg, elem_dtype) {
            if matches!(elem_expr.dtype(), DType::Bool(_))
                && needle_lit.as_bool_opt().and_then(|b| b.value()) == Some(true)
            {
                return Some(elem_expr);
            }
            return BoundExpression::try_new(
                Compare.bind(CompareOptions::new(CompareOperator::Eq, *cmp_mode)),
                [elem_expr, needle_arg.clone()],
            )
            .ok();
        }
    }

    None
}

fn narrow_emit_to_list_elements(
    emit: &Emit,
    elem_dtype: &DType,
    can_push_agg: bool,
) -> Option<Emit> {
    match emit {
        Emit::Project(proj) => {
            let mut exprs = Vec::new();
            collect_list_element_projections(proj, elem_dtype, &mut exprs);
            pack_expressions(exprs).map(Emit::Project)
        }
        Emit::Aggregate(reqs) => {
            if !can_push_agg {
                let mut exprs = Vec::new();
                for req in reqs {
                    if let Some(input) = &req.input {
                        collect_list_element_projections(input, elem_dtype, &mut exprs);
                    }
                }
                return pack_expressions(exprs).map(Emit::Project);
            }
            let mut child_reqs = Vec::new();
            let mut fallback_exprs = Vec::new();
            let mut has_non_pushable_ref = false;
            for req in reqs {
                if let Some(input) = &req.input {
                    if let Some(nr) = narrow_agg_to_list_elements(req, elem_dtype) {
                        if let Some(nr_in) = &nr.input {
                            push_unique(&mut fallback_exprs, nr_in.clone());
                        }
                        if !child_reqs.contains(&nr) {
                            child_reqs.push(nr);
                        }
                    } else {
                        let before = fallback_exprs.len();
                        collect_list_element_projections(input, elem_dtype, &mut fallback_exprs);
                        if fallback_exprs.len() > before {
                            has_non_pushable_ref = true;
                        }
                    }
                }
            }
            if has_non_pushable_ref {
                pack_expressions(fallback_exprs).map(Emit::Project)
            } else {
                (!child_reqs.is_empty()).then_some(Emit::Aggregate(child_reqs))
            }
        }
        Emit::GroupBy { keys, aggs } => {
            let mut child_keys = Vec::new();
            let mut narrowed_key_count = 0usize;
            for k in keys {
                if let Some(nk) = unwrap_list_transform_on_root(k, elem_dtype) {
                    narrowed_key_count += 1;
                    push_unique(&mut child_keys, nk);
                }
            }
            let mut child_aggs = Vec::new();
            let mut has_non_pushable_ref = false;
            for req in aggs {
                if let Some(input) = &req.input {
                    if let Some(nr) = narrow_agg_to_list_elements(req, elem_dtype) {
                        if !child_aggs.contains(&nr) {
                            child_aggs.push(nr);
                        }
                    } else {
                        let mut tmp = Vec::new();
                        collect_list_element_projections(input, elem_dtype, &mut tmp);
                        if !tmp.is_empty() {
                            has_non_pushable_ref = true;
                        }
                    }
                }
            }
            if can_push_agg
                && !keys.is_empty()
                && narrowed_key_count == keys.len()
                && !has_non_pushable_ref
            {
                return Some(Emit::GroupBy {
                    keys: child_keys,
                    aggs: child_aggs,
                });
            }
            let mut exprs = Vec::new();
            for k in keys {
                collect_list_element_projections(k, elem_dtype, &mut exprs);
            }
            for req in aggs {
                if let Some(input) = &req.input {
                    collect_list_element_projections(input, elem_dtype, &mut exprs);
                }
            }
            pack_expressions(exprs).map(Emit::Project)
        }
        Emit::Unnest(spec) => {
            if spec.list_path.is_root() {
                if !spec.null_handling.preserves_nulls() && !spec.projection.is_root() {
                    Some(Emit::Project(spec.projection.clone()))
                } else {
                    Some(Emit::Project(BoundExpression::new_root(elem_dtype.clone())))
                }
            } else {
                None
            }
        }
    }
}

fn collect_list_element_projections(
    proj: &BoundExpression,
    elem_dtype: &DType,
    out: &mut Vec<BoundExpression>,
) {
    if proj.is_root() {
        push_unique(out, BoundExpression::new_root(elem_dtype.clone()));
        return;
    }
    if proj.as_opt::<ListLength>().is_some()
        && proj.children().len() == 1
        && proj.child(0).is_root()
    {
        return;
    }
    if let Some(body) = unwrap_list_transform_on_root(proj, elem_dtype) {
        push_unique(out, body);
        return;
    }
    if proj.as_opt::<ListSum>().is_some() && proj.children().len() == 1 {
        let inner = proj.child(0);
        if inner.is_root() {
            push_unique(out, BoundExpression::new_root(elem_dtype.clone()));
            return;
        }
        if let Some(body) = unwrap_list_transform_on_root(inner, elem_dtype) {
            push_unique(out, body);
            return;
        }
    }
    for child in proj.children() {
        collect_list_element_projections(child, elem_dtype, out);
    }
}

fn narrow_agg_to_list_elements(req: &AggRequest, elem_dtype: &DType) -> Option<AggRequest> {
    let input = req.input.as_ref()?;
    if let Some(body) = unwrap_list_transform_on_root(input, elem_dtype)
        && req.func.return_dtype(body.dtype()).is_some()
    {
        return Some(AggRequest::expr(body, req.func.clone()));
    }
    if input.as_opt::<ListSum>().is_some()
        && input.children().len() == 1
        && (req.func.is::<Sum>() || req.func.is::<SumV2>())
    {
        let list_child = input.child(0);
        let elem_input = if list_child.is_root() {
            Some(BoundExpression::new_root(elem_dtype.clone()))
        } else {
            unwrap_list_transform_on_root(list_child, elem_dtype)
        }?;
        if req.func.return_dtype(elem_input.dtype()).is_some() {
            return Some(AggRequest::expr(elem_input, req.func.clone()));
        }
    }
    None
}

fn rebuild_scalar_expr_with_children(
    orig: &BoundExpression,
    children: Vec<BoundExpression>,
) -> VortexResult<BoundExpression> {
    let Some(scalar_fn) = orig.as_scalar() else {
        return Ok(orig.clone());
    };
    if let Some(ListTransformOptions::Bound(bound_lambda)) = scalar_fn.as_opt::<ListTransform>()
        && let Some(DType::List(elem_dt, _)) = children.first().map(BoundExpression::dtype)
        && !bound_lambda.is_bound_to(std::slice::from_ref(elem_dt.as_ref()))
    {
        let unbound_lambda = unbind_bound_lambda(bound_lambda)?;
        let rebound_sf = ListTransform.bind(ListTransformOptions::Lambda(unbound_lambda));
        return BoundExpression::try_new(rebound_sf, children);
    }
    BoundExpression::try_new(scalar_fn.clone(), children)
}

fn unbind_bound_lambda(bound_lambda: &BoundLambda) -> VortexResult<Lambda> {
    let param_names = bound_lambda.params().names();
    let body = unbind_lambda_body(bound_lambda.body(), param_names.as_ref())?;
    Lambda::new(param_names.iter().cloned(), body)
}

fn unbind_lambda_body(expr: &BoundExpression, params: &[FieldName]) -> VortexResult<Expression> {
    if expr.is_root() {
        return Ok(Expression::Root);
    }
    if let Some(field_name) = expr.as_opt::<GetItem>()
        && expr.children().len() == 1
        && expr.child(0).is_root()
        && params.contains(field_name)
    {
        return Ok(vortex_expr::var(field_name.clone()));
    }
    let children: Vec<Expression> = expr
        .children()
        .iter()
        .map(|c| unbind_lambda_body(c, params))
        .collect::<VortexResult<_>>()?;
    let Some(scalar_fn) = expr.as_scalar() else {
        return Ok(Expression::Root);
    };
    if let Some(ListTransformOptions::Bound(inner)) = scalar_fn.as_opt::<ListTransform>() {
        let inner_lambda = unbind_bound_lambda(inner)?;
        return Expression::try_new(
            ListTransform.bind(ListTransformOptions::Lambda(inner_lambda)),
            children,
        );
    }
    Expression::try_new(scalar_fn.clone(), children)
}

#[cfg(test)]
mod tests {
    use futures::future::{BoxFuture, ready};
    use vortex_array::ArrayRef;
    use vortex_array::aggregate_fn::AggregateFnRef;
    use vortex_array::expr::BoundExpression;
    use vortex_array::scalar::Scalar;
    use vortex_expr::{lt, root};

    use crate::compile::ZoneStats;
    use crate::compile::evidence::EvidenceEvaluator;
    use crate::io::{IoLimits, IoScheduler};
    use crate::plan::{EvidenceSource, IoCx, ZoneBounds};
    use std::sync::Arc;

    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_error::VortexResult;

    use super::ScanQuery;
    use crate::plan::{
        AggRequest, Emit, FieldMask, FieldPath, LeafNode, Plan, ShareId, UnnestNullHandling,
        UnnestSpec, col, get_item, gt, lit, pack,
    };

    #[derive(Debug)]
    struct StubLeaf(DType);

    impl LeafNode for StubLeaf {
        fn row_count(&self) -> u64 {
            4
        }

        fn dtype(&self) -> &DType {
            &self.0
        }

        fn reads(&self, _rows: &crate::plan::RowSet, _out: &mut Vec<crate::io::IoRequest>) {}

        fn decode(
            &self,
            _rows: &crate::plan::RowSet,
            _bufs: &crate::plan::ReadBuffers,
            _cx: &mut crate::plan::EvalCx<'_>,
        ) -> VortexResult<vortex_array::ArrayRef> {
            vortex_error::vortex_bail!("stub")
        }
    }

    #[test]
    fn narrow_struct_field_lowers_emit_unnest_to_project_preserving_post_filter_fields()
    -> VortexResult<()> {
        let elem_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["val", "flag"]),
                vec![
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                ],
            ),
            Nullability::NonNullable,
        );
        let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
        let nested_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["items", "gate", "unused"]),
                vec![
                    list_dt.clone(),
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                ],
            ),
            Nullability::NonNullable,
        );
        let root_dt = DType::Struct(
            StructFields::new(FieldNames::from(["nested"]), vec![nested_dt.clone()]),
            Nullability::NonNullable,
        );
        let unnested_nested_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["items", "gate", "unused"]),
                vec![
                    elem_dt.clone(),
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                ],
            ),
            Nullability::NonNullable,
        );
        let virtual_dt = DType::Struct(
            StructFields::new(FieldNames::from(["nested"]), vec![unnested_nested_dt]),
            Nullability::NonNullable,
        );

        let elem_filter = gt(col("flag"), lit(0_i64)).bind(&elem_dt)?;
        // `post_filter` reads `nested.gate > 10` while `projection` only projects `nested.items.val`!
        let post_filter = gt(get_item("gate", col("nested")), lit(10_i64)).bind(&virtual_dt)?;
        let projection = pack(
            [("out_val", get_item("val", get_item("items", col("nested"))))],
            Nullability::NonNullable,
        )
        .bind(&virtual_dt)?;

        let spec = UnnestSpec::new(
            FieldPath::from_iter([
                vortex_array::dtype::Field::from("nested"),
                vortex_array::dtype::Field::from("items"),
            ]),
            projection,
        )
        .with_element_filter(elem_filter.clone())
        .with_post_filter(post_filter)
        .with_null_handling(UnnestNullHandling::Drop);
        let _ = root_dt;
        let query = ScanQuery::new(Vec::new(), Some(Emit::unnest(spec)), vec![FieldMask::All]);
        assert!(!query.output.as_ref().expect("emit").is_reduction());

        let narrowed = query.narrow_struct_field("nested", &nested_dt);
        // Must lower to `Emit::Project` (NOT mutilated `Emit::Unnest` dropping `post_filter`)
        // AND retain both `items` (from projection) and `gate` (from `post_filter`) while pruning `unused`!
        let Some(Emit::Project(child_proj)) = narrowed.output.as_ref() else {
            panic!(
                "expected Some(Emit::Project) on child struct, got {:?}",
                narrowed.output
            );
        };
        let proj_sf = child_proj
            .dtype()
            .as_struct_fields_opt()
            .expect("projected struct dtype");
        assert!(proj_sf.find("items").is_some(), "must retain items list");
        assert!(
            proj_sf.find("gate").is_some(),
            "must retain post_filter sibling field `gate`"
        );
        assert!(
            proj_sf.find("unused").is_none(),
            "must prune unreferenced field `unused`"
        );

        // Stepping further into `items` -> `narrow_list_elements_for_layout` MUST still deliver
        // `element_filter` into `elem_query.filters` for element zone pruning!
        let elem_query = narrowed
            .narrow_struct_field("items", &list_dt)
            .narrow_list_elements_for_layout(&elem_dt, true);
        assert_eq!(elem_query.filters, vec![elem_filter]);
        assert!(elem_query.has_opaque_filters);
        Ok(())
    }

    #[test]
    fn emit_is_reduction_and_plan_dict_unions_codes_nullability() {
        let agg = Emit::Aggregate(vec![AggRequest::row_count()]);
        assert!(agg.is_reduction());
        let gb = Emit::GroupBy {
            keys: Vec::new(),
            aggs: vec![AggRequest::row_count()],
        };
        assert!(gb.is_reduction());

        let codes = Arc::new(Plan::Leaf(Arc::new(StubLeaf(DType::Primitive(
            PType::U16,
            Nullability::Nullable,
        )))));
        let values = Arc::new(Plan::Leaf(Arc::new(StubLeaf(DType::Utf8(
            Nullability::NonNullable,
        )))));
        let dict = Plan::dict(codes, values, false, ShareId(7));
        assert_eq!(dict.dtype(), &DType::Utf8(Nullability::Nullable));
    }
    #[derive(Debug)]
    struct ConstantZone(DType);
    impl EvidenceSource for ConstantZone {
        fn zone_bounds(&self) -> ZoneBounds {
            ZoneBounds::Fixed {
                zone_len: 4,
                row_count: 4,
            }
        }
        fn bind_zone_stat<'a>(
            &'a self,
            _: &'a BoundExpression,
            agg: &'a AggregateFnRef,
            stat_dtype: &'a DType,
            _: &'a mut IoCx<'_>,
        ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
            let stats = ZoneStats {
                min: Some(Scalar::from(30_i32)),
                max: Some(Scalar::from(30_i32)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            };
            Box::pin(ready(ZoneStats::bind_stat_array(
                &[Some(stats)],
                &self.zone_bounds(),
                &self.0,
                agg,
                stat_dtype,
            )))
        }
    }

    #[test]
    fn query_proofs_follow_direct_filter_mutation_and_cloning() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let query = ScanQuery::new(
            vec![lt(root(), lit(10_i32)).bind(&dtype)?],
            None,
            vec![FieldMask::All],
        );
        let evidence = ConstantZone(dtype.clone());
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = scheduler.scope();
        let mut session = scheduler.session(&scope);
        let mut io = IoCx::new(&scheduler, &mut session, Some(&scope));
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let falsify = query.falsify_proof(0, None).expect("initial falsify proof");
        let satisfy = query.satisfy_proof(0, None).expect("initial satisfy proof");
        assert!(
            EvidenceEvaluator::eval_compiled_proof_now(
                &falsify,
                &evidence,
                &evidence.zone_bounds(),
                &mut io,
                &mut ctx
            )
            .expect("ready proof")?
            .value(0)
        );
        assert!(
            !EvidenceEvaluator::eval_compiled_proof_now(
                &satisfy,
                &evidence,
                &evidence.zone_bounds(),
                &mut io,
                &mut ctx
            )
            .expect("ready proof")?
            .value(0)
        );
        let mut changed = query.clone();
        changed.filters[0] = gt(root(), lit(10_i32)).bind(&dtype)?;
        let falsify = changed
            .falsify_proof(0, None)
            .expect("changed falsify proof");
        let satisfy = changed
            .satisfy_proof(0, None)
            .expect("changed satisfy proof");
        assert!(
            !EvidenceEvaluator::eval_compiled_proof_now(
                &falsify,
                &evidence,
                &evidence.zone_bounds(),
                &mut io,
                &mut ctx
            )
            .expect("ready proof")?
            .value(0)
        );
        assert!(
            EvidenceEvaluator::eval_compiled_proof_now(
                &satisfy,
                &evidence,
                &evidence.zone_bounds(),
                &mut io,
                &mut ctx
            )
            .expect("ready proof")?
            .value(0)
        );
        Ok(())
    }
}
