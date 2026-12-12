// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Scoped layout demand derived from a compiled Blueprint and one execution
//! snapshot. Lowering can narrow demand but cannot create a new root binding.

use std::sync::Arc;

use vortex_array::aggregate_fn::fns::sum::Sum;

use crate::compile::CompiledConjunct;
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

/// Identity in compiled order. Never use a position in a residual slice as
/// a Blueprint ordinal. An unnest predicate has a separate coordinate space.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PredicateId {
    Filter(usize),
    Unnest(usize),
}

/// A local expression paired with the identity of its source obligation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LayoutPredicate {
    pub id: PredicateId,
    pub expression: BoundExpression,
}

impl LayoutPredicate {
    pub(crate) fn rebind(&self, expression: BoundExpression) -> Self {
        Self {
            id: self.id,
            expression,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Coordinates {
    Rows,
    Positioned,
    Elements,
}

/// Constraints which survive re-binding a physical window. This token
/// deliberately cannot supply a predicate, projection or aggregate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LayoutRestrictions {
    coordinates: Coordinates,
    opaque: bool,
}

/// What a layout must preserve when it supplies a subtree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LayoutOutput {
    /// The parent consumes these values, even if no expression binds locally.
    Inputs,
    /// The only use of these values is the single, stable local predicate.
    PredicateOnly,
    /// Expressions evaluated over this subtree.
    Evaluate(Arc<Emit>),
}

/// A read-only view of the demand on a physical subtree. It can only be
/// derived from an execution or narrowed from an existing view. It cannot
/// start a scan or authorize discharging a predicate at its parent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanQuery {
    predicates: Arc<[LayoutPredicate]>,
    output: LayoutOutput,
    /// None is the identity mapping in compiled order.
    aggregate_slots: Option<Arc<[usize]>>,
    field_masks: Arc<[FieldMask]>,
    has_opaque_filters: bool,
    unnest: Option<(FieldPath, Arc<[LayoutPredicate]>)>,
    coordinates: Coordinates,
}

impl ScanQuery {
    /// Row predicates never include a condition on a list witness.
    #[must_use]
    pub fn row_predicates(&self) -> &[LayoutPredicate] {
        match self.coordinates {
            Coordinates::Elements => &[],
            _ => &self.predicates,
        }
    }

    /// Evidence about a witness can reject a parent list only after covering
    /// all of its elements. It never authorizes deleting individual elements.
    #[must_use]
    pub fn element_hints(&self) -> &[LayoutPredicate] {
        match self.coordinates {
            Coordinates::Elements => &self.predicates,
            _ => &[],
        }
    }

    /// Evidence is useful for a predicate, a reduction, or an input whose
    /// consumer is outside this subtree. A layout may still lack the facts.
    #[must_use]
    pub fn needs_evidence(&self) -> bool {
        !self.predicates.is_empty()
            || self.unnest.is_some()
            || self.emit().is_some_and(Emit::is_reduction)
            || (self.has_opaque_filters && !self.field_masks.is_empty())
    }

    /// Fields needed to evaluate this subtree.
    #[must_use]
    pub fn field_masks(&self) -> &[FieldMask] {
        &self.field_masks
    }

    /// The obligation on values returned by this subtree.
    #[must_use]
    pub const fn output(&self) -> &LayoutOutput {
        &self.output
    }

    /// A locally expressible computation. Its absence says nothing about
    /// whether a parent still needs the original values.
    #[must_use]
    pub fn emit(&self) -> Option<&Emit> {
        match &self.output {
            LayoutOutput::Evaluate(emit) => Some(emit),
            LayoutOutput::Inputs | LayoutOutput::PredicateOnly => None,
        }
    }

    fn child_output(&self, emit: Option<Emit>, filters: &[LayoutPredicate]) -> LayoutOutput {
        if let Some(emit) = emit {
            return LayoutOutput::Evaluate(Arc::new(emit));
        }
        // A witness must preserve every use, including sibling conditions
        // on other elements. Opaque consumers and live inputs need values.
        let complete = match self.output {
            LayoutOutput::Inputs => false,
            LayoutOutput::PredicateOnly => true,
            LayoutOutput::Evaluate(_) => !self.has_opaque_filters && self.unnest.is_none(),
        };
        if complete && self.predicates.len() == 1 && filters.len() == 1 {
            LayoutOutput::PredicateOnly
        } else {
            LayoutOutput::Inputs
        }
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
        let mut masks = self.field_masks.to_vec();
        masks.retain(|mask| match mask {
            FieldMask::All => true,
            FieldMask::Exact(path) | FieldMask::Prefix(path) => {
                !matches!(path.parts().first(), Some(Field::Name(field)) if field.as_ref() == name)
            }
        });
        self.field_masks = masks.into();
        self
    }

    pub(crate) fn from_snapshots(
        blueprint: &Blueprint,
        root_dtype: &DType,
        snapshot: &[CompiledConjunct],
    ) -> Self {
        let unnest = match (blueprint.emit(), blueprint.compiled_unnest()) {
            (Emit::Unnest(spec), Some(compiled)) if !compiled.elem_conjuncts.is_empty() => {
                let predicates = compiled
                    .elem_conjuncts
                    .iter()
                    .enumerate()
                    .map(|(slot, c)| LayoutPredicate {
                        id: PredicateId::Unnest(slot),
                        expression: Blueprint::snapshot_dynamic_expr(&c.eval),
                    })
                    .collect();
                Some((spec.list_path.clone(), predicates))
            }
            _ => None,
        };
        Self {
            predicates: snapshot
                .iter()
                .enumerate()
                .map(|(slot, c)| LayoutPredicate {
                    id: PredicateId::Filter(slot),
                    expression: c.eval.clone(),
                })
                .collect(),
            aggregate_slots: None,
            output: LayoutOutput::Evaluate(Arc::clone(&blueprint.emit)),
            field_masks: blueprint.masks.total_cols.to_field_masks(root_dtype).into(),
            // A live predicate may tighten after lowering, even if a proof
            // currently discharges it. Its original inputs must survive.
            has_opaque_filters: blueprint.dyn_updates().iter().any(Option::is_some),
            unnest,
            coordinates: Coordinates::Rows,
        }
    }

    pub(crate) fn retain_slots(&mut self, slots: impl Iterator<Item = usize>) {
        self.predicates = slots.map(|slot| self.predicates[slot].clone()).collect();
    }

    /// Map an aggregate in this view back to the compiled measure.
    #[must_use]
    pub fn aggregate_slot(&self, local: usize) -> Option<usize> {
        self.aggregates().get(local)?;
        Some(
            self.aggregate_slots
                .as_ref()
                .map_or(local, |slots| slots[local]),
        )
    }

    pub(crate) fn retain_aggregates(&mut self, slots: Vec<usize>, masks: Vec<FieldMask>) {
        let requests = self.aggregates();
        let remaining = slots.iter().map(|&i| requests[i].clone()).collect();
        self.output = LayoutOutput::Evaluate(Arc::new(Emit::Aggregate(remaining)));
        self.aggregate_slots = Some(slots.into());
        self.field_masks = masks.into();
    }

    fn child_slots(&self, emit: Option<&Emit>, slots: Vec<usize>) -> Option<Arc<[usize]>> {
        if !emit.is_some_and(Emit::is_reduction) {
            return None;
        }
        debug_assert_eq!(
            slots.len(),
            match emit {
                Some(Emit::Aggregate(reqs) | Emit::GroupBy { aggs: reqs, .. }) => reqs.len(),
                _ => 0,
            }
        );
        Some(
            slots
                .into_iter()
                .map(|i| self.aggregate_slots.as_ref().map_or(i, |ids| ids[i]))
                .collect(),
        )
    }

    /// The parent is responsible for projection and any remaining restrictions.
    pub(crate) fn inputs(
        &self,
        masks: Arc<[FieldMask]>,
        predicates: Arc<[LayoutPredicate]>,
    ) -> Self {
        Self {
            predicates,
            aggregate_slots: None,
            output: LayoutOutput::Inputs,
            field_masks: masks,
            has_opaque_filters: true,
            unnest: None,
            coordinates: self.coordinates,
        }
    }

    pub(crate) fn masked_child(&self) -> Self {
        self.inputs(Arc::clone(&self.field_masks), Arc::from([]))
            .with_row_restriction()
    }

    /// Some parent rows are excluded outside this subtree.
    #[must_use]
    pub const fn under_parent_filter(mut self) -> Self {
        self.has_opaque_filters = true;
        self
    }

    /// Returns `true` when downstream lowerers/adapters may compact or drop rows (e.g. via
    /// pushed-down filters). Automatically `false` under `Plan::Deleted` or inside `Plan::List`
    /// elements where uncompacted row coordinates must be preserved.
    #[inline]
    #[must_use]
    pub const fn compaction_allowed(&self) -> bool {
        matches!(self.coordinates, Coordinates::Rows)
    }

    /// An enclosing selection addresses physical rows and may exclude rows even
    /// when every local filter is true. Keep their positions and defer reductions.
    #[must_use]
    pub const fn with_row_restriction(self) -> Self {
        self.under_parent_filter().preserve_positions()
    }

    /// Retain only restrictions when storing a physical sequence.
    #[must_use]
    pub const fn restrictions(&self) -> LayoutRestrictions {
        LayoutRestrictions {
            coordinates: self.coordinates,
            opaque: self.has_opaque_filters,
        }
    }

    /// Applying a window can only remove permissions.
    pub fn restrict_to(&mut self, scope: LayoutRestrictions) {
        self.has_opaque_filters |= scope.opaque;
        if matches!(scope.coordinates, Coordinates::Elements) {
            self.coordinates = Coordinates::Elements;
        } else if matches!(scope.coordinates, Coordinates::Positioned) && self.compaction_allowed()
        {
            self.coordinates = Coordinates::Positioned;
        }
    }

    #[must_use]
    pub(crate) const fn preserve_positions(mut self) -> Self {
        if self.compaction_allowed() {
            self.coordinates = Coordinates::Positioned;
        }
        self
    }

    /// Whether this view carries no demand or parent restriction.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.predicates.is_empty()
            && self.emit().is_none()
            && self.field_masks.is_empty()
            && !self.has_opaque_filters
    }

    /// Returns the narrowed projection [`BoundExpression`] when `self.emit()` is `Some(Emit::Project(_))`.
    #[inline]
    #[must_use]
    pub fn projection(&self) -> Option<&BoundExpression> {
        match self.emit() {
            Some(Emit::Project(expr)) => Some(expr),
            None | Some(Emit::Aggregate(_) | Emit::GroupBy { .. } | Emit::Unnest(_)) => None,
        }
    }

    /// Returns the narrowed [`AggRequest`] slice when `self.emit()` is `Aggregate` or `GroupBy`.
    #[inline]
    #[must_use]
    pub fn aggregates(&self) -> &[AggRequest] {
        match self.emit() {
            Some(Emit::Aggregate(reqs) | Emit::GroupBy { aggs: reqs, .. }) => reqs,
            None | Some(Emit::Project(_) | Emit::Unnest(_)) => &[],
        }
    }

    /// Returns `(keys, aggs)` when `self.emit()` is `Some(Emit::GroupBy { .. })`.
    #[inline]
    #[must_use]
    pub fn group_by(&self) -> Option<(&[BoundExpression], &[AggRequest])> {
        match self.emit() {
            Some(Emit::GroupBy { keys, aggs }) => Some((keys.as_slice(), aggs.as_slice())),
            None | Some(Emit::Project(_) | Emit::Aggregate(_) | Emit::Unnest(_)) => None,
        }
    }

    /// Returns the [`UnnestSpec`] when `self.emit()` is `Some(Emit::Unnest(_))`.
    #[inline]
    #[must_use]
    pub fn unnest(&self) -> Option<&UnnestSpec> {
        match self.emit() {
            Some(Emit::Unnest(spec)) => Some(spec.as_ref()),
            None | Some(Emit::Project(_) | Emit::Aggregate(_) | Emit::GroupBy { .. }) => None,
        }
    }

    /// Steps one level into `Struct` child `(field_name, field_dtype)`:
    /// - Narrows `field_masks` via [`FieldMaskOps::step`].
    /// - Strips outer `GetItem(field_name, Root)` (and `Select` / `Pack` wrappers), producing
    ///   child-rooted `filters` and `LayoutOutput` bound to `field_dtype`.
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
        if let Some(Emit::Unnest(spec)) = self.emit()
            && spec.list_path.parts().first() != Some(&Field::Name(name.clone()))
        {
            // Parent row multiplicity depends on unnested list lengths, so sibling columns cannot
            // push down aggregates.
            has_opaque_filters = true;
        }
        for predicate in self.predicates.iter() {
            let mut conjuncts = Vec::new();
            split_and_conjuncts(&predicate.expression, &mut conjuncts);
            for c in conjuncts {
                if let Some(narrowed) = narrow_expr_to_struct_field(c, &name, field_dtype) {
                    filters.push(predicate.rebind(narrowed));
                } else {
                    has_opaque_filters = true;
                }
            }
        }

        let unnest = self
            .unnest
            .as_ref()
            .and_then(|(path, ef)| match path.parts().split_first() {
                Some((Field::Name(first), rest)) if *first == name => {
                    Some((FieldPath::from(rest.to_vec()), ef.clone()))
                }
                _ => None,
            });

        let mut slots = Vec::new();
        let output = self.emit().and_then(|emit| {
            narrow_emit_to_struct_field(emit, &name, field_dtype, has_opaque_filters, &mut slots)
        });

        Self {
            aggregate_slots: self.child_slots(output.as_ref(), slots),
            output: self.child_output(output, &filters),
            predicates: filters.into(),
            field_masks: field_masks.into(),
            has_opaque_filters,
            unnest,
            coordinates: self.coordinates,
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
    /// list-level filters exist (`!self.has_opaque_filters && self.predicates.is_empty()`).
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
        for predicate in self.predicates.iter() {
            let mut conjuncts = Vec::new();
            split_and_conjuncts(&predicate.expression, &mut conjuncts);
            for c in conjuncts {
                had_any_parent_filter = true;
                if let Some(narrowed) = narrow_filter_to_list_elements(c, elem_dtype) {
                    filters.push(predicate.rebind(narrowed));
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
        if let Some((path, predicates)) = &self.unnest
            && path.is_root()
        {
            has_opaque_filters = true;
            filters.extend_from_slice(predicates);
        }
        let can_push_agg = allow_agg_pushdown
            && !has_opaque_filters
            && !matches!(self.emit(), Some(Emit::Unnest(_)));

        let mut slots = Vec::new();
        let output = self.emit().and_then(|emit| {
            narrow_emit_to_list_elements(emit, elem_dtype, can_push_agg, &mut slots)
        });

        Self {
            aggregate_slots: self.child_slots(output.as_ref(), slots),
            output: self.child_output(output, &filters),
            predicates: filters.into(),
            field_masks: field_masks.into(),
            has_opaque_filters,
            unnest: None,
            coordinates: Coordinates::Elements,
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
    slots: &mut Vec<usize>,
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
            for (slot, req) in reqs.iter().enumerate() {
                if let Some(input) = &req.input {
                    if let Some(narrowed) =
                        narrow_expr_to_struct_field(input, field_name, field_dtype)
                    {
                        push_unique(&mut fallback_exprs, narrowed.clone());
                        let cr = AggRequest::expr(narrowed, req.func.clone());
                        slots.push(slot);
                        child_reqs.push(cr);
                    } else {
                        // Whether this measure needs raw input is independent
                        // of any expressions already collected for another.
                        let mut inputs = Vec::new();
                        collect_struct_field_projections(
                            input,
                            field_name,
                            field_dtype,
                            &mut inputs,
                        );
                        has_cross_col_agg |= !inputs.is_empty();
                        for expr in inputs {
                            push_unique(&mut fallback_exprs, expr);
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
            for (slot, req) in aggs.iter().enumerate() {
                if let Some(input) = &req.input {
                    if let Some(narrowed) =
                        narrow_expr_to_struct_field(input, field_name, field_dtype)
                    {
                        let cr = AggRequest::expr(narrowed, req.func.clone());
                        slots.push(slot);
                        child_aggs.push(cr);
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
    slots: &mut Vec<usize>,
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
            for (slot, req) in reqs.iter().enumerate() {
                if let Some(input) = &req.input {
                    if let Some(nr) = narrow_agg_to_list_elements(req, elem_dtype) {
                        if let Some(nr_in) = &nr.input {
                            push_unique(&mut fallback_exprs, nr_in.clone());
                        }
                        slots.push(slot);
                        child_reqs.push(nr);
                    } else {
                        // Whether this measure needs raw input is independent
                        // of any expressions already collected for another.
                        let mut inputs = Vec::new();
                        collect_list_element_projections(input, elem_dtype, &mut inputs);
                        has_non_pushable_ref |= !inputs.is_empty();
                        for expr in inputs {
                            push_unique(&mut fallback_exprs, expr);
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
            for (slot, req) in aggs.iter().enumerate() {
                if let Some(input) = &req.input {
                    if let Some(nr) = narrow_agg_to_list_elements(req, elem_dtype) {
                        slots.push(slot);
                        child_aggs.push(nr);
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
    use crate::compile::Blueprint;
    use crate::format::ScanRequest;
    use std::sync::Arc;

    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_error::VortexResult;

    use crate::plan::{
        AggRequest, Emit, FieldPath, LeafNode, Plan, ShareId, UnnestNullHandling, UnnestSpec, col,
        get_item, gt, lit, pack,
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
        let query = ScanRequest::new(Arc::new(Blueprint::compile_emit(None, Emit::unnest(spec))))
            .query_for(&root_dt);
        assert!(!query.emit().expect("emit").is_reduction());

        let narrowed = query.narrow_struct_field("nested", &nested_dt);
        // Must lower to `Emit::Project` (NOT mutilated `Emit::Unnest` dropping `post_filter`)
        // AND retain both `items` (from projection) and `gate` (from `post_filter`) while pruning `unused`!
        let Some(Emit::Project(child_proj)) = narrowed.emit() else {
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
        assert!(elem_query.row_predicates().is_empty());
        assert_eq!(elem_query.element_hints()[0].expression, elem_filter);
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
}
