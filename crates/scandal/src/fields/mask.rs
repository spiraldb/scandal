use crate::plan::{BoundFieldExt, UnnestSpec};
use scandal_vortex_kernels::fields::{FieldMaskExt, FieldMasks};
use vortex_array::dtype::{DType, Field, FieldMask, FieldPath};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::pack::Pack;
use vortex_functions::select::Select;
/// Partitioned parent and element [`FieldMask`]s extracted for [`UnnestSpec`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnnestMaskSplit {
    /// Virtual input in bound schema order, narrowed to post-filter and projection demand.
    /// Constant expressions may have no root at all.
    pub virtual_input: Option<DType>,
    /// Element-scoped masks needed by `UnnestSpec::element_filter` (`root()` = element).
    pub elem_filter_masks: Vec<FieldMask>,
    /// Fields needed by the element filter, post-filter or projection.
    pub elem_total_masks: Vec<FieldMask>,
    pub project_element: bool,
    pub project_parent: bool,
}

impl UnnestSpec {
    /// Trace observed output paths through aliases and field references.
    /// A computation can inspect all its operands, even where its result is
    /// only partly used. Never substitute a projection for that computation.
    fn observed(expr: &BoundExpression, wanted: &[FieldMask]) -> Vec<FieldMask> {
        if wanted.is_empty() || wanted.iter().any(FieldMask::matches_all) {
            return FieldMasks::referenced_field_masks(expr);
        }
        if let Some(pack) = expr.as_opt::<Pack>() {
            return pack
                .names
                .iter()
                .zip(expr.children())
                .flat_map(|(name, child)| {
                    Self::observed(child, &wanted.step(&Field::Name(name.clone())))
                })
                .collect();
        }
        if expr.as_opt::<Select>().is_some() {
            return Self::observed(expr.child(0), wanted);
        }
        if let Some(path) = expr.pure_field_path() {
            return wanted
                .iter()
                .map(|mask| {
                    let FieldMask::Exact(suffix) = mask else {
                        return FieldMask::All;
                    };
                    FieldMask::Exact(path.parts().iter().chain(suffix.parts()).cloned().collect())
                })
                .collect();
        }
        FieldMasks::referenced_field_masks(expr)
    }

    /// Keep the projection and its full output schema. Only the decoder can
    /// tell whether an unobserved field costs a separate read. A packed leaf
    /// already contains its siblings and can pass them through unchanged.
    pub(crate) fn element_inputs(
        spec: &UnnestSpec,
        path: &FieldPath,
        inputs: &[FieldMask],
    ) -> Vec<FieldMask> {
        let step = |masks| {
            path.parts()
                .iter()
                .fold(masks, |masks: Vec<FieldMask>, part| masks.step(part))
        };
        if !spec.output_fields.is_empty() {
            let wanted = spec
                .output_fields
                .iter()
                .cloned()
                .map(FieldMask::Exact)
                .collect::<Vec<_>>();
            let mut paths = Self::observed(&spec.projection, &wanted);
            paths.extend(
                spec.post_filter
                    .iter()
                    .flat_map(FieldMasks::referenced_field_masks),
            );
            let requested = step(paths);
            if !requested.is_empty() {
                return requested;
            }
        }
        // Even an unobserved slot of a whole-row projection must retain
        // the expanded element type in place of the original list.
        step(inputs.to_vec())
    }

    /// A list occupies one physical field. In the virtual row the same
    /// path names its element, so step through that path for element demand.
    pub fn split_unnest_masks(spec: &UnnestSpec) -> (UnnestMaskSplit, Vec<FieldMask>) {
        let lp = spec.list_path.parts();
        let elem_filter_masks = spec
            .element_filter
            .iter()
            .flat_map(FieldMasks::referenced_field_masks)
            .collect::<Vec<_>>();
        let mut expressions = spec.post_filter.iter().chain([&spec.projection]);
        let paths = expressions
            .clone()
            .flat_map(FieldMasks::referenced_field_masks)
            .collect::<Vec<_>>();
        let virtual_input = expressions
            .find_map(FieldMasks::find_root_in_expr)
            .map(|dt| paths.project_dtype(dt));
        let project_parent = paths.iter().any(|mask| match mask {
            FieldMask::All => !lp.is_empty(),
            FieldMask::Exact(p) | FieldMask::Prefix(p) => !p.parts().starts_with(lp),
        });
        let mut elem_total_masks = Self::element_inputs(spec, &spec.list_path, &paths);
        let project_element = !elem_total_masks.is_empty();
        for m in &elem_filter_masks {
            if !elem_total_masks.contains(m) {
                elem_total_masks.push(m.clone());
            }
        }
        if elem_total_masks.iter().any(FieldMask::matches_all) {
            elem_total_masks = vec![FieldMask::All];
        }
        (
            UnnestMaskSplit {
                virtual_input,
                elem_filter_masks,
                elem_total_masks,
                project_parent,
                project_element,
            },
            paths,
        )
    }
}
