//! First-class `UNNEST` specification (`UnnestNullHandling`, `UnnestSpec`) and canonical
//! virtual-row `DType` derivation for [`super::Emit::Unnest`].

use vortex_array::dtype::{DType, Field, FieldPath, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_bail};

pub use scandal_list::Policy as UnnestNullHandling;

/// Specification for [`super::Emit::Unnest`]: fused `UNNEST` over `List` / `FixedSizeList`
/// column paths with two-phase element filtering, subfield pruning, and `RunEnd`-encoded parent
/// columns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnnestSpec {
    /// Path from `root_dtype` (`DType::Struct`) to the target `List` / `FixedSizeList` field
    /// (e.g. `FieldPath::from_name("lineitem_data")` or `[Field::Name("outer"), Field::Name("items")]`).
    pub list_path: FieldPath,
    /// Other lists expanded alongside `list_path`, padded to the longest length per row.
    /// Apply predicates after padding via `post_filter` when this is nonempty.
    pub zip_paths: Vec<FieldPath>,
    /// Null and empty-list row expansion policy.
    pub null_handling: UnnestNullHandling,
    /// Optional pure-element predicate bound directly against `elem_dtype` (`root()` = element).
    pub element_filter: Option<BoundExpression>,
    /// Optional cross-parent+element predicate bound against [`Self::virtual_row_dtype`].
    pub post_filter: Option<BoundExpression>,
    /// Output projection bound against [`Self::virtual_row_dtype`].
    pub projection: BoundExpression,
    /// Paths the host observes in the projection. Empty means the entire output.
    /// Unobserved element fields retain their types and positions but may have
    /// unspecified values. Filters and computed expressions still see all inputs.
    pub output_fields: Vec<FieldPath>,
}

impl UnnestSpec {
    /// Constructs a new [`UnnestSpec`] with [`UnnestNullHandling::Drop`] and no element/post filters.
    #[must_use]
    pub const fn new(list_path: FieldPath, projection: BoundExpression) -> Self {
        Self {
            list_path,
            zip_paths: Vec::new(),
            null_handling: UnnestNullHandling::Drop,
            element_filter: None,
            post_filter: None,
            projection,
            output_fields: Vec::new(),
        }
    }

    /// Declare which output paths the host uses, including through later list
    /// expansions. A path ending at a struct or list observes its entire subtree.
    #[must_use]
    pub fn with_output_fields(mut self, fields: Vec<FieldPath>) -> Self {
        self.output_fields = fields;
        self
    }

    /// Expand sibling lists side by side. Each output element can be null due to padding.
    #[must_use]
    pub fn with_zip_paths(mut self, paths: Vec<FieldPath>) -> Self {
        self.zip_paths = paths;
        self
    }

    pub(crate) fn paths(&self) -> impl Iterator<Item = &FieldPath> {
        std::iter::once(&self.list_path).chain(&self.zip_paths)
    }

    /// Sets [`Self::null_handling`].
    #[must_use]
    pub const fn with_null_handling(mut self, null_handling: UnnestNullHandling) -> Self {
        self.null_handling = null_handling;
        self
    }

    /// Sets [`Self::element_filter`].
    #[must_use]
    pub fn with_element_filter(
        mut self,
        element_filter: impl Into<Option<BoundExpression>>,
    ) -> Self {
        self.element_filter = element_filter.into();
        self
    }

    /// Sets [`Self::post_filter`].
    #[must_use]
    pub fn with_post_filter(mut self, post_filter: impl Into<Option<BoundExpression>>) -> Self {
        self.post_filter = post_filter.into();
        self
    }

    /// Element type and whether any ancestor or the list can be null.
    fn resolve(root: &DType, path: &FieldPath) -> VortexResult<(DType, bool)> {
        let field = crate::fields::Fields::new(root).named(path.parts())?;
        if field.path.len() != path.parts().len() {
            vortex_bail!("expected a path of struct fields to a list: {path}");
        }
        let element = Self::element(&field.dtype)?;
        Ok((element, field.nulls().next().is_some()))
    }

    pub(crate) fn element(dtype: &DType) -> VortexResult<DType> {
        match dtype {
            DType::List(element, _) | DType::FixedSizeList(element, _, _) => {
                Ok(element.as_ref().clone())
            }
            _ => vortex_bail!("expected a list, got {dtype}"),
        }
    }

    pub fn elem_dtype(root: &DType, path: &FieldPath) -> VortexResult<DType> {
        Self::resolve(root, path).map(|(element, _)| element)
    }

    /// Computes the runtime-effective [`UnnestNullHandling`] on `root_dtype`, upgrading
    /// [`UnnestNullHandling::PreserveNulls`] to [`UnnestNullHandling::Drop`] iff **no** step along
    /// `list_path` (including enclosing structs) is nullable.
    pub fn effective_null_handling(
        root_dtype: &DType,
        list_path: &FieldPath,
        null_handling: UnnestNullHandling,
    ) -> VortexResult<UnnestNullHandling> {
        if null_handling == UnnestNullHandling::PreserveNulls
            && !Self::resolve(root_dtype, list_path)?.1
        {
            Ok(UnnestNullHandling::Drop)
        } else {
            Ok(null_handling)
        }
    }

    /// Derives the canonical unnested virtual-row [`DType`] by replacing the `List` /
    /// `FixedSizeList` leaf at `list_path` in-place with `effective_elem_dtype`
    /// (`elem_dtype.as_nullable()` whenever `null_handling != Drop`, else `elem_dtype`).
    pub fn virtual_row_dtype(
        root_dtype: &DType,
        list_path: &FieldPath,
        null_handling: UnnestNullHandling,
    ) -> VortexResult<DType> {
        Self::virtual_row_dtype_parts(root_dtype, list_path.parts(), null_handling)
    }

    /// Bind all paths against the parent schema, then replace each list by
    /// a nullable element. A duplicate or descendant would change alignment.
    pub fn virtual_row_dtype_zipped(
        root: &DType,
        first: &FieldPath,
        others: &[FieldPath],
        policy: UnnestNullHandling,
    ) -> VortexResult<DType> {
        if others.is_empty() {
            return Self::virtual_row_dtype(root, first, policy);
        }
        let mut row = root.clone();
        for (i, path) in std::iter::once(first).chain(others).enumerate() {
            if i != 0 && (path == first || others[..i - 1].contains(path)) {
                vortex_bail!("duplicate UNNEST list path: {path}");
            }
            Self::resolve(root, path)?;
            row = Self::virtual_row_dtype(&row, path, UnnestNullHandling::PreserveNulls)?;
        }
        Ok(row)
    }

    fn virtual_row_dtype_parts(
        cur: &DType,
        parts: &[Field],
        null_handling: UnnestNullHandling,
    ) -> VortexResult<DType> {
        let Some((first, rest)) = parts.split_first() else {
            let element = Self::element(cur)?;
            return Ok(if null_handling.preserves_nulls() {
                element.as_nullable()
            } else {
                element
            });
        };
        let (Field::Name(fname), DType::Struct(sf, struct_nullability)) = (first, cur) else {
            vortex_bail!("expected a path of struct fields to a list");
        };
        let Some(target_idx) = sf.find(fname) else {
            vortex_bail!("UnnestSpec field '{fname}' not found in struct {cur}");
        };
        let mut new_types: Vec<_> = sf.fields().collect();
        new_types[target_idx] =
            Self::virtual_row_dtype_parts(&new_types[target_idx], rest, null_handling)?;
        Ok(DType::Struct(
            StructFields::new(sf.names().clone(), new_types),
            *struct_nullability,
        ))
    }
}
