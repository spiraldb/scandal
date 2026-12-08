//! First-class `UNNEST` specification (`UnnestNullHandling`, `UnnestSpec`) and canonical
//! virtual-row `DType` derivation for [`super::Emit::Unnest`].

use vortex_array::dtype::{DType, Field, FieldPath, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_bail};

/// Null and empty-list row expansion mode for [`UnnestSpec`].
///
/// Matches both DuckDB `UNNEST` (`Drop`) and DataFusion 56's 3-way `NullHandling`
/// (`Drop`, `Preserve`, `PreserveAndExpandEmpty`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum UnnestNullHandling {
    /// Drop both `NULL` lists (including `NULL` ancestor structs along `list_path`) and empty `[]`
    /// lists (`0` output rows).
    #[default]
    Drop,
    /// Emit `1` row with unnested element `= NULL` when the list (or an enclosing struct along
    /// `list_path`) is `NULL`, and `0` rows when the list is a valid empty `[]` list.
    PreserveNulls,
    /// Emit `1` row with unnested element `= NULL` for BOTH `NULL` lists and empty `[]` lists.
    PreserveNullsAndEmpty,
}

impl UnnestNullHandling {
    /// Returns `true` iff this mode is [`Self::Drop`].
    #[inline]
    #[must_use]
    pub const fn is_drop(self) -> bool {
        matches!(self, Self::Drop)
    }

    /// Returns `true` iff `NULL` lists emit a synthesized `NULL` element row.
    #[inline]
    #[must_use]
    pub const fn preserves_nulls(self) -> bool {
        !matches!(self, Self::Drop)
    }

    /// Returns `true` iff valid empty `[]` lists emit a synthesized `NULL` element row.
    #[inline]
    #[must_use]
    pub const fn expands_empty(self) -> bool {
        matches!(self, Self::PreserveNullsAndEmpty)
    }
}

/// Specification for [`super::Emit::Unnest`]: fused `UNNEST` over a single `List` / `FixedSizeList`
/// column path with two-phase element filtering, subfield pruning, and `RunEnd`-encoded parent
/// columns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnnestSpec {
    /// Path from `root_dtype` (`DType::Struct`) to the target `List` / `FixedSizeList` field
    /// (e.g. `FieldPath::from_name("lineitem_data")` or `[Field::Name("outer"), Field::Name("items")]`).
    pub list_path: FieldPath,
    /// Null and empty-list row expansion policy.
    pub null_handling: UnnestNullHandling,
    /// Optional pure-element predicate bound directly against `elem_dtype` (`root()` = element).
    pub element_filter: Option<BoundExpression>,
    /// Optional cross-parent+element predicate bound against [`Self::virtual_row_dtype`].
    pub post_filter: Option<BoundExpression>,
    /// Output projection bound against [`Self::virtual_row_dtype`].
    pub projection: BoundExpression,
}

impl UnnestSpec {
    /// Constructs a new [`UnnestSpec`] with [`UnnestNullHandling::Drop`] and no element/post filters.
    #[must_use]
    pub const fn new(list_path: FieldPath, projection: BoundExpression) -> Self {
        Self {
            list_path,
            null_handling: UnnestNullHandling::Drop,
            element_filter: None,
            post_filter: None,
            projection,
        }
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

    /// Resolves the raw element [`DType`] of the `List` or `FixedSizeList` field at `list_path`
    /// inside `root_dtype` (validating a depth-1 struct-to-list path).
    pub fn elem_dtype(root_dtype: &DType, list_path: &FieldPath) -> VortexResult<DType> {
        let parts = list_path.parts();
        if parts.is_empty() {
            return match root_dtype {
                DType::List(elem, _) | DType::FixedSizeList(elem, _, _) => {
                    Ok(elem.as_ref().clone())
                }
                other => vortex_bail!(
                    "UnnestSpec::elem_dtype expected List or FixedSizeList at empty path, got {other}"
                ),
            };
        }
        Self::elem_dtype_parts(root_dtype, parts)
    }

    fn elem_dtype_parts(cur: &DType, parts: &[Field]) -> VortexResult<DType> {
        let Some((first, rest)) = parts.split_first() else {
            vortex_bail!("UnnestSpec list_path must not be empty");
        };
        let Field::Name(fname) = first else {
            vortex_bail!(
                "UnnestSpec supports depth-1 struct-to-list paths of Field::Name steps, got {first:?}"
            );
        };
        let DType::Struct(sf, _) = cur else {
            vortex_bail!(
                "UnnestSpec expected DType::Struct while resolving field '{fname}', got {cur}"
            );
        };
        let Some(child_dt) = sf.field(fname) else {
            vortex_bail!("UnnestSpec field '{fname}' not found in struct {cur}");
        };
        if rest.is_empty() {
            match child_dt {
                DType::List(elem, _) | DType::FixedSizeList(elem, _, _) => {
                    Ok(elem.as_ref().clone())
                }
                other => vortex_bail!(
                    "UnnestSpec target field '{fname}' must be List or FixedSizeList, got {other}"
                ),
            }
        } else {
            Self::elem_dtype_parts(&child_dt, rest)
        }
    }

    /// Returns `true` if `root_dtype` or **any** step along `list_path` (including intermediate
    /// enclosing `Struct` fields and the target `List` / `FixedSizeList` field itself) is nullable.
    pub fn path_is_nullable(root_dtype: &DType, list_path: &FieldPath) -> VortexResult<bool> {
        let mut nullable = root_dtype.is_nullable();
        let parts = list_path.parts();
        if parts.is_empty() {
            return match root_dtype {
                DType::List(..) | DType::FixedSizeList(..) => Ok(nullable),
                other => vortex_bail!(
                    "UnnestSpec::path_is_nullable expected List or FixedSizeList at root, got {other}"
                ),
            };
        }
        let mut cur = root_dtype.clone();
        for (idx, part) in parts.iter().enumerate() {
            let Field::Name(fname) = part else {
                vortex_bail!(
                    "UnnestSpec supports depth-1 struct-to-list paths of Field::Name steps, got {part:?}"
                );
            };
            let DType::Struct(sf, _) = &cur else {
                vortex_bail!(
                    "UnnestSpec expected DType::Struct while resolving field '{fname}', got {cur}"
                );
            };
            let Some(child_dt) = sf.field(fname) else {
                vortex_bail!("UnnestSpec field '{fname}' not found in struct {cur}");
            };
            nullable |= child_dt.is_nullable();
            if idx + 1 == parts.len() {
                if !matches!(child_dt, DType::List(..) | DType::FixedSizeList(..)) {
                    vortex_bail!(
                        "UnnestSpec target field '{fname}' must be List or FixedSizeList, got {child_dt}"
                    );
                }
            } else {
                cur = child_dt;
            }
        }
        Ok(nullable)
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
            && !Self::path_is_nullable(root_dtype, list_path)?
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
        let parts = list_path.parts();
        if parts.is_empty() {
            return match root_dtype {
                DType::List(elem, _) | DType::FixedSizeList(elem, _, _) => {
                    Ok(if null_handling.preserves_nulls() {
                        elem.as_nullable()
                    } else {
                        elem.as_ref().clone()
                    })
                }
                other => vortex_bail!(
                    "UnnestSpec::virtual_row_dtype expected List or FixedSizeList at empty path, got {other}"
                ),
            };
        }
        Self::virtual_row_dtype_parts(root_dtype, parts, null_handling)
    }

    fn virtual_row_dtype_parts(
        cur: &DType,
        parts: &[Field],
        null_handling: UnnestNullHandling,
    ) -> VortexResult<DType> {
        let Some((first, rest)) = parts.split_first() else {
            vortex_bail!("UnnestSpec list_path must not be empty");
        };
        let Field::Name(fname) = first else {
            vortex_bail!(
                "UnnestSpec supports depth-1 struct-to-list paths of Field::Name steps, got {first:?}"
            );
        };
        let DType::Struct(sf, struct_nullability) = cur else {
            vortex_bail!(
                "UnnestSpec expected DType::Struct while resolving field '{fname}', got {cur}"
            );
        };
        let Some(target_idx) = sf.find(fname) else {
            vortex_bail!("UnnestSpec field '{fname}' not found in struct {cur}");
        };
        let mut new_types = Vec::with_capacity(sf.nfields());
        for idx in 0..sf.nfields() {
            let Some(ft) = sf.field_by_index(idx) else {
                vortex_bail!("Struct field index {idx} out of bounds");
            };
            if idx == target_idx {
                let replaced = if rest.is_empty() {
                    match &ft {
                        DType::List(elem, _) | DType::FixedSizeList(elem, _, _) => {
                            if null_handling.preserves_nulls() {
                                elem.as_nullable()
                            } else {
                                elem.as_ref().clone()
                            }
                        }
                        other => vortex_bail!(
                            "UnnestSpec target field '{fname}' must be List or FixedSizeList, got {other}"
                        ),
                    }
                } else {
                    Self::virtual_row_dtype_parts(&ft, rest, null_handling)?
                };
                new_types.push(replaced);
            } else {
                new_types.push(ft);
            }
        }
        Ok(DType::Struct(
            StructFields::new(sf.names().clone(), new_types),
            *struct_nullability,
        ))
    }
}
