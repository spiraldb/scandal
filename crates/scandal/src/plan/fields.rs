mod binding;
use crate::plan::ScalarFnVTableExt;
pub use binding::BoundProjection;
use std::sync::Arc;
use vortex_array::dtype::{
    DType, Field, FieldMask, FieldNames, FieldPath, FieldPathSet, StructFields,
};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_error::{VortexResult, vortex_bail};

/// Identifier for shared dictionary values across morsels.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct ShareId(pub u64);

/// Dense compile-time slot identifier (`0..K`) assigned to each referenced [`FieldPath`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SlotId(pub usize);

/// Column / field ordinal within a `FieldSource`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FieldOrdinal(pub usize);

/// Conservative physical demand. Use [ColumnSelection::bind] for explicit host output.
pub trait FieldMaskExt {
    /// Steps `self` one level into `field` without ever calling `FieldPath::starts_with_field`
    /// (which panics on `FieldPath::root()` and `Field::ElementType`).
    #[must_use]
    fn step(&self, field: &Field) -> Vec<FieldMask>;
    /// Resolves top-level `StructFields` indices selected by `self` in strictly $O(K)$ when
    /// `!self.iter().any(FieldMask::matches_all)` (preserving 10,000-column `S2` projections).
    #[must_use]
    fn resolve_struct_indices(&self, dtype: &DType) -> Vec<usize>;
    /// Recursively projects `dtype` under `self`.
    #[must_use]
    fn project_dtype(&self, dtype: &DType) -> DType;
}
impl FieldMaskExt for [FieldMask] {
    fn step(&self, field: &Field) -> Vec<FieldMask> {
        let mut out = Vec::new();
        for mask in self {
            match mask {
                FieldMask::All => return vec![FieldMask::All],
                FieldMask::Prefix(fp) => match fp.parts().split_first() {
                    None => return vec![FieldMask::All],
                    Some((first, rest)) if first == field => {
                        if rest.is_empty() {
                            return vec![FieldMask::All];
                        }
                        out.push(FieldMask::Prefix(FieldPath::from(rest.to_vec())));
                    }
                    Some(_) => {}
                },
                FieldMask::Exact(fp) => match fp.parts().split_first() {
                    None => return vec![FieldMask::All],
                    Some((first, rest)) if first == field => {
                        if rest.is_empty() {
                            return vec![FieldMask::All];
                        }
                        out.push(FieldMask::Exact(FieldPath::from(rest.to_vec())));
                    }
                    Some(_) => {}
                },
            }
        }
        out
    }

    fn resolve_struct_indices(&self, dtype: &DType) -> Vec<usize> {
        let DType::Struct(sf, _) = dtype else {
            return Vec::new();
        };
        let nfields = sf.nfields();
        if self.is_empty() {
            return Vec::new();
        }
        if self.iter().any(FieldMask::matches_all) {
            return (0..nfields).collect();
        }
        let mut out = Vec::with_capacity(self.len());
        for mask in self {
            let (FieldMask::Exact(fp) | FieldMask::Prefix(fp)) = mask else {
                continue;
            };
            if let Some(Field::Name(name)) = fp.parts().first()
                && let Some(idx) = sf.find(name)
            {
                out.push(idx);
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    fn project_dtype(&self, dtype: &DType) -> DType {
        if self.iter().any(FieldMask::matches_all) {
            return dtype.clone();
        }
        match dtype {
            DType::Struct(sf, nullability) => {
                let indices = self.resolve_struct_indices(dtype);
                let mut names = Vec::with_capacity(indices.len());
                let mut types = Vec::with_capacity(indices.len());
                for idx in indices {
                    if let (Some(name), Some(ft)) = (sf.field_name(idx), sf.field_by_index(idx)) {
                        let sub = self.step(&Field::Name(name.clone()));
                        names.push(name.clone());
                        types.push(sub.project_dtype(&ft));
                    }
                }
                let field_names: FieldNames = names.into_iter().collect();
                DType::Struct(StructFields::new(field_names, types), *nullability)
            }
            DType::List(elem, nullability) => {
                let sub = self.step(&Field::ElementType);
                if sub.is_empty() {
                    dtype.clone()
                } else {
                    DType::List(Arc::new(sub.project_dtype(elem)), *nullability)
                }
            }
            DType::FixedSizeList(elem, size, nullability) => {
                let sub = self.step(&Field::ElementType);
                if sub.is_empty() {
                    dtype.clone()
                } else {
                    DType::FixedSizeList(Arc::new(sub.project_dtype(elem)), *size, *nullability)
                }
            }
            _ => dtype.clone(),
        }
    }
}
/// Field references that can be resolved without evaluating an expression.
pub trait BoundFieldExt {
    /// A pure chain of field accesses starting at the root.
    #[must_use]
    fn pure_field_path(&self) -> Option<FieldPath>;
    /// The first field on that path, or slot zero for a scalar root.
    #[must_use]
    fn top_field_ordinal(&self) -> Option<FieldOrdinal>;
    /// Resolve a direct column against the schema that owns its statistics. Request ordinals
    /// may differ after projection or reordering. A nullable parent can introduce nulls
    /// absent from child statistics, and a nested path needs its own evidence.
    #[must_use]
    fn physical_field(&self, physical: &DType) -> Option<FieldOrdinal>;
}
impl BoundFieldExt for BoundExpression {
    fn pure_field_path(&self) -> Option<FieldPath> {
        let mut cur = self;
        let mut parts_rev = Vec::new();
        loop {
            if cur.is_root() {
                parts_rev.reverse();
                return Some(FieldPath::from(parts_rev));
            }
            if let Some(name) = cur.as_opt::<GetItem>()
                && cur.children().len() == 1
            {
                parts_rev.push(Field::Name(name.clone()));
                cur = cur.child(0);
            } else {
                return None;
            }
        }
    }

    fn top_field_ordinal(&self) -> Option<FieldOrdinal> {
        let fp = self.pure_field_path()?;
        let mut root = self;
        while !root.is_root() {
            root = root.children().first()?;
        }
        match fp.parts() {
            [] => (!root.dtype().is_struct()).then_some(FieldOrdinal(0)),
            [Field::Name(name), ..] => root
                .dtype()
                .as_struct_fields_opt()?
                .find(name)
                .map(FieldOrdinal),
            _ => None,
        }
    }
    fn physical_field(&self, physical: &DType) -> Option<FieldOrdinal> {
        if self.is_root() {
            return (!physical.is_struct() && physical == self.dtype()).then_some(FieldOrdinal(0));
        }
        let name = self.as_opt::<GetItem>()?;
        let [root] = self.children() else {
            return None;
        };
        if !root.is_root() || root.dtype().is_nullable() || physical.is_nullable() {
            return None;
        }
        let fields = physical.as_struct_fields_opt()?;
        let idx = fields.find(name)?;
        (fields.field_by_index(idx)? == *self.dtype()).then_some(FieldOrdinal(idx))
    }
}
/// Check all direct root accesses before using a predicate across schemas.
/// A whole-row dependency, missing field or implicit cast requires a residual.
pub(crate) fn unchanged_inputs(expr: &BoundExpression, schemas: &[&DType]) -> bool {
    if expr.is_root() {
        return false;
    }
    if expr.children().iter().any(BoundExpression::is_root) {
        return schemas
            .iter()
            .all(|schema| expr.physical_field(schema).is_some());
    }
    expr.children()
        .iter()
        .all(|child| unchanged_inputs(child, schemas))
}

/// Maps physical child indices to masks. For a list of structs the indices select element fields.
#[must_use]
pub fn masks_for_indices(dtype: &DType, indices: &[usize]) -> Vec<FieldMask> {
    match dtype {
        DType::Struct(sf, _) => indices
            .iter()
            .filter_map(|&idx| sf.field_name(idx))
            .map(|name| FieldMask::Exact(FieldPath::from_name(name.clone())))
            .collect(),
        DType::List(elem, _) | DType::FixedSizeList(elem, _, _) => {
            if let DType::Struct(sf, _) = elem.as_ref() {
                return indices
                    .iter()
                    .filter_map(|&idx| sf.field_name(idx))
                    .map(|name| {
                        FieldMask::Exact(
                            FieldPath::root()
                                .push(Field::ElementType)
                                .push(name.clone()),
                        )
                    })
                    .collect();
            }
            if indices.contains(&0) {
                vec![FieldMask::All]
            } else {
                Vec::new()
            }
        }
        _ => {
            if indices.contains(&0) {
                vec![FieldMask::All]
            } else {
                Vec::new()
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ColumnSelectionKind {
    All,
    Indices(Vec<FieldOrdinal>),
    Masks(Vec<FieldMask>),
}

/// Plan-facing column / nested-path projection selector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnSelection(ColumnSelectionKind);

impl ColumnSelection {
    /// Selects all columns.
    #[must_use]
    pub fn all() -> Self {
        Self(ColumnSelectionKind::All)
    }

    /// Creates a sorted, deduplicated `ColumnSelection` from top-level `ids`.
    #[must_use]
    pub fn from_indices(mut ids: Vec<FieldOrdinal>) -> Self {
        ids.sort_unstable();
        ids.dedup();
        Self(ColumnSelectionKind::Indices(ids))
    }

    /// Creates a `ColumnSelection` from explicit [`FieldMask`]s (supporting arbitrary-depth nested paths).
    #[must_use]
    pub fn from_masks(masks: Vec<FieldMask>) -> Self {
        // Keep every explicit path until binding has checked it, even beside a wildcard.
        if matches!(&masks[..], [mask] if mask.matches_all()) {
            Self(ColumnSelectionKind::All)
        } else {
            Self(ColumnSelectionKind::Masks(masks))
        }
    }

    /// Creates a `ColumnSelection` from exact [`FieldPath`]s (e.g. `field_path!(user.address.zip)`).
    #[must_use]
    pub fn from_paths(paths: impl IntoIterator<Item = FieldPath>) -> Self {
        let masks: Vec<FieldMask> = paths.into_iter().map(FieldMask::Exact).collect();
        Self::from_masks(masks)
    }

    /// Returns `true` if all columns are selected.
    #[must_use]
    pub fn is_all(&self) -> bool {
        matches!(self.0, ColumnSelectionKind::All)
    }

    /// Returns the sorted, deduplicated field indices if represented as top-level `Indices`.
    #[must_use]
    pub fn indices(&self) -> Option<&[FieldOrdinal]> {
        match &self.0 {
            ColumnSelectionKind::Indices(ids) => Some(ids),
            ColumnSelectionKind::All | ColumnSelectionKind::Masks(_) => None,
        }
    }

    /// Returns the explicit [`FieldMask`] slice if constructed from `FieldMask`s / `FieldPath`s.
    #[must_use]
    pub fn field_masks(&self) -> Option<&[FieldMask]> {
        match &self.0 {
            ColumnSelectionKind::Masks(masks) => Some(masks),
            ColumnSelectionKind::All | ColumnSelectionKind::Indices(_) => None,
        }
    }

    /// Conservative physical demand. A subtree may lack an ordinal from a
    /// wider schema. Bind explicit host projections with [Self::bind] first.
    #[must_use]
    pub fn to_field_masks(&self, dtype: &DType) -> Vec<FieldMask> {
        match &self.0 {
            ColumnSelectionKind::All => vec![FieldMask::All],
            ColumnSelectionKind::Masks(masks) => masks.clone(),
            ColumnSelectionKind::Indices(ids) => match dtype {
                DType::Struct(sf, _) => ids
                    .iter()
                    .filter_map(|id| sf.field_name(id.0))
                    .map(|name| FieldMask::Exact(FieldPath::from_name(name.clone())))
                    .collect(),
                _ => {
                    if ids.contains(&FieldOrdinal(0)) {
                        vec![FieldMask::All]
                    } else {
                        Vec::new()
                    }
                }
            },
        }
    }

    /// Returns `true` if the given top-level field may be referenced by this mask.
    #[must_use]
    pub fn may_contain(&self, id: FieldOrdinal) -> bool {
        match &self.0 {
            ColumnSelectionKind::All => true,
            ColumnSelectionKind::Indices(ids) => ids.binary_search(&id).is_ok(),
            ColumnSelectionKind::Masks(masks) => !masks.is_empty(),
        }
    }

    /// Checks whether top-level `id` is referenced under `dtype` (exact even for `ColumnSelectionKind::Masks`!).
    #[must_use]
    pub fn contains_field(&self, id: FieldOrdinal, dtype: &DType) -> bool {
        match &self.0 {
            ColumnSelectionKind::All => true,
            ColumnSelectionKind::Indices(ids) => ids.binary_search(&id).is_ok(),
            ColumnSelectionKind::Masks(masks) => match dtype {
                DType::Struct(sf, _) => {
                    let Some(name) = sf.field_name(id.0) else {
                        return false;
                    };
                    masks.iter().any(|m| match m {
                        FieldMask::All => true,
                        FieldMask::Exact(fp) | FieldMask::Prefix(fp) => {
                            fp.parts().is_empty()
                                || matches!(fp.parts().first(), Some(Field::Name(n)) if n == name)
                        }
                    })
                }
                _ => id == FieldOrdinal(0) && !masks.is_empty(),
            },
        }
    }

    /// Returns `true` if no columns/paths are selected.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        match &self.0 {
            ColumnSelectionKind::All => false,
            ColumnSelectionKind::Indices(ids) => ids.is_empty(),
            ColumnSelectionKind::Masks(masks) => masks.is_empty(),
        }
    }
}

impl From<Vec<FieldMask>> for ColumnSelection {
    fn from(masks: Vec<FieldMask>) -> Self {
        Self::from_masks(masks)
    }
}

impl From<&[FieldMask]> for ColumnSelection {
    fn from(masks: &[FieldMask]) -> Self {
        Self::from_masks(masks.to_vec())
    }
}

impl From<FieldPathSet> for ColumnSelection {
    fn from(set: FieldPathSet) -> Self {
        Self::from_paths(set)
    }
}

impl FieldOrdinal {
    /// Resolve an ordinal against the declared schema, before decoding physical data.
    #[cfg(any(feature = "probe", feature = "merge"))]
    pub(crate) fn dtype_in(self, schema: &DType) -> VortexResult<DType> {
        match schema {
            DType::Struct(fields, _) => fields.field_by_index(self.0),
            _ if self.0 == 0 => Some(schema.clone()),
            _ => None,
        }
        .ok_or_else(|| vortex_error::vortex_err!("missing field {} in {schema}", self.0))
    }

    pub(crate) fn bind_input(self, root_dtype: &DType) -> VortexResult<BoundExpression> {
        super::projection::check_names(root_dtype)?;
        match root_dtype {
            DType::Struct(sf, _) => {
                let Some(name) = sf.field_name(self.0) else {
                    vortex_bail!(
                        "FieldOrdinal({}) out of bounds for struct with {} fields",
                        self.0,
                        sf.nfields()
                    );
                };
                BoundExpression::try_new(
                    GetItem.bind(name.clone()),
                    [BoundExpression::new_root(root_dtype.clone())],
                )
            }
            other if self.0 == 0 => Ok(BoundExpression::new_root(other.clone())),
            other => vortex_bail!(
                "FieldOrdinal({}) invalid for non-struct root dtype {other}",
                self.0
            ),
        }
    }
}
