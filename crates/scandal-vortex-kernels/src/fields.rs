pub mod mask;
pub use mask::{FieldMasks, apply_bound_rebound};
#[cfg(test)]
mod tests;
use std::sync::Arc;
use vortex_array::dtype::{
    DType, Field, FieldMask, FieldName, FieldNames, FieldPath, StructFields,
};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_error::{VortexResult, vortex_bail};

/// Position in a struct.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FieldOrdinal(pub usize);

/// Conservative physical demand.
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
    /// absent from child statistics, and a nested path needs its own statistics.
    #[must_use]
    fn physical_field(&self, physical: &DType) -> Option<FieldOrdinal>;
}
/// One named step towards the input of a field expression.
pub fn field_step(expr: &BoundExpression) -> Option<(&FieldName, &BoundExpression)> {
    let name = expr.as_opt::<GetItem>()?;
    Some((name, expr.child(0)))
}

/// Visit the names from leaf to root, returning the schema that owns them.
fn walk_field<'a>(
    expr: &'a BoundExpression,
    mut visit: impl FnMut(&'a FieldName),
) -> Option<&'a DType> {
    let mut cur = expr;
    while !cur.is_root() {
        let (name, parent) = field_step(cur)?;
        visit(name);
        cur = parent;
    }
    Some(cur.dtype())
}

impl BoundFieldExt for BoundExpression {
    fn pure_field_path(&self) -> Option<FieldPath> {
        let mut parts = vec![];
        walk_field(self, |name| parts.push(Field::Name(name.clone())))?;
        parts.reverse();
        Some(FieldPath::from(parts))
    }

    fn top_field_ordinal(&self) -> Option<FieldOrdinal> {
        let mut first = None;
        let root = walk_field(self, |name| first = Some(name))?;
        match first {
            Some(name) => root.as_struct_fields_opt()?.find(name).map(FieldOrdinal),
            None => (!root.is_struct()).then_some(FieldOrdinal(0)),
        }
    }
    fn physical_field(&self, physical: &DType) -> Option<FieldOrdinal> {
        if self.is_root() {
            return (!physical.is_struct() && physical == self.dtype()).then_some(FieldOrdinal(0));
        }
        let (name, root) = field_step(self)?;
        if !root.is_root() || root.dtype().is_nullable() || physical.is_nullable() {
            return None;
        }
        let fields = physical.as_struct_fields_opt()?;
        let idx = fields.find(name)?;
        (fields.field_by_index(idx)? == *self.dtype()).then_some(FieldOrdinal(idx))
    }
}

impl FieldOrdinal {
    pub fn bind_input(self, root_dtype: &DType) -> VortexResult<BoundExpression> {
        check_names(root_dtype)?;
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
pub fn check_names(dtype: &DType) -> VortexResult<()> {
    if let DType::Struct(fields, _) = dtype {
        for (ordinal, name) in fields.names().iter().enumerate() {
            if fields.find(name) != Some(ordinal) {
                vortex_bail!("ambiguous physical field {name}");
            }
        }
    }
    Ok(())
}
