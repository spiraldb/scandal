// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::collections::BTreeMap;

use vortex::dtype::DType;
use vortex::dtype::Field;
use vortex::dtype::FieldPath;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::expr::Expression;
use vortex::expr::get_item;
use vortex::expr::lit;
use vortex::expr::pack;
use vortex::scalar::Scalar;

use super::BindState;
use super::UnnestPushdown;
use super::serde::OutputField;

/// DuckDB extracts by ordinal from a full-width struct. A leaf requests
/// the complete value, even if another consumer extracts a child from it.
#[derive(Default)]
pub(super) struct Extract(BTreeMap<usize, Extract>);

impl Extract {
    pub(super) fn from_tree(count: u64, tree: &mut &[[u64; 2]]) -> VortexResult<Self> {
        let mut children = BTreeMap::new();
        for _ in 0..count {
            let Some((&[index, n], rest)) = tree.split_first() else {
                vortex_bail!("incomplete DuckDB projection")
            };
            *tree = rest;
            children.insert(usize::try_from(index)?, Self::from_tree(n, tree)?);
        }
        Ok(Self(children))
    }

    pub(super) fn from_paths(paths: &[&[u64]]) -> VortexResult<Self> {
        let mut children = BTreeMap::<usize, Vec<&[u64]>>::new();
        for path in paths {
            let Some((&index, tail)) = path.split_first() else {
                return Ok(Self::default());
            };
            children
                .entry(usize::try_from(index)?)
                .or_default()
                .push(tail);
        }
        children
            .into_iter()
            .map(|(i, paths)| Ok((i, Self::from_paths(&paths)?)))
            .collect::<VortexResult<_>>()
            .map(Self)
    }

    /// Keep list buffers intact. The scan receives paths through lists
    /// separately, so it can skip unobserved leaves without mapping elements.
    pub(super) fn project(&self, expr: Expression, dtype: &DType) -> VortexResult<Expression> {
        if self.0.is_empty() || matches!(dtype, DType::List(..) | DType::FixedSizeList(..)) {
            return Ok(expr);
        }
        let Some(fields) = dtype.as_struct_fields_opt() else {
            vortex_bail!("expected struct in DuckDB projection")
        };
        if self.0.keys().any(|&index| index >= fields.nfields()) {
            vortex_bail!("invalid DuckDB child index")
        }
        let mut outputs = Vec::with_capacity(fields.nfields());
        for (i, (name, ty)) in fields.names().iter().zip(fields.fields()).enumerate() {
            let value = match self.0.get(&i) {
                Some(child) => child.project(get_item(name.clone(), expr.clone()), &ty)?,
                None => lit(Scalar::null(ty.as_nullable())),
            };
            outputs.push((name.clone(), value));
        }
        Ok(pack(outputs, dtype.nullability()))
    }
}

impl UnnestPushdown {
    pub(crate) fn zip_paths(&self, bind: &BindState) -> Vec<FieldPath> {
        self.zip_columns
            .iter()
            .map(|&idx| FieldPath::from_name(bind.columns[idx].name.as_str()))
            .collect()
    }
}

impl OutputField {
    fn resolve(&self, mut path: FieldPath, mut dtype: DType) -> Option<FieldPath> {
        for &step in &self.path {
            let index = usize::try_from(step).ok()?;
            match dtype {
                DType::Struct(fields, _) => {
                    path = path.push(Field::Name(fields.field_name(index)?.clone()));
                    dtype = fields.field_by_index(index)?;
                }
                DType::List(item, _) | DType::FixedSizeList(item, _, _) if index == 0 => {
                    path = path.push(Field::ElementType);
                    dtype = item.as_ref().clone();
                }
                _ => return None,
            }
        }
        Some(path)
    }
}

impl UnnestPushdown {
    /// Include all other output fields. Filters have separate inputs and
    /// whole-value consumers retain all descendants and validity.
    pub(super) fn output_paths(&self, bind: &BindState, projection: &DType) -> Vec<FieldPath> {
        if self.output_fields.is_empty() {
            return Vec::new();
        }
        let mut paths = Vec::new();
        let fields = projection.as_struct_fields();
        for (name, dtype) in fields.names().iter().zip(fields.fields()) {
            let base = FieldPath::from_name(name.clone());
            let start = paths.len();
            for field in &self.output_fields {
                if usize::try_from(field.column)
                    .ok()
                    .and_then(|index| bind.columns.get(index))
                    .is_some_and(|c| c.name == name.as_ref())
                {
                    let Some(path) = field.resolve(base.clone(), dtype.clone()) else {
                        // A rewritten projection or changed schema needs the full value.
                        return Vec::new();
                    };
                    paths.push(path);
                }
            }
            if paths.len() == start {
                paths.push(base);
            }
        }
        paths
    }
}
