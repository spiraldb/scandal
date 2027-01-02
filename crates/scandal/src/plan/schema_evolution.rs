//! Declarative schema evolution: field-ID resolution, safe type promotion, and missing defaults.

use rustc_hash::{FxHashMap, FxHashSet};
use std::sync::Arc;
use vortex_array::dtype::{DType, FieldName, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{FieldIds, FieldOrdinal, Names, Plan};

/// Resolution of a logical column against a file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldMapping {
    Physical(FieldOrdinal),
    Nested(FieldOrdinal, Arc<[Self]>),
    Constant(Scalar),
    /// Physical statistics do not apply to this field. Fail if it is requested.
    Incompatible(Arc<str>),
}

/// Target column specification for [`SchemaEvolution`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetField {
    /// Logical field name.
    pub name: FieldName,
    /// Storage alias when the table renames a field without using IDs.
    pub physical_name: Option<FieldName>,
    /// Target logical [`DType`].
    pub dtype: DType,
    /// Optional Parquet/Iceberg field ID for ID-first resolution.
    pub field_id: Option<i32>,
    /// Optional Iceberg v3 `initial-default` for missing columns.
    pub initial_default: Option<Scalar>,
    /// Struct fields in logical order, one element, or a key and a value.
    pub children: Vec<Self>,
}

impl TargetField {
    /// Creates a [`TargetField`] with no field ID or initial default.
    #[must_use]
    pub fn new(name: impl Into<FieldName>, dtype: DType) -> Self {
        let children = Self::children_of(&dtype);
        Self::node(name, dtype, children)
    }

    fn node(name: impl Into<FieldName>, dtype: DType, children: Vec<Self>) -> Self {
        Self {
            name: name.into(),
            dtype,
            children,
            physical_name: None,
            field_id: None,
            initial_default: None,
        }
    }

    pub fn structure(name: impl Into<FieldName>, fields: Vec<Self>, n: Nullability) -> Self {
        let ty = DType::struct_(fields.iter().map(|f| (f.name.clone(), f.dtype.clone())), n);
        Self::node(name, ty, fields)
    }
    pub fn list(name: impl Into<FieldName>, element: Self, n: Nullability) -> Self {
        Self::node(name, DType::list(element.dtype.clone(), n), vec![element])
    }
    pub fn map(
        name: impl Into<FieldName>,
        key: Self,
        value: Self,
        n: Nullability,
    ) -> VortexResult<Self> {
        Ok(Self::node(
            name,
            DType::map(key.dtype.clone(), value.dtype.clone(), false, n)?,
            vec![key, value],
        ))
    }

    pub fn storage_name(&self) -> &FieldName {
        self.physical_name.as_ref().unwrap_or(&self.name)
    }

    pub fn children_of(dtype: &DType) -> Vec<Self> {
        let Some(fields) = Self::members(dtype, dtype) else {
            return vec![];
        };
        fields
            .names()
            .iter()
            .cloned()
            .zip(fields.fields())
            .map(|(name, ty)| Self::new(name, ty))
            .collect()
    }

    /// Structs bind by name or ID. Repeated containers expose fixed roles.
    pub(super) fn members(dtype: &DType, shape: &DType) -> Option<StructFields> {
        match (dtype, shape) {
            (DType::Struct(fields, _), DType::Struct(..)) => Some(fields.clone()),
            (DType::List(item, _), DType::List(..)) => Some(StructFields::new(
                ["element"].into(),
                vec![item.as_ref().clone()],
            )),
            (DType::FixedSizeList(item, a, _), DType::FixedSizeList(_, b, _)) if a == b => Some(
                StructFields::new(["element"].into(), vec![item.as_ref().clone()]),
            ),
            (DType::Map(map, _), DType::Map(..)) => {
                Some(map.entries_dtype().as_struct_fields().clone())
            }
            _ => None,
        }
    }

    pub(super) fn default_value(&self, override_value: Option<&Scalar>) -> VortexResult<Scalar> {
        match override_value.or(self.initial_default.as_ref()) {
            Some(value) => value.cast(&self.dtype),
            None => SchemaEvolution::missing(&self.dtype)
                .map_err(|e| e.with_context(format!("field {}", self.name))),
        }
    }

    /// Attaches a Parquet/Iceberg field ID.
    #[must_use]
    pub const fn with_field_id(mut self, field_id: i32) -> Self {
        self.field_id = Some(field_id);
        self
    }

    /// Attaches an `initial-default` scalar for missing-column synthesis.
    #[must_use]
    pub fn with_initial_default(mut self, default: Scalar) -> Self {
        self.initial_default = Some(default);
        self
    }
}

/// Aligns physical columns by field ID where available, then by name for ID-less fields.
/// Missing columns use initial defaults or nulls. The directory applies safe promotions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaEvolution {
    file_defaults: FxHashMap<i32, Scalar>,
    root: Arc<TargetField>,
    plain: bool,
}

impl SchemaEvolution {
    /// Override the initial default for this file only. Stored values, including nulls,
    /// are preserved whenever the physical field is present.
    pub fn set_missing_default(&mut self, field_id: i32, value: Scalar) {
        self.file_defaults.insert(field_id, value);
    }

    /// A file-specific value supplied for a field without a physical identity.
    pub fn missing_default(&self, field_id: i32) -> Option<&Scalar> {
        self.file_defaults.get(&field_id)
    }

    pub fn new(table_dtype: DType) -> VortexResult<Self> {
        vortex_ensure!(table_dtype.is_struct(), "expected table struct");
        Ok(Self {
            file_defaults: FxHashMap::default(),
            root: Arc::new(TargetField::new(Arc::<str>::default(), table_dtype)),
            plain: true,
        })
    }

    /// Creates a [`SchemaEvolution`] from explicit [`TargetField`]s and struct [`Nullability`].
    #[must_use]
    pub fn from_fields(fields: Vec<TargetField>, nullability: Nullability) -> Self {
        Self {
            file_defaults: FxHashMap::default(),
            root: Arc::new(TargetField::structure(
                Arc::<str>::default(),
                fields,
                nullability,
            )),
            plain: false,
        }
    }

    /// Returns the target logical `DType::Struct`.
    #[must_use]
    pub fn table_dtype(&self) -> &DType {
        &self.root.dtype
    }

    /// Returns the target field specifications.
    #[must_use]
    pub fn fields(&self) -> &[TargetField] {
        &self.root.children
    }

    /// Fields in root row coordinates. Element statistics belong to a different domain.
    pub fn row_fields(&self) -> Vec<(Vec<FieldOrdinal>, TargetField)> {
        fn walk(
            fields: &[TargetField],
            enclosing: Nullability,
            path: &mut Vec<FieldOrdinal>,
            out: &mut Vec<(Vec<FieldOrdinal>, TargetField)>,
        ) {
            for (i, field) in fields.iter().enumerate() {
                path.push(FieldOrdinal(i));
                let dtype = field.dtype.union_nullability(enclosing);
                if dtype.is_struct() {
                    walk(&field.children, dtype.nullability(), path, out)
                } else if !field.dtype.is_nested() {
                    out.push((
                        path.clone(),
                        TargetField {
                            dtype,
                            ..field.clone()
                        },
                    ))
                }
                path.pop();
            }
        }
        let mut out = Vec::new();
        walk(
            self.fields(),
            self.table_dtype().nullability(),
            &mut Vec::new(),
            &mut out,
        );
        out
    }

    /// Returns `true` if `from` can be safely promoted to `to` without data loss.
    #[must_use]
    pub fn is_safe_promotion(from: &DType, to: &DType) -> bool {
        // Widening only the outer validity preserves even a nested
        // value's entire layout, including the nullability of its children.
        if from == to || from.as_nullable() == *to {
            return true;
        }
        if from.is_nested() || to.is_nested() || (from.is_nullable() && !to.is_nullable()) {
            return false;
        }
        if let (DType::Decimal(a, _), DType::Decimal(b, _)) = (from, to) {
            return a.scale() == b.scale() && a.precision() <= b.precision();
        }
        let (DType::Primitive(src, _), DType::Primitive(dst, _)) = (from, to) else {
            return false;
        };
        src.byte_width() < dst.byte_width()
            && ((src.is_unsigned_int() && dst.is_int())
                || (src.is_signed_int() && dst.is_signed_int())
                || (src.is_float() && dst.is_float()))
    }

    pub fn resolve_fields(
        &self,
        physical: &DType,
        ids: &[FieldIds],
        names: Names,
    ) -> VortexResult<Vec<FieldMapping>> {
        Binding {
            schema: self,
            names,
            identify: |_: Option<i32>, _: &str, id| Ok(id),
            defer_type_errors: false,
            seen: FxHashSet::default(),
        }
        .resolve(&self.root, physical, ids, &[], false)
    }

    /// Bind a file schema without opening any child. Constants such as directory
    /// partitions override stored columns in increasing logical ordinal order.
    pub fn bind_file(
        &self,
        file: &Arc<Plan>,
        names: Names,
        constants: &[(usize, Scalar)],
    ) -> VortexResult<Arc<Plan>> {
        if self.plain
            && names == Names::Exact
            && constants.is_empty()
            && file.dtype() == self.table_dtype()
        {
            return Ok(file.clone());
        }
        self.bind_with(file, names, constants, |_, _, id| Ok(id))
    }

    /// Resolve aliases in the scope of the physical field's parent.
    pub fn bind_with(
        &self,
        file: &Arc<Plan>,
        names: Names,
        constants: &[(usize, Scalar)],
        identify: impl Fn(Option<i32>, &str, Option<i32>) -> VortexResult<Option<i32>>,
    ) -> VortexResult<Arc<Plan>> {
        vortex_ensure!(
            constants.windows(2).all(|pair| pair[0].0 < pair[1].0)
                && constants.last().is_none_or(|p| p.0 < self.fields().len()),
            "expected unique partition constants in field order"
        );
        let mut binding = Binding {
            schema: self,
            names,
            identify,
            defer_type_errors: true,
            seen: FxHashSet::default(),
        };
        let fields = binding.resolve(
            &self.root,
            file.dtype(),
            file.field_ids().unwrap_or_default(),
            constants,
            false,
        )?;
        if file.dtype() == self.table_dtype() && FieldMapping::identity(&fields) {
            return Ok(file.clone());
        }
        file.project(self.table_dtype(), &fields.into())
    }

    fn absent(&self, field: &TargetField, masked: bool) -> VortexResult<Scalar> {
        let supplied = field.field_id.and_then(|id| self.missing_default(id));
        if masked && !field.dtype.is_nullable() && supplied.is_some_and(Scalar::is_null) {
            return Ok(Scalar::default_value(&field.dtype));
        }
        // A supplied descendant needs a container. Only a non-null value
        // forces an optional ancestor to be present.
        if !self.file_defaults.is_empty()
            && field.dtype.is_struct()
            && self.partition_below(field, field.dtype.is_nullable())
        {
            let children = field
                .children
                .iter()
                .map(|f| self.absent(f, false))
                .collect::<VortexResult<Vec<_>>>()?;
            return Ok(Scalar::struct_(field.dtype.clone(), children));
        }
        field.default_value(supplied)
    }

    fn partition_below(&self, field: &TargetField, required: bool) -> bool {
        field.children.iter().any(|f| {
            f.field_id
                .and_then(|id| self.missing_default(id))
                .is_some_and(|v| !required || !v.is_null())
                || self.partition_below(f, required)
        })
    }

    pub fn missing(dtype: &DType) -> VortexResult<Scalar> {
        vortex_ensure!(
            dtype.is_nullable(),
            "missing required non-nullable column of type {dtype} with no initial-default"
        );
        Ok(Scalar::null(dtype.clone()))
    }
}

struct Binding<'a, F> {
    schema: &'a SchemaEvolution,
    names: Names,
    identify: F,
    defer_type_errors: bool,
    seen: FxHashSet<i32>,
}

impl<F: Fn(Option<i32>, &str, Option<i32>) -> VortexResult<Option<i32>>> Binding<'_, F> {
    fn resolve(
        &mut self,
        parent: &TargetField,
        from: &DType,
        ids: &[FieldIds],
        constants: &[(usize, Scalar)],
        masked: bool,
    ) -> VortexResult<Vec<FieldMapping>> {
        let targets = &parent.children;
        let to = &parent.dtype;
        let masked = masked || to.is_nullable();
        scandal_vortex_kernels::fields::check_names(to)?;
        scandal_vortex_kernels::fields::check_names(from)?;
        let names = self.names;
        vortex_ensure!(
            !from.is_nullable() || to.is_nullable(),
            "cannot promote {from} to {to}"
        );
        let fields = TargetField::members(from, to)
            .ok_or_else(|| vortex_err!("cannot promote {from} to {to}"))?;
        vortex_ensure!(
            ids.is_empty() || ids.len() == fields.nfields(),
            "physical field ID count does not match schema"
        );
        let arity = to
            .as_struct_fields_opt()
            .map_or(fields.nfields(), |f| f.nfields());
        vortex_ensure!(targets.len() == arity, "expected {arity} children of {to}");
        let use_ids = targets.iter().any(|f| f.field_id.is_some());
        let use_names = targets.iter().any(|f| f.field_id.is_none());
        let mut by_id = FxHashMap::default();
        let mut by_name = FxHashMap::default();
        for (i, name) in fields.names().iter().enumerate() {
            if use_ids
                && let Some(id) = (self.identify)(
                    parent.field_id,
                    name.as_ref(),
                    ids.get(i).and_then(|f| f.id),
                )?
            {
                vortex_ensure!(self.seen.insert(id), "duplicate physical field ID {id}");
                by_id.insert(id, i);
            }
            vortex_ensure!(
                !use_names || by_name.insert(names.key(name), i).is_none(),
                "ambiguous physical field {name}"
            );
        }
        let mut target_ids = FxHashSet::default();
        let mut target_names = FxHashSet::default();
        let mut out = Vec::with_capacity(targets.len());
        for (ordinal, target) in targets.iter().enumerate() {
            if let Ok(i) = constants.binary_search_by_key(&ordinal, |&(j, _)| j) {
                out.push(FieldMapping::Constant(constants[i].1.cast(&target.dtype)?));
                continue;
            }
            let index = match target.field_id {
                Some(id) => {
                    vortex_ensure!(target_ids.insert(id), "duplicate table field ID {id}");
                    by_id.get(&id).copied()
                }
                None => {
                    let key = names.key(target.storage_name());
                    let index = by_name.get(&key).copied();
                    vortex_ensure!(
                        target_names.insert(key),
                        "duplicate storage name {}",
                        target.storage_name()
                    );
                    index
                }
            };
            if !to.is_struct() {
                vortex_ensure!(
                    index == Some(ordinal),
                    "inconsistent identity for {}",
                    target.name
                );
            }
            let ty = &target.dtype;
            if *ty == DType::Null
                && index.and_then(|i| fields.field_by_index(i)) != Some(DType::Null)
            {
                out.push(FieldMapping::Constant(Scalar::null(ty.clone())));
            } else if let Some(i) = index {
                let source = fields.field_by_index(i).expect("physical field");
                let container = matches!(
                    ty,
                    DType::Struct(..) | DType::List(..) | DType::FixedSizeList(..) | DType::Map(..)
                );
                let safe = SchemaEvolution::is_safe_promotion(&source, ty);
                if !safe
                    && (!container
                        || (source.is_nullable() && !ty.is_nullable())
                        || TargetField::members(&source, ty).is_none())
                {
                    let error = format!("cannot promote {} from {source} to {ty}", target.name);
                    vortex_ensure!(self.defer_type_errors, "{error}");
                    out.push(FieldMapping::Incompatible(error.into()));
                    continue;
                }
                if container {
                    let children = ids.get(i).map_or(&[][..], |f| f.children.as_slice());
                    let nested = self.resolve(target, &source, children, &[], masked)?;
                    if let DType::Map(map, _) = ty
                        && map.keys_sorted()
                    {
                        vortex_ensure!(
                            matches!(&nested[0], FieldMapping::Physical(_))
                                && matches!(&source,DType::Map(a,_) if a.keys_sorted()),
                            "mapping changes sorted map keys"
                        );
                    }
                    if !safe || !FieldMapping::identity(&nested) {
                        out.push(FieldMapping::Nested(FieldOrdinal(i), nested.into()));
                        continue;
                    }
                }
                out.push(FieldMapping::Physical(FieldOrdinal(i)));
            } else {
                let value = self.schema.absent(target, masked)?;
                out.push(FieldMapping::Constant(value));
            }
        }
        Ok(out)
    }
}

impl FieldMapping {
    pub(super) fn identity(map: &[Self]) -> bool {
        map.iter()
            .enumerate()
            .all(|(i, m)| matches!(m, Self::Physical(f) if f.0==i))
    }

    pub(super) fn source(&self) -> Option<FieldOrdinal> {
        match self {
            Self::Physical(i) | Self::Nested(i, _) => Some(*i),
            Self::Constant(_) | Self::Incompatible(_) => None,
        }
    }

    pub(super) fn children(&self) -> Option<&Arc<[Self]>> {
        match self {
            Self::Nested(_, children) => Some(children),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};

    use super::*;

    fn ids(ids: &[i32]) -> Vec<FieldIds> {
        ids.iter()
            .map(|&id| FieldIds {
                id: Some(id),
                children: vec![],
            })
            .collect()
    }

    #[test]
    fn reused_names_never_override_field_identity() -> VortexResult<()> {
        let int = DType::Primitive(PType::I32, Nullability::Nullable);
        let schema = SchemaEvolution::from_fields(
            vec![
                TargetField::new("x", int.clone()).with_field_id(1),
                TargetField::new("y", int.clone()).with_field_id(2),
            ],
            Nullability::NonNullable,
        );
        let dtype = schema.table_dtype();
        assert_eq!(
            schema.resolve_fields(dtype, &[], Names::Exact)?,
            [
                FieldMapping::Constant(Scalar::null(int.clone())),
                FieldMapping::Constant(Scalar::null(int.clone()))
            ]
        );
        assert_eq!(
            schema.resolve_fields(dtype, &ids(&[2, 3]), Names::Exact)?,
            [
                FieldMapping::Constant(Scalar::null(int)),
                FieldMapping::Physical(FieldOrdinal(0))
            ]
        );
        assert!(
            schema
                .resolve_fields(dtype, &ids(&[2, 2]), Names::Exact)
                .is_err()
        );
        assert!(
            schema
                .resolve_fields(dtype, &ids(&[2]), Names::Exact)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn safe_promotion_rules() {
        let i32_nn = DType::Primitive(PType::I32, Nullability::NonNullable);
        let i64_n = DType::Primitive(PType::I64, Nullability::Nullable);
        let u32_nn = DType::Primitive(PType::U32, Nullability::NonNullable);
        let u64_nn = DType::Primitive(PType::U64, Nullability::NonNullable);
        let f32_nn = DType::Primitive(PType::F32, Nullability::NonNullable);
        let f64_n = DType::Primitive(PType::F64, Nullability::Nullable);

        assert!(SchemaEvolution::is_safe_promotion(&i32_nn, &i64_n));
        assert!(SchemaEvolution::is_safe_promotion(&u32_nn, &u64_nn));
        assert!(SchemaEvolution::is_safe_promotion(&f32_nn, &f64_n));
        assert!(!SchemaEvolution::is_safe_promotion(&i64_n, &i32_nn));

        let dec_narrow = DType::Decimal(DecimalDType::new(10, 2), Nullability::NonNullable);
        let dec_wide = DType::Decimal(DecimalDType::new(18, 2), Nullability::Nullable);
        assert!(SchemaEvolution::is_safe_promotion(&dec_narrow, &dec_wide));
        assert!(!SchemaEvolution::is_safe_promotion(&dec_wide, &dec_narrow));
    }

    #[test]
    fn resolve_mappings_field_id_first_and_defaults() -> VortexResult<()> {
        let phys_dtype = DType::Struct(
            StructFields::new(
                ["old_name", "keep"].into(),
                vec![
                    DType::Primitive(PType::I32, Nullability::NonNullable),
                    DType::Primitive(PType::F32, Nullability::NonNullable),
                ],
            ),
            Nullability::NonNullable,
        );
        let evol = SchemaEvolution::from_fields(
            vec![
                TargetField::new(
                    "renamed",
                    DType::Primitive(PType::I64, Nullability::Nullable),
                )
                .with_field_id(10),
                TargetField::new(
                    "added_default",
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                )
                .with_initial_default(Scalar::from(99_i64)),
                TargetField::new(
                    "added_null",
                    DType::Primitive(PType::I32, Nullability::Nullable),
                ),
            ],
            Nullability::NonNullable,
        );
        let mappings = evol.resolve_fields(&phys_dtype, &ids(&[10, 20]), Names::Exact)?;
        assert_eq!(mappings.len(), 3);
        assert_eq!(mappings[0], FieldMapping::Physical(FieldOrdinal(0)));
        assert_eq!(mappings[1], FieldMapping::Constant(Scalar::from(99_i64)));
        assert_eq!(
            mappings[2],
            FieldMapping::Constant(Scalar::null(DType::Primitive(
                PType::I32,
                Nullability::Nullable
            )))
        );
        Ok(())
    }
}
