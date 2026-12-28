//! Bind file constants twice from the same values: as directory zones before
//! opening a file, and as fields of each row group when it is visited.
use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal::plan::{FieldMapping, SchemaEvolution};
use vortex_array::ExecutionCtx;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use super::{Cell, Children, ColumnPlan, Directory, Evidence, Plan, Shape, Step};
use crate::condition::{Zone, ZoneTable};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Names {
    Exact,
    AsciiInsensitive,
}

impl Names {
    fn key(self, name: &str) -> String {
        match self {
            Self::Exact => name.into(),
            Self::AsciiInsensitive => name.to_ascii_lowercase(),
        }
    }

    fn schema(self, ty: &DType) -> VortexResult<DType> {
        if self == Self::Exact {
            return Ok(ty.clone());
        }
        let fields = ty.as_struct_fields();
        let keys = fields
            .names()
            .iter()
            .map(|n| self.key(n.as_ref()))
            .collect();
        Ok(DType::Struct(
            StructFields::try_new(keys, fields.fields().collect())?,
            Nullability::NonNullable,
        ))
    }
}

impl Directory {
    /// A lazy listing binds both endpoints in the same planning round.
    pub fn sample(files: usize) -> impl ExactSizeIterator<Item = usize> {
        [0, files.saturating_sub(1)].into_iter().take(files)
    }

    /// Physical records and (when certified) live rows in file order.
    /// Directory addresses remain stable even for files with no survivors.
    pub fn records(counts: impl Iterator<Item = (u64, Option<u64>)>) -> VortexResult<Evidence> {
        let mut ends = Vec::with_capacity(counts.size_hint().0);
        let mut total = 0;
        let mut live = Some(0);
        for (rows, survivors) in counts {
            vortex_ensure!(
                ends.len() < Self::MAX_FILES
                    && rows <= Self::STRIDE
                    && survivors.is_none_or(|n| n <= rows),
                "invalid directory record counts"
            );
            total += rows;
            ends.push(total);
            live = live.zip(survivors).map(|(sum, n)| sum + n);
        }
        Ok(Evidence::FileRows {
            ends: ends.into(),
            live,
        })
    }

    fn union_schema(files: &[Arc<Plan>], rule: Names) -> VortexResult<DType> {
        let mut names = Vec::new();
        let mut types: Vec<DType> = Vec::new();
        let mut indices = FxHashMap::default();
        for file in files {
            let fields = file.dtype().as_struct_fields();
            for (name, ty) in fields.names().iter().zip(fields.fields()) {
                let key = rule.key(name.as_ref());
                let next = names.len();
                let i = *indices.entry(key).or_insert(next);
                let ty = ty.as_nullable();
                if i == next {
                    names.push(name.clone());
                    types.push(ty);
                } else if SchemaEvolution::is_safe_promotion(&types[i], &ty) {
                    types[i] = ty;
                } else {
                    vortex_ensure!(
                        SchemaEvolution::is_safe_promotion(&ty, &types[i]),
                        "incompatible types for {name}"
                    );
                }
            }
        }
        let dtype = DType::Struct(
            StructFields::try_new(names.into(), types)?,
            Nullability::NonNullable,
        );
        Ok(dtype)
    }

    /// A sorted listing discovers its schema from the two ends. A middle
    /// file cannot silently introduce columns outside that schema.
    pub fn listing(
        sample: Vec<Arc<Plan>>,
        files: usize,
        footer: impl Fn(usize) -> Option<Cell<Arc<Plan>>> + Send + Sync + 'static,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Arc<Plan>> {
        vortex_ensure!(
            sample.len() == Self::sample(files).len() && files > 0,
            "expected listing endpoints"
        );
        if sample.len() == files {
            return Self::union(sample, vec![], ctx, Names::Exact);
        }
        let dtype = Self::union_schema(&sample, Names::Exact)?;
        let names = dtype.as_struct_fields().clone();
        let checked = move |i| {
            let cell = footer(i)?;
            let names = names.clone();
            Some(Cell::read(cell, move |file| {
                for name in file.dtype().as_struct_fields().names().iter() {
                    vortex_ensure!(
                        names.find(name).is_some(),
                        "file {i} contains {name} outside the listing schema"
                    );
                }
                Ok(Step::Ready(Arc::clone(file.as_ref()), 0))
            }))
        };
        Self::bind(sample, files, checked, dtype, vec![], ctx, Names::Exact)
    }

    /// Union needs all schemas at bind. Keep those plans as ready children.
    pub fn union(
        files: Vec<Arc<Plan>>,
        columns: Vec<(String, Vec<Scalar>)>,
        ctx: &mut ExecutionCtx,
        rule: Names,
    ) -> VortexResult<Arc<Plan>> {
        vortex_ensure!(!files.is_empty(), "union requires files");
        let dtype = Self::union_schema(&files, rule)?;
        let records = if files.len() > 1 && files.iter().all(|file| file.is_dense()) {
            Some(Self::records(
                files.iter().map(|file| (file.rows(), Some(file.rows()))),
            )?)
        } else {
            None
        };
        let mut plan = Self::bind(
            Self::sample(files.len())
                .map(|i| Arc::clone(&files[i]))
                .collect(),
            files.len(),
            move |i| Some(Cell::ready(Arc::clone(&files[i]))),
            dtype,
            columns,
            ctx,
            rule,
        )?;
        if let Some(records) = records {
            Arc::get_mut(&mut plan)
                .expect("fresh directory")
                .evidence
                .push(records);
        }
        Ok(plan)
    }

    /// Each column has one value per file in listing order.
    pub fn with_columns(
        sample: Vec<Arc<Plan>>,
        files: usize,
        footer: impl Fn(usize) -> Option<Cell<Arc<Plan>>> + Send + Sync + 'static,
        columns: Vec<(String, Vec<Scalar>)>,
        ctx: &mut ExecutionCtx,
        rule: Names,
    ) -> VortexResult<Arc<Plan>> {
        vortex_ensure!(
            sample.len() == Self::sample(files).len() && files > 0,
            "expected the listing endpoints"
        );
        let first = Arc::clone(&sample[0]);
        if files == 1 && columns.is_empty() {
            return Ok(first);
        }
        let mut dtype = first.dtype().clone();
        if files > 1 {
            // A later file can omit even a required field of the first file.
            let fields = dtype.as_struct_fields();
            let types = fields.fields().map(|ty| ty.as_nullable()).collect();
            dtype = DType::Struct(
                StructFields::new(fields.names().clone(), types),
                Nullability::NonNullable,
            );
        }
        Self::bind(sample, files, footer, dtype, columns, ctx, rule)
    }

    fn bind(
        sample: Vec<Arc<Plan>>,
        files: usize,
        footer: impl Fn(usize) -> Option<Cell<Arc<Plan>>> + Send + Sync + 'static,
        physical: DType,
        columns: Vec<(String, Vec<Scalar>)>,
        ctx: &mut ExecutionCtx,
        rule: Names,
    ) -> VortexResult<Arc<Plan>> {
        vortex_ensure!(
            (1..=Self::MAX_FILES).contains(&files),
            "invalid file count {files}"
        );
        let fields = physical.as_struct_fields();
        let mut names = fields.names().iter().cloned().collect::<Vec<_>>();
        let mut types = fields.fields().collect::<Vec<_>>();
        if rule == Names::Exact {
            // DataFusion appends partition columns after removing their stored namesakes.
            let mut keep = (0..names.len())
                .filter(|&i| !columns.iter().any(|(k, _)| k == names[i].as_ref()))
                .collect::<Vec<_>>();
            types = keep.iter().map(|&i| types[i].clone()).collect();
            names = keep.drain(..).map(|i| names[i].clone()).collect();
        }
        let mut evidence = vec![None; names.len()];
        let ends = Self::row_ends(files);
        let mut values = Vec::new();
        for (name, column) in columns {
            vortex_ensure!(column.len() == files, "expected {files} values for {name}");
            let ty = column[0].dtype().clone();
            vortex_ensure!(
                column.iter().all(|s| s.dtype() == &ty),
                "inconsistent type for {name}"
            );
            let index = names
                .iter()
                .position(|n| rule.key(n.as_ref()) == rule.key(&name))
                .unwrap_or(names.len());
            if index == names.len() {
                names.push(name.into());
                types.push(ty.clone());
                evidence.push(None);
            } else {
                vortex_ensure!(evidence[index].is_none(), "duplicate column {name}");
                types[index] = ty.clone();
            }
            let zones = column
                .iter()
                .map(|v| Zone::from_constant(v, Self::STRIDE))
                .collect::<Vec<_>>();
            evidence[index] = Some(Cell::ready(ZoneTable::from_zones(
                ty,
                Arc::clone(&ends),
                &zones,
                ctx,
            )?));
            values.push((index, column));
        }
        let dtype = DType::Struct(
            StructFields::try_new(names.into(), types)?,
            Nullability::NonNullable,
        );
        let fields = dtype.as_struct_fields();
        let stored = (0..fields.nfields())
            .filter(|&j| evidence[j].is_none())
            .collect::<Vec<_>>();
        let target = StructFields::try_new(
            stored.iter().map(|&j| fields.names()[j].clone()).collect(),
            stored
                .iter()
                .map(|&j| fields.field_by_index(j).expect("stored field"))
                .collect(),
        )?;
        let table =
            SchemaEvolution::new(rule.schema(&DType::Struct(target, Nullability::NonNullable))?)?;
        values.sort_by_key(|(j, _)| *j);
        let bind = move |i: usize, file: &Arc<Plan>| {
            if file.dtype() == &dtype && values.is_empty() {
                return Ok(Arc::clone(file));
            }
            let mut map = table.resolve_mappings(&rule.schema(file.dtype())?, None)?;
            for (j, v) in &values {
                map.insert(*j, FieldMapping::Constant(v[i].clone()));
            }
            project(file, &dtype, &Arc::new(map))
        };
        let first = bind(0, &sample[0])?;
        let last = sample
            .get(1)
            .map(|file| bind(files - 1, file).map(Cell::ready))
            .transpose()?;
        let bind = Arc::new(bind);
        let root = Self::discover(first, files, move |i| {
            if i == files - 1 {
                return last.clone();
            }
            let cell = footer(i)?;
            let bind = Arc::clone(&bind);
            Some(Cell::read(cell, move |file| {
                Ok(Step::Ready(bind(i, &file)?, 0))
            }))
        })?;
        if files == 1 || evidence.iter().all(Option::is_none) {
            return Ok(root);
        }
        let mut root = Arc::into_inner(root).expect("fresh directory");
        root.evidence.push(Evidence::Zones(Arc::new(move |path| {
            let [field] = path else { return None };
            evidence.get(field.0)?.clone()
        })));
        Ok(Arc::new(root))
    }
}

fn project(
    file: &Arc<Plan>,
    dtype: &DType,
    mapping: &Arc<Vec<FieldMapping>>,
) -> VortexResult<Arc<Plan>> {
    let source = Arc::clone(file);
    let map = Arc::clone(mapping);
    let rows = file.rows();
    let fields = dtype.as_struct_fields().clone();
    let mut plan = match file.shape() {
        Shape::Concat { row_ends, .. } => {
            let schema = dtype.clone();
            Plan::lazy(dtype.clone(), Arc::clone(row_ends), move |i| {
                project(&source.get(i)?, &schema, &map)
            })?
        }
        Shape::Struct { .. } => Plan::group(
            rows,
            dtype.clone(),
            Children::new(move |i| match &map[i] {
                FieldMapping::Physical(field) => {
                    let child = source.field(field.0)?;
                    let target = fields.field_by_index(i).expect("mapped field");
                    if child.dtype() == &target {
                        Ok(child)
                    } else if child.dtype().as_nullable() == target {
                        // Widening a required column introduces no nulls in
                        // this file. Its page bounds and membership still apply.
                        let evidence = child.evidence.clone();
                        let mut widened = ColumnPlan::nullable(
                            child,
                            Arc::new(ColumnPlan::constant(rows, Scalar::from(true))),
                        )?;
                        widened.evidence = evidence;
                        Ok(Arc::new(widened))
                    } else {
                        Ok(Arc::new(ColumnPlan::array(
                            rows,
                            target.clone(),
                            child.array_value()?,
                            move |array| array.as_ref().clone().cast(target.clone()),
                        )))
                    }
                }
                FieldMapping::Constant(s) => Ok(Arc::new(ColumnPlan::constant(rows, s.clone()))),
                _ => vortex_bail!("unsupported directory field"),
            }),
        )?,
        Shape::Unopened(cell) => {
            let target = dtype.clone();
            Plan::unopened(
                rows,
                dtype.clone(),
                Cell::read(cell.clone(), move |file| {
                    Ok(Step::Ready(project(&file, &target, &map)?, 0))
                }),
            )
        }
        _ => vortex_bail!("expected a file or row group"),
    };
    plan.dense = file.dense;
    // Remapping fields changes neither the object namespace nor the held inputs.
    plan.objects = Arc::clone(&file.objects);
    plan.held.clone_from(&file.held);
    // Reuse ordinal evidence only while the physical schema is an unchanged prefix.
    if file
        .dtype()
        .as_struct_fields()
        .fields()
        .enumerate()
        .all(|(i, ty)| {
            matches!(mapping.get(i), Some(FieldMapping::Physical(field)) if field.0 == i)
                && dtype
                    .as_struct_fields()
                    .field_by_index(i)
                    .is_some_and(|t| t.eq_ignore_nullability(&ty))
        })
    {
        plan.evidence.clone_from(&file.evidence);
    }
    Ok(Arc::new(plan))
}
