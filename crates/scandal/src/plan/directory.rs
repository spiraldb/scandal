//! Bind file constants twice from the same values: as directory zones before
//! opening a file, and as fields of each row group when it is visited.
use std::borrow::Cow;
use std::sync::Arc;

use crate::plan::SchemaEvolution;
use rustc_hash::FxHashMap;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, MapDType, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use super::{Cell, Directory, Evidence, Plan, Step};
use crate::condition::{Zone, ZoneTable};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Names {
    Exact,
    AsciiInsensitive,
}

impl Names {
    pub(super) fn key(self, name: &str) -> Cow<'_, str> {
        match self {
            Self::Exact => name.into(),
            Self::AsciiInsensitive => name.to_ascii_lowercase().into(),
        }
    }

    // Struct children can be absent in another file. Repeated roles are
    // always present, and map keys must remain required.
    fn merge(self, types: &[DType], sampled: bool) -> VortexResult<DType> {
        let first = &types[0];
        let nulls = types.iter().any(DType::is_nullable).into();
        let mut items = Vec::new();
        Ok(match first {
            DType::Struct(..) => {
                let mut names = Vec::new();
                let mut fields: Vec<Vec<DType>> = Vec::new();
                let mut indices = FxHashMap::default();
                for (file, ty) in types.iter().enumerate() {
                    let DType::Struct(schema, _) = ty else {
                        vortex_bail!("expected struct, found {ty}")
                    };
                    for (name, ty) in schema.names().iter().zip(schema.fields()) {
                        let (index, last) = indices
                            .entry(self.key(name.as_ref()))
                            .or_insert((names.len(), None));
                        vortex_ensure!(last.replace(file) != Some(file), "ambiguous field {name}");
                        let i = *index;
                        if i == names.len() {
                            names.push(name.clone());
                            fields.push(Vec::new());
                        }
                        fields[i].push(ty);
                    }
                }
                let children = fields
                    .iter()
                    .map(|ts| {
                        let ty = self.merge(ts, sampled)?;
                        Ok(if sampled || ts.len() < types.len() {
                            ty.as_nullable()
                        } else {
                            ty
                        })
                    })
                    .collect::<VortexResult<_>>()?;
                DType::Struct(StructFields::try_new(names.into(), children)?, nulls)
            }
            DType::List(..) | DType::FixedSizeList(..) => {
                for ty in types {
                    items.push(match (first, ty) {
                        (DType::List(..), DType::List(t, _)) => t.as_ref().clone(),
                        (DType::FixedSizeList(_, a, _), DType::FixedSizeList(t, b, _))
                            if a == b =>
                        {
                            t.as_ref().clone()
                        }
                        _ => vortex_bail!("incompatible types {first} and {ty}"),
                    });
                }
                let item = Arc::new(self.merge(&items, sampled)?);
                match first {
                    DType::FixedSizeList(_, n, _) => DType::FixedSizeList(item, *n, nulls),
                    _ => DType::List(item, nulls),
                }
            }
            DType::Map(..) => {
                let mut keys = Vec::new();
                let mut sorted = true;
                for ty in types {
                    let DType::Map(map, _) = ty else {
                        vortex_bail!("expected map, found {ty}")
                    };
                    keys.push(map.key_dtype());
                    items.push(map.value_dtype());
                    sorted &= map.keys_sorted();
                }
                let key = self.merge(&keys, sampled)?;
                sorted &= keys.iter().all(|k| k == &key);
                DType::Map(
                    MapDType::try_new(key, self.merge(&items, sampled)?, sorted)?,
                    nulls,
                )
            }
            _ => {
                let mut result = first.with_nullability(nulls);
                for ty in &types[1..] {
                    let ty = ty.with_nullability(nulls);
                    if SchemaEvolution::is_safe_promotion(&result, &ty) {
                        result = ty;
                    } else {
                        vortex_ensure!(
                            SchemaEvolution::is_safe_promotion(&ty, &result),
                            "incompatible types {ty} and {result}"
                        );
                    }
                }
                result
            }
        })
    }
}

impl Directory {
    /// A lazy listing binds both endpoints in the same planning round.
    pub fn sample(files: usize) -> impl ExactSizeIterator<Item = usize> {
        [0, files.saturating_sub(1)].into_iter().take(files)
    }

    /// Union needs all schemas at bind. Keep those plans as ready children.
    pub fn union(
        files: Vec<Arc<Plan>>,
        columns: Vec<(String, Vec<Scalar>)>,
        ctx: &mut ExecutionCtx,
        rule: Names,
    ) -> VortexResult<Arc<Plan>> {
        vortex_ensure!(!files.is_empty(), "union requires files");
        let schemas = files
            .iter()
            .map(|file| file.dtype().clone())
            .collect::<Vec<_>>();
        let dtype = rule.merge(&schemas, false)?;
        let counts = files.iter().map(|p| p.count(ctx.session())).collect();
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
        if plan.rows() > Directory::STRIDE {
            plan = Arc::new(
                Arc::into_inner(plan)
                    .expect("fresh directory")
                    .with_counts(counts)?,
            );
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
            dtype = rule.merge(&[dtype], true)?;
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
        let table = SchemaEvolution::new(dtype)?;
        values.sort_by_key(|(j, _)| *j);

        let bind = move |i: usize, file: &Arc<Plan>| {
            if file.dtype() == table.table_dtype() && values.is_empty() {
                return Ok(Arc::clone(file));
            }
            let constants = values
                .iter()
                .map(|(j, v)| (*j, v[i].clone()))
                .collect::<Vec<_>>();
            table.bind_file(file, rule, &constants)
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
