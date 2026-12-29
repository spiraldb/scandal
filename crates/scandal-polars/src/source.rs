//! Bind a file listing or defer a snapshot plan until its filter is known.
use arrow_array::RecordBatch;
use futures::future::try_join_all;
use object_store::ObjectMeta;
use scandal::format::{Options, Source, Table as Snapshot};
use scandal::plan::{
    Cell, Directory, Evidence, FieldOrdinal, FloatOrder, Names, NullsOrder, Plan, SortDirection,
    Step,
};
use scandal::scan::{Config, LinkEstimate};
use scandal::values::Store;
use scandal_store::{Files, lookup::Resolver};
use std::sync::Arc;
use vortex_array::memory::MemorySessionExt;
use vortex_array::{ExecutionCtx, dtype::DType, expr::BoundExpression};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexError, VortexResult, vortex_ensure};

use crate::{Host, Storage, Table};

#[derive(Debug, thiserror::Error)]
pub enum SchemaIssue {
    #[error("did not find column {0}")]
    Missing(String),
    #[error("extra column {0}")]
    Extra(String),
    #[error("data type mismatch for column {0}")]
    Type(String),
}

// A missing column is an error only when requested. Bind the check to
// the projection while sharing the same revision-pinned lazy footer cells.
type Projected = Box<dyn Fn(Vec<String>) -> VortexResult<Arc<Plan>> + Send + Sync>;

pub(crate) enum Bound {
    Files(Arc<Files>, Arc<Plan>, Option<Projected>),
    Table(Arc<dyn Snapshot>, Box<SnapshotInput>),
}

pub(crate) struct SnapshotInput {
    storage: Arc<Storage>,
    metadata: Option<Arc<Files>>,
    listed: Option<(String, ObjectMeta)>,
    store: Arc<Store>,
}

impl Bound {
    pub fn dtype(&self) -> &DType {
        match self {
            Self::Files(_, plan, _) => plan.dtype(),
            Self::Table(table, _) => table.dtype(),
        }
    }

    pub fn resolve(
        &self,
        host: &Host,
        filter: Option<&BoundExpression>,
        columns: Option<Vec<String>>,
        checks: &mut Vec<crate::LocalCheck>,
    ) -> VortexResult<(Arc<Files>, Arc<Plan>)> {
        match self {
            Self::Files(input, plan, project) => {
                let plan = match (project, columns) {
                    (Some(build), Some(columns)) => build(columns)?,
                    _ => Arc::clone(plan),
                };
                Ok((Arc::clone(input), plan))
            }
            Self::Table(table, input) => {
                let resolver = host.resolver(&input.storage, &input.store);
                resolver.resume(&input.listed);
                let (plan, metadata) = host
                    .pools
                    .for_input(input.storage.remote())
                    .block_on(table.plan(filter)?.run_async(&resolver))?;
                let files =
                    resolver.snapshot(&plan, metadata.as_ref().or(input.metadata.as_ref()))?;
                checks.extend(resolver.take_local());
                Ok((files, plan))
            }
        }
    }
}

impl Host {
    fn resolver<'a>(&'a self, storage: &'a Storage, store: &Arc<Store>) -> Resolver<'a> {
        Resolver::new(
            move |path| storage.location(path),
            &self.formats,
            &self.session,
            store,
            Arc::clone(&self.bank),
        )
    }

    pub fn expand(
        &self,
        paths: Vec<String>,
        options: crate::Settings,
        get: Option<crate::Credentials>,
        glob: bool,
    ) -> VortexResult<(Storage, Vec<String>)> {
        self.pools
            .remote
            .block_on(Storage::expand(paths, options, get, glob))
    }

    pub fn open(
        self: &Arc<Self>,
        name: &str,
        paths: Vec<String>,
        options: Options,
        storage: Arc<Storage>,
        constants: Option<RecordBatch>,
    ) -> VortexResult<Option<Table>> {
        // Credentials and custom endpoints define an independent cache namespace.
        let store = if storage.remote() {
            Store::with_workers(Config::DEFAULT_MEMORY, self.workers)
        } else {
            Arc::clone(&self.store)
        };
        let resolver = self.resolver(&storage, &store);
        let formats = &self.formats;
        let pool = self.pools.for_input(storage.remote());
        let bound = match formats.source(name)?.bind(&options)? {
            Source::File(reader) => {
                let places = paths
                    .iter()
                    .map(|p| storage.location(p))
                    .collect::<VortexResult<_>>()?;
                for path in &paths {
                    pool.block_on(reader.check(path)?.run_async(&resolver))?;
                }
                let files = Files::new(
                    places,
                    Arc::clone(&store),
                    Some((reader, options)),
                    formats.clone(),
                    self.session.allocator(),
                )?;
                files.pin_listing(paths.iter().map(|p| storage.meta(p)))?;
                let load = |i| files.load(i, &self.session, Arc::clone(&self.bank));
                let sample =
                    pool.block_on(try_join_all(Directory::sample(files.len()).map(load)))?;
                let session = self.session.clone();
                let directory = Arc::clone(&files);
                let mut ctx = ExecutionCtx::new(session.clone());
                let mut columns = vec![];
                if let Some(batch) = constants {
                    for (field, values) in batch.schema().fields().iter().zip(batch.columns()) {
                        let array = session.arrow().from_arrow_array(Arc::clone(values), true)?;
                        let scalars = (0..batch.num_rows())
                            .map(|i| array.execute_scalar(i, &mut ctx))
                            .collect::<VortexResult<_>>()?;
                        columns.push((field.name().clone(), scalars));
                    }
                }
                // The directory can fill absent fields. Polars defaults to strict
                // alignment, so let it check differing endpoints per projection.
                let expected = sample[0].dtype().clone();
                let strict = name == "parquet";
                if strict && sample.iter().any(|plan| plan.dtype() != &expected) {
                    return Ok(None);
                }
                let check = strict && files.len() > sample.len();
                let all_columns = expected
                    .as_struct_fields()
                    .names()
                    .iter()
                    .map(ToString::to_string)
                    .collect();
                let build = move |required: Vec<String>| {
                    let files = Arc::clone(&directory);
                    let session = session.clone();
                    let expected = expected.clone();
                    let mut ctx = ExecutionCtx::new(session.clone());
                    let validate = Arc::new(move |actual: &DType| -> VortexResult<()> {
                        if actual != &expected {
                            let fields = actual.as_struct_fields();
                            let target = expected.as_struct_fields();
                            for name in fields.names().iter() {
                                if target.find(name).is_none() {
                                    return Err(VortexError::external(SchemaIssue::Extra(
                                        name.to_string(),
                                    )));
                                }
                            }
                            for name in &required {
                                if let Some(ty) = target.field(name) {
                                    let actual = fields.field(name).ok_or_else(|| {
                                        VortexError::external(SchemaIssue::Missing(name.clone()))
                                    })?;
                                    if !actual.eq_ignore_nullability(&ty) {
                                        return Err(VortexError::external(SchemaIssue::Type(
                                            name.clone(),
                                        )));
                                    }
                                }
                            }
                        }
                        Ok(())
                    });
                    Directory::with_columns(
                        sample.clone(),
                        files.len(),
                        move |i| {
                            let cell = files.footer(i, &session)?;
                            if !check {
                                return Some(cell);
                            }
                            let validate = Arc::clone(&validate);
                            Some(Cell::read(cell, move |plan| {
                                validate(plan.dtype())?;
                                Ok(Step::Ready(Arc::clone(&*plan), 0))
                            }))
                        },
                        columns.clone(),
                        &mut ctx,
                        Names::Exact,
                    )
                };
                let plan = build(all_columns)?;
                Bound::Files(files, plan, check.then(|| Box::new(build) as Projected))
            }
            Source::Table(reader) => {
                vortex_ensure!(paths.len() == 1, "expected a single table path");
                let link = if storage.remote() {
                    LinkEstimate::OBJECT_STORE
                } else {
                    LinkEstimate::LOCAL_DISK
                };
                let open = reader.open(&paths[0], &options, formats, &self.session, link)?;
                let (table, metadata) = pool.block_on(open.run_async(&resolver))?;
                let listed = resolver.pending(&table.plan(None)?);
                Bound::Table(
                    table,
                    Box::new(SnapshotInput {
                        storage: Arc::clone(&storage),
                        metadata,
                        listed,
                        store,
                    }),
                )
            }
        };
        let schema = self.session.arrow().to_arrow_schema(bound.dtype())?;
        Ok(Some(Table {
            host: Arc::clone(self),
            bound,
            checks: resolver.take_local(),
            schema,
        }))
    }
}

impl Table {
    pub fn cardinality(&self) -> Option<(u64, bool)> {
        let rows = match &self.bound {
            Bound::Files(_, plan, _) => plan.cardinality(&self.host.session),
            Bound::Table(table, _) => table.count(),
        }?;
        Some((rows.rows(), rows.exact_rows().is_some()))
    }

    pub fn ranges(&self, columns: &[String]) -> Vec<(String, i128, i128)> {
        let Bound::Files(_, plan, _) = &self.bound else {
            return vec![];
        };
        let mut ctx = ExecutionCtx::new(self.host.session.clone());
        columns.iter().filter_map(|name| {
            let field = FieldOrdinal(self.schema.index_of(name).ok()?);
            let (lo, hi) = plan.column_facts(field, &mut ctx).estimated_range()?;
            Some((name.clone(), lo, hi))
        }).collect()
    }

    /// Only a declaration on the entire pinned input can justify a Polars hint.
    /// A per-group order says nothing about the next group's first row.
    pub fn sorted(&self) -> Option<(String, bool, bool)> {
        let Bound::Files(_, plan, _) = &self.bound else {
            return None;
        };
        for offer in plan.evidence() {
            for (i, field) in self.schema.fields.iter().enumerate() {
                let key = match offer {
                    Evidence::Sorted(key) if key.field.0 == i => *key,
                    Evidence::FieldOrder(get) => match get(FieldOrdinal(i)) {
                        Some(key) => key,
                        None => continue,
                    },
                    Evidence::Sorted(_) => continue,
                    _ => break,
                };
                let ty = field.data_type();
                if ty.is_nested() || ty.is_floating() && key.comparator != FloatOrder::Canonical {
                    continue;
                }
                if key.nulls.is_none() && field.is_nullable() {
                    let proven = plan
                        .resident_zones(key.field, &self.host.session)
                        .is_some_and(|z| {
                            z.null_counts()
                                .is_some_and(|ns| ns.iter().all(|n| *n == Some(0)))
                        });
                    if !proven {
                        continue;
                    }
                }
                return Some((
                    field.name().clone(),
                    key.direction == SortDirection::Descending,
                    key.nulls == Some(NullsOrder::Last),
                ));
            }
        }
        None
    }
}
