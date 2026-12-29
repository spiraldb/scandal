//! Resolve the engine's file and table requests against local storage.
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::Arc;

use crate::files::Version;
use arrow_schema::Schema;
use scandal::files::{Files, Reader};
use scandal::format::{Options, Source, Table as Snapshot, cache_args};
use scandal::lookup::{Entry, Host as LookupHost, Parser, Value};
use scandal::plan::{
    Cell, Evidence, FieldOrdinal, FloatOrder, NullsOrder, Plan, SortDirection, Span,
};
use scandal::scan::LinkEstimate;
use std::time::UNIX_EPOCH;
use url::Url;
use vortex_array::memory::MemorySessionExt;
use vortex_array::{dtype::DType, expr::BoundExpression};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::Alignment;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::{Host, Input, Table};

pub(crate) enum Bound {
    Files(Arc<Input>, Arc<Plan>),
    Table(Arc<dyn Snapshot>, Alignment),
}

impl Bound {
    pub fn dtype(&self) -> &DType {
        match self {
            Self::Files(_, plan) => plan.dtype(),
            Self::Table(table, _) => table.dtype(),
        }
    }

    pub fn resolve(
        &self,
        host: &Host,
        filter: Option<&BoundExpression>,
    ) -> VortexResult<(Arc<Input>, Arc<Plan>)> {
        match self {
            Self::Files(input, plan) => Ok((Arc::clone(input), Arc::clone(plan))),
            Self::Table(table, alignment) => {
                let (plan, _) = table.plan(filter)?.run(host)?;
                let input = Arc::new(Input {
                    files: Files::from_plan(&plan, |path| local(&path))?,
                    alignment: *alignment,
                    allocator: host.session.allocator(),
                });
                Ok((input, plan))
            }
        }
    }
}

fn local(path: &str) -> VortexResult<PathBuf> {
    if path.contains("://") || path.starts_with("file:") {
        Url::parse(path)
            .ok()
            .and_then(|u| u.to_file_path().ok())
            .ok_or_else(|| vortex_err!("expected local path, got {path}"))
    } else {
        Ok(path.into())
    }
}

impl LookupHost for Host {
    type Metadata = ();

    fn list(&self, dir: &str) -> VortexResult<Vec<Entry>> {
        fs::read_dir(local(dir)?)?
            .map(|entry| {
                let entry = entry?;
                let path = entry
                    .path()
                    .into_os_string()
                    .into_string()
                    .map_err(|_| vortex_err!("non-UTF8 path"))?;
                let m = entry.metadata()?;
                let revision = Version::new(&m)?.revision();
                Ok(Entry {
                    path,
                    size: Some(m.len()),
                    modified_ms: m
                        .modified()?
                        .duration_since(UNIX_EPOCH)
                        .ok()
                        .and_then(|d| d.as_millis().try_into().ok()),
                    revision: (!revision.is_empty()).then_some(revision),
                })
            })
            .collect()
    }

    fn sizes(&self, paths: &[String]) -> VortexResult<Vec<Option<u64>>> {
        paths
            .iter()
            .map(|path| match fs::metadata(local(path)?) {
                Ok(m) => Ok(Some(m.len())),
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e.into()),
            })
            .collect()
    }

    fn whole(&self, path: String, parse: Parser) -> VortexResult<(Arc<Value>, ())> {
        let input = Input::new(
            vec![local(&path)?],
            Alignment::none(),
            self.session.allocator(),
        );
        let mut reader = Reader::default();
        input.read(
            &mut reader,
            Span {
                object: 0,
                offset: 0,
                len: 0,
            },
        )?;
        let len = input
            .files
            .version(0)
            .ok_or_else(|| vortex_err!("no metadata version"))?
            .0;
        let root = parse(len, LinkEstimate::LOCAL_DISK)?;
        Ok((input.load(self, root, reader)?, ()))
    }

    fn read(
        &self,
        paths: Vec<String>,
        root: Cell<Value>,
        immutable: bool,
    ) -> VortexResult<(Arc<Value>, ())> {
        let paths = paths
            .iter()
            .map(|s| local(s))
            .collect::<VortexResult<_>>()?;
        let input = Input::new(paths, Alignment::none(), self.session.allocator());
        if immutable {
            input.files.publish_immutable();
        }
        Ok((input.load(self, root, Reader::default())?, ()))
    }
}

impl Host {
    pub fn open(
        self: &Arc<Self>,
        name: &str,
        paths: Vec<String>,
        options: Options,
    ) -> VortexResult<Table> {
        let formats = &self.formats;
        let bound = match formats.source(name)?.bind(&options)? {
            Source::File(reader) => {
                vortex_ensure!(!paths.is_empty(), "expected a file path");
                let paths = paths
                    .iter()
                    .map(|path| {
                        reader.check(path)?.run(self.as_ref())?;
                        local(path)
                    })
                    .collect::<VortexResult<_>>()?;
                let input = Input::with_args(
                    paths,
                    reader.alignment(),
                    self.session.allocator(),
                    &cache_args(&options),
                );
                let session = self.session.clone();
                let plan = input.listing(self, move |span| reader.open(span, &session))?;
                Bound::Files(input, plan)
            }
            Source::Table(reader) => {
                vortex_ensure!(paths.len() == 1, "expected a single table path");
                let open = reader.open(
                    &paths[0],
                    &options,
                    formats,
                    &self.session,
                    LinkEstimate::LOCAL_DISK,
                )?;
                Bound::Table(open.run(self.as_ref())?.0, formats.max_alignment())
            }
        };
        let schema: Schema = self.session.arrow().to_arrow_schema(bound.dtype())?;
        Ok(Table {
            host: Arc::clone(self),
            bound,
            schema,
        })
    }
}

impl Table {
    /// Only a declaration on the entire pinned input can justify a Polars hint.
    /// A per-group order says nothing about the next group's first row.
    pub fn sorted(&self) -> Option<(String, bool, bool)> {
        let Bound::Files(_, plan) = &self.bound else {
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
