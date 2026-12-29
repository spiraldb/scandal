//! Resolve the engine's file and table requests against local storage.
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_schema::Schema;
use scandal_next::format::{Formats, Lookup, Options, Source, Table as Snapshot};
use scandal_next::lookup::Entry;
use scandal_next::plan::Plan;
use scandal_next::scan::LinkEstimate;
use url::Url;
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
                let plan = host.lookup(table.plan(filter)?)?;
                let mut paths = Vec::new();
                for (i, object) in plan.objects().iter() {
                    vortex_ensure!(*i as usize == paths.len(), "missing table object");
                    paths.push(local(
                        std::str::from_utf8(&object.name).map_err(|e| vortex_err!("{e}"))?,
                    )?);
                }
                let input = Input::new(paths, *alignment);
                for (i, object) in plan.objects().iter() {
                    input.pins()[*i as usize].get_or_init(|| Arc::new(object.clone()));
                }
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

impl Host {
    fn lookup<T>(&self, mut lookup: Lookup<T>) -> VortexResult<T> {
        loop {
            lookup = match lookup {
                Lookup::Ready(value) => return Ok(value),
                Lookup::List(dir, next) => {
                    let mut paths = Vec::new();
                    for item in fs::read_dir(local(&dir)?)? {
                        let path = item?
                            .path()
                            .into_os_string()
                            .into_string()
                            .map_err(|_| vortex_err!("non-UTF8 path"))?;
                        paths.push(Entry {
                            path,
                            ..Entry::default()
                        });
                    }
                    next(paths)?
                }
                Lookup::Sizes(paths, next) => {
                    let mut sizes = Vec::new();
                    for path in paths {
                        sizes.push(match fs::metadata(local(&path)?) {
                            Ok(m) => Some(m.len()),
                            Err(e) if e.kind() == ErrorKind::NotFound => None,
                            Err(e) => return Err(e.into()),
                        });
                    }
                    next(sizes)?
                }
                Lookup::Whole(path, parse, next) => {
                    let path = local(&path)?;
                    let root = parse(fs::metadata(&path)?.len())?;
                    next(Input::new(vec![path], Alignment::none()).load(self, root)?)?
                }
                Lookup::Read(paths, root, next) => {
                    let paths = paths
                        .iter()
                        .map(|s| local(s))
                        .collect::<VortexResult<_>>()?;
                    next(Input::new(paths, Alignment::none()).load(self, root)?)?
                }
            }
        }
    }

    pub fn open(
        self: &Arc<Self>,
        formats: &Formats,
        source: Source,
        paths: Vec<String>,
        options: Options,
    ) -> VortexResult<Table> {
        let bound = match source {
            Source::File(reader) => {
                vortex_ensure!(options.is_empty(), "unexpected file option");
                let paths = paths
                    .iter()
                    .map(|s| local(s))
                    .collect::<VortexResult<_>>()?;
                let input = Input::new(paths, reader.alignment());
                let session = self.session.clone();
                let plan = input.listing(self, move |span| reader.open(span, &session))?;
                Bound::Files(input, plan)
            }
            Source::Table(reader) if reader.file_extension().is_some() => {
                vortex_ensure!(paths.len() == 1, "expected a single database path");
                // A database can expose several tables through one file revision.
                let args: Vec<_> = options
                    .iter()
                    .flat_map(|(key, value)| [key.clone(), value.clone()])
                    .collect();
                let input =
                    Input::with_args(vec![local(&paths[0])?], formats.max_alignment(), &args);
                let root =
                    self.lookup(reader.open_file(&paths[0], 0, &options, &self.session)?)?;
                let plan = input.listing(self, move |_| root.clone())?;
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
                Bound::Table(self.lookup(open)?, formats.max_alignment())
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
