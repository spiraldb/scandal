// SPDX-License-Identifier: Apache-2.0
//! Named table metadata flows through the same DuckDB handles and Load as file footers.

use std::sync::Arc;

use scandal_next::files::Reader;
use scandal_next::format::{Lookup, Options, Source};
use scandal_next::plan::Plan;
use vortex::error::{VortexResult, vortex_ensure, vortex_err};

use super::{File, Files};
use crate::native_io::ClientContextPtr;

pub(super) fn options(format: &Source, args: &[String]) -> VortexResult<Options> {
    let mut options = Options::new();
    if let Source::Table(table) = format {
        let mut named = args;
        for spec in table.options().iter().filter(|spec| spec.required) {
            let (value, rest) = named
                .split_first()
                .ok_or_else(|| vortex_err!("missing {} option {}", table.name(), spec.name))?;
            options.insert(spec.name.to_owned(), value.clone());
            named = rest;
        }
        let mut pairs = named.chunks_exact(2);
        for pair in pairs.by_ref() {
            let key = &pair[0];
            vortex_ensure!(
                table.options().iter().any(|s| s.name == key)
                    && options.insert(key.clone(), pair[1].clone()).is_none(),
                "invalid or duplicate {} option {key}",
                table.name()
            );
        }
        vortex_ensure!(
            pairs.remainder().is_empty(),
            "missing {} option value",
            table.name()
        );
    }
    Ok(options)
}

impl Files {
    fn related(&self, paths: Vec<String>) -> Arc<Self> {
        Arc::new(Self {
            connection: self.connection,
            list: scandal_next::files::Files::new(paths, |path| path.as_bytes().to_vec()),
            footers: vec![],
            format: self.format.clone(),
            formats: self.formats.clone(),
            session: self.session.clone(),
            options: Options::new(),
            store: self.store.clone(),
            remote: self.remote,
        })
    }

    pub(super) fn for_plan(self: &Arc<Self>, plan: &Plan) -> VortexResult<Arc<Self>> {
        // An empty table keeps its metadata as the position revision.
        if plan.objects().is_empty()
            && matches!(&self.format, Source::Table(table) if table.positions())
        {
            return Ok(Arc::clone(self));
        }
        let paths = plan
            .objects()
            .iter()
            .enumerate()
            .map(|(index, (number, object))| {
                vortex_ensure!(
                    index == *number as usize,
                    "non-contiguous table object {number}"
                );
                String::from_utf8(object.name.clone())
                    .map_err(|e| vortex_err!("invalid table object path: {e}"))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let files = self.related(paths);
        for (slot, (_, object)) in files.list.pinned.iter().zip(plan.objects().iter()) {
            slot.get_or_init(|| Arc::new(object.clone()));
        }
        Ok(files)
    }

    pub(super) fn lookup<T>(
        &self,
        context: &ClientContextPtr,
        mut request: Lookup<T>,
    ) -> VortexResult<(T, Option<Arc<Self>>)> {
        let mut metadata = None;
        loop {
            request = match request {
                Lookup::Ready(value) => return Ok((value, metadata)),
                Lookup::List(path, next) => next(context.list(&path)?)?,
                Lookup::Sizes(paths, next) => {
                    let sizes = paths
                        .iter()
                        .map(|path| context.path_size(path))
                        .collect::<VortexResult<_>>()?;
                    next(sizes)?
                }
                Lookup::Whole(path, parse, next) => {
                    let file = File::new(self.related(vec![path]), context.0);
                    let mut reader = Reader::default();
                    let cell = parse(file.size(&mut reader)?)?;
                    let value = file.load(&cell, reader)?;
                    metadata = Some(file.files);
                    next(value)?
                }
                Lookup::Read(paths, cell, next) => {
                    let file = File::new(self.related(paths), context.0);
                    let value = file.load(&cell, Reader::default())?;
                    metadata = Some(file.files);
                    next(value)?
                }
            };
        }
    }
}
