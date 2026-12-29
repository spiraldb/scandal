//! Select a committed manifest and ask only for lengths it does not record.
use std::sync::Arc;

use hashbrown::HashMap;
use lance_table::format::Manifest;
use lance_table::io::commit::ManifestNamingScheme;
use lance_table::io::deletion::relative_deletion_file_path;
use scandal_next::format::{
    Argument, Cardinality, Formats, Lookup, OptionSpec, Options, Table as Bound, TableFormat,
};
use scandal_next::plan::{Cell, Plan, Span, Step};
use scandal_next::scan::LinkEstimate;
use vortex_array::{dtype::DType, expr::BoundExpression};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::{Table, valid_data_path};

fn select(
    paths: impl Iterator<Item = String>,
    version: Option<u64>,
) -> VortexResult<(u64, String)> {
    paths
        .filter_map(|path| {
            let name = path.rsplit('/').next()?;
            if !name
                .strip_suffix(".manifest")?
                .bytes()
                .all(|b| b.is_ascii_digit())
            {
                return None;
            }
            let scheme = ManifestNamingScheme::detect_scheme(name)?;
            Some((scheme.parse_version(name)?, path))
        })
        .filter(|(v, _)| version.is_none_or(|id| id == *v))
        .max()
        .ok_or_else(|| vortex_err!("no committed Lance manifest"))
}

fn manifest(size: u64, version: u64) -> VortexResult<Cell<Manifest>> {
    let span = Span {
        object: 0,
        offset: 0,
        len: size.try_into()?,
    };
    Ok(Cell::read(span, move |bytes| {
        Ok(Step::Ready(Table::manifest(bytes, version)?, bytes.len()))
    }))
}

#[derive(Debug)]
pub struct Lance;

impl TableFormat for Lance {
    fn name(&self) -> &str {
        "lance"
    }

    fn options(&self) -> &[OptionSpec] {
        &[OptionSpec {
            name: "version",
            kind: Argument::Unsigned,
            required: false,
        }]
    }

    fn replayable(&self) -> bool {
        true
    }

    fn positions(&self) -> bool {
        false
    }

    fn open(
        &self,
        at: &str,
        options: &Options,
        formats: &Formats,
        session: &VortexSession,
        link: LinkEstimate,
    ) -> VortexResult<Lookup<Arc<dyn Bound>>> {
        vortex_ensure!(options.keys().all(|k| k == "version"), "expected version");
        let version = options
            .get("version")
            .map(|v| v.parse())
            .transpose()
            .map_err(|_| vortex_err!("invalid Lance version"))?;
        let root = at.trim_end_matches('/').to_owned();
        let session = session.clone();
        let formats = formats.clone();
        Ok(Lookup::list(format!("{root}/_versions"), move |paths| {
            let (version, path) = select(paths.into_iter().map(|entry| entry.path), version)?;
            Ok(Lookup::whole(
                path,
                move |size| manifest(size, version),
                move |manifest| Self::bind(root, manifest, formats, session, link),
            ))
        }))
    }
}

impl Lance {
    fn bind(
        root: String,
        manifest: Arc<Manifest>,
        formats: Formats,
        session: VortexSession,
        link: LinkEstimate,
    ) -> VortexResult<Lookup<Arc<dyn Bound>>> {
        let mut index = HashMap::new();
        let mut add = |path: String, size: Option<u64>| -> VortexResult<()> {
            let number = u32::try_from(index.len())?;
            let (_, len) = index.entry(path).or_insert((number, size));
            vortex_ensure!(
                len.is_none() || size.is_none() || *len == size,
                "conflicting Lance file sizes"
            );
            *len = size.or(*len);
            Ok(())
        };
        for f in manifest.fragments.iter() {
            for data in &f.files {
                vortex_ensure!(
                    data.base_id.is_none() && valid_data_path(&data.path),
                    "invalid Lance data path"
                );
                let size = data.file_size_bytes.get().map(|x| x.get());
                add(format!("data/{}", data.path), size)?;
            }
            if let Some(d) = &f.deletion_file {
                vortex_ensure!(
                    d.base_id.is_none(),
                    "external Lance deletion base unsupported"
                );
                add(relative_deletion_file_path(f.id, d), None)?;
            }
        }
        let missing = index
            .iter()
            .filter(|(_, (_, len))| len.is_none())
            .map(|(path, _)| path.clone())
            .collect::<Vec<_>>();
        let paths = missing
            .iter()
            .map(|path| format!("{root}/{path}"))
            .collect::<Vec<_>>();
        let finish = move |lengths: Vec<Option<u64>>| {
            vortex_ensure!(lengths.len() == missing.len(), "short Lance object list");
            for (path, length) in missing.into_iter().zip(lengths) {
                index
                    .get_mut(&path)
                    .ok_or_else(|| vortex_err!("unknown Lance path {path}"))?
                    .1 = length;
            }
            let lookup = |path: &str| {
                index
                    .get(path)
                    .and_then(|&(number, len)| len.map(|l| (number, l)))
                    .ok_or_else(|| vortex_err!("missing Lance object {path}"))
            };
            let table = Table::with_formats(&manifest, &root, lookup, &session, link, formats)?;
            Ok(Lookup::Ready(Arc::new(table) as Arc<dyn Bound>))
        };
        if paths.is_empty() {
            finish(vec![])
        } else {
            Ok(Lookup::sizes(paths, finish))
        }
    }
}

impl Bound for Table {
    fn dtype(&self) -> &DType {
        self.plan.dtype()
    }
    fn count(&self) -> Option<Cardinality> {
        self.count
    }
    fn plan(&self, _: Option<&BoundExpression>) -> VortexResult<Lookup<Arc<Plan>>> {
        Ok(Lookup::Ready(Arc::clone(&self.plan)))
    }
}
