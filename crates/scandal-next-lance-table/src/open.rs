//! Resolve a committed manifest once. Hosts list names and fill missing lengths.
use std::sync::Arc;

use hashbrown::HashMap;
use lance_table::format::Manifest;
use lance_table::io::commit::ManifestNamingScheme;
use lance_table::io::deletion::relative_deletion_file_path;
use scandal_next::files::Pins;
use scandal_next::format::Formats;
use scandal_next::plan::{Cell, Plan, Span, Step};
use scandal_next::scan::LinkEstimate;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::{Table, data_format, immutable, valid_data_path};

pub fn select(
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

pub fn manifest(size: u64, version: u64) -> VortexResult<Cell<Manifest>> {
    let span = Span {
        object: 0,
        offset: 0,
        len: size.try_into()?,
    };
    Ok(Cell::read(span, move |bytes| {
        Ok(Step::Ready(Table::manifest(bytes, version)?, bytes.len()))
    }))
}

pub struct Snapshot<'a> {
    root: &'a str,
    formats: Formats,
    manifest: &'a Manifest,
    pub files: Vec<(String, Option<u64>)>,
    pub rows: Option<u64>,
}

impl<'a> Snapshot<'a> {
    pub fn new(path: &'a str, manifest: &'a Manifest, formats: Formats) -> VortexResult<Self> {
        let (root, _) = path
            .rsplit_once("/_versions/")
            .ok_or_else(|| vortex_err!("invalid Lance manifest path"))?;
        let mut files = Vec::new();
        let mut rows = Some(0u64);
        for f in manifest.fragments.iter() {
            for data in &f.files {
                vortex_ensure!(
                    data.base_id.is_none() && valid_data_path(&data.path),
                    "invalid Lance data path"
                );
                if !data_format(&formats, &data.path)?.dense {
                    rows = None;
                }
                let size = data.file_size_bytes.get().map(|x| x.get());
                files.push((format!("{root}/data/{}", data.path), size));
            }
            if let Some(d) = &f.deletion_file {
                vortex_ensure!(
                    d.base_id.is_none(),
                    "external Lance deletion base unsupported"
                );
                files.push((
                    format!("{root}/{}", relative_deletion_file_path(f.id, d)),
                    None,
                ));
            }
            rows = rows
                .zip(f.num_rows().filter(|_| f.physical_rows != Some(0)))
                .map(|(total, n)| total + n as u64);
        }
        Ok(Self {
            root,
            formats,
            manifest,
            files,
            rows,
        })
    }

    pub fn plan(
        self,
        pins: &Pins,
        session: &VortexSession,
        link: LinkEstimate,
    ) -> VortexResult<Arc<Plan>> {
        vortex_ensure!(pins.len() >= self.files.len(), "short Lance object list");
        let mut index = HashMap::new();
        for (i, (path, len)) in self.files.into_iter().enumerate() {
            let len = len
                .filter(|&n| n > 0)
                .ok_or_else(|| vortex_err!("missing length for {path}"))?;
            let key = path[self.root.len() + 1..].to_owned();
            index.insert(key, (u32::try_from(i)?, len));
            pins[i].get_or_init(|| Arc::new(immutable(path.into_bytes())));
        }
        let lookup = move |path: &str| {
            index
                .get(path)
                .copied()
                .ok_or_else(|| vortex_err!("missing Lance object {path}"))
        };
        Ok(Table::with_formats(
            self.manifest,
            self.root,
            lookup,
            session,
            link,
            self.formats,
        )?
        .plan)
    }
}
