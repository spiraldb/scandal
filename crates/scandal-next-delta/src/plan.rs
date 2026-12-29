//! Stable path order gives every active data file one directory slot.
use std::collections::BTreeMap;
use std::sync::Arc;

use percent_encoding::percent_decode_str;
use scandal_next::condition::ZoneTable;
use scandal_next::format::Formats;
use scandal_next::plan::{Cell, Count, Directory, Evidence, Object, Plan, Span, Step};
use scandal_next::scan::LinkEstimate;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::deleted::Vector;
use crate::log::{Snapshot, number};
use crate::schema::{Metrics, Schema};

fn authority(path: &str) -> Option<(&str, &str)> {
    let (scheme, rest) = path.split_once("://")?;
    Some((scheme, rest.split('/').next()?))
}

pub(crate) fn resolve(root: &str, encoded: &str) -> VortexResult<String> {
    let path = percent_decode_str(encoded)
        .decode_utf8()
        .map_err(|e| vortex_err!("invalid Delta path: {e}"))?;
    vortex_ensure!(
        !path.is_empty()
            && !path.contains(['\0', '\\'])
            && !path.split('/').any(|p| p == ".." || p == "."),
        "invalid Delta path {path}"
    );
    let store = authority(root).filter(|(s, _)| *s != "file");
    if let Some(local) = path.strip_prefix("file:") {
        vortex_ensure!(
            store.is_none() && local.starts_with('/'),
            "local path in remote Delta table"
        );
        return Ok(local.strip_prefix("//").unwrap_or(local).into());
    }
    if let Some(location) = authority(&path) {
        vortex_ensure!(Some(location) == store, "Delta path outside table store");
        return Ok(encoded.to_owned());
    }
    if path.starts_with('/') {
        vortex_ensure!(store.is_none(), "absolute local path in remote Delta table");
        return Ok(path.into_owned());
    }
    // URL parsers decode the path once. A native filesystem takes the
    // literal name, which may itself contain escaped partition characters.
    let path = if authority(root).is_some() {
        encoded
    } else {
        &path
    };
    Ok(format!("{}/{path}", root.trim_end_matches('/')))
}

struct File {
    object: u32,
    size: u64,
    metrics: Metrics,
    vector: Option<Vector>,
}

impl File {
    fn visible(&self, file: Arc<Plan>, session: &VortexSession) -> VortexResult<Arc<Plan>> {
        match &self.vector {
            Some(dv) => dv.apply(file, session),
            None => Ok(file),
        }
    }
}

impl Snapshot {
    pub fn plan(
        &self,
        root: &str,
        formats: &Formats,
        session: &VortexSession,
        link: LinkEstimate,
    ) -> VortexResult<Arc<Plan>> {
        let format = formats.named("parquet")?;
        let schema = Arc::new(Schema::new(&self.metadata, session, &self.protocol)?);
        let n = self.files.len();
        vortex_ensure!(n <= Directory::MAX_FILES, "too many Delta files");
        if n == 0 {
            return Ok(Arc::new(Plan::concat(schema.dtype.clone(), vec![])?));
        }
        let mut headers = BTreeMap::new();
        let mut numbers = BTreeMap::new();
        let mut object = |path: &str| {
            let name = resolve(root, path)?.into_bytes();
            let id = u32::try_from(numbers.len())?;
            Ok(*numbers.entry(name).or_insert(id))
        };
        let mut files = Vec::with_capacity(n);
        let mut counts = Vec::with_capacity(n);
        for (path, (add, parsed)) in &self.files {
            let metrics = schema.file(add, parsed.as_deref())?;
            let vector = Vector::new(&add["deletionVector"], &mut headers, &mut object)?;
            let mut count = metrics.rows.map_or_else(
                || Count::unknown(Directory::STRIDE),
                |rows| Count::new(rows).file(format.as_ref()),
            );
            if let Some(dv) = &vector {
                vortex_ensure!(
                    dv.count <= count.physical,
                    "Delta deletion count exceeds file rows"
                );
                count = count.deleting(dv.count, dv.count);
            }
            counts.push(count);
            files.push(Arc::new(File {
                object: object(path)?,
                size: number(add, "size")?,
                metrics,
                vector,
            }));
        }
        // Several vectors can share a single file and its version byte.
        let objects = numbers
            .into_iter()
            .map(|(name, id)| {
                (
                    id,
                    Object {
                        name,
                        revision: b"delta-immutable".to_vec(),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let files = Arc::new(files);
        let data = Arc::clone(&files);
        let dtype = schema.dtype.clone();
        let metrics = Cell::ready((Arc::clone(&schema), Arc::clone(&files)));
        let open_schema = Arc::clone(&schema);
        let open_session = session.clone();
        let directory = Directory::lazy(dtype.clone(), n, move |i| {
            let f = Arc::clone(&data[i]);
            let rows = f.metrics.rows;
            let input = format.open(Span::first(f.object, f.size, n, link), &open_session);
            let table = Arc::clone(&open_schema);
            let session = open_session.clone();
            let footer = Cell::read(input, move |file| {
                vortex_ensure!(
                    rows.is_none_or(|r| r == file.rows()),
                    "Delta add and footer row counts disagree"
                );
                let bound = table.bind(&file, &f.metrics, &session)?;
                let bound = if rows.is_none() {
                    f.visible(bound, &session)?
                } else {
                    bound
                };
                Ok(Step::Ready(bound, 0))
            });
            let Some(rows) = rows else { return footer };
            let file = Arc::new(Plan::file(
                rows,
                open_schema.dtype.clone(),
                footer,
                format.as_ref(),
            ));
            let session = open_session.clone();
            let f = Arc::clone(&data[i]);
            Cell::read(Cell::ready(file), move |p| {
                Ok(Step::Ready(f.visible(Arc::clone(&p), &session)?, 0))
            })
        })
        .with_counts(counts)?
        .with_objects(objects)?;
        let ends = Directory::row_ends(n);

        let zones = dtype
            .as_struct_fields()
            .fields()
            .enumerate()
            .map(|(i, ty)| {
                if !files.iter().any(|file| file.metrics.available(&schema, i)) {
                    return None;
                }
                let ends = Arc::clone(&ends);
                let session = session.clone();
                Some(Cell::zones(metrics.clone(), move |(schema, files)| {
                    let zones = files
                        .iter()
                        .map(|f| f.metrics.zone(schema, i))
                        .collect::<Vec<_>>();
                    ZoneTable::from_zones(
                        ty.clone(),
                        Arc::clone(&ends),
                        &zones,
                        &mut ExecutionCtx::new(session.clone()),
                    )
                }))
            })
            .collect::<Vec<_>>();
        Ok(Arc::new(directory.with_evidence(Evidence::Zones(
            Arc::new(move |path| {
                let [field] = path else { return None };
                zones.get(field.0)?.clone()
            }),
        ))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escaped_partition_paths_retain_the_filename() -> VortexResult<()> {
        let path = "p=d%2520e%252Ff/x.parquet";
        assert_eq!(resolve("/table", path)?, "/table/p=d%20e%2Ff/x.parquet");
        assert_eq!(
            resolve("s3://bucket/table", path)?,
            format!("s3://bucket/table/{path}")
        );
        for path in ["file:///other", "s3://elsewhere/key", "%2e%2e/key"] {
            assert!(resolve("s3://bucket/table", path).is_err());
        }
        Ok(())
    }
}
