use std::path::Path;
use std::sync::Arc;

use scandal::format::{Formats, Lookup, Options, ReadyTable, Table, TableFormat};
use scandal::location::TableLocation;
use scandal::plan::{Cell, Count, Object, Plan, SchemaEvolution, Span, Step};
use scandal::scan::LinkEstimate;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::{Manifest, schema, step2::attach_day_zones, step3::Deletes, step4::bind_footer};

#[derive(Debug)]
pub struct Mini;

impl TableFormat for Mini {
    fn name(&self) -> &str {
        "mini"
    }

    fn open(
        &self,
        at: &str,
        options: &Options,
        formats: &Formats,
        session: &VortexSession,
        link: LinkEstimate,
    ) -> VortexResult<Lookup<Arc<dyn Table>>> {
        vortex_ensure!(options.is_empty(), "mini takes no options");
        let root = at.trim_end_matches('/').to_owned();
        let (formats, session) = (formats.clone(), session.clone());
        Ok(Lookup::whole(
            format!("{root}/manifest.json"),
            |size| {
                let span = Span {
                    object: 0,
                    offset: 0,
                    len: size.try_into()?,
                };
                Ok(Cell::read(span, |bytes| {
                    let m: Manifest = serde_json::from_slice(bytes)
                        .map_err(|e| vortex_err!("bad manifest: {e}"))?;
                    Ok(Step::Ready(m, bytes.len()))
                }))
            },
            move |manifest| bind(root, manifest, formats, session, link),
        ))
    }
}

fn resolve_rel(root: &str, rel: &str) -> VortexResult<String> {
    vortex_ensure!(TableLocation::relative(rel), "bad path {rel}");
    TableLocation::resolve(root, rel)
}

fn bind(
    root: String,
    manifest: Arc<Manifest>,
    formats: Formats,
    session: VortexSession,
    link: LinkEstimate,
) -> VortexResult<Lookup<Arc<dyn Table>>> {
    // Data files come first so each manifest index is also its object number.
    let paths = manifest
        .files
        .iter()
        .map(|f| &f.path)
        .chain(
            manifest
                .files
                .iter()
                .filter_map(|f| f.deletes.as_ref().map(|d| &d.path)),
        )
        .map(|path| resolve_rel(&root, path))
        .collect::<VortexResult<Vec<_>>>()?;
    Ok(Lookup::sizes(paths.clone(), move |sizes| {
        let plan = build_plan(&manifest, &paths, &sizes, &formats, &session, link)?;
        let count = plan.cardinality(&session);
        Ok(Lookup::Ready(Arc::new(ReadyTable {
            plan: Arc::new(plan),
            count,
        }) as Arc<dyn Table>))
    }))
}

fn build_plan(
    manifest: &Arc<Manifest>,
    paths: &[String],
    sizes: &[Option<u64>],
    formats: &Formats,
    session: &VortexSession,
    link: LinkEstimate,
) -> VortexResult<Plan> {
    let dtype = schema(&manifest.columns)?;
    let n = manifest.files.len();
    let mut objects = Vec::new();
    let mut ends = Vec::new();
    let mut counts = Vec::new();
    let mut files = Vec::new();
    let mut end = 0u64;
    let mut next_delete = n;

    for (i, path) in paths.iter().enumerate() {
        objects.push((
            u32::try_from(i)?,
            Object {
                name: path.as_bytes().to_vec(),
                revision: Vec::new(),
            },
        ));
    }
    let size = |i: usize| sizes[i].ok_or_else(|| vortex_err!("missing file {}", paths[i]));
    for (i, entry) in manifest.files.iter().enumerate() {
        let path = &paths[i];
        let reader = formats
            .of(Path::new(path))
            .ok_or_else(|| vortex_err!("unregistered format for {path}"))?;
        let tail = Span::first(u32::try_from(i)?, size(i)?, n, link);
        let mut count = Count::new(entry.rows).file(reader.as_ref());
        let deletes = if let Some(spec) = &entry.deletes {
            let span = Span {
                object: u32::try_from(next_delete)?,
                offset: 0,
                len: size(next_delete)?.try_into()?,
            };
            next_delete += 1;
            let deletes = Deletes {
                span,
                count: spec.count,
            };
            count = deletes.live_count(entry.rows, count)?;
            Some(deletes)
        } else {
            None
        };
        counts.push(count);
        // Row addresses stay physical even when the live count drops.
        end = end
            .checked_add(entry.rows)
            .ok_or_else(|| vortex_err!("row count overflow"))?;
        ends.push(end);
        files.push((reader, tail, entry.rows, deletes));
    }

    let evolution = Arc::new(SchemaEvolution::new(dtype.clone())?);
    let ends: Arc<[u64]> = ends.into();
    let child_dtype = dtype.clone();
    let open_session = session.clone();
    let plan = Plan::lazy(dtype.clone(), Arc::clone(&ends), move |i| {
        let (reader, tail, rows, deletes) = &files[i];
        let input = reader.open(*tail, &open_session);
        let footer = bind_footer(input, *rows, Arc::clone(&evolution));
        let file = Arc::new(Plan::file(
            *rows,
            child_dtype.clone(),
            footer,
            reader.as_ref(),
        ));
        match deletes {
            Some(deletes) => deletes.apply(file, &open_session),
            None => Ok(file),
        }
    })?;
    let plan = plan.with_counts(counts)?.with_objects(objects)?;
    Ok(attach_day_zones(plan, manifest, ends, &dtype, session))
}
