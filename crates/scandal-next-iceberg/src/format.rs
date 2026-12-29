//! Bind the selected schema. Only a scan with its predicate needs manifests.
use std::sync::Arc;

use scandal_next::format::{
    Argument, Cardinality, Formats, Lookup, OptionSpec, Options, Table, TableFormat,
};
use scandal_next::plan::Plan;
use scandal_next::scan::LinkEstimate;
use vortex_array::{dtype::DType, expr::BoundExpression};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

use crate::open::{self, Selector};

#[derive(Debug)]
pub struct Iceberg;

struct Snapshot {
    metadata: Arc<open::Table>,
    session: VortexSession,
    formats: Formats,
    link: LinkEstimate,
}

impl TableFormat for Iceberg {
    fn name(&self) -> &str {
        "iceberg"
    }
    fn options(&self) -> &[OptionSpec] {
        &[
            OptionSpec {
                name: "snapshot_id",
                kind: Argument::Integer,
                required: false,
            },
            OptionSpec {
                name: "ref",
                kind: Argument::String,
                required: false,
            },
            OptionSpec {
                name: "timestamp",
                kind: Argument::Integer,
                required: false,
            },
        ]
    }
    fn open(
        &self,
        at: &str,
        options: &Options,
        formats: &Formats,
        session: &VortexSession,
        link: LinkEstimate,
    ) -> VortexResult<Lookup<Arc<dyn Table>>> {
        vortex_ensure!(
            options.len() <= 1,
            "choose one of snapshot_id, ref or timestamp"
        );
        let selector = options
            .iter()
            .next()
            .map(|(k, v)| Selector::parse(k, v))
            .transpose()?
            .unwrap_or_default();
        let session = session.clone();
        let formats = formats.clone();
        let bind = move |path: String| {
            let parser = session.clone();
            Lookup::whole(
                path.clone(),
                move |size| open::metadata(&path, size, selector, &parser),
                move |metadata| {
                    Ok(Lookup::Ready(Arc::new(Snapshot {
                        metadata,
                        session,
                        formats,
                        link,
                    }) as Arc<dyn Table>))
                },
            )
        };
        if at.ends_with(".json") || at.ends_with(".json.gz") {
            return Ok(bind(at.into()));
        }
        Ok(Lookup::list(
            format!("{}/metadata", at.trim_end_matches('/')),
            move |entries| {
                let paths: Vec<_> = entries.into_iter().map(|entry| entry.path).collect();
                if let Some(hint) = paths.iter().find(|p| p.ends_with("/version-hint.text")) {
                    Ok(Lookup::whole(hint.clone(), open::hint, move |v| {
                        Ok(bind(open::latest(paths, Some(*v))?))
                    }))
                } else {
                    Ok(bind(open::latest(paths, None)?))
                }
            },
        ))
    }
}

impl Table for Snapshot {
    fn dtype(&self) -> &DType {
        &self.metadata.dtype
    }
    fn count(&self) -> Option<Cardinality> {
        if self.metadata.list.is_none() {
            Some(Cardinality::Exact(0))
        } else {
            self.metadata.estimated_rows().map(Cardinality::Estimate)
        }
    }
    fn plan(&self, filter: Option<&BoundExpression>) -> VortexResult<Lookup<Arc<Plan>>> {
        let Some(path) = self.metadata.list.clone() else {
            return Ok(Lookup::Ready(Arc::new(Plan::concat(
                self.dtype().clone(),
                vec![],
            )?)));
        };
        let metadata = Arc::clone(&self.metadata);
        let session = self.session.clone();
        let formats = self.formats.clone();
        let link = self.link;
        let filter = filter.cloned();
        Ok(Lookup::whole(
            path,
            move |size| {
                metadata.manifests_with_link(size, filter.as_ref(), &session, link, formats)
            },
            |listing| {
                Ok(Lookup::read(
                    listing.paths.clone(),
                    listing.directory.clone(),
                    |plan| Ok(Lookup::Ready(Arc::unwrap_or_clone(plan))),
                ))
            },
        ))
    }
}
