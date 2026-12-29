//! Only snapshot prerequisites participate in table lookup. The scan's
//! predicates see the directory evidence before visiting individual files.
#[path = "time.rs"]
mod time;

use std::sync::Arc;

use scandal_next::format::{
    Argument, Cardinality, Formats, Lookup, OptionSpec, Options, Table, TableFormat,
};
use scandal_next::plan::{Cell, Plan, Span, Step};
use scandal_next::scan::LinkEstimate;
use serde_json::Value;
use vortex_array::{dtype::DType, expr::BoundExpression};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::checkpoint::{self, Action, Projection};
use crate::log::{Entry, Log, Replay, Snapshot, number, string};
use crate::plan::resolve;

#[derive(Debug)]
pub struct Delta;

type Open = Lookup<Arc<dyn Table>>;
type Actions = Arc<Vec<Value>>;

struct Bind {
    root: String,
    session: VortexSession,
    formats: Formats,
    link: LinkEstimate,
}

struct Bound {
    plan: Arc<Plan>,
    count: Option<Cardinality>,
}

impl Table for Bound {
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

impl TableFormat for Delta {
    fn name(&self) -> &str {
        "delta"
    }
    fn options(&self) -> &[OptionSpec] {
        &[
            OptionSpec {
                name: "version",
                kind: Argument::Unsigned,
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
    ) -> VortexResult<Open> {
        vortex_ensure!(
            options.len() <= 1,
            "choose either Delta version or timestamp"
        );
        let mut version = None;
        let mut timestamp = None;
        if let Some((k, v)) = options.first_key_value() {
            match k.as_str() {
                "version" => {
                    version = Some(
                        v.parse()
                            .map_err(|_| vortex_err!("invalid Delta version"))?,
                    )
                }
                "timestamp" => {
                    timestamp = Some(
                        v.parse()
                            .map_err(|_| vortex_err!("expected Delta timestamp in milliseconds"))?,
                    )
                }
                _ => vortex_bail!("unknown Delta option {k}"),
            }
        }
        formats.named("parquet")?;
        let bind = Bind {
            root: at.trim_end_matches('/').into(),
            formats: formats.clone(),
            session: session.clone(),
            link,
        };
        Ok(Lookup::list(
            format!("{}/_delta_log", bind.root),
            move |paths| {
                let hint = paths
                    .iter()
                    .find(|p| p.path.ends_with("/_last_checkpoint"))
                    .map(|e| e.path.clone());
                let log = Log::new(paths.into_iter().map(|e| Entry {
                    path: e.path,
                    size: e.size,
                    actions: None,
                    modified_ms: e.modified_ms,
                }));
                if let Some(ms) = timestamp {
                    return bind.at_timestamp(log, ms);
                }
                // An unambiguous listing already gives the checkpoint and all
                // its parts. Consult the hint only to choose between alternatives.
                let replay = log.select(version, None)?;
                if let Some(path) = hint
                    && replay.alternatives
                {
                    return Ok(Lookup::whole(
                        path,
                        move |size| {
                            Ok(Cell::read(
                                Span {
                                    object: 0,
                                    offset: 0,
                                    len: size.try_into()?,
                                },
                                |bytes| {
                                    Ok(Step::Ready(
                                        serde_json::from_slice::<Value>(bytes).ok(),
                                        bytes.len(),
                                    ))
                                },
                            ))
                        },
                        move |hint| {
                            let replay = log.select(version, hint.as_ref().as_ref())?;
                            bind.sizes(log, version, replay)
                        },
                    ));
                }
                bind.sizes(log, version, replay)
            },
        ))
    }
}

impl Bind {
    fn sizes(self, mut log: Log, version: Option<u64>, mut replay: Replay) -> VortexResult<Open> {
        let unknown = replay
            .checkpoint
            .iter()
            .chain(&replay.commits)
            .filter(|entry| entry.size.is_none() && entry.actions.is_none())
            .map(|entry| entry.path.clone())
            .collect::<Vec<_>>();
        if unknown.is_empty() {
            return self.read(replay);
        }
        Ok(Lookup::sizes(unknown, move |sizes| {
            let mut sizes = sizes.into_iter();
            for entry in replay
                .checkpoint
                .iter_mut()
                .chain(&mut replay.commits)
                .filter(|e| e.size.is_none() && e.actions.is_none())
            {
                entry.size = Some(
                    sizes
                        .next()
                        .flatten()
                        .ok_or_else(|| vortex_err!("missing Delta log file {}", entry.path))?,
                );
            }
            if log.discard_empty(&replay.checkpoint) || log.discard_empty(&replay.commits) {
                let replay = log.select(version, None)?;
                return self.sizes(log, version, replay);
            }
            self.read(replay)
        }))
    }

    fn read(self, replay: Replay) -> VortexResult<Open> {
        let mut paths = Vec::new();
        let mut parts = Vec::new();
        let mut tail = replay.commits;
        // A UUID checkpoint names its sidecars. Lookup::Read has a fixed
        // object list, so group the tail with those names once available.
        let v2 = replay
            .checkpoint
            .iter()
            .any(|p| p.name().split('.').count() == 4);
        for entry in replay.checkpoint {
            let id = u32::try_from(paths.len())?;
            parts.push(if entry.path.ends_with(".json") {
                Cell::read(entry.json(id)?, |batch| {
                    Ok(Step::Ready(
                        batch.iter().cloned().map(Action::from).collect(),
                        0,
                    ))
                })
            } else {
                checkpoint::read(
                    id,
                    entry.length()?,
                    &self.formats,
                    &self.session,
                    Projection::Checkpoint,
                )?
            });
            paths.push(entry.path);
        }
        let tail_cells = if v2 {
            vec![]
        } else {
            commits(&mut paths, std::mem::take(&mut tail))?
        };
        Ok(Lookup::read(
            paths,
            batches(parts, tail_cells),
            move |first| {
                let (parts, loaded) = first.as_ref();
                let mut paths = Vec::new();
                let mut cells = Vec::new();
                for action in parts.iter().flat_map(|part| part.iter()) {
                    let action = &action.value;
                    if !action["checkpointMetadata"].is_null() {
                        let version = number(&action["checkpointMetadata"], "version")?;
                        vortex_ensure!(
                            replay.base == Some(version),
                            "Delta checkpoint version mismatch"
                        );
                    }
                    let sidecar = &action["sidecar"];
                    if sidecar.is_null() {
                        continue;
                    }
                    let path = string(sidecar, "path")?;
                    let path = path.strip_prefix("_sidecars/").unwrap_or(path);
                    let root = format!("{}/_delta_log/_sidecars", self.root);
                    cells.push(checkpoint::read(
                        paths.len().try_into()?,
                        number(sidecar, "sizeInBytes")?,
                        &self.formats,
                        &self.session,
                        Projection::Sidecar,
                    )?);
                    paths.push(resolve(&root, path)?);
                }
                if paths.is_empty() && tail.is_empty() {
                    return self.finish(parts, loaded);
                }
                let tail = commits(&mut paths, tail)?;
                Ok(Lookup::read(paths, batches(cells, tail), move |rest| {
                    let mut parts = first.0.clone();
                    parts.extend(rest.0.iter().cloned());
                    self.finish(
                        &parts,
                        if first.1.is_empty() {
                            &rest.1
                        } else {
                            &first.1
                        },
                    )
                }))
            },
        ))
    }

    fn finish(self, parts: &[Arc<Vec<Action>>], commits: &[Actions]) -> VortexResult<Open> {
        let snapshot = Snapshot::replay(parts, commits)?;
        let plan = snapshot.plan(&self.root, &self.formats, &self.session, self.link)?;
        Ok(Lookup::Ready(Arc::new(Bound {
            count: plan.cardinality(&self.session),
            plan,
        })))
    }
}

fn commits(paths: &mut Vec<String>, tail: Vec<Entry>) -> VortexResult<Vec<Cell<Vec<Value>>>> {
    tail.into_iter()
        .map(|entry| {
            if let Some(actions) = entry.actions {
                return Ok(Cell::ready(Arc::unwrap_or_clone(actions)));
            }
            let cell = entry.json(paths.len().try_into()?)?;
            paths.push(entry.path);
            Ok(cell)
        })
        .collect()
}

type Batches = (Vec<Arc<Vec<Action>>>, Vec<Actions>);

fn batches(parts: Vec<Cell<Vec<Action>>>, commits: Vec<Cell<Vec<Value>>>) -> Cell<Batches> {
    let parts = Cell::read(parts, |batch| Ok(Step::Ready(batch.collect::<Vec<_>>(), 0)));
    Cell::read((parts, commits), |(parts, commits)| {
        Ok(Step::Ready(
            (Arc::unwrap_or_clone(parts), commits.collect()),
            0,
        ))
    })
}
