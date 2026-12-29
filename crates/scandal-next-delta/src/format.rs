//! Only snapshot prerequisites participate in table lookup. The scan's
//! predicates see the directory evidence before visiting individual files.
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

use crate::checkpoint;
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
                    let versions = log.commits.keys().copied().collect::<Vec<_>>();
                    let end = versions.len();
                    return bind.as_of(log, ms, versions, 0..end);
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
                        move |hint| bind.sizes(log.select(version, hint.as_ref().as_ref())?),
                    ));
                }
                bind.sizes(replay)
            },
        ))
    }
}

impl Bind {
    fn as_of(
        self,
        mut log: Log,
        ms: i64,
        versions: Vec<u64>,
        range: std::ops::Range<usize>,
    ) -> VortexResult<Open> {
        if range.is_empty() {
            vortex_ensure!(range.start > 0, "no Delta commit at or before {ms}");
            return self.sizes(log.select(Some(versions[range.start - 1]), None)?);
        }
        // The latest commit distinguishes legacy tables (all times may be
        // available in the listing) from tables using in-commit timestamps.
        let latest = range.end == versions.len() && range.start == 0;
        let mid = if latest {
            range.end - 1
        } else {
            range.start + range.len() / 2
        };
        let mut entry = log.commits[&versions[mid]].clone();
        let modified = entry.modified_ms;
        Ok(Lookup::whole(
            entry.path.clone(),
            move |size| {
                entry.size = Some(size);
                entry.json(0)
            },
            move |actions| {
                let info = actions.iter().find_map(|a| a.get("commitInfo"));
                let ict = info.and_then(|v| v["inCommitTimestamp"].as_i64());
                if let Some(entry) = log.commits.get_mut(&versions[mid]) {
                    entry.actions = Some(Arc::clone(&actions));
                }
                if latest && ict.is_none() && log.commits.values().all(|e| e.modified_ms.is_some())
                {
                    let mut previous = None::<i64>;
                    let mut selected = None;
                    for (&v, entry) in &log.commits {
                        let time = entry.modified_ms.unwrap_or_default();
                        let time = previous.map_or(time, |t| time.max(t.saturating_add(1)));
                        if time > ms {
                            break;
                        }
                        previous = Some(time);
                        selected = Some(v);
                    }
                    let v =
                        selected.ok_or_else(|| vortex_err!("no Delta commit at or before {ms}"))?;
                    return self.sizes(log.select(Some(v), None)?);
                }
                let time = ict
                    .or(modified)
                    .or_else(|| info.and_then(|v| v["timestamp"].as_i64()))
                    .ok_or_else(|| {
                        vortex_err!(
                            "missing Delta commit timestamp for version {}",
                            versions[mid]
                        )
                    })?;
                let next = if time <= ms {
                    mid + 1..range.end
                } else {
                    range.start..mid
                };
                self.as_of(log, ms, versions, next)
            },
        ))
    }

    fn sizes(self, mut replay: Replay) -> VortexResult<Open> {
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
            self.read(replay)
        }))
    }

    fn read(self, replay: Replay) -> VortexResult<Open> {
        let mut paths = Vec::new();
        let mut cells = Vec::new();
        let n = replay.checkpoint.len();
        for entry in replay.checkpoint.into_iter().chain(replay.commits) {
            if let Some(actions) = entry.actions {
                cells.push(Cell::ready(Arc::unwrap_or_clone(actions)));
                continue;
            }
            let id = u32::try_from(paths.len())?;
            paths.push(entry.path.clone());
            cells.push(if entry.path.ends_with(".json") {
                entry.json(id)?
            } else {
                checkpoint::read(id, entry.length()?, &self.formats, &self.session, false)?
            });
        }
        Ok(Lookup::read(paths, collect(cells), move |actions| {
            let (parts, commits) = actions.split_at(n);
            let mut paths = Vec::new();
            let mut cells = Vec::new();
            for action in parts.iter().flat_map(|part| part.iter()) {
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
                let size = number(sidecar, "sizeInBytes")?;
                cells.push(checkpoint::read(
                    paths.len().try_into()?,
                    size,
                    &self.formats,
                    &self.session,
                    true,
                )?);
                paths.push(resolve(&root, path)?);
            }
            if paths.is_empty() {
                return self.finish(parts, commits);
            }
            Ok(Lookup::read(paths, collect(cells), move |sidecars| {
                let (parts, commits) = actions.split_at(n);
                let mut checkpoint = parts.to_vec();
                checkpoint.extend(sidecars.iter().cloned());
                self.finish(&checkpoint, commits)
            }))
        }))
    }

    fn finish(self, parts: &[Actions], commits: &[Actions]) -> VortexResult<Open> {
        let snapshot = Snapshot::replay(parts, commits)?;
        let plan = snapshot.plan(&self.root, &self.formats, &self.session, self.link)?;
        Ok(Lookup::Ready(Arc::new(Bound {
            count: plan.cardinality(&self.session),
            plan,
        })))
    }
}

fn collect(cells: Vec<Cell<Vec<Value>>>) -> Cell<Vec<Actions>> {
    Cell::read(cells, |batch| Ok(Step::Ready(batch.collect(), 0)))
}
