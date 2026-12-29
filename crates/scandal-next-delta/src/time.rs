//! Timestamp travel uses the current ICT boundary, even for historical snapshots.
use std::ops::Range;
use std::sync::Arc;

use scandal_next::format::Lookup;
use scandal_next::plan::{Cell, Step};
use serde_json::Value;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::{Bind, Open};
use crate::checkpoint;
use crate::log::{Entry, Log};

struct History {
    bind: Bind,
    log: Log,
    ms: i64,
}

fn configuration(actions: &[Value]) -> Option<&Value> {
    actions
        .iter()
        .find_map(|a| a["metaData"].get("configuration"))
}

fn ict(actions: &[Value]) -> Option<i64> {
    actions
        .iter()
        .find_map(|a| a["commitInfo"]["inCommitTimestamp"].as_i64())
}

impl Bind {
    pub(super) fn at_timestamp(self, log: Log, ms: i64) -> VortexResult<Open> {
        let (&latest, _) = log
            .commits
            .last_key_value()
            .ok_or_else(|| vortex_err!("no Delta commits for timestamp travel"))?;
        log.check_history(latest)?;
        History {
            bind: self,
            log,
            ms,
        }
        .probe(latest, move |history, actions| {
            let Some(time) = ict(actions) else {
                // With ICT disabled all retained commits use modification times.
                return history.legacy(None);
            };
            if time <= ms {
                return history.select(latest);
            }
            if let Some(config) = configuration(actions) {
                return history.search(config);
            }
            history.boundary()
        })
    }
}

impl History {
    fn boundary(self) -> VortexResult<Open> {
        let mut replay = self.log.originals()?;
        // This probe is also the last commit in a nonempty suffix.
        replay.commits.pop();
        if replay.commits.is_empty() {
            self.metadata(replay.checkpoint, None)
        } else {
            self.metadata(replay.commits, Some(replay.checkpoint))
        }
    }

    fn select(self, version: u64) -> VortexResult<Open> {
        let replay = self.log.select(Some(version), None)?;
        self.bind.sizes(self.log, Some(version), replay)
    }

    /// A probe also supplies the actions needed if the commit enters replay.
    fn probe(
        mut self,
        version: u64,
        next: impl FnOnce(Self, &[Value]) -> VortexResult<Open> + Send + 'static,
    ) -> VortexResult<Open> {
        let mut entry = self.log.commits[&version].clone();
        if let Some(actions) = entry.actions {
            return next(self, &actions);
        }
        Ok(Lookup::whole(
            entry.path.clone(),
            move |size| {
                entry.size = Some(size);
                entry.json(0)
            },
            move |actions| {
                if let Some(entry) = self.log.commits.get_mut(&version) {
                    entry.actions = Some(Arc::clone(&actions));
                }
                next(self, &actions)
            },
        ))
    }

    /// Search the commit suffix together. Only if it has no metadata does
    /// timestamp resolution need the checkpoint's configuration column.
    fn metadata(
        mut self,
        mut files: Vec<Entry>,
        checkpoint: Option<Vec<Entry>>,
    ) -> VortexResult<Open> {
        vortex_ensure!(
            !files.is_empty(),
            "missing Delta metadata for timestamp travel"
        );
        let unknown = files
            .iter()
            .filter(|e| e.size.is_none())
            .map(|e| e.path.clone())
            .collect::<Vec<_>>();
        if !unknown.is_empty() {
            return Ok(Lookup::sizes(unknown, move |sizes| {
                let mut sizes = sizes.into_iter();
                for file in files.iter_mut().filter(|e| e.size.is_none()) {
                    file.size = Some(
                        sizes
                            .next()
                            .flatten()
                            .ok_or_else(|| vortex_err!("missing Delta file {}", file.path))?,
                    );
                }
                if self.log.discard_empty(&files) {
                    return self.boundary();
                }
                self.metadata(files, checkpoint)
            }));
        }
        let mut paths = Vec::new();
        let mut cells = Vec::new();
        for file in files {
            let id = u32::try_from(paths.len())?;
            cells.push(if file.path.ends_with(".json") {
                file.json(id)?
            } else {
                checkpoint::configuration(
                    id,
                    file.length()?,
                    &self.bind.formats,
                    &self.bind.session,
                )?
            });
            paths.push(file.path);
        }
        let batch = Cell::read(cells, |actions| {
            Ok(Step::Ready(actions.collect::<Vec<_>>(), 0))
        });
        Ok(Lookup::read(paths, batch, move |actions| {
            if checkpoint.is_some() {
                let commits = self.log.commits.values_mut().rev().skip(1);
                for (entry, batch) in commits.zip(actions.iter().rev()) {
                    entry.actions = Some(Arc::clone(batch));
                }
            }
            if let Some(config) = actions.iter().rev().find_map(|a| configuration(a)) {
                return self.search(config);
            }
            let parts =
                checkpoint.ok_or_else(|| vortex_err!("missing Delta checkpoint configuration"))?;
            self.metadata(parts, None)
        }))
    }

    fn search(self, config: &Value) -> VortexResult<Open> {
        if !config["delta.enableInCommitTimestamps"]
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("true"))
        {
            return self.legacy(None);
        }
        let version = &config["delta.inCommitTimestampEnablementVersion"];
        let time = &config["delta.inCommitTimestampEnablementTimestamp"];
        let start = if version.is_null() && time.is_null() {
            // ICT enabled at table creation.
            0
        } else {
            let (Some(v), Some(t)) = (
                version.as_str().and_then(|s| s.parse::<u64>().ok()),
                time.as_str().and_then(|s| s.parse::<i64>().ok()),
            ) else {
                vortex_bail!("invalid Delta inCommitTimestamp enablement boundary");
            };
            if self.ms < t {
                return self.legacy(Some(v));
            }
            if self.ms == t {
                return self.select(v);
            }
            v
        };
        let versions = self
            .log
            .commits
            .range(start..)
            .map(|(&v, _)| v)
            .collect::<Vec<_>>();
        let end = versions.len();
        self.binary(versions, 0..end)
    }

    fn binary(self, versions: Vec<u64>, range: Range<usize>) -> VortexResult<Open> {
        if range.is_empty() {
            vortex_ensure!(range.start > 0, "no Delta commit at or before {}", self.ms);
            return self.select(versions[range.start - 1]);
        }
        let mid = range.start + range.len() / 2;
        self.probe(versions[mid], move |history, actions| {
            let time = ict(actions).ok_or_else(|| {
                vortex_err!(
                    "missing Delta inCommitTimestamp at version {}",
                    versions[mid]
                )
            })?;
            let next = if time <= history.ms {
                mid + 1..range.end
            } else {
                range.start..mid
            };
            history.binary(versions, next)
        })
    }

    fn legacy(self, before: Option<u64>) -> VortexResult<Open> {
        let mut previous = i64::MIN;
        let mut selected = None;
        for (&version, entry) in &self.log.commits {
            if before.is_some_and(|start| version >= start) {
                break;
            }
            let modified = entry.modified_ms.ok_or_else(|| {
                vortex_err!("missing Delta modification time for version {version}")
            })?;
            previous = modified.max(previous.saturating_add(1));
            if previous > self.ms {
                break;
            }
            selected = Some(version);
        }
        let version =
            selected.ok_or_else(|| vortex_err!("no Delta commit at or before {}", self.ms))?;
        self.select(version)
    }
}
