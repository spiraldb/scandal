//! The listing determines completeness. A hint can break ties between
//! equivalent checkpoints but cannot hide a newer one or fill a missing part.
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::checkpoint::Action;
use crate::schema::Parsed;
use scandal_next::plan::{Cell, Span, Step};
use serde_json::Value;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub path: String,
    pub size: Option<u64>,
    pub actions: Option<Arc<Vec<Value>>>,
    pub modified_ms: Option<i64>,
}

impl Entry {
    pub(crate) fn name(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or_default()
    }

    pub(crate) fn length(&self) -> VortexResult<u64> {
        self.size
            .ok_or_else(|| vortex_err!("missing length for {}", self.path))
    }

    pub(crate) fn json(&self, object: u32) -> VortexResult<Cell<Vec<Value>>> {
        let span = Span {
            object,
            offset: 0,
            len: self.length()?.try_into()?,
        };
        Ok(Cell::read(span, |bytes| {
            let actions = serde_json::Deserializer::from_slice(bytes)
                .into_iter::<Value>()
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| vortex_err!("invalid Delta log: {e}"))?;
            vortex_ensure!(!actions.is_empty(), "empty Delta log");
            Ok(Step::Ready(actions, bytes.len()))
        })
        .keyed_range::<Entry>(span, 0))
    }
}

#[derive(Default)]
pub struct Log {
    pub(crate) commits: BTreeMap<u64, Entry>,
    compacted: BTreeMap<(u64, u64), Entry>,
    checkpoints: BTreeMap<(u64, String), BTreeMap<u32, Entry>>,
}

pub struct Replay {
    pub base: Option<u64>,
    pub alternatives: bool,
    pub checkpoint: Vec<Entry>,
    pub commits: Vec<Entry>,
}

impl Log {
    pub fn new(entries: impl IntoIterator<Item = Entry>) -> Self {
        let mut log = Self::default();
        for entry in entries {
            let Some((prefix, suffix)) = entry.name().split_once('.') else {
                continue;
            };
            if prefix.len() != 20 || !prefix.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let Ok(v) = prefix.parse::<u64>() else {
                continue;
            };
            if entry.size == Some(0) && suffix != "json" {
                continue;
            }
            let (key, part) = match suffix.split('.').collect::<Vec<_>>().as_slice() {
                ["json"] => {
                    log.commits.insert(v, entry);
                    continue;
                }
                [end, "compacted", "json"]
                    if end.len() == 20 && end.bytes().all(|b| b.is_ascii_digit()) =>
                {
                    if let Ok(end) = end.parse::<u64>()
                        && end >= v
                    {
                        log.compacted.insert((v, end), entry);
                    }
                    continue;
                }
                ["checkpoint", "parquet"] => (String::new(), 1),
                ["checkpoint", uuid, "json" | "parquet"] if uuid::Uuid::parse_str(uuid).is_ok() => {
                    (suffix.to_owned(), 1)
                }
                ["checkpoint", part, total, "parquet"] if part.len() == 10 && total.len() == 10 => {
                    let (Ok(n), Ok(parts)) = (part.parse::<u32>(), total.parse::<u32>()) else {
                        continue;
                    };
                    if n == 0 || n > parts {
                        continue;
                    }
                    (parts.to_string(), n)
                }
                _ => continue,
            };
            log.checkpoints
                .entry((v, key))
                .or_default()
                .insert(part, entry);
        }
        log
    }

    pub fn discard_empty(&mut self, files: &[Entry]) -> bool {
        let mut discarded = false;
        for file in files.iter().filter(|f| f.size == Some(0)) {
            self.checkpoints
                .retain(|_, parts| !parts.values().any(|e| e.path == file.path));
            self.compacted.retain(|_, e| e.path != file.path);
            discarded |=
                file.name().contains(".checkpoint.") || file.name().ends_with(".compacted.json");
        }
        discarded
    }

    pub fn check_history(&self, latest: u64) -> VortexResult<()> {
        let contiguous = self
            .commits
            .keys()
            .rev()
            .copied()
            .eq((0..=latest).rev().take(self.commits.len()));
        let newer_checkpoint = self
            .checkpoints
            .iter()
            .any(|((v, key), parts)| *v > latest && parts.len() == key.parse().unwrap_or(1));
        let newer_compaction = self.compacted.keys().any(|(_, end)| *end > latest);
        vortex_ensure!(
            contiguous && !newer_checkpoint && !newer_compaction,
            "missing Delta commit timestamps in retained history"
        );
        Ok(())
    }

    pub fn select(&self, version: Option<u64>, hint: Option<&Value>) -> VortexResult<Replay> {
        self.replay(version, hint, !self.compacted.is_empty())
    }

    // A compacted interval omits the individual commit timestamps.
    pub fn originals(&self) -> VortexResult<Replay> {
        self.replay(None, None, false)
    }

    fn replay(
        &self,
        version: Option<u64>,
        hint: Option<&Value>,
        compact: bool,
    ) -> VortexResult<Replay> {
        let limit = version.unwrap_or(u64::MAX);
        let preferred = hint.and_then(|h| h["v2Checkpoint"]["path"].as_str());
        let chosen = self
            .checkpoints
            .iter()
            .filter(|((v, key), parts)| *v <= limit && parts.len() == key.parse().unwrap_or(1))
            .max_by_key(|((v, _), parts)| {
                (*v, parts.values().any(|e| Some(e.name()) == preferred))
            });
        let checkpoint = chosen
            .map(|(_, parts)| parts.values().cloned().collect())
            .unwrap_or_default();
        let base = chosen.map(|((v, _), _)| *v);
        let latest = self
            .commits
            .last_key_value()
            .map(|(&v, _)| v)
            .max(base)
            .max(self.compacted.keys().map(|&(_, end)| end).max());
        let version = version
            .or(latest)
            .ok_or_else(|| vortex_err!("empty Delta log"))?;
        let mut commits = Vec::new();
        if base != Some(version) {
            let start = base.map_or(0, |v| v + 1);
            if compact {
                commits = self.cover(start, version)?;
            } else {
                let mut next = start;
                for (&v, entry) in self.commits.range(start..=version) {
                    vortex_ensure!(v == next, "missing Delta version {next}");
                    commits.push(entry.clone());
                    if v == version {
                        break;
                    }
                    next += 1;
                }
                vortex_ensure!(
                    self.commits.contains_key(&version),
                    "missing Delta version {next}"
                );
            }
        }
        Ok(Replay {
            base,
            alternatives: self
                .checkpoints
                .iter()
                .filter(|((v, key), parts)| {
                    Some(*v) == base && parts.len() == key.parse().unwrap_or(1)
                })
                .nth(1)
                .is_some(),
            checkpoint,
            commits,
        })
    }
    // Pick the longest reconciled interval with a complete suffix.
    // Two overlapping compactions need not admit a greedy cover.
    fn cover(&self, start: u64, end: u64) -> VortexResult<Vec<Entry>> {
        let mut choices = self
            .commits
            .range(start..=end)
            .map(|(&v, e)| ((v, v), e))
            .chain(
                self.compacted
                    .range((start, 0)..=(end, end))
                    .filter(|((_, b), _)| *b <= end)
                    .map(|(&k, e)| (k, e)),
            )
            .collect::<BTreeMap<_, _>>();
        let mut suffix = BTreeMap::new();
        while let Some(((lo, hi), entry)) = choices.pop_last() {
            if hi == end || suffix.contains_key(&(hi + 1)) {
                suffix.entry(lo).or_insert((hi, entry));
            }
        }
        let mut commits = Vec::new();
        let mut next = start;
        loop {
            let &(hi, entry) = suffix
                .get(&next)
                .ok_or_else(|| vortex_err!("incomplete Delta log from version {next}"))?;
            commits.push(entry.clone());
            if hi == end {
                return Ok(commits);
            }
            next = hi + 1;
        }
    }
}

pub(crate) fn string<'a>(v: &'a Value, key: &str) -> VortexResult<&'a str> {
    v[key]
        .as_str()
        .ok_or_else(|| vortex_err!("missing Delta {key}"))
}
pub(crate) fn number(v: &Value, key: &str) -> VortexResult<u64> {
    v[key]
        .as_u64()
        .ok_or_else(|| vortex_err!("invalid Delta {key}"))
}

#[derive(Default)]
pub struct Snapshot {
    pub(crate) metadata: Value,
    pub(crate) protocol: Value,
    pub(crate) files: BTreeMap<String, (Value, Option<Arc<Parsed>>)>,
}

// The file identity includes the vector. A commit may replace just the
// vector, and the corresponding remove and add have no prescribed order.
fn identity(action: &Value) -> (&Value, &Value, &Value) {
    let dv = &action["deletionVector"];
    (&dv["storageType"], &dv["pathOrInlineDv"], &dv["offset"])
}

impl Snapshot {
    pub(crate) fn replay(
        checkpoint: &[Arc<Vec<Action>>],
        commits: &[Arc<Vec<Value>>],
    ) -> VortexResult<Self> {
        let mut state = Self::default();
        for batch in checkpoint {
            for action in batch.iter() {
                state.apply(&action.value, action.parsed.clone())?;
            }
        }
        for batch in commits {
            for action in batch
                .iter()
                .filter_map(|a| a.get("remove"))
                .filter(|a| !a.is_null())
            {
                let path = string(action, "path")?;
                if state
                    .files
                    .get(path)
                    .is_some_and(|(a, _)| identity(a) == identity(action))
                {
                    state.files.remove(path);
                }
            }
            for action in batch.iter() {
                state.apply(action, None)?;
            }
        }
        let protocol = &state.protocol;
        if let Some(features) = protocol["readerFeatures"].as_array() {
            for feature in features {
                match feature.as_str() {
                    Some(
                        "columnMapping"
                        | "deletionVectors"
                        | "timestampNtz"
                        | "v2Checkpoint"
                        | "typeWidening"
                        | "typeWidening-preview",
                    ) => (),
                    _ => vortex_bail!("unsupported Delta reader feature {feature}"),
                }
            }
        }
        let version = number(protocol, "minReaderVersion")?;
        vortex_ensure!(
            (1..=3).contains(&version),
            "unsupported Delta minReaderVersion {version}"
        );
        vortex_ensure!(
            version != 3 || protocol["readerFeatures"].is_array(),
            "Delta reader version 3 requires readerFeatures"
        );
        let provider = string(&state.metadata["format"], "provider")?;
        vortex_ensure!(
            provider.eq_ignore_ascii_case("parquet"),
            "unsupported Delta provider {provider}"
        );
        Ok(state)
    }

    fn apply(&mut self, action: &Value, parsed: Option<Arc<Parsed>>) -> VortexResult<()> {
        if let Some(add) = action.get("add").filter(|v| !v.is_null()) {
            self.files
                .insert(string(add, "path")?.into(), (add.clone(), parsed));
        } else if !action["metaData"].is_null() {
            self.metadata = action["metaData"].clone();
        } else if !action["protocol"].is_null() {
            self.protocol = action["protocol"].clone();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
