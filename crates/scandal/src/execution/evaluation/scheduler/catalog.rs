//! Catalog tables belong to the concat that declared them.
use super::*;
use crate::condition::{Facts as CatalogFacts, Runs, Search};
use crate::fields::Path as FieldPath;

type Cold = (usize, Kind, Arc<dyn crate::plan::AnyCell>, Vec<Address>);

/// A sorted catalog can answer a single set predicate directly. Keep its
/// surviving rows and key cuts instead of materializing a domain per zone.
pub(super) struct Catalog {
    parent: Option<Arc<Self>>,
    base: u64,
    pub(super) plan: Arc<Plan>,
    pub(super) scope: Arc<Scope>,
    live: Vec<(ConditionId, RowSet)>,
    pub(super) cold: Vec<Cold>,
    pub(super) keys: Vec<Option<Arc<ZoneTable>>>,
    facts: CatalogFacts,
    versions: Vec<u64>,
    runs: Vec<(Search, RowSet)>,
}

impl Catalog {
    pub(super) fn new(plan: Arc<Plan>, scope: Scope, base: u64, parent: Option<Arc<Self>>) -> Self {
        Self {
            plan,
            scope: Arc::new(scope),
            base,
            parent,
            cold: vec![],
            live: vec![],
            keys: vec![],
            facts: Default::default(),
            versions: vec![],
            runs: vec![],
        }
    }

    pub(super) fn ancestors(&self) -> impl Iterator<Item = &Self> {
        std::iter::successors(Some(self), |c| c.parent.as_deref())
    }

    pub(super) fn local(&self, rows: &Range<u64>) -> Range<u64> {
        rows.start - self.base..rows.end - self.base
    }

    pub(super) fn is_empty(&self) -> bool {
        self.runs.is_empty() && self.facts.is_empty()
    }

    pub(super) fn add(
        &mut self,
        program: &Program,
        col: usize,
        path: &FieldPath,
        table: &ZoneTable,
    ) -> VortexResult<()> {
        let rows = 0..self.plan.rows();
        let mut ctx = program.ctx.clone();
        let mut users = program
            .query
            .conditions
            .iter()
            .filter(|c| c.input.columns.contains(&col));
        // A joint proof or a later generation needs the original domains.
        if let [field] = &path[..]
            && let Some(key) = self.scope.orders().find(|k| k.field == *field)
            && let Some(c) = users.next()
            && users.next().is_none()
            && !c.is_advice()
            && let Some(mut search) = c.search()
        {
            search.declare(c, rows.clone(), key);
            if let Some(proof) = search.zones(c, rows.clone(), table, &mut ctx)? {
                self.runs
                    .push((search, RowSet::from_range(rows).difference(&proof.reject)));
                return Ok(());
            }
        }
        let known = Runs::zones(path.clone(), 0, table, &mut ctx)?;
        self.facts.meet(rows, &known);
        Ok(())
    }

    /// Judge resident zones together, before publishing the visits. A prefix
    /// can stop short, so leave its proofs on demand. Set searches also need
    /// the local key window, which is installed when opening the group.
    pub(super) fn prepare(&mut self, program: &Program) -> VortexResult<()> {
        if self.facts.is_empty() || program.limit != u64::MAX {
            return Ok(());
        }
        let rows = 0..self.plan.rows();
        let mut ctx = program.ctx.clone();
        for (i, c) in program.query.conditions.iter().enumerate() {
            self.versions.push(c.revision());
            if program.query.deletes && i == 0 || c.search().is_some() {
                continue;
            }
            let proof = c.judge(&self.facts, rows.clone(), false, &mut ctx)?;
            if !proof.reject.is_empty() {
                let live = RowSet::from_range(rows.clone()).difference(&proof.reject);
                self.live.push((c.id(), live));
            }
        }
        Ok(())
    }

    pub(super) fn keep(&self, program: &Program, rows: &Range<u64>) -> bool {
        self.live.iter().all(|(id, live)| {
            let keep = live.overlaps_range(self.local(rows));
            if !keep && program.plan.is_dense() {
                program
                    .cause(program.query.conditions.get(*id), Kind::TreeZones)
                    .add(1);
            }
            keep
        })
    }

    /// Opening a file can take several turns. Only a changed conjunct has
    /// a new question for the catalog. The delete column has no entry.
    pub(super) fn excludes(
        &self,
        program: &Program,
        rows: Range<u64>,
        tables: &mut plan::Tables,
    ) -> VortexResult<bool> {
        let mut ctx = program.ctx.clone();
        program.query.conditions.refresh();
        let searches = &mut Arc::make_mut(&mut tables.answers).2;
        for (i, c) in program.query.conditions.iter().enumerate() {
            let generation = c.revision();
            if i == searches.len() {
                searches.push(c.search());
                tables.catalog_versions.push(generation);
            } else if tables.catalog_versions[i] == generation {
                continue;
            } else {
                tables.catalog_versions[i] = generation;
                searches[i] = c.search();
            }
            if program.query.deletes && i == 0 {
                continue;
            }
            let excluded = || {
                if program.plan.is_dense() {
                    program.cause(c, Kind::TreeZones).add(1);
                }
                Ok(true)
            };
            for catalog in self.ancestors() {
                let rows = catalog.local(&rows);
                if let Some(search) = &mut searches[i] {
                    for (run, live) in &catalog.runs {
                        if search.inherit(run, &rows) && !live.overlaps_range(rows.clone()) {
                            return excluded();
                        }
                    }
                    if catalog.facts.is_empty() {
                        continue;
                    }
                    if let Some(skip) = search.catalog(c, &catalog.facts, rows.clone()) {
                        if skip {
                            return excluded();
                        }
                        continue;
                    }
                } else if catalog.versions.get(i) == Some(&generation)
                // The catalog judged the zones, but a membership index can
                // cover this group without covering the whole catalog.
                && !c.fields().any(|path| catalog.facts.indexes(path, &rows).next().is_some())
                {
                    continue;
                }
                if c.judge(&catalog.facts, rows.clone(), false, &mut ctx)?
                    .reject
                    .len()
                    == rows.end - rows.start
                {
                    return excluded();
                }
            }
        }
        Ok(false)
    }
}
