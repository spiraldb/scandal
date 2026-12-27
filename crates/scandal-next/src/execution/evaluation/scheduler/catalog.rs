//! Whole-scan coordinates above the individual file or row-group visits.
use super::*;
use crate::condition::{Facts as CatalogFacts, Runs, Search};
use crate::fields::Path as FieldPath;

/// A sorted catalog can answer a single set predicate directly. Keep its
/// surviving rows and key cuts instead of materializing a domain per zone.
#[derive(Default)]
pub(super) struct Catalog {
    facts: CatalogFacts,
    runs: Vec<(Search, RowSet, RowSet)>,
}

impl Catalog {
    pub(super) fn is_empty(&self) -> bool {
        self.runs.is_empty() && self.facts.is_empty()
    }

    pub(super) fn add(
        &mut self,
        program: &Program,
        scope: &Scope,
        col: usize,
        path: &FieldPath,
        table: &ZoneTable,
    ) -> VortexResult<()> {
        let rows = 0..program.plan.rows();
        let mut ctx = program.ctx.clone();
        let mut users = program
            .query
            .conditions
            .iter()
            .filter(|c| c.input.columns.contains(&col));
        // A joint proof or a later generation needs the original domains.
        if let [field] = &path[..]
            && let Some(key) = scope.orders().find(|k| k.field == *field)
            && let Some(c) = users.next()
            && users.next().is_none()
            && !c.is_advice()
            && let Some(mut search) = c.search()
        {
            search.declare(c, rows.clone(), key);
            if let Some(proof) = search.zones(c, rows.clone(), table, &mut ctx)? {
                self.runs.push((
                    search,
                    RowSet::from_range(rows).difference(&proof.reject),
                    proof.accept,
                ));
                return Ok(());
            }
        }
        let known = Runs::zones(path.clone(), 0, table, &mut ctx)?;
        self.facts.meet(rows, &known);
        Ok(())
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
        let len = rows.end - rows.start;
        let (_, answers, searches) = Arc::make_mut(&mut tables.answers);
        let mut record_accept = |i: usize, generation: u64, accepted: bool| {
            if accepted {
                while answers.len() <= i {
                    let id = program
                        .query
                        .conditions
                        .iter()
                        .nth(answers.len())
                        .unwrap()
                        .id();
                    tables.through.push((0, 0));
                    answers.push((id, RowSet::empty(), RowSet::empty()));
                }
                tables.through[i].0 = generation;
                answers[i].1 = RowSet::from_range(0..len);
            } else if i < answers.len() {
                answers[i].1 = RowSet::empty();
            }
        };
        for (i, c) in program.query.conditions.iter().enumerate() {
            let generation = c.generation();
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
            if let Some(search) = &mut searches[i] {
                for (run, live, accepted) in &self.runs {
                    if search.inherit(run, &rows) {
                        if !live.overlaps_range(rows.clone()) {
                            return Ok(true);
                        }
                        record_accept(
                            i,
                            generation,
                            accepted.intersect(&RowSet::from_range(rows.clone())).len() == len,
                        );
                    }
                }
                if self.facts.is_empty() {
                    continue;
                }
                if let Some((skip, accept)) = search.catalog(c, &self.facts, rows.clone()) {
                    if skip {
                        return Ok(true);
                    }
                    record_accept(i, generation, accept);
                    continue;
                }
            }
            if self.facts.is_empty() {
                record_accept(i, generation, false);
                continue;
            }
            let proof = c.judge(&self.facts, rows.clone(), false, &mut ctx)?;
            if proof.reject.len() == len {
                return Ok(true);
            }
            record_accept(i, generation, proof.accept.len() == len);
        }
        Ok(false)
    }
}
