//! Catalog tables belong to the concat that declared them.
use super::*;
use crate::condition::{Conclusion, Condition, Facts as CatalogFacts, Runs, Search};
use crate::fields::Path as FieldPath;

type Cold = (usize, Kind, Arc<dyn crate::plan::AnyCell>, Vec<Address>);

/// A sorted catalog can answer a single set predicate directly. Keep its
/// surviving rows and key cuts instead of materializing a domain per zone.
pub(super) struct Catalog {
    parent: Option<Arc<Self>>,
    base: u64,
    pub(super) plan: Arc<Plan>,
    pub(super) scope: Arc<Scope>,
    proofs: Vec<Conclusion>,
    pub(super) cold: Vec<Cold>,
    pub(super) keys: Vec<Option<Arc<ZoneTable>>>,
    facts: CatalogFacts,
    pub(super) columns: Vec<usize>,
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
            proofs: vec![],
            keys: vec![],
            facts: Default::default(),
            columns: vec![],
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

    pub(super) fn covers(&self, c: &Condition) -> bool {
        self.ancestors()
            .any(|cat| cat.columns.iter().any(|i| c.input.columns.contains(i)))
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
            self.proofs
                .push(if program.query.deletes && i == 0 || c.search().is_some() {
                    Conclusion::default()
                } else {
                    c.judge(&self.facts, rows.clone(), false, &mut ctx)?
                });
        }
        Ok(())
    }

    pub(super) fn keep(&self, program: &Program, rows: &Range<u64>) -> bool {
        let span = RowSet::from_range(self.local(rows));
        program
            .query
            .conditions
            .iter()
            .zip(&self.proofs)
            .all(|(c, proof)| {
                let keep = !span.difference(&proof.reject).is_empty();
                if !keep && program.plan.is_dense() {
                    program.cause(c, Kind::TreeZones).add(1);
                }
                keep
            })
    }

    /// Bring each ancestor's verdict into the file's coordinates.
    pub(super) fn apply(
        &self,
        program: &Program,
        rows: &Range<u64>,
        c: &Condition,
        answer: &mut Conclusion,
        search: &mut Option<Search>,
    ) -> VortexResult<()> {
        let len = rows.end - rows.start;
        if answer.reject.len() == len {
            return Ok(());
        }
        for catalog in self.ancestors() {
            let rows = catalog.local(rows);
            if let Some(search) = search.as_mut()
                && (catalog.runs.iter().any(|(run, live)| {
                    search.inherit(run, &rows) && !live.overlaps_range(rows.clone())
                }) || !catalog.facts.is_empty()
                    && search.catalog(c, &catalog.facts, rows.clone()) == Some(true))
            {
                answer.reject = RowSet::from_range(0..len);
                break;
            }
            if search.is_some() && catalog.facts.is_empty() {
                continue;
            }
            let span = RowSet::from_range(rows.clone());
            let local = |set: &RowSet| set.intersect(&span).shifted_back(rows.start);
            if let Some(proof) = catalog.proofs.get(c.id().0 as usize) {
                answer.reject = answer.reject.union(&local(&proof.reject));
                if proof.generation == answer.generation
                    && search.is_none()
                    && !c
                        .fields()
                        .any(|path| catalog.facts.indexes(path, &rows).next().is_some())
                {
                    answer.accept = answer.accept.union(&local(&proof.accept));
                    continue;
                }
            }
            let proof = c.judge(
                &catalog.facts,
                rows.clone(),
                false,
                &mut program.ctx.clone(),
            )?;
            answer.reject = answer.reject.union(&proof.reject.shifted_back(rows.start));
            answer.accept = answer.accept.union(&proof.accept.shifted_back(rows.start));
        }
        if answer.reject.len() == len && program.plan.is_dense() {
            program.cause(c, Kind::TreeZones).add(1);
        }
        Ok(())
    }
}
