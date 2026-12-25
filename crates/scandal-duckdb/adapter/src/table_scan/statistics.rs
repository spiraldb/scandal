// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::Arc;

use scandal::operator::scan::ColumnFacts;
use scandal::plan::{FieldOrdinal, LazyNode};
use scandal_next::condition::ZoneTable;
use scandal_next::plan::{Cell, Evidence, Plan, Shape};
use scandal_next::scan::{Config, Progress, Scan};
use vortex::array::VortexSessionExecute;
use vortex::dtype::DType;
use vortex::error::VortexResult;

use super::{BoundSource, Cardinality, TableBindState, next};
use crate::ffi::DuckDbScanStats;

// Selectivity estimates are revisited as predicates arrive during optimization.
const ESTIMATE_SUMMARIES: usize = 256;

#[derive(Default)]
pub(super) struct Summary {
    cost: usize,
    facts: ColumnFacts,
    zones: Option<Cell<ZoneTable>>,
}

impl next::Bound {
    /// The catalog covers the pinned snapshot in root coordinates. Only publish
    /// tables the optimizer already materialized, without asking for any more.
    pub(super) fn execution_plan(&self) -> VortexResult<Arc<Plan>> {
        let zones: Vec<_> = self.facts.iter()
            .map(|slot| slot.get().and_then(|summary| summary.zones.clone()))
            .collect();
        if zones.iter().all(Option::is_none) {
            return Ok(self.plan.clone());
        }
        let catalog = Evidence::Zones(Arc::new(move |path| {
            let [field] = path else { return None };
            zones.get(field.0)?.clone()
        }));
        let snapshot = Plan::concat(self.plan.dtype().clone(), vec![self.plan.clone()])?;
        Ok(Arc::new(snapshot.with_evidence(catalog)))
    }

    pub(super) fn cardinality(&self) -> Cardinality {
        // An unopened child reserves addresses. A deferred delete mask can
        // remove rows. Neither physical extent is an exact live count.
        if self.query.is_some() && Self::dense(&self.plan) {
            Cardinality::Exact(self.plan.rows())
        } else {
            Cardinality::Estimate(self.plan.rows())
        }
    }

    fn dense(plan: &Plan) -> bool {
        match plan.shape() {
            Shape::Struct { deletes: None, .. } => true,
            Shape::Concat { row_ends, .. } => {
                (0..row_ends.len()).all(|i| plan.get(i).is_ok_and(|child| Self::dense(&child)))
            }
            _ => false,
        }
    }
}

impl TableBindState {
    pub(crate) fn snapshot(&self) -> Option<&dyn LazyNode> {
        match self.source.as_ref() {
            BoundSource::Files(files) => files.snapshot(),
            BoundSource::Plan(_) | BoundSource::Next(_) => None,
        }
    }

    pub(crate) fn column_facts(&self, field: FieldOrdinal) -> ColumnFacts {
        self.facts(field, ESTIMATE_SUMMARIES)
    }

    fn facts(&self, field: FieldOrdinal, budget: usize) -> ColumnFacts {
        let root = &self.bind.dtype;
        let Some(dtype) = root.as_struct_fields_opt().and_then(|fields| fields.field_by_index(field.0)) else {
            return ColumnFacts::default();
        };
        if root.is_nullable() {
            return ColumnFacts::default();
        }
        if let Some(node) = self.snapshot() {
            return ColumnFacts::with_budget(node, field, budget);
        }
        if let BoundSource::Next(file) = self.source.as_ref()
            && file.query.is_some()
            && let Some(slot) = file.facts.get(field.0)
        {
            let summary = slot.get_or_init(|| {
                for evidence in file.plan.evidence() {
                    let Evidence::Zones(get) = evidence else { continue };
                    let Some(cell) = get(&[field]) else { continue };
                    // A resident footer can still need conversion to zones. Give the
                    // planner no read capacity, so missing inputs stay optional.
                    let scan = Scan::load(&cell, Config::new(self.bind.session.clone()));
                    let mut worker = scan.worker();
                    while let Ok(Progress::Continue) = worker.step(|| 0, 0) {}
                    let Some(table) = scan.value(&cell) else { continue };
                    if table.covers(file.plan.rows()) {
                        let mut ctx = self.bind.session.create_execution_ctx();
                        let cost = table.row_ends().len();
                        let facts = table.column_facts(&dtype, &mut ctx);
                        // Keep the same budget for planner storage even when integer
                        // join bounds required looking at a larger table.
                        let zones = (cost <= ESTIMATE_SUMMARIES && cell.resident().is_none())
                            .then(|| Cell::ready((*table).clone()));
                        return Summary { cost, facts, zones };
                    }
                }
                Summary::default()
            });
            if summary.cost <= budget {
                return summary.facts;
            }
        }
        ColumnFacts::default()
    }

    pub(crate) fn statistics(&self, column: usize) -> Option<DuckDbScanStats> {
        if !self.bind.aggregates.is_empty() || self.bind.unnest.is_some() {
            return None;
        }
        let root = &self.bind.dtype;
        let field = FieldOrdinal(column);
        let dtype = root.as_struct_fields_opt()?.field_by_index(column)?;
        if root.is_nullable() {
            return None;
        }
        // DuckDB infers join domains from complete integer bounds. Read
        // the requested field across the bound snapshot, even when a cheap
        // selectivity estimate would decline the file. Never sample groups.
        let integer = matches!(dtype, DType::Primitive(p, _) if p.is_int());
        let facts = if integer {
            self.facts(field, usize::MAX)
        } else {
            self.column_facts(field)
        };
        let mut stats = DuckDbScanStats {
            no_nulls: !dtype.is_nullable() || facts.null_count() == Some(0),
            ..Default::default()
        };
        if integer && let Some((lo, hi)) = facts.integer_bounds() {
            stats.has_bounds = true;
            stats.minimum = lo;
            stats.maximum = hi;
            let rows = self
                .bind
                .first_cardinality
                .extrapolate(self.cardinality_inputs())
                .rows();
            if rows > 0 && hi >= lo {
                // `hi - lo + 1` is a pigeonhole upper bound on NDV. Only report
                // it when the value domain genuinely constrains cardinality below
                // the row count; otherwise reporting `~rows` tricks the optimizer
                // into assuming sparse-key columns (e.g. `l_orderkey`) are unique.
                let span = i128::from(hi) - i128::from(lo) + 1;
                if span <= i128::from(rows / 2) {
                    stats.distinct_count = u64::try_from(span).unwrap_or(0);
                }
            }
        }
        Some(stats)
    }
}
