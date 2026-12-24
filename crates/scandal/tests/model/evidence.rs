//! Independent physical integer index, and a monotone positional filter.
//! Index postings deliberately include deleted rows. The enclosing plan owns deletion.
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use futures::future::BoxFuture;
use parking_lot::Mutex;
use scandal::plan::{
    BoundExpression, DynamicExpressionSource, EvidenceCost, Expression, IndexEvidence, IoContext,
    Plan, RowSet, SecondaryIndex, and, col, dynamic_expression, get_item, gt_eq, lit, root,
};
use serde::{Deserialize, Serialize};
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::{Case, Check, Control, Finding, Kind, Lookup, Value, oracle};

#[derive(Debug, Default)]
struct Floor {
    announced: AtomicU32,
    stale: bool,
}

impl fmt::Display for Floor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("source ordinal floor")
    }
}

impl DynamicExpressionSource for Floor {
    fn generation(&self) -> u64 {
        u64::from(self.announced.load(Ordering::Acquire))
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        // The negative control publishes a new generation but serves
        // the old predicate, as a stale cached binding would.
        let floor = if self.stale {
            0
        } else {
            self.announced.load(Ordering::Acquire)
        };
        gt_eq(get_item("0", root()), lit(floor)).bind(scope)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Probe {
    pub partition: Range<usize>,
    pub scope: Range<u64>,
    pub answer: Lookup,
    pub rows: Vec<u64>,
}

impl Probe {
    /// Compare the actual child-local response to scalar file rows before the
    /// next host action. False positives may only appear in a candidate answer.
    pub(super) fn verify(&self, case: &Case) -> Check<()> {
        let invalid = || Finding::new(Kind::Harness, format!("unsound index answer {self:?}"));
        if self.answer != case.lookup
            || self.partition.end > case.rows()
            || self.partition.start > self.partition.end
            || self.scope.start > self.scope.end
            || self.scope.end > self.partition.len() as u64
            || self.rows.iter().any(|r| !self.scope.contains(r))
        {
            return Err(invalid());
        }
        if self.answer == Lookup::Decline {
            return if self.rows.is_empty() {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        let Some((predicate, _, _)) = case.predicate.index_term() else {
            return Err(invalid());
        };
        for local in self.scope.clone() {
            let row = self.partition.start + usize::try_from(local).expect("bounded rows");
            let cell = |column: usize| case.columns[column].values[row].clone();
            let truth = oracle::evaluate(case.float_order, predicate, &cell) == Some(true);
            let present = self.rows.binary_search(&local).is_ok();
            if truth != present && (truth || self.answer != Lookup::Candidates) {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct IntegerIndex {
    predicate: BoundExpression,
    partition: Range<usize>,
    answer: Lookup,
    postings: Vec<u64>,
    log: Arc<Mutex<Vec<Probe>>>,
}

impl SecondaryIndex for IntegerIndex {
    fn bind_index(
        &self,
        predicate: &BoundExpression,
    ) -> Option<Box<dyn scandal::plan::BoundIndex>> {
        (predicate == &self.predicate)
            .then(|| Box::new(self.clone()) as Box<dyn scandal::plan::BoundIndex>)
    }
}

impl scandal::plan::BoundIndex for IntegerIndex {
    fn cost(&self) -> Option<EvidenceCost> {
        Some(EvidenceCost::InMemory)
    }

    fn eval<'a>(
        &'a self,
        scope: Range<u64>,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        Box::pin(async move {
            let rows: Vec<_> = self
                .postings
                .iter()
                .copied()
                .filter(|i| scope.contains(i))
                .collect();
            let answer = match self.answer {
                Lookup::Absent => unreachable!("no index installed"),
                Lookup::Decline => IndexEvidence::Unknown,
                Lookup::Exact => IndexEvidence::Exact(RowSet::from_indices(rows)?),
                Lookup::Candidates => IndexEvidence::Candidates(RowSet::from_indices(rows)?),
            };
            let rows = match &answer {
                IndexEvidence::Unknown => Vec::new(),
                IndexEvidence::Exact(rows) | IndexEvidence::Candidates(rows) => {
                    rows.to_runs_vec().into_iter().flatten().collect()
                }
            };
            self.log.lock().push(Probe {
                partition: self.partition.clone(),
                scope,
                answer: self.answer,
                rows,
            });
            Ok(answer)
        })
    }
}

pub(super) struct Evidence {
    floor: Arc<Floor>,
    probes: Arc<Mutex<Vec<Probe>>>,
}

impl Evidence {
    pub fn new(case: &Case) -> Self {
        Self {
            floor: Arc::new(Floor {
                stale: case.control == Control::StaleGeneration,
                ..Floor::default()
            }),
            probes: Arc::default(),
        }
    }

    pub fn index(
        &self,
        case: &Case,
        partition: Range<usize>,
        data: Arc<Plan>,
    ) -> VortexResult<Arc<Plan>> {
        let answer = case.lookup;
        if answer == Lookup::Absent {
            return Ok(data);
        }
        let Some((predicate, column, threshold)) = case.predicate.index_term() else {
            return Ok(data);
        };
        // Build postings from physical cells independently of the scalar
        // interpreter. Missing values never enter this index.
        let mut keys: Vec<_> = case.columns[column].values[partition.clone()]
            .iter()
            .enumerate()
            .filter_map(|(i, cell)| match cell {
                Some(Value::I32(value)) => Some((*value, i as u64)),
                _ => None,
            })
            .collect();
        keys.sort_unstable();
        let mut postings: Vec<_> = keys
            .into_iter()
            .take_while(|(value, _)| *value < threshold)
            .map(|(_, row)| row)
            .collect();
        if answer == Lookup::Candidates {
            // Uncovered ordinals must still be checked by the residual.
            postings.extend((0..partition.len() as u64).step_by(2));
        } else if answer == Lookup::Decline {
            postings.clear();
        }
        postings.sort_unstable();
        postings.dedup();
        let index = Arc::new(IntegerIndex {
            predicate: predicate.expression(case.float_order).bind(data.dtype())?,
            partition,
            answer,
            postings,
            log: Arc::clone(&self.probes),
        });
        Ok(Arc::new(Plan::indexed(data, index)))
    }

    pub fn drain(&self) -> Vec<Probe> {
        std::mem::take(&mut *self.probes.lock())
    }

    pub fn filter(&self, case: &Case) -> Expression {
        let predicate = case.predicate.expression(case.float_order);
        if case.schedule.tighten.is_some() {
            and(
                predicate,
                dynamic_expression(Arc::<Floor>::clone(&self.floor), [col("id")]),
            )
        } else {
            predicate
        }
    }

    pub fn tighten(&self, floor: u32) {
        self.floor.announced.store(floor, Ordering::Release);
    }
}
