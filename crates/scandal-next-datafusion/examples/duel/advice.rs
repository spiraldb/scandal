//! What a join or a top N tells the scan while it runs: caught once from the whole query, replayed by rows handed over.
use parking_lot::Mutex;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::time::Duration;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::physical_expr::expressions::{BinaryExpr, DynamicFilterPhysicalExpr, Literal, lit};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use datafusion_physical_expr_common::physical_expr::{
    PhysicalExpr, snapshot_generation, snapshot_physical_expr,
};
use scandal_next_datafusion::NextExec;

/// After so many rows this filter of the leaf becomes this.
#[derive(Clone)]
pub struct Tip {
    pub after: u64,
    pub filter: usize,
    pub expr: Arc<dyn PhysicalExpr>,
}

/// Runs the whole query and watches the leaf.
pub async fn capture(
    ctx: &SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    leaf: &NextExec,
) -> Result<Vec<Tip>> {
    let hints = leaf.hints().to_vec();
    if hints.is_empty() {
        return Ok(vec![]);
    }
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let watch = scope.spawn(|| {
            let mut tips = vec![];
            let mut seen: Vec<_> = hints.iter().map(snapshot_generation).collect();
            loop {
                let last = done.load(Acquire);
                for (filter, hint) in hints.iter().enumerate() {
                    let generation = snapshot_generation(hint);
                    if generation == seen[filter] {
                        continue;
                    }
                    seen[filter] = generation;
                    let after = leaf.metrics().and_then(|m| m.output_rows()).unwrap_or(0) as u64;
                    let expr = snapshot_physical_expr(Arc::clone(hint))?;
                    if expr.to_string() != "true" {
                        tips.push(Tip {
                            after,
                            filter,
                            expr,
                        })
                    }
                }
                if last {
                    return Ok(tips);
                }
                std::thread::sleep(Duration::from_micros(20));
            }
        });
        let ran = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(collect(plan, ctx.task_ctx()))
        });
        done.store(true, Release);
        ran?;
        watch.join().expect("the watcher")
    })
}

/// A race decides what a top N says and when, so a sequence that was written down once is said again. A join tells
/// all it knows before the first row, and what it is asked in is made anew.
pub fn pin(tips: Vec<Tip>, case: &str) -> Result<Vec<Tip>> {
    let path = format!("{}/{case}/tips", crate::cases::OUT);
    let bound = |tip: &Tip| {
        let bound = tip.expr.downcast_ref::<BinaryExpr>()?;
        Some((
            bound.clone(),
            bound.right().downcast_ref::<Literal>()?.value().clone(),
        ))
    };
    let Some((like, value)) = tips.first().filter(|tip| tip.after > 0).and_then(bound) else {
        return Ok(tips);
    };
    if let Ok(text) = std::fs::read_to_string(&path) {
        return text
            .lines()
            .map(|line| {
                let (after, bound) = line.split_once(' ').expect("two numbers");
                let value = ScalarValue::Int64(bound.parse().ok()).cast_to(&value.data_type())?;
                Ok(Tip {
                    after: after.parse().expect("a number"),
                    filter: tips[0].filter,
                    expr: Arc::new(BinaryExpr::new(
                        Arc::clone(like.left()),
                        *like.op(),
                        lit(value),
                    )),
                })
            })
            .collect();
    }
    let lines = tips
        .iter()
        .map(|tip| {
            Ok(format!(
                "{} {}\n",
                tip.after,
                bound(tip).expect("a bound").1.cast_to(&DataType::Int64)?
            ))
        })
        .collect::<Result<String>>()?;
    std::fs::create_dir_all(format!("{}/{case}", crate::cases::OUT))?;
    std::fs::write(path, lines)?;
    Ok(tips)
}

pub struct Replay {
    pub filters: Vec<Arc<dyn PhysicalExpr>>,
    tips: Vec<Tip>,
    progress: Mutex<(usize, u64)>,
}

impl Replay {
    pub fn new(tips: &[Tip]) -> Self {
        let wanted: BTreeSet<_> = tips.iter().map(|tip| tip.filter).collect();
        let filters = wanted
            .iter()
            .map(|filter| {
                let columns: std::collections::BTreeMap<_, _> = tips
                    .iter()
                    .filter(|t| t.filter == *filter)
                    .flat_map(|t| collect_columns(&t.expr))
                    .map(|c| (c.index(), c))
                    .collect();
                Arc::new(DynamicFilterPhysicalExpr::new(
                    columns.into_values().map(|c| Arc::new(c) as _).collect(),
                    lit(true),
                )) as Arc<dyn PhysicalExpr>
            })
            .collect();
        let tips = tips
            .iter()
            .map(|tip| Tip {
                filter: wanted.iter().position(|f| *f == tip.filter).unwrap(),
                ..tip.clone()
            })
            .collect();
        Self {
            filters,
            tips,
            progress: Mutex::default(),
        }
    }

    /// So many rows more were handed over.
    pub fn handed(&self, rows: u64) {
        if self.tips.is_empty() {
            return;
        }
        // Count and publish in one order. A delayed publisher must never
        // overwrite a newer bound claimed by another partition.
        let mut progress = self.progress.lock();
        let (next, total) = &mut *progress;
        *total += rows;
        while let Some(tip) = self.tips.get(*next).filter(|tip| tip.after <= *total) {
            *next += 1;
            let filter = self.filters[tip.filter].as_ref() as &dyn std::any::Any;
            filter
                .downcast_ref::<DynamicFilterPhysicalExpr>()
                .expect("a dynamic filter")
                .update(Arc::clone(&tip.expr))
                .expect("a tighter filter");
        }
    }
}
