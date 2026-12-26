//! What a join or a top N tells the scan while it runs: caught once from the whole query, replayed by rows handed over.
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::time::Duration;

use datafusion::common::Result;
use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, lit};
use datafusion::physical_expr::utils::collect_columns;
use datafusion_physical_expr_common::physical_expr::{PhysicalExpr, snapshot_generation, snapshot_physical_expr};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use scandal_next_datafusion::NextExec;

/// After so many rows this filter of the leaf becomes this.
#[derive(Clone)]
pub struct Tip { pub after: u64, pub filter: usize, pub expr: Arc<dyn PhysicalExpr> }

/// Runs the whole query and watches the leaf.
pub async fn capture(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>, leaf: &NextExec) -> Result<Vec<Tip>> {
    let hints = leaf.hints().to_vec();
    if hints.is_empty() { return Ok(vec![]) }
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let watch = scope.spawn(|| {
            let mut tips = vec![];
            let mut seen: Vec<_> = hints.iter().map(snapshot_generation).collect();
            loop {
                let last = done.load(Acquire);
                for (filter, hint) in hints.iter().enumerate() {
                    let generation = snapshot_generation(hint);
                    if generation == seen[filter] { continue }
                    seen[filter] = generation;
                    let after = leaf.metrics().and_then(|m| m.output_rows()).unwrap_or(0) as u64;
                    let expr = snapshot_physical_expr(Arc::clone(hint))?;
                    if expr.to_string() != "true" { tips.push(Tip { after, filter, expr }) }
                }
                if last { return Ok(tips) }
                std::thread::sleep(Duration::from_micros(20));
            }
        });
        let ran = tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(collect(plan, ctx.task_ctx())));
        done.store(true, Release);
        ran?;
        watch.join().expect("the watcher")
    })
}

pub struct Replay { pub filters: Vec<Arc<dyn PhysicalExpr>>, tips: Vec<Tip>, next: AtomicUsize, rows: AtomicU64 }

impl Replay {
    pub fn new(tips: &[Tip]) -> Self {
        let wanted: BTreeSet<_> = tips.iter().map(|tip| tip.filter).collect();
        let filters = wanted.iter().map(|filter| {
            let columns: std::collections::BTreeMap<_, _> = tips.iter().filter(|t| t.filter == *filter).flat_map(|t| collect_columns(&t.expr)).map(|c| (c.index(), c)).collect();
            Arc::new(DynamicFilterPhysicalExpr::new(columns.into_iter().map(|(_, c)| Arc::new(c) as _).collect(), lit(true))) as Arc<dyn PhysicalExpr>
        }).collect();
        let tips = tips.iter().map(|tip| Tip { filter: wanted.iter().position(|f| *f == tip.filter).unwrap(), ..tip.clone() }).collect();
        Self { filters, tips, next: AtomicUsize::new(0), rows: AtomicU64::new(0) }
    }

    /// So many rows more were handed over.
    pub fn handed(&self, rows: u64) {
        let rows = self.rows.fetch_add(rows, SeqCst) + rows;
        loop {
            let next = self.next.load(SeqCst);
            let Some(tip) = self.tips.get(next).filter(|tip| tip.after <= rows) else { return };
            if self.next.compare_exchange(next, next + 1, SeqCst, SeqCst).is_err() { continue }
            let filter = self.filters[tip.filter].as_ref() as &dyn std::any::Any;
            filter.downcast_ref::<DynamicFilterPhysicalExpr>().expect("a dynamic filter").update(Arc::clone(&tip.expr)).expect("a tighter filter");
        }
    }
}
