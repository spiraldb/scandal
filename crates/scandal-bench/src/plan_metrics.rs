//! Per-operator telemetry for the DataFusion benchmark suites.
//!
//! Pump intervals can overlap on a shared runtime. Use the storage driver's
//! counters for simulated object-store traffic, including zero-read queries.

use datafusion::physical_plan::ExecutionPlan;

#[derive(Copy, Clone, Debug, Default)]
pub struct ScandalPlanMetrics {
    pub physical_gets: Option<u64>,
    pub bytes_read: Option<u64>,
    pub scan: Option<ScanMetrics>,
}

/// Counters published together by scan, group and unnest operators.
#[derive(Copy, Clone, Debug, Default)]
pub struct ScanMetrics {
    pub static_zones_pruned: u64,
    pub dynamic_zones_pruned: u64,
    pub max_in_flight: usize,
    pub pump_wakes: u64,
    pub wake_to_dispatch_ns_sum: u64,
    pub wake_to_dispatch_ns_max: u64,
}

impl ScanMetrics {
    #[must_use]
    pub fn mean_wake_lag_us(&self) -> Option<u64> {
        self.wake_to_dispatch_ns_sum
            .checked_div(self.pump_wakes)
            .map(|ns| ns / 1_000)
    }
}

impl ScandalPlanMetrics {
    fn record(&mut self, name: &str, value: usize) {
        let val = value as u64;
        match name {
            "physical_gets" => *self.physical_gets.get_or_insert(0) += val,
            "bytes_read" => *self.bytes_read.get_or_insert(0) += val,
            "static_zones_pruned" => self.scan.get_or_insert_default().static_zones_pruned += val,
            "dynamic_zones_pruned" => self.scan.get_or_insert_default().dynamic_zones_pruned += val,
            "pump_wakes" => self.scan.get_or_insert_default().pump_wakes += val,
            "wake_to_dispatch_ns_sum" => {
                self.scan.get_or_insert_default().wake_to_dispatch_ns_sum += val
            }
            "wake_to_dispatch_ns_max" => {
                let scan = self.scan.get_or_insert_default();
                scan.wake_to_dispatch_ns_max = scan.wake_to_dispatch_ns_max.max(val);
            }
            "max_in_flight" => {
                let scan = self.scan.get_or_insert_default();
                scan.max_in_flight = scan.max_in_flight.max(value);
            }
            _ => {}
        }
    }

    fn visit(&mut self, plan: &dyn ExecutionPlan) {
        if plan.name().contains("Scandal")
            && let Some(metrics) = plan.metrics()
        {
            for entry in metrics.iter() {
                self.record(entry.value().name(), entry.value().as_usize());
            }
        }
        for child in plan.children() {
            self.visit(child.as_ref());
        }
    }
}

pub fn extract_scandal_plan_metrics(plan: &dyn ExecutionPlan) -> ScandalPlanMetrics {
    let mut totals = ScandalPlanMetrics::default();
    totals.visit(plan);
    totals
}

#[cfg(test)]
mod tests {
    use super::ScandalPlanMetrics;

    #[test]
    fn weight_wakes_across_operators_and_keep_missing_scan_metrics_absent() {
        let mut totals = ScandalPlanMetrics::default();
        totals.record("physical_gets", 0);
        assert_eq!(totals.physical_gets, Some(0));
        assert!(totals.scan.is_none());
        for (wakes, sum, max) in [(1, 20_000, 20_000), (9, 10_000, 2_000)] {
            totals.record("pump_wakes", wakes);
            totals.record("wake_to_dispatch_ns_sum", sum);
            totals.record("wake_to_dispatch_ns_max", max);
        }
        assert_eq!(totals.scan.and_then(|s| s.mean_wake_lag_us()), Some(3));
        assert_eq!(totals.scan.map(|s| s.wake_to_dispatch_ns_max), Some(20_000));
    }
}
