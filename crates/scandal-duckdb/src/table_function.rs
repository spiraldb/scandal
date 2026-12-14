// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use crate::duckdb::TableInitInput;
use crate::exporter::ArrayExporter;
use crate::file_reader::FileScanState;
use crate::scan_v3::ScandalWorker;
#[cfg(target_os = "linux")]
use custom_labels::CURRENT_LABELSET;
#[cfg(target_os = "linux")]
use custom_labels::sys;
use futures::future::BoxFuture;
use scandal::ScanEngineMode;
use scandal_duckdb_adapter::extension::table_function::GlobalState as ScanState;
pub use scandal_duckdb_adapter::extension::table_function::*;
use std::ops::Deref;
use std::sync::Arc;
use vortex::scan::analysis::referenced_field_paths;

use vortex::array::ArrayRef;
use vortex::error::{VortexExpect, VortexResult};
#[cfg(target_os = "linux")]
use vortex::metrics::tracing::get_global_labels;
use vortex::scan::planning::driver::Run;
/// A unit of scan work that one thread takes at a time.
pub enum Split {
    /// A V1 scan task yielding one array, or `None` if the filter removed every row.
    V1(BoxFuture<'static, VortexResult<Option<ArrayRef>>>),
    /// Chunks of the file's V2 scan, taken by the thread until the scan has none left.
    V2,
    /// A work-stealing V3 worker attached to the file's V3 scan.
    V3(Box<ScandalWorker>),
}

/// Per-thread scan state
pub struct LocalState {
    pub exporter: Option<ArrayExporter>,
    pub split: Option<Split>,
    /// The scan state of the file that this thread scans.
    pub(crate) file: Option<Arc<FileScanState>>,
    /// Scan states that this thread no longer uses. They are dropped outside
    /// DuckDB's global multi-file lock; see `OpenFileReader`.
    pub(crate) retired_files: Vec<Arc<FileScanState>>,
    /// The planning run on which this thread runs the chunks of V2 scans.
    pub(crate) run: Run,
    /// Chunks of a V2 batch that this thread has yet to export, in reverse order.
    pub(crate) pending: Vec<ArrayRef>,

    /// Legacy accumulators. V3 workers own and merge their scan state directly.
    pub partials: Partials,
    pub finished: bool,
}

/// Called once per thread when it has no more files to read.
pub fn finish_reading(global: &GlobalState, local: &mut LocalState) {
    if global.aggregates.is_empty() || local.finished {
        return;
    }
    local.finished = true;
    let mut agg = global.aggregate_state.lock();
    if !global.scan_v3 {
        agg.partials.push(std::mem::take(&mut local.partials));
    }
    agg.active_threads -= 1;
}

/// The multi-file reader supports two additional executors.
pub struct GlobalState {
    scan: ScanState,
    pub scan_v2: bool,
    pub scan_v3: bool,
    pub layout_pruning: bool,
}

impl Deref for GlobalState {
    type Target = ScanState;

    fn deref(&self) -> &Self::Target {
        &self.scan
    }
}

pub fn init_global(init_input: &TableInitInput) -> VortexResult<GlobalState> {
    let bind = init_input.bind_data();
    let mode = bind
        .extension_mode
        .and_then(|value| u8::try_from(value).ok())
        .map_or_else(crate::scan_mode, ScanEngineMode::from_u8);
    let scan_v3 = mode.uses_v3() || bind.unnest.is_some();
    let scan_v2 = !scan_v3 && mode.uses_v2();
    let scan = init_scan(init_input, scan_v3, None)?;
    // V2 can overlap zone reads with planning for projections without input fields.
    let layout_pruning = !scan_v3
        && (!scan_v2
            || referenced_field_paths(&scan.projection)?
                .iter()
                .next()
                .is_none());
    Ok(GlobalState {
        scan,
        scan_v2,
        scan_v3,
        layout_pruning,
    })
}

pub fn init_local(bind_data: &BindState, global: &GlobalState) -> LocalState {
    #[cfg(target_os = "linux")]
    {
        unsafe {
            if sys::current().is_null() {
                let ls = sys::new(0);
                sys::replace(ls);
            };
        }

        let global_labels = get_global_labels();

        for (key, value) in global_labels {
            CURRENT_LABELSET.set(key, value);
        }
    }

    let partials = if global.scan_v3 {
        Vec::new()
    } else {
        // The same inputs were validated by init_global.
        build_partials(&global.aggregates, &bind_data.columns, &bind_data.dtype)
            .vortex_expect("local state aggregate initialization failed")
    };

    if !global.aggregates.is_empty() {
        global.aggregate_state.lock().active_threads += 1;
    }

    LocalState {
        exporter: None,
        partials,
        split: None,
        file: None,
        retired_files: Vec::new(),
        run: Run::new(),
        pending: Vec::new(),
        finished: false,
    }
}
